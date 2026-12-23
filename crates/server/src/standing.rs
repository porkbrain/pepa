//! Caller ban standing and the latest outside-change sequence applied by the
//! service, kept under one lock so admission never pairs a new ban with an
//! older change sequence.

use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use pepa_primitives::{CallerId, ChangeSeq};
use pepa_runtime::App;
use tokio::sync::{Notify, watch};

#[cfg(any(test, feature = "testing"))]
use crate::http_slots::SlotCount;

/// Whether a caller known to the service is allowed in or banned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallerStanding {
    Allowed,
    Banned,
}

/// Extracts caller standings from an [`App`]'s restored state and applied
/// change notes so [`Simulation`](crate::Simulation) updates [`Standing`]
/// without knowing app-specific types.
pub trait StandingSource<A: App>: Send + 'static {
    /// Initial caller standings extracted from a restored `app`.
    fn restored_standings(&self, _app: &A) -> Vec<(CallerId, CallerStanding)> {
        Vec::new()
    }

    /// Caller standing updates produced by `App::apply_change` notes.
    fn changed_standings(&self, _notes: Vec<A::ChangeNote>) -> BTreeMap<CallerId, CallerStanding> {
        BTreeMap::new()
    }

    /// Optional hook run right after `Envelope::restore` succeeds on the
    /// simulation thread.
    fn on_restored(&mut self, _app: &A) {}
}

impl<A: App> StandingSource<A> for () {}

#[derive(Debug)]
struct Inner {
    applied: ChangeSeq,
    callers: BTreeMap<CallerId, CallerStanding>,
}

/// Shared mirror of caller ban standings and the latest applied [`ChangeSeq`].
#[derive(Debug)]
pub struct Standing {
    inner: Mutex<Inner>,
    applied: watch::Sender<ChangeSeq>,
    banned_http: Notify,
}

impl Default for Standing {
    fn default() -> Self {
        Self::new()
    }
}

impl Standing {
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(Inner {
                applied: ChangeSeq::ZERO,
                callers: BTreeMap::new(),
            }),
            applied: watch::Sender::new(ChangeSeq::ZERO),
            banned_http: Notify::new(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Latest outside-change sequence applied by the service.
    #[must_use]
    pub fn applied(&self) -> ChangeSeq {
        *self.applied.borrow()
    }

    /// Replaces standing with the restored state's callers, invoking
    /// `on_banned` while holding the lock so no newly registered connection for
    /// a banned caller slips through unclosed.
    pub fn restored(
        &self,
        applied: ChangeSeq,
        callers: impl IntoIterator<Item = (CallerId, CallerStanding)>,
        on_banned: impl FnOnce(&BTreeMap<CallerId, CallerStanding>),
    ) -> ChangeSeq {
        let any_banned = {
            let mut inner = self.lock();
            inner.applied = inner.applied.max(applied);
            inner.callers = callers.into_iter().collect();
            let any_banned = inner
                .callers
                .values()
                .any(|&standing| standing == CallerStanding::Banned);
            on_banned(&inner.callers);
            any_banned
        };
        let now_applied = self.reach(applied);
        if any_banned {
            self.banned_http.notify_waiters();
        }
        now_applied
    }

    /// Applies caller standing updates up to `applied`, invoking `on_banned`
    /// while holding the lock so banned callers' connections close atomically.
    pub fn changed(
        &self,
        applied: ChangeSeq,
        callers: &BTreeMap<CallerId, CallerStanding>,
        on_banned: impl FnOnce(&BTreeMap<CallerId, CallerStanding>),
    ) -> ChangeSeq {
        let any_banned = callers
            .values()
            .any(|&standing| standing == CallerStanding::Banned);
        {
            let mut inner = self.lock();
            inner.applied = inner.applied.max(applied);
            inner.callers.extend(callers);
            on_banned(&inner.callers);
        }
        let now_applied = self.reach(applied);
        if any_banned {
            self.banned_http.notify_waiters();
        }
        now_applied
    }

    /// Whether the service already knows `caller` as [`CallerStanding::Allowed`].
    #[must_use]
    pub fn is_allowed(&self, caller: CallerId) -> bool {
        self.lock().callers.get(&caller) == Some(&CallerStanding::Allowed)
    }

    /// Whether `caller` is banned and the service has applied every change
    /// `changes` names.
    #[must_use]
    pub fn banned_since(&self, caller: CallerId, changes: Option<ChangeSeq>) -> bool {
        banned_in(&self.lock(), caller, changes)
    }

    /// Runs `f` while holding the standing lock if `caller` is not banned.
    ///
    /// # Errors
    ///
    /// Returns `on_banned` if `caller` is currently banned, or any error from `f`.
    pub fn if_not_banned<T, E>(
        &self,
        caller: CallerId,
        on_banned: E,
        f: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        let inner = self.lock();
        if inner.callers.get(&caller) == Some(&CallerStanding::Banned) {
            return Err(on_banned);
        }
        f()
    }

    /// Runs `f` while holding the standing lock if `caller` is not banned at or
    /// since `changes`.
    ///
    /// # Errors
    ///
    /// Returns `on_banned` if `caller` is banned at or since `changes`, or any
    /// error from `f`.
    pub fn if_not_banned_since<T, E>(
        &self,
        caller: CallerId,
        changes: Option<ChangeSeq>,
        on_banned: E,
        f: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        let inner = self.lock();
        if banned_in(&inner, caller, changes) {
            return Err(on_banned);
        }
        f()
    }

    /// Notified whenever a caller is banned so open `HTTP` connections recheck.
    #[must_use]
    pub fn banned_http(&self) -> &Notify {
        &self.banned_http
    }

    /// Waits until [`Self::applied`] reaches `target`, or `wait` elapses.
    pub async fn reached(&self, target: ChangeSeq, wait: Duration) -> bool {
        let mut applied = self.applied.subscribe();
        #[cfg(any(test, feature = "testing"))]
        pepa_test_signals::wake_waiting_tests();
        let predicate = |at: &ChangeSeq| {
            #[cfg(any(test, feature = "testing"))]
            crate::testing::CHANGE_CHECKS.record();
            *at >= target
        };
        let reached = tokio::time::timeout(wait, applied.wait_for(predicate))
            .await
            .is_ok_and(|res| res.is_ok());
        drop(applied);
        #[cfg(any(test, feature = "testing"))]
        pepa_test_signals::wake_waiting_tests();
        reached
    }

    fn reach(&self, target: ChangeSeq) -> ChangeSeq {
        self.applied.send_if_modified(|current| {
            let later = target > *current;
            if later {
                *current = target;
            }
            later
        });
        self.applied()
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn is_banned(&self, caller: CallerId) -> bool {
        self.lock().callers.get(&caller) == Some(&CallerStanding::Banned)
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn waiting_count(&self) -> SlotCount {
        SlotCount::new(self.applied.receiver_count())
    }
}

fn banned_in(inner: &Inner, caller: CallerId, changes: Option<ChangeSeq>) -> bool {
    inner.callers.get(&caller) == Some(&CallerStanding::Banned)
        && changes.is_none_or(|changes| changes <= inner.applied)
}

#[cfg(test)]
mod tests;
