//! A logged [`Envelope`] paired with an optional settled copy advanced
//! between entries and promoted into the logged state on the next logged entry
//! at or after its clock.

use std::borrow::Cow;
use std::fmt;

use pepa_lifecycle::Seq;
use pepa_primitives::{CallerId, Freeze, Timestamp};
use pepa_store::LogEntry;

use crate::envelope::{
    App, AppliedBatch, AppliedChanges, ChangeEntry, Envelope, EnvelopeError, Submission,
};

/// Which settled copy of a [`Live`] service reported its pending facts. A copy
/// only adds to them, so of two looks that find one copy cached the earlier is
/// the start of the later; once a restore drops it, none are pending, and
/// another copy may report others in their place.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SettledCopy(u64);

impl SettledCopy {
    /// The `n`th copy a service made, for tests telling copies apart.
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub const fn nth(n: u64) -> Self {
        Self(n)
    }
}

/// The facts reported since the last entry, which the next one stores, or
/// drops with the copy that reported them to report them again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PendingFactsAt<'a> {
    /// The last entry logged, which they follow while it is the log's head.
    pub follows: Seq,
    pub copy: SettledCopy,
    pub facts: &'a [pepa_store::Fact],
}

/// A running service's authoritative logged [`Envelope`] and its cached
/// settled copy.
///
/// Pushes read through [`Self::settled`], which clones once when something
/// comes due and advances that copy in place across quiet hours.
/// The next logged entry at or after the copy's clock applies to that copy and
/// promotes it into the logged state so the quiet spell isn't re-settled.
pub struct Live<A: App> {
    logged: Envelope<A>,
    settled: Option<Envelope<A>>,
    /// The last settled copy made.
    copy: SettledCopy,
}

impl<A: App + Default> Default for Live<A> {
    fn default() -> Self {
        Self::new(A::default())
    }
}

impl<A: App> Clone for Live<A> {
    fn clone(&self) -> Self {
        Self {
            logged: self.logged.clone(),
            settled: self.settled.clone(),
            copy: self.copy,
        }
    }
}

impl<A: App + fmt::Debug> fmt::Debug for Live<A>
where
    A::Answer: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Live")
            .field("logged", &self.logged)
            .field("settled", &self.settled)
            .field("copy", &self.copy)
            .finish()
    }
}

impl<A: App> From<Envelope<A>> for Live<A> {
    fn from(logged: Envelope<A>) -> Self {
        Self::from_envelope(logged)
    }
}

impl<A: App> Live<A> {
    #[must_use]
    pub fn new(app: A) -> Self {
        Self::from_envelope(Envelope::new(app))
    }

    #[must_use]
    pub fn from_envelope(logged: Envelope<A>) -> Self {
        Self {
            logged,
            settled: None,
            copy: SettledCopy::default(),
        }
    }

    /// The state as its last logged entry left it.
    #[must_use]
    pub fn logged(&self) -> &Envelope<A> {
        &self.logged
    }

    /// The cached settled copy, if anything came due since the last logged
    /// entry.
    #[must_use]
    pub fn cached_settled(&self) -> Option<&Envelope<A>> {
        self.settled.as_ref()
    }

    /// The state settled to `at`, cached between logged entries and advanced
    /// in place so a quiet service never re-clones or re-simulates hours it
    /// already settled. Its clock stays where it was last settled while nothing
    /// more comes due, so it may differ from `at`.
    pub fn settled(&mut self, at: Timestamp) -> &Envelope<A> {
        if let Some(settled) = self.settled.as_mut() {
            settled.settle_copy_by(at);
        } else if let Cow::Owned(settled) = self.logged.settled_by(at) {
            self.settled = Some(settled);
            self.copy = SettledCopy(self.copy.0 + 1);
        }
        self.settled.as_ref().unwrap_or(&self.logged)
    }

    /// What the cached settled copy reported, none without one.
    #[must_use]
    pub fn pending_facts(&self) -> PendingFactsAt<'_> {
        PendingFactsAt {
            follows: self.logged.applied(),
            copy: self.copy,
            facts: self
                .settled
                .as_ref()
                .unwrap_or(&self.logged)
                .pending_facts(),
        }
    }

    /// Replaces the logged state with the restored snapshot and tail, clearing
    /// any cached settled copy.
    ///
    /// # Errors
    ///
    /// As [`Envelope::restore`].
    pub fn restore(
        &mut self,
        snapshot: Seq,
        data: &[u8],
        tail: &[LogEntry],
    ) -> Result<Freeze, EnvelopeError<A::SnapshotError>> {
        let freeze = self.logged.restore(snapshot, data, tail)?;
        self.settled = None;
        Ok(freeze)
    }

    /// Applies one more logged entry, as a restore replays its tail, and
    /// drops the facts it reports, which the original run stored.
    ///
    /// # Errors
    ///
    /// As [`Envelope::replay`]; the state is then left part way.
    pub fn replay(&mut self, entry: &LogEntry) -> Result<Freeze, EnvelopeError<A::SnapshotError>> {
        self.settled = None;
        self.logged.replay(entry)?;
        Ok(self.logged.freeze())
    }

    /// Applies a command batch at `now`, promoting the cached settled copy if
    /// it is no further ahead than `now` and at least one entry is logged.
    #[must_use]
    pub fn apply_batch(
        &mut self,
        now: Timestamp,
        batch: &[Submission<A::Command>],
    ) -> AppliedBatch<A::Answer> {
        self.apply_logged(
            now,
            |envelope| envelope.apply_batch(now, batch),
            |out| !out.entries.is_empty(),
        )
    }

    /// Applies outside changes at `now`, promoting the cached settled copy if
    /// it is no further ahead than `now` and at least one entry is logged.
    #[must_use]
    pub fn apply_changes(
        &mut self,
        now: Timestamp,
        changes: &[ChangeEntry<A::Change>],
    ) -> AppliedChanges<A::ChangeNote> {
        self.apply_logged(
            now,
            |envelope| envelope.apply_changes(now, changes),
            |out| !out.entries.is_empty(),
        )
    }

    /// Logs a caller connection at `now` if the app asks to, promoting the
    /// cached settled copy if it is no further ahead than `now` and an entry
    /// is logged.
    #[must_use]
    pub fn connected(&mut self, now: Timestamp, caller: CallerId) -> Option<LogEntry> {
        self.apply_logged(
            now,
            |envelope| envelope.connected(now, caller),
            Option::is_some,
        )
    }

    /// Runs `apply` on the cached settled copy when it is no further ahead
    /// than `now`, promoting that copy into `logged` if at least one entry is
    /// logged; otherwise runs on `logged` directly and clears the cache if an
    /// entry is logged.
    fn apply_logged<T>(
        &mut self,
        now: Timestamp,
        apply: impl FnOnce(&mut Envelope<A>) -> T,
        logged: impl FnOnce(&T) -> bool,
    ) -> T {
        if let Some(mut settled) = self.settled.take_if(|settled| settled.clock() <= now) {
            let out = apply(&mut settled);
            if logged(&out) {
                self.logged = settled;
            } else {
                self.settled = Some(settled);
            }
            return out;
        }
        let out = apply(&mut self.logged);
        if logged(&out) {
            self.settled = None;
        }
        out
    }
}

#[cfg(test)]
mod tests;
