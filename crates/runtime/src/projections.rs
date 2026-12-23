//! The simulation thread's projection boundary: what the framework passes to
//! an app's projection cache so no app type crosses the trait.

use std::collections::BTreeMap;
use std::fmt;

use pepa_primitives::{CallerId, Timestamp};

use crate::{App, Live};

/// Identifies one continuous online session of a caller's projection outbox,
/// incremented whenever a fresh outbox is created after the last connection
/// closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OutboxSeq(u64);

impl OutboxSeq {
    pub const FIRST: Self = Self(1);

    /// A sequence that never matches any live outbox, for testing stale pushes.
    #[cfg(any(test, feature = "testing"))]
    pub const STALE: Self = Self(0);

    /// The sequence for a caller's next online session.
    #[must_use]
    pub const fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

/// Whether a connection batch logged entries into the app (and so settled its
/// state to `now`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionLogged {
    Yes,
    No,
}

/// What [`Projections`] methods read and update on the simulation thread.
pub struct ProjectionArgs<'a, A: App> {
    pub state: &'a mut Live<A>,
    pub online: &'a BTreeMap<CallerId, OutboxSeq>,
    pub now: Timestamp,
}

impl<A: App + fmt::Debug> fmt::Debug for ProjectionArgs<'_, A>
where
    A::Answer: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProjectionArgs")
            .field("state", &self.state)
            .field("online", &self.online)
            .field("now", &self.now)
            .finish()
    }
}

/// What the simulation asks its projection cache to maintain and push, keeping
/// app-specific projection state behind one trait.
pub trait Projections<A: App> {
    /// When a time-driven projection next comes due while the service runs.
    fn next_due(&self) -> Option<Timestamp>;

    /// Resets cached projections after restoring state, then pushes from the
    /// restored state.
    fn restored(&mut self, args: ProjectionArgs<'_, A>);

    /// The service started running at `args.now`; primes any connections
    /// admitted while stopped.
    fn started(&mut self, args: ProjectionArgs<'_, A>);

    /// The service stopped running.
    fn stopped(&mut self);

    /// A caller's last socket closed at `now` and they are still offline.
    fn caller_left(&mut self, caller: CallerId, now: Timestamp);

    /// Pushes after entries that may have changed any part of the state.
    fn push_changed(&mut self, args: ProjectionArgs<'_, A>);

    /// Pushes after connections arrived or left; `logged` says whether logging
    /// a connection settled the state.
    fn push_connections(&mut self, args: ProjectionArgs<'_, A>, logged: ConnectionLogged);

    /// Pushes whichever projection came due at `args.now`.
    fn push_due(&mut self, args: ProjectionArgs<'_, A>);
}

#[cfg(test)]
mod tests {
    use super::OutboxSeq;

    #[test]
    fn outbox_seq_starts_above_stale_and_advances() {
        let first = OutboxSeq::FIRST;
        let second = first.next();
        assert!(OutboxSeq::STALE < first);
        assert!(first < second);
    }
}
