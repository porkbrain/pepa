//! How much of a service's past the store keeps, and in what steps it drops
//! the rest.

use std::time::Duration;

use pepa_primitives::Limit;

/// The newest snapshots kept besides the first of each day.
pub(crate) const KEPT_SNAPSHOTS: Limit = Limit::new(3);
/// Log entries, or facts, one transaction deletes at most, so an append
/// waiting for the write lock never waits long.
pub(crate) const DROPPED_AT_ONCE: Limit = Limit::new(1_000);
/// How long the cleanup rests between those transactions. SQLite's waiters
/// poll, so without a rest an append would wait until the last one is done.
pub(crate) const RESTS_BETWEEN_DROPS: Duration = Duration::from_millis(1);
