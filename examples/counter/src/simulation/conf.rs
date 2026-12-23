//! How often the model offers rare actions, and how far it lets things run.

use pepa_primitives::Limit;

/// Faults are offered when a choice's `rare` is a nonzero multiple of this,
/// so about one choice in this many, and proptest shrinks `rare` to 0, with
/// no faults.
pub(super) const FAULTS_EVERY: u8 = 12;

/// A due snapshot is offered when a choice's `rare` is below this, a
/// quarter of the time, so it doesn't crowd out the rest.
pub(super) const SNAPSHOT_DUE_BELOW: u8 = 64;

/// The most actions settling may take before the model counts as never
/// settling.
pub(super) const SETTLE_ACTIONS: usize = 100_000;

/// A snapshot drops, once covered, the log entries of commands more than
/// this many before it.
pub(super) const LOG_KEPT_COMMANDS: u64 = 5;

/// At most this many additions are written in one inbox transaction, smaller
/// than [`FACTS_PER_READ`] so a history of a few commands ends batches both
/// `Short` and `Whole`.
pub(super) const ADDITIONS_PER_WRITE: Limit = Limit::new(2);

/// How many stored facts one inbox round reads at a time.
pub(super) const FACTS_PER_READ: Limit = Limit::new(3);

/// How many command log entries one follow batch reads at a time, small enough
/// that short histories span multiple batches.
pub(super) const FOLLOW_BATCH: Limit = Limit::new(2);
