//! How store and simulation results become lifecycle inputs.

use pepa_lifecycle::{
    Claim, Entries, Fatal, FollowError, Input, Restored, Seq, SnapshotHash, StepFailure,
};
use pepa_primitives::{Freeze, Limit};
use pepa_store::{Error, LogEntry, Store, StoredEntry, Takeover, WriteSnapshotArgs};
use sha2::{Digest, Sha256};

/// The store refused a snapshot ahead of the log, so memory is ahead of it.
/// The process must abort without writing anything else.
#[derive(Debug)]
pub struct Abort(pub Error);

/// Outcome of attempting to restore a service from the store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreStep {
    pub input: Input,
    /// When `input` is a permanent failure, the reason to report to systemd.
    pub permanent_reason: Option<String>,
}

/// Whether a log-following successor still has entries left to read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatchUpProgress {
    Behind,
    CaughtUp,
}

/// Outcome of restoring the latest snapshot without its tail to begin
/// following.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CatchUpSnapshotStep {
    pub snapshot: Seq,
    pub freeze: Freeze,
    pub progress: CatchUpProgress,
}

/// Inputs to [`follow_batch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FollowBatchArgs {
    pub applied: Seq,
    pub freeze: Freeze,
    pub at_most: Limit,
}

/// Outcome of reading and replaying one bounded batch of log entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FollowBatchStep {
    pub applied: Seq,
    pub freeze: Freeze,
    pub progress: CatchUpProgress,
}

/// Inputs to [`check_fingerprint`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckFingerprintArgs {
    pub applied: Seq,
    pub seq: Seq,
    pub expected: SnapshotHash,
    pub at_most: Limit,
}

/// Whether [`write_snapshot`] also computes the snapshot's SHA-256 digest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FingerprintNeed {
    No,
    Yes,
}

/// Computes the SHA-256 digest of an encoded snapshot.
#[must_use]
pub fn hash_snapshot(data: &[u8]) -> SnapshotHash {
    let digest = Sha256::digest(data);
    SnapshotHash::new(digest.into())
}

#[must_use]
pub fn take_over(store: &mut Store, claim: Claim) -> Input {
    match store.take_over(claim) {
        Ok(Takeover::Won) => Input::TakeoverSucceeded,
        Ok(Takeover::Lost) => Input::TakeoverConflict,
        Err(e) => {
            tracing::error!(%e, "takeover outcome unknown");
            Input::StepFailed(StepFailure::Transient)
        }
    }
}

fn is_permanent_store_error(error: &Error) -> bool {
    matches!(
        error,
        Error::UnknownSchema(_)
            | Error::BehindSchema { .. }
            | Error::UnknownAppSchema(_)
            | Error::BehindAppSchema { .. }
            | Error::NotWal(_)
            | Error::CorruptLog { .. }
            | Error::Sqlite(
                pepa_store::rusqlite::Error::FromSqlConversionFailure(..)
                    | pepa_store::rusqlite::Error::InvalidColumnType(..)
                    | pepa_store::rusqlite::Error::IntegralValueOutOfRange(..)
            )
    )
}

fn failed_restore_read(error: &Error) -> RestoreStep {
    tracing::error!(%error, "reading the snapshot");
    if is_permanent_store_error(error) {
        RestoreStep {
            input: Input::StepFailed(StepFailure::Permanent),
            permanent_reason: Some(error.to_string()),
        }
    } else {
        RestoreStep {
            input: Input::StepFailed(StepFailure::Transient),
            permanent_reason: None,
        }
    }
}

#[must_use]
pub fn restore<E: std::fmt::Display>(
    store: &Store,
    at: Option<Seq>,
    restore_state: impl FnOnce(Seq, &[u8], &[LogEntry]) -> Result<Freeze, E>,
) -> RestoreStep {
    // When `at` is `Some(seq)` (a snapshot handoff), load only that snapshot
    // and the store's head without decoding any post-snapshot tail entries:
    // if the predecessor resumed and appended entries under old rules,
    // `Lifecycle` rejects the head mismatch via `InconsistentHandoff` instead
    // of falsely classifying undecodable old-format tail entries as permanent.
    let (epoch, snapshot, data, tail, log_head) = if at.is_some() {
        match store.restore_snapshot(at) {
            Ok(stored) => (
                stored.epoch,
                stored.snapshot,
                stored.data,
                Vec::new(),
                stored.log_head,
            ),
            Err(e) => return failed_restore_read(&e),
        }
    } else {
        match store.restore(None) {
            Ok(restore) => {
                let log_head = restore
                    .snapshot
                    .advance(Entries::new(restore.tail.len() as u64));
                (
                    restore.epoch,
                    restore.snapshot,
                    restore.data,
                    restore.tail,
                    log_head,
                )
            }
            Err(e) => return failed_restore_read(&e),
        }
    };
    match restore_state(snapshot, &data, &tail) {
        Ok(freeze) => RestoreStep {
            input: Input::Restored(Restored {
                snapshot,
                epoch,
                freeze,
                log_head,
            }),
            permanent_reason: None,
        },
        Err(e) => {
            tracing::error!(%e, "restoring the snapshot");
            RestoreStep {
                input: Input::StepFailed(StepFailure::Permanent),
                permanent_reason: Some(e.to_string()),
            }
        }
    }
}

/// Restores the latest snapshot without loading the log tail, so the tail can
/// be replayed in bounded batches while the predecessor runs.
///
/// # Errors
///
/// [`FollowError::ReplayFailed`] if the store has no snapshot, reading fails,
/// or decoding the snapshot fails.
pub fn catch_up_snapshot<E: std::fmt::Display>(
    store: &Store,
    restore_state: impl FnOnce(Seq, &[u8]) -> Result<Freeze, E>,
) -> Result<CatchUpSnapshotStep, FollowError> {
    let stored = store.restore_snapshot(None).map_err(|e| {
        tracing::warn!(%e, "reading the snapshot to follow");
        FollowError::ReplayFailed
    })?;
    let freeze = restore_state(stored.snapshot, &stored.data).map_err(|e| {
        tracing::warn!(%e, "restoring the snapshot to follow");
        FollowError::ReplayFailed
    })?;
    let progress = if stored.snapshot < stored.log_head {
        CatchUpProgress::Behind
    } else {
        CatchUpProgress::CaughtUp
    };
    Ok(CatchUpSnapshotStep {
        snapshot: stored.snapshot,
        freeze,
        progress,
    })
}

/// Reads at most `args.at_most` entries after `args.applied` in one short
/// transaction and replays them after the read closes.
///
/// # Errors
///
/// [`FollowError::FellBehind`] if retention already dropped needed entries, or
/// [`FollowError::ReplayFailed`] if reading or replaying fails.
pub fn follow_batch<E: std::fmt::Display>(
    store: &Store,
    args: FollowBatchArgs,
    mut replay: impl FnMut(&LogEntry) -> Result<Freeze, E>,
) -> Result<FollowBatchStep, FollowError> {
    let page = store
        .entries_after(args.applied, args.at_most)
        .map_err(|e| {
            tracing::warn!(%e, "reading log batch to follow");
            FollowError::ReplayFailed
        })?;
    if page.entries.is_empty() {
        if args.applied < page.head.log_head {
            tracing::warn!(
                applied = %args.applied,
                log_head = %page.head.log_head,
                "log entries needed to follow were already dropped"
            );
            return Err(FollowError::FellBehind);
        }
        return Ok(FollowBatchStep {
            applied: args.applied,
            freeze: args.freeze,
            progress: CatchUpProgress::CaughtUp,
        });
    }
    let mut applied = args.applied;
    let mut freeze = args.freeze;
    for StoredEntry { seq, entry } in &page.entries {
        if *seq != applied.next() {
            tracing::warn!(%seq, %applied, "the log skips entries while following");
            return Err(FollowError::FellBehind);
        }
        freeze = replay(entry).map_err(|e| {
            tracing::warn!(%e, %seq, "replaying log entry while following");
            FollowError::ReplayFailed
        })?;
        applied = *seq;
    }
    let progress = if applied < page.head.log_head {
        CatchUpProgress::Behind
    } else {
        CatchUpProgress::CaughtUp
    };
    Ok(FollowBatchStep {
        applied,
        freeze,
        progress,
    })
}

/// Replays bounded batches strictly up to `args.seq`, hashes the encoded
/// snapshot, and compares it with `args.expected`.
#[must_use]
pub fn check_fingerprint<S, E: std::fmt::Display>(
    store: &Store,
    state: &mut S,
    args: CheckFingerprintArgs,
    mut replay: impl FnMut(&mut S, &LogEntry) -> Result<Freeze, E>,
    encode_hash: impl FnOnce(&S) -> SnapshotHash,
) -> Input {
    if args.applied > args.seq {
        tracing::warn!(
            applied = %args.applied,
            seq = %args.seq,
            "followed past the fingerprint sequence"
        );
        return Input::FollowFailed(FollowError::FellBehind);
    }
    let mut applied = args.applied;
    while applied < args.seq {
        let remaining = usize::try_from(args.seq.since(applied).get()).unwrap_or(usize::MAX);
        let step_limit = Limit::new(remaining.min(args.at_most.get()));
        let page = match store.entries_after(applied, step_limit) {
            Ok(page) => page,
            Err(e) => {
                tracing::warn!(%e, "reading log entries for fingerprint check");
                return Input::FollowFailed(FollowError::ReplayFailed);
            }
        };
        if page.entries.is_empty() {
            tracing::warn!(
                %applied,
                seq = %args.seq,
                "log entries up to fingerprint were already dropped"
            );
            return Input::FollowFailed(FollowError::FellBehind);
        }
        for StoredEntry { seq, entry } in &page.entries {
            if *seq != applied.next() {
                tracing::warn!(%seq, %applied, "the log skips entries before fingerprint");
                return Input::FollowFailed(FollowError::FellBehind);
            }
            if let Err(e) = replay(state, entry) {
                tracing::warn!(%e, %seq, "replaying log entry before fingerprint");
                return Input::FollowFailed(FollowError::ReplayFailed);
            }
            applied = *seq;
        }
    }
    let actual = encode_hash(state);
    if actual != args.expected {
        tracing::warn!(
            seq = %args.seq,
            expected = %args.expected,
            %actual,
            "replayed state fingerprint differs from predecessor snapshot"
        );
        return Input::FollowFailed(FollowError::FingerprintMismatch);
    }
    Input::FingerprintMatched
}

/// Where a service that caught up from the log stands, and the head its
/// predecessor stopped at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplayToArgs {
    /// The snapshot the service caught up from.
    pub snapshot: Seq,
    /// The service's last entry.
    pub applied: Seq,
    /// The service's freeze after `applied`.
    pub freeze: Freeze,
    /// The last entry to replay.
    pub through: Seq,
    /// Maximum entries read per short `SQLite` read transaction.
    pub at_most: Limit,
}

/// Replays the log after the service's last entry up to and including
/// `through`, reading bounded batches so no read transaction stays open across
/// a replay.
#[must_use]
pub fn replay_to<E: std::fmt::Display>(
    store: &Store,
    args: ReplayToArgs,
    mut replay: impl FnMut(&LogEntry) -> Result<Freeze, E>,
) -> RestoreStep {
    let transient = RestoreStep {
        input: Input::StepFailed(StepFailure::Transient),
        permanent_reason: None,
    };
    if args.applied > args.through {
        tracing::error!(
            applied = %args.applied,
            through = %args.through,
            "replayed state is already past the switch head"
        );
        return transient;
    }
    let epoch = match store.head() {
        Ok(head) => head.epoch,
        Err(e) => {
            tracing::error!(%e, "reading the log head");
            return transient;
        }
    };
    let mut applied = args.applied;
    let mut freeze = args.freeze;
    while applied < args.through {
        let remaining = usize::try_from(args.through.since(applied).get()).unwrap_or(usize::MAX);
        let step_limit = Limit::new(remaining.min(args.at_most.get()));
        let page = match store.entries_after(applied, step_limit) {
            Ok(page) => page,
            Err(e) => {
                tracing::error!(%e, "reading the log to replay");
                return transient;
            }
        };
        if page.entries.is_empty() {
            tracing::error!(
                %applied,
                through = %args.through,
                "log entries up to the switch head are missing"
            );
            return transient;
        }
        for StoredEntry { seq, entry } in &page.entries {
            // Retention may have dropped entries the service never saw.
            if *seq != applied.next() {
                tracing::error!(%seq, %applied, "the log skips entries to replay");
                return transient;
            }
            match replay(entry) {
                Ok(after) => freeze = after,
                Err(e) => {
                    tracing::error!(%e, %seq, "replaying the log");
                    return RestoreStep {
                        input: Input::StepFailed(StepFailure::Permanent),
                        permanent_reason: Some(e.to_string()),
                    };
                }
            }
            applied = *seq;
        }
    }
    RestoreStep {
        input: Input::Restored(Restored {
            snapshot: args.snapshot,
            epoch,
            freeze,
            log_head: applied,
        }),
        permanent_reason: None,
    }
}

/// # Errors
///
/// [`Abort`] when the snapshot is ahead of the log.
pub fn write_snapshot(
    store: &mut Store,
    args: WriteSnapshotArgs<'_>,
    fingerprint: FingerprintNeed,
) -> Result<Input, Abort> {
    let sha256 = (fingerprint == FingerprintNeed::Yes).then(|| hash_snapshot(args.data));
    snapshot_written(args.at, sha256, store.write_snapshot(args))
}

/// A snapshot whose old ones weren't dropped is still written: the next
/// write drops them.
fn snapshot_written(
    seq: Seq,
    sha256: Option<SnapshotHash>,
    written: pepa_store::Result<()>,
) -> Result<Input, Abort> {
    match written {
        Ok(()) => Ok(Input::SnapshotWritten { seq, sha256 }),
        Err(Error::EpochLost) => Ok(Input::Fatal(Fatal::EpochLost)),
        Err(e @ Error::AheadOfLog { .. }) => Err(Abort(e)),
        Err(Error::Retention(e)) => match *e {
            Error::EpochLost => Ok(Input::Fatal(Fatal::EpochLost)),
            e => {
                tracing::warn!(%e, "dropping old snapshots and log entries");
                Ok(Input::SnapshotWritten { seq, sha256 })
            }
        },
        Err(e) => {
            tracing::error!(%e, "writing the snapshot");
            Ok(Input::SnapshotFailed)
        }
    }
}

/// Appends a batch the simulation has already applied, and returns the new
/// log head.
///
/// # Errors
///
/// Any failure is fatal, because memory is now ahead of the log.
pub fn append(
    store: &mut Store,
    epoch: pepa_lifecycle::Epoch,
    entries: &[LogEntry],
) -> Result<Seq, Fatal> {
    store.append(epoch, entries).map_err(|e| match e {
        Error::EpochLost => Fatal::EpochLost,
        e => {
            tracing::error!(%e, "appending to the command log");
            Fatal::LogWriteFailed
        }
    })
}

#[cfg(test)]
mod tests;
