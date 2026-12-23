use std::time::Duration;

use pepa_lifecycle::Epoch;
use pepa_primitives::{ChangeSeq, Timestamp};
use pepa_store::{AppTables, Origin, WalCheckpoints};
use tempfile::TempDir;

use super::*;

const AT: Seq = Seq::new(7);

/// Any failure but a lost epoch or one ahead of the log.
fn failed() -> Error {
    Error::BehindSnapshot {
        at: AT,
        newest: Seq::new(8),
    }
}

#[test]
fn a_snapshot_write_reports_what_became_of_the_snapshot_or_a_lost_epoch() {
    let written = Input::SnapshotWritten {
        seq: AT,
        sha256: None,
    };
    let lost = Input::Fatal(Fatal::EpochLost);
    for (result, expected) in [
        (Ok(()), written.clone()),
        // The snapshot is written, only the old ones stay.
        (Err(Error::Retention(Box::new(failed()))), written),
        (Err(Error::EpochLost), lost.clone()),
        (Err(Error::Retention(Box::new(Error::EpochLost))), lost),
        (Err(failed()), Input::SnapshotFailed),
    ] {
        let case = format!("{result:?}");
        let input = snapshot_written(AT, None, result).expect("no abort");
        assert_eq!(input, expected, "{case}");
    }
}

#[test]
fn a_snapshot_ahead_of_the_log_aborts() {
    let ahead = Error::AheadOfLog {
        at: AT,
        head: Seq::new(6),
    };
    assert!(snapshot_written(AT, None, Err(ahead)).is_err());
}

/// A fresh store, its service at the genesis epoch with an empty log.
fn opened() -> (TempDir, Store) {
    let dir = TempDir::new().expect("a temporary directory");
    let store = Store::open(
        &dir.path().join("service.sqlite"),
        WalCheckpoints::Sqlite,
        AppTables::NONE,
    )
    .expect("opens");
    (dir, store)
}

fn at_start() -> Timestamp {
    Timestamp::since_unix_epoch(Duration::ZERO)
}

#[test]
fn an_entry_logged_already_is_a_failed_write_not_a_lost_epoch() {
    let (_dir, mut store) = opened();
    let change = change(1);
    assert_eq!(
        append(&mut store, Epoch::ZERO, std::slice::from_ref(&change)),
        Ok(Seq::new(1))
    );
    assert_eq!(
        append(&mut store, Epoch::ZERO, &[change]),
        Err(Fatal::LogWriteFailed)
    );
}

fn undecodable(
    handed: &mut Vec<Seq>,
) -> impl FnOnce(Seq, &[u8], &[LogEntry]) -> Result<Freeze, &'static str> + '_ {
    move |snapshot, _data, _tail| {
        handed.push(snapshot);
        Err("not a snapshot of this service")
    }
}

#[test]
fn a_snapshot_missing_or_one_the_service_cannot_read_fails_the_restore() {
    let (_dir, mut store) = opened();
    let mut handed = Vec::new();
    assert_eq!(
        restore(&store, None, undecodable(&mut handed)),
        RestoreStep {
            input: Input::StepFailed(StepFailure::Transient),
            permanent_reason: None,
        }
    );
    let written = write_snapshot(
        &mut store,
        WriteSnapshotArgs {
            epoch: Epoch::ZERO,
            at: Seq::ZERO,
            data: b"garbage",
            taken_at: at_start(),
            keep_log_from: at_start(),
        },
        FingerprintNeed::Yes,
    );
    assert_eq!(
        written.expect("snapshot written"),
        Input::SnapshotWritten {
            seq: Seq::ZERO,
            sha256: Some(hash_snapshot(b"garbage")),
        }
    );
    assert_eq!(
        restore(&store, Some(Seq::new(1)), undecodable(&mut handed)),
        RestoreStep {
            input: Input::StepFailed(StepFailure::Transient),
            permanent_reason: None,
        }
    );
    assert_eq!(handed, [], "the store had no snapshot to hand over");
    assert_eq!(
        restore(&store, None, undecodable(&mut handed)),
        RestoreStep {
            input: Input::StepFailed(StepFailure::Permanent),
            permanent_reason: Some("not a snapshot of this service".to_owned()),
        }
    );
    assert_eq!(handed, [Seq::ZERO]);
}

fn change(seq: u64) -> LogEntry {
    LogEntry {
        applied_at: at_start(),
        origin: Origin::Change(ChangeSeq::new(seq).expect("small")),
        command: Vec::new(),
        result: Vec::new(),
        facts: Vec::new(),
    }
}

/// A store whose log holds five changes.
fn logged_five() -> (TempDir, Store) {
    let (dir, mut store) = opened();
    let entries: Vec<_> = (1..=5).map(change).collect();
    assert_eq!(append(&mut store, Epoch::ZERO, &entries), Ok(Seq::new(5)));
    (dir, store)
}

fn caught_up_at(applied: u64, to: u64) -> ReplayToArgs {
    ReplayToArgs {
        snapshot: Seq::ZERO,
        applied: Seq::new(applied),
        freeze: Freeze::Unfrozen,
        through: Seq::new(to),
        at_most: Limit::new(2),
    }
}

#[test]
fn a_replay_to_the_switch_head_replays_only_the_entries_after_the_service() {
    let (_dir, store) = logged_five();
    let mut replayed = Vec::new();
    let step = replay_to(&store, caught_up_at(2, 4), |entry| {
        replayed.push(entry.origin);
        Ok::<_, &str>(Freeze::Frozen)
    });
    assert_eq!(
        step.input,
        Input::Restored(Restored {
            snapshot: Seq::ZERO,
            epoch: Epoch::ZERO,
            freeze: Freeze::Frozen,
            log_head: Seq::new(4),
        })
    );
    assert_eq!(
        replayed,
        [3, 4].map(|seq| Origin::Change(ChangeSeq::new(seq).expect("small")))
    );
}

#[test]
fn a_replay_that_diverges_fails_for_good() {
    let (_dir, store) = logged_five();
    let step = replay_to(&store, caught_up_at(2, 5), |_| Err("diverged"));
    assert_eq!(
        step,
        RestoreStep {
            input: Input::StepFailed(StepFailure::Permanent),
            permanent_reason: Some("diverged".to_owned()),
        }
    );
}

/// Drops the older entries of [`logged_five`], as retention does.
fn drop_old_entries(store: &mut Store) {
    let far_future = Timestamp::since_unix_epoch(Duration::from_hours(24 * 365));
    for at in [3_u64, 4, 5] {
        store
            .write_snapshot(WriteSnapshotArgs {
                epoch: Epoch::ZERO,
                at: Seq::new(at),
                data: b"s",
                taken_at: at_start(),
                keep_log_from: far_future,
            })
            .expect("prune");
    }
}

#[test]
fn a_replay_missing_entries_the_log_dropped_fails_for_now_and_replays_nothing() {
    let (_dir, mut store) = logged_five();
    drop_old_entries(&mut store);
    let mut replayed = Vec::new();
    let step = replay_to(&store, caught_up_at(0, 5), |entry| {
        replayed.push(entry.origin);
        Ok::<_, &str>(Freeze::Unfrozen)
    });
    assert_eq!(
        step,
        RestoreStep {
            input: Input::StepFailed(StepFailure::Transient),
            permanent_reason: None,
        }
    );
    assert_eq!(replayed, []);

    // When all remaining tail entries are absent (e.g. `through` ahead of the
    // store or missing tail rows), `replay_to` must fail transiently rather
    // than claiming it restored up to `applied`.
    assert_eq!(
        replay_to(&store, caught_up_at(5, 7), |_| Ok::<_, &str>(
            Freeze::Unfrozen
        )),
        RestoreStep {
            input: Input::StepFailed(StepFailure::Transient),
            permanent_reason: None,
        }
    );
    assert_eq!(
        replay_to(&store, caught_up_at(5, 4), |_| Ok::<_, &str>(
            Freeze::Unfrozen
        )),
        RestoreStep {
            input: Input::StepFailed(StepFailure::Transient),
            permanent_reason: None,
        }
    );
}

#[test]
fn restore_at_handoff_snapshot_ignores_newer_tail_and_corrupt_store_is_permanent() {
    let (dir, mut store) = opened();
    write_snapshot(
        &mut store,
        WriteSnapshotArgs {
            epoch: Epoch::ZERO,
            at: Seq::ZERO,
            data: b"snap0",
            taken_at: at_start(),
            keep_log_from: at_start(),
        },
        FingerprintNeed::No,
    )
    .expect("genesis");
    assert_eq!(
        append(&mut store, Epoch::ZERO, &[change(1)]),
        Ok(Seq::new(1))
    );

    // Handoff restore (`Some(Seq::ZERO)`) loads no post-snapshot tail and
    // reports `log_head: Seq::new(1)` so `Lifecycle` aborts with
    // `InconsistentHandoff` instead of decoding incompatible tail entries.
    let handoff = restore(&store, Some(Seq::ZERO), |seq, data, tail| {
        assert_eq!(seq, Seq::ZERO);
        assert_eq!(data, b"snap0");
        assert_eq!(tail, []);
        Ok::<_, &str>(Freeze::Unfrozen)
    });
    assert_eq!(
        handoff,
        RestoreStep {
            input: Input::Restored(Restored {
                snapshot: Seq::ZERO,
                epoch: Epoch::ZERO,
                freeze: Freeze::Unfrozen,
                log_head: Seq::new(1),
            }),
            permanent_reason: None,
        }
    );

    // Takeover win vs conflict.
    assert_eq!(
        take_over(
            &mut store,
            Claim {
                epoch: Epoch::ZERO,
                log_head: Seq::ZERO,
            }
        ),
        Input::TakeoverConflict
    );
    assert_eq!(
        take_over(
            &mut store,
            Claim {
                epoch: Epoch::ZERO,
                log_head: Seq::new(1),
            }
        ),
        Input::TakeoverSucceeded
    );

    // Missing tail row during cold-start restore (`None`) is a permanent
    // `CorruptLog` failure.
    pepa_store::rusqlite::Connection::open(dir.path().join("service.sqlite"))
        .expect("open")
        .execute("DELETE FROM command_log WHERE seq = 1", [])
        .expect("corrupt tail");
    let corrupt = restore(&store, None, |_, _, _| Ok::<_, &str>(Freeze::Unfrozen));
    assert_eq!(corrupt.input, Input::StepFailed(StepFailure::Permanent));
    assert!(corrupt.permanent_reason.is_some());
}

/// Follows the log for at most two entries.
fn follow_two(
    store: &Store,
    applied: Seq,
    replay: impl FnMut(&LogEntry) -> Result<Freeze, &'static str>,
) -> Result<FollowBatchStep, FollowError> {
    follow_batch(
        store,
        FollowBatchArgs {
            applied,
            freeze: Freeze::Unfrozen,
            at_most: Limit::new(2),
        },
        replay,
    )
}

#[test]
fn catch_up_and_follow_batch_replay_in_bounded_pages_and_report_gaps_or_failures() {
    let (_dir, mut store) = opened();
    assert_eq!(
        catch_up_snapshot(&store, |_, _| Ok::<_, &str>(Freeze::Unfrozen)),
        Err(FollowError::ReplayFailed)
    );
    write_snapshot(
        &mut store,
        WriteSnapshotArgs {
            epoch: Epoch::ZERO,
            at: Seq::ZERO,
            data: b"v0",
            taken_at: at_start(),
            keep_log_from: at_start(),
        },
        FingerprintNeed::No,
    )
    .expect("genesis");
    assert_eq!(
        catch_up_snapshot(&store, |_, _| Err("bad snapshot")),
        Err(FollowError::ReplayFailed)
    );
    assert_eq!(
        catch_up_snapshot(&store, |_, _| Ok::<_, &str>(Freeze::Unfrozen)),
        Ok(CatchUpSnapshotStep {
            snapshot: Seq::ZERO,
            freeze: Freeze::Unfrozen,
            progress: CatchUpProgress::CaughtUp,
        })
    );

    let entries: Vec<_> = (1..=3).map(change).collect();
    assert_eq!(append(&mut store, Epoch::ZERO, &entries), Ok(Seq::new(3)));
    assert_eq!(
        catch_up_snapshot(&store, |_, _| Ok::<_, &str>(Freeze::Unfrozen)),
        Ok(CatchUpSnapshotStep {
            snapshot: Seq::ZERO,
            freeze: Freeze::Unfrozen,
            progress: CatchUpProgress::Behind,
        })
    );

    let batch_one =
        follow_two(&store, Seq::ZERO, |_| Ok::<_, &str>(Freeze::Unfrozen)).expect("batch one");
    assert_eq!(
        batch_one,
        FollowBatchStep {
            applied: Seq::new(2),
            freeze: Freeze::Unfrozen,
            progress: CatchUpProgress::Behind,
        }
    );

    assert_eq!(
        follow_two(&store, Seq::new(2), |_| Err("diverged")),
        Err(FollowError::ReplayFailed)
    );

    let batch_two =
        follow_two(&store, Seq::new(2), |_| Ok::<_, &str>(Freeze::Frozen)).expect("batch two");
    assert_eq!(
        batch_two,
        FollowBatchStep {
            applied: Seq::new(3),
            freeze: Freeze::Frozen,
            progress: CatchUpProgress::CaughtUp,
        }
    );
}

#[test]
fn check_fingerprint_stops_at_target_seq_and_distinguishes_match_mismatch_and_gaps() {
    let (_dir, mut store) = logged_five();
    let expected = hash_snapshot(b"state-at-3");
    let mut seen = Vec::new();
    let matched = check_fingerprint(
        &store,
        &mut seen,
        CheckFingerprintArgs {
            applied: Seq::new(1),
            seq: Seq::new(3),
            expected,
            at_most: Limit::new(1),
        },
        |seen, entry| {
            seen.push(entry.origin);
            Ok::<_, &str>(Freeze::Unfrozen)
        },
        |_| hash_snapshot(b"state-at-3"),
    );
    assert_eq!(matched, Input::FingerprintMatched);
    assert_eq!(
        seen,
        [2, 3].map(|seq| Origin::Change(ChangeSeq::new(seq).expect("small"))),
        "must not overshoot past fingerprint seq 3 even though entries 4 and 5 exist"
    );

    let check = |store: &Store, args: CheckFingerprintArgs, hash| {
        check_fingerprint(
            store,
            &mut (),
            args,
            |(), _| Ok::<_, &str>(Freeze::Unfrozen),
            |()| hash,
        )
    };
    assert_eq!(
        check(
            &store,
            CheckFingerprintArgs {
                applied: Seq::new(3),
                seq: Seq::new(3),
                expected,
                at_most: Limit::new(2),
            },
            hash_snapshot(b"other-bytes")
        ),
        Input::FollowFailed(FollowError::FingerprintMismatch)
    );
    assert_eq!(
        check(
            &store,
            CheckFingerprintArgs {
                applied: Seq::new(4),
                seq: Seq::new(3),
                expected,
                at_most: Limit::new(2),
            },
            expected
        ),
        Input::FollowFailed(FollowError::FellBehind)
    );

    drop_old_entries(&mut store);
    assert_eq!(
        follow_two(&store, Seq::ZERO, |_| Ok::<_, &str>(Freeze::Unfrozen)),
        Err(FollowError::FellBehind)
    );
    assert_eq!(
        check(
            &store,
            CheckFingerprintArgs {
                applied: Seq::ZERO,
                seq: Seq::new(4),
                expected,
                at_most: Limit::new(2),
            },
            expected
        ),
        Input::FollowFailed(FollowError::FellBehind)
    );
}
