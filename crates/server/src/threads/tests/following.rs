use pepa_lifecycle::{Entries, FollowError, Input, Restored, Seq, SnapshotHash};
use pepa_primitives::{Freeze, Timestamp};
use pepa_runtime::CatchUpProgress;
use pepa_store::WriteSnapshotArgs;
use tokio::sync::oneshot;
use tracing::Span;

use super::harness::{CALLER, CounterWork, EPOCH, Harness, History, add, wall_at_start};
use crate::threads::{FollowAfterReadyOutcome, FollowSession, Work};

fn additions(count: u8) -> History {
    (0..count).fold(History::new(), |history, _| {
        history.command(wall_at_start(), CALLER, add(1))
    })
}

fn catch_up(
    session: FollowSession,
) -> (
    [CounterWork; 2],
    oneshot::Receiver<Result<CatchUpProgress, FollowError>>,
) {
    let (reply, progress) = oneshot::channel();
    let work = [
        Work::BeginFollow(session),
        Work::CatchUpSnapshot {
            session,
            reply,
            span: Span::none(),
        },
    ];
    (work, progress)
}

/// The fingerprint's snapshot is the last one written, so the next is counted
/// from it, though the follower itself restored an earlier one.
#[test]
fn a_replay_to_the_switch_counts_from_the_snapshot_whose_fingerprint_matched() {
    let mut follower = Harness::start();
    let session = FollowSession::ZERO.next();
    let (work, progress) = catch_up(session);
    follower.send(work);
    assert_eq!(progress.blocking_recv(), Ok(Ok(CatchUpProgress::CaughtUp)));

    let at_fingerprint = additions(2);
    let fingerprint = at_fingerprint.counter.snapshot();
    let history = at_fingerprint.command(wall_at_start(), CALLER, add(1));
    follower.log(&history);
    follower
        .observer
        .write_snapshot(WriteSnapshotArgs {
            epoch: EPOCH,
            at: fingerprint.at,
            data: &fingerprint.data,
            taken_at: wall_at_start(),
            keep_log_from: Timestamp::MIN,
        })
        .expect("written");

    follower.send([
        Work::CheckFingerprint {
            session,
            seq: fingerprint.at,
            sha256: pepa_runtime::hash_snapshot(&fingerprint.data),
            span: Span::none(),
        },
        Work::ReplayTo(history.head(), Span::none()),
    ]);
    assert_eq!(follower.input(), Input::FingerprintMatched);
    assert_eq!(
        follower.input(),
        Input::Restored(Restored {
            snapshot: Seq::ZERO,
            epoch: EPOCH,
            log_head: Seq::new(3),
            freeze: Freeze::Unfrozen,
        })
    );
    assert_eq!(follower.written_snapshot.get(), Some(Seq::new(2)));
    let since = follower.recorded.entries_since_snapshot();
    assert_eq!(since, Some(Entries::new(1)));
}

#[test]
fn a_replay_to_the_switch_tells_the_bans_of_the_replayed_counter() {
    let mut follower = Harness::start();
    let history = additions(2);
    follower.log(&history);
    follower.send([Work::ReplayTo(history.head(), Span::none())]);
    let input = follower.input();
    assert!(matches!(input, Input::Restored(_)), "{input:?}");
    let told: Vec<_> = follower.standing_restored.try_iter().collect();
    assert_eq!(told, [history.counter.app().clone()]);
}

/// A task following the log may still send work once it was told to stop.
#[test]
fn follow_work_sent_before_the_follow_was_dropped_is_ignored_after_it() {
    let mut harness = Harness::start();
    harness.log(&additions(1));
    let session = FollowSession::ZERO.next();
    let (work, progress) = catch_up(session);
    harness.send(work);
    assert_eq!(progress.blocking_recv(), Ok(Ok(CatchUpProgress::Behind)));

    let (reply, stale) = oneshot::channel();
    harness.send([
        Work::DropFollowed,
        Work::FollowBatch {
            session,
            reply,
            span: Span::none(),
        },
        Work::CheckFingerprint {
            session,
            seq: Seq::new(1),
            sha256: SnapshotHash::new([0; 32]),
            span: Span::none(),
        },
    ]);
    harness.settle();
    assert!(stale.blocking_recv().is_err(), "followed");
    assert_eq!(harness.written_snapshot.get(), None);
    assert!(harness.no_input_waits(), "the lifecycle heard of it");
}

#[test]
fn follow_work_sent_before_the_replay_to_the_switch_is_told_to_stop_after_it() {
    let mut harness = Harness::start();
    harness.log(&additions(1));
    let session = FollowSession::ZERO.next();
    let (work, progress) = catch_up(session);
    harness.send(work);
    assert_eq!(progress.blocking_recv(), Ok(Ok(CatchUpProgress::Behind)));

    let (reply, stale) = oneshot::channel();
    harness.send([
        Work::ReplayTo(Seq::new(1), Span::none()),
        Work::FollowAfterReady {
            session,
            reply,
            span: Span::none(),
        },
    ]);
    assert!(matches!(harness.input(), Input::Restored(_)));
    assert_eq!(stale.blocking_recv(), Ok(FollowAfterReadyOutcome::Stopped));
    assert_eq!(harness.written_snapshot.get(), Some(Seq::ZERO));
}
