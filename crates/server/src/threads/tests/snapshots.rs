use std::sync::mpsc::sync_channel;
use std::time::Duration;

use pepa_example_counter::Counter;
use pepa_lifecycle::{Entries, Input, Seq};
use pepa_primitives::Timestamp;
use pepa_runtime::{Envelope, FingerprintNeed};
use pepa_store::Store;
use tokio::sync::mpsc;
use tracing::Span;

use super::counter_service::RecordingObserver;
use super::harness::{CALLER, EPOCH, Harness, History, add, wall_at_start};
use crate::events::{Event, Queue};
use crate::threads::{SnapshotJob, Work, WriteSnapshotsArgs, WrittenSnapshot, write_snapshots};

/// Runs the snapshot writer over `jobs`, and returns what it told the
/// lifecycle.
fn write(
    store: &mut Store,
    jobs: Vec<SnapshotJob>,
    written_snapshot: &WrittenSnapshot,
    observer: &RecordingObserver,
) -> Vec<Input> {
    let (sender, mut events) = mpsc::channel(jobs.len());
    let (snapshots, to_write) = sync_channel(jobs.len());
    for job in jobs {
        snapshots.send(job).expect("queued");
    }
    drop(snapshots);
    write_snapshots(WriteSnapshotsArgs {
        store,
        to_write,
        queue: &Queue::new(sender),
        written_snapshot,
        keep_log: Duration::ZERO,
        observer,
    });
    std::iter::from_fn(|| events.try_recv().ok())
        .map(|event| match event {
            Event::Input(input) => input,
            other @ (Event::Successor { .. } | Event::PermanentFailure(_)) => panic!("{other:?}"),
        })
        .collect()
}

#[test]
fn a_snapshot_is_taken_between_batches() {
    let harness = Harness::start();
    harness.send([
        Work::Start(EPOCH),
        harness.command(1, add(5)),
        Work::Snapshot(EPOCH, Span::none()),
        harness.command(2, add(2)),
    ]);
    let taken = harness.snapshots.recv().expect("a snapshot");
    assert_eq!((taken.epoch, taken.at), (EPOCH, Seq::new(1)));
    let counter = Envelope::<Counter>::decode(&taken.data).expect("decodes");
    assert_eq!(counter.applied(), Seq::new(1));
    assert_eq!(counter.app().value(CALLER).get(), 5);
}

/// The log's entries are applied at the service's time, so retention reads
/// snapshots in it too, also when the wall clock is behind.
#[test]
fn a_snapshot_is_taken_at_the_service_s_time() {
    let ahead = wall_at_start().saturating_add(Duration::from_mins(10));
    let mut harness = Harness::start();
    harness.log(&History::new().command(ahead, CALLER, add(5)));
    harness.restore();
    harness.send([Work::Snapshot(EPOCH, Span::none())]);
    let taken = harness.snapshots.recv().expect("a snapshot");
    assert_eq!(taken.taken_at, ahead);
}

#[test]
fn a_snapshot_is_not_taken_again_where_the_last_one_was_written() {
    let mut harness = Harness::start();
    harness.restore();
    harness.send([Work::Snapshot(EPOCH, Span::none())]);
    harness.settle();
    assert!(harness.snapshots.try_recv().is_err(), "taken again");
    assert_eq!(
        harness.input(),
        Input::SnapshotWritten {
            seq: Seq::ZERO,
            sha256: None,
        }
    );
}

#[test]
fn an_upgraded_snapshot_at_the_restored_seq_is_rewritten_once() {
    let mut harness = Harness::start();
    let canonical = Envelope::<Counter>::default().snapshot();
    let mut legacy = canonical.data.clone();
    legacy.push(0);
    harness
        .observer
        .write_snapshot(pepa_store::WriteSnapshotArgs {
            epoch: EPOCH,
            at: canonical.at,
            data: &legacy,
            taken_at: Timestamp::MIN,
            keep_log_from: Timestamp::MIN,
        })
        .expect("stored legacy snapshot");

    harness.restore();
    harness.send([Work::Snapshot(EPOCH, Span::none())]);
    let upgraded = harness.snapshots.recv().expect("rewritten snapshot");
    assert_eq!(upgraded.at, Seq::ZERO);
    assert_eq!(upgraded.data, canonical.data);

    let recorded = harness.recorded.clone();
    let written_snapshot = harness.written_snapshot.clone();
    let told = write(
        &mut harness.observer,
        vec![upgraded],
        &written_snapshot,
        &recorded,
    );
    assert_eq!(
        told,
        vec![Input::SnapshotWritten {
            seq: Seq::ZERO,
            sha256: None,
        }]
    );
    assert_eq!(
        harness
            .observer
            .restore_snapshot(Some(Seq::ZERO))
            .expect("restored")
            .data,
        canonical.data
    );

    harness.send([Work::Snapshot(EPOCH, Span::none())]);
    harness.settle();
    assert!(harness.snapshots.try_recv().is_err(), "rewritten twice");
    assert_eq!(
        harness.input(),
        Input::SnapshotWritten {
            seq: Seq::ZERO,
            sha256: None,
        }
    );
}

#[test]
fn a_snapshot_not_confirmed_written_is_taken_again() {
    let mut harness = Harness::start();
    harness.restore();
    harness.send([
        Work::Start(EPOCH),
        harness.command(1, add(5)),
        Work::Snapshot(EPOCH, Span::none()),
    ]);
    let lost = harness.snapshots.recv().expect("a snapshot");
    assert_eq!(lost.at, Seq::new(1));
    harness.send([Work::Snapshot(EPOCH, Span::none())]);
    let again = harness.snapshots.recv().expect("taken again");
    assert_eq!(again.at, Seq::new(1));

    harness
        .written_snapshot
        .set_written(again.at, &*harness.recorded);
    harness.send([Work::Snapshot(EPOCH, Span::none())]);
    harness.settle();
    assert!(harness.snapshots.try_recv().is_err(), "taken once written");
    assert_eq!(
        harness.input(),
        Input::SnapshotWritten {
            seq: Seq::new(1),
            sha256: None,
        }
    );
}

#[test]
fn a_fingerprint_where_the_last_snapshot_was_written_only_hashes_the_state() {
    let mut harness = Harness::start();
    harness.restore();
    harness.send([Work::Fingerprint(EPOCH, Span::none())]);
    harness.settle();
    assert!(harness.snapshots.try_recv().is_err(), "written again");
    let empty = Envelope::<Counter>::default().snapshot();
    assert_eq!(
        harness.input(),
        Input::SnapshotWritten {
            seq: Seq::ZERO,
            sha256: Some(pepa_runtime::hash_snapshot(&empty.data)),
        }
    );
}

#[test]
fn a_snapshot_that_cant_be_written_is_counted_as_failed() {
    let harness = Harness::start();
    let recorded = RecordingObserver::default();
    let jobs = [1, 0]
        .map(|at| SnapshotJob {
            epoch: EPOCH,
            at: Seq::new(at),
            data: b"s".to_vec(),
            fingerprint: FingerprintNeed::No,
            taken_at: Timestamp::MIN,
            span: Span::none(),
        })
        .into();
    let mut finished = harness.finish();
    let history = History::new().command(wall_at_start(), CALLER, add(5));
    pepa_runtime::append(&mut finished.observer, EPOCH, &history.entries).expect("logged");
    let written_snapshot = WrittenSnapshot::none();
    let told = write(&mut finished.observer, jobs, &written_snapshot, &recorded);
    assert!(
        matches!(
            told[..],
            [Input::SnapshotWritten { .. }, Input::SnapshotFailed]
        ),
        "{told:?}"
    );
    assert_eq!(written_snapshot.get(), Some(Seq::new(1)));
    assert_eq!(recorded.snapshots_failed(), 1);
}

#[test]
fn entries_since_the_snapshot_are_counted_from_the_last_one_written_not_taken() {
    let mut harness = Harness::start();
    harness.restore();
    harness.send([
        Work::Start(EPOCH),
        harness.command(1, add(1)),
        harness.command(2, add(1)),
        Work::Snapshot(EPOCH, Span::none()),
    ]);
    let taken = harness.snapshots.recv().expect("a snapshot");
    assert_eq!(taken.at, Seq::new(2));
    let since = harness.recorded.entries_since_snapshot();
    assert_eq!(since, Some(Entries::new(2)), "taken, not written");

    harness.send([harness.command(3, add(1))]);
    harness.settle();
    let since = harness.recorded.entries_since_snapshot();
    assert_eq!(since, Some(Entries::new(3)));

    let recorded = harness.recorded.clone();
    let written_snapshot = harness.written_snapshot.clone();
    let mut finished = harness.finish();
    let told = write(
        &mut finished.observer,
        vec![taken],
        &written_snapshot,
        &recorded,
    );
    assert_eq!(
        told,
        [Input::SnapshotWritten {
            seq: Seq::new(2),
            sha256: None,
        }]
    );
    let since = recorded.entries_since_snapshot();
    assert_eq!(since, Some(Entries::new(1)), "once written");
}
