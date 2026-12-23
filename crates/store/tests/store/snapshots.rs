use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};

use pepa_store::Restore;

use super::*;

#[test]
fn a_snapshot_says_when_it_was_taken() {
    let (_dir, mut store) = service();
    store.append(Epoch::ZERO, &[entry(1)]).expect("append");
    store
        .write_snapshot(WriteSnapshotArgs {
            taken_at: day(2),
            ..snapshot(1, b"s")
        })
        .expect("snapshot");
    assert_eq!(
        store.snapshot_taken_at(Seq::new(1)).expect("read"),
        Some(day(2))
    );
    assert_eq!(store.snapshot_taken_at(Seq::new(7)).expect("read"), None);
}

#[test]
fn an_identical_snapshot_keeps_its_timestamp_while_differing_bytes_replace_it() {
    let (_dir, mut store) = service();
    store
        .write_snapshot(WriteSnapshotArgs {
            taken_at: day(1),
            ..snapshot(0, b"first")
        })
        .expect("snapshot");
    store
        .write_snapshot(WriteSnapshotArgs {
            taken_at: day(2),
            ..snapshot(0, b"first")
        })
        .expect("identical snapshot");
    assert_eq!(store.restore(None).expect("restore").data, b"first");
    assert_eq!(
        store.snapshot_taken_at(Seq::ZERO).expect("taken_at"),
        Some(day(1))
    );

    store
        .write_snapshot(WriteSnapshotArgs {
            taken_at: day(3),
            ..snapshot(0, b"upgraded")
        })
        .expect("upgraded snapshot");
    assert_eq!(store.restore(None).expect("restore").data, b"upgraded");
    assert_eq!(
        store.snapshot_taken_at(Seq::ZERO).expect("taken_at"),
        Some(day(3))
    );
}

#[test]
fn restore_rejects_log_gaps_and_missing_tail_entries() {
    let (dir, mut store) = service();
    store
        .write_snapshot(snapshot(0, b"genesis"))
        .expect("genesis");
    store
        .append(Epoch::ZERO, &[entry(1), entry(2), entry(3)])
        .expect("append");

    rusqlite::Connection::open(service_file(&dir))
        .expect("open")
        .execute("DELETE FROM command_log WHERE seq = 2", [])
        .expect("delete middle");
    assert!(matches!(
        store.restore(None),
        Err(Error::CorruptLog {
            expected,
            found: Some(found),
        }) if (expected, found) == (Seq::new(2), Seq::new(3))
    ));

    rusqlite::Connection::open(service_file(&dir))
        .expect("open")
        .execute("DELETE FROM command_log WHERE seq = 3", [])
        .expect("delete head");
    assert!(matches!(
        store.restore(None),
        Err(Error::CorruptLog {
            expected,
            found: None,
        }) if expected == Seq::new(2)
    ));
}

#[test]
fn the_newest_three_and_the_first_snapshot_of_each_day_in_the_log_window_are_kept() {
    let (_dir, mut store) = service();
    // Three a day for days 0 to 2, and two on day 3.
    for n in 0..11 {
        if n > 0 {
            store.append(Epoch::ZERO, &[entry(n)]).expect("append");
        }
        store
            .write_snapshot(WriteSnapshotArgs {
                taken_at: day(n / 3),
                keep_log_from: day(1),
                ..snapshot(n, b"s")
            })
            .expect("snapshot");
    }
    let kept: Vec<u64> = (0..11)
        .filter(|&n| store.restore(Some(Seq::new(n))).is_ok())
        .collect();
    assert_eq!(kept, [3, 6, 8, 9, 10], "day 0 is outside the window");
}

#[test]
fn a_snapshot_may_lag_the_log_but_not_lead_it() {
    let (_dir, mut store) = service();
    store
        .append(Epoch::ZERO, &[entry(1), entry(2)])
        .expect("append");
    assert!(matches!(
        store.write_snapshot(snapshot(3, b"x")),
        Err(Error::AheadOfLog { at, head }) if (at, head) == (Seq::new(3), Seq::new(2))
    ));
    store.write_snapshot(snapshot(1, b"one")).expect("snapshot");
    assert_eq!(store.restore(None).expect("restore").tail, [entry(2)]);
}

#[test]
fn restore_returns_the_snapshot_and_the_log_after_it() {
    let (dir, mut store) = service();
    store
        .write_snapshot(snapshot(0, b"genesis"))
        .expect("snapshot");
    store
        .append(Epoch::ZERO, &[entry(1), entry(2)])
        .expect("append");
    store.write_snapshot(snapshot(2, b"two")).expect("snapshot");
    assert_eq!(
        store.append(Epoch::ZERO, &[entry(3)]).expect("append"),
        Seq::new(3)
    );
    drop(store);

    let store = open(&service_file(&dir));
    assert_eq!(
        store.restore(None).expect("restore"),
        Restore {
            epoch: Epoch::ZERO,
            snapshot: Seq::new(2),
            data: b"two".to_vec(),
            tail: vec![entry(3)],
        }
    );
    let genesis = store.restore(Some(Seq::ZERO)).expect("restore");
    assert_eq!(genesis.tail, [entry(1), entry(2), entry(3)]);
    assert!(matches!(
        store.restore(Some(Seq::new(1))),
        Err(Error::NoSnapshot(Some(at))) if at == Seq::new(1)
    ));
}

#[test]
fn old_entries_go_once_the_oldest_kept_snapshot_covers_them() {
    let (_dir, mut store) = service();
    let entries: Vec<LogEntry> = (1..=6).map(entry).collect();
    store.append(Epoch::ZERO, &entries).expect("append");
    let kept = |store: &Store| -> Vec<u64> {
        logged(store)
            .into_iter()
            .map(|(seq, _)| seq.get())
            .collect()
    };
    let mut write = |at, keep_log_from| {
        store
            .write_snapshot(WriteSnapshotArgs {
                keep_log_from,
                ..snapshot(at, b"s")
            })
            .expect("snapshot");
        kept(&store)
    };
    assert_eq!(write(2, entry(5).applied_at), [3, 4, 5, 6]);
    assert_eq!(write(4, entry(6).applied_at), [3, 4, 5, 6], "2 is kept");
    assert_eq!(write(5, entry(6).applied_at), [3, 4, 5, 6], "2 is kept");
    assert_eq!(write(6, entry(4).applied_at), [4, 5, 6], "4 is recent");
    assert_eq!(
        write(6, Timestamp::MAX),
        [5, 6],
        "the oldest snapshot covers 4"
    );
    assert_eq!(
        store.restore(Some(Seq::new(5))).expect("restore").tail,
        [entry(6)]
    );
}

#[test]
fn a_log_longer_than_one_deletion_still_goes_whole() {
    let (_dir, mut store) = service();
    let entries: Vec<LogEntry> = (1..=2_501).map(entry).collect();
    store.append(Epoch::ZERO, &entries).expect("append");
    store
        .write_snapshot(dropping_snapshot(2_500))
        .expect("snapshot");
    assert_eq!(
        logged(&store)
            .into_iter()
            .map(|(seq, _)| seq.get())
            .collect::<Vec<_>>(),
        [2_501]
    );
}

#[test]
fn a_snapshot_behind_the_newest_is_not_stored() {
    let (_dir, mut store) = service();
    store
        .append(Epoch::ZERO, &[entry(0), entry(1)])
        .expect("append");
    let dropping = WriteSnapshotArgs {
        keep_log_from: entry(1).applied_at,
        ..snapshot(2, b"two")
    };
    store.write_snapshot(dropping).expect("snapshot");
    assert!(matches!(
        store.write_snapshot(snapshot(0, b"zero")),
        Err(Error::BehindSnapshot { at, newest }) if (at, newest) == (Seq::ZERO, Seq::new(2))
    ));
    assert!(matches!(
        store.restore(Some(Seq::ZERO)),
        Err(Error::NoSnapshot(Some(Seq::ZERO)))
    ));
}

#[test]
fn a_snapshot_whose_retention_fails_is_stored_anyway() {
    let (dir, mut store) = service();
    for n in 0..4 {
        if n > 0 {
            store.append(Epoch::ZERO, &[entry(n)]).expect("append");
        }
        if n == 3 {
            rusqlite::Connection::open(service_file(&dir))
                .expect("open")
                .execute_batch(
                    "CREATE TRIGGER kept BEFORE DELETE ON snapshots
                     BEGIN SELECT RAISE(ABORT, 'kept'); END;",
                )
                .expect("trigger");
        }
        let written = store.write_snapshot(WriteSnapshotArgs {
            keep_log_from: day(1),
            ..snapshot(n, b"s")
        });
        assert_eq!(
            matches!(written, Err(Error::Retention(ref e)) if matches!(**e, Error::Sqlite(_))),
            n == 3,
            "{n}: {written:?}"
        );
    }
    assert_eq!(store.restore(None).expect("restore").snapshot, Seq::new(3));
}

/// Checks the newest snapshot and the log after it make up every [`entry`] up
/// to the head, under epoch 0.
fn assert_whole_log_restores(store: &Store) -> Restore {
    let head = store.head().expect("head").log_head;
    let restored = store.restore(None).expect("restore");
    assert_eq!(restored.epoch, Epoch::ZERO);
    let expected: Vec<LogEntry> = (restored.snapshot.get() + 1..=head.get())
        .map(entry)
        .collect();
    assert_eq!(restored.tail, expected);
    restored
}

#[test]
fn concurrent_appends_snapshots_and_copies_stay_consistent() {
    let dir = scratch();
    let path = service_file(&dir);
    let seeded = 25_000u64;
    let extra_batches = 200u64;
    let batch_size = 10u64;
    let total = seeded + extra_batches * batch_size;

    let mut init = open(&path);
    let initial: Vec<LogEntry> = (1..=seeded).map(entry).collect();
    init.append(Epoch::ZERO, &initial).expect("seed append");
    init.write_snapshot(snapshot(seeded, b"seed"))
        .expect("seed");
    drop(init);

    let barrier = Arc::new(Barrier::new(3));
    let done = Arc::new(AtomicBool::new(false));

    let appender = {
        let path = path.clone();
        let barrier = Arc::clone(&barrier);
        let done = Arc::clone(&done);
        std::thread::spawn(move || {
            let mut store = open(&path);
            barrier.wait();
            for batch in 0..extra_batches {
                let start = seeded + batch * batch_size + 1;
                let entries: Vec<LogEntry> = (start..start + batch_size).map(entry).collect();
                let head = store.append(Epoch::ZERO, &entries).expect("append");
                assert_eq!(head, Seq::new(start + batch_size - 1));
            }
            done.store(true, Ordering::Release);
        })
    };

    let snapshotter = {
        let path = path.clone();
        let barrier = Arc::clone(&barrier);
        let done = Arc::clone(&done);
        std::thread::spawn(move || {
            let mut store = open(&path);
            barrier.wait();
            let mut written = 0u32;
            while !done.load(Ordering::Acquire) || written == 0 {
                let at = store.head().expect("head").log_head;
                store
                    .write_snapshot(WriteSnapshotArgs {
                        keep_log_from: Timestamp::MAX,
                        ..snapshot(at.get(), b"snap")
                    })
                    .expect("write_snapshot");
                written += 1;
            }
        })
    };

    let copier = {
        let path = path.clone();
        let copy_dir = dir.path().to_path_buf();
        let barrier = Arc::clone(&barrier);
        let done = Arc::clone(&done);
        std::thread::spawn(move || {
            barrier.wait();
            let mut copies = 0u32;
            while !done.load(Ordering::Acquire) || copies < 2 {
                let scratch_copy = TempDir::new_in(&copy_dir).expect("copy dir");
                let copy_path = scratch_copy.path().join("service.sqlite");
                let store = Store::open_copy(&path, &copy_path, TEST_TABLES).expect("open_copy");
                assert_whole_log_restores(&store);
                copies += 1;
            }
        })
    };

    appender.join().expect("appender");
    snapshotter.join().expect("snapshotter");
    copier.join().expect("copier");

    let store = open(&path);
    assert_eq!(store.head().expect("final head"), claim(0, total));
    let restored = assert_whole_log_restores(&store);
    assert!(restored.snapshot.get() >= seeded);
    assert!(
        logged(&store)
            .first()
            .is_none_or(|(seq, _)| seq.get() > seeded)
    );
}
