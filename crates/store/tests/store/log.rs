use std::sync::{Arc, Barrier};

use pepa_primitives::ChangeSeq;
use pepa_store::{StoredSnapshot, Takeover, facts_folded_in};

use super::*;

#[test]
fn only_a_current_claim_takes_over() {
    let (_dir, mut store) = service();
    assert_eq!(store.take_over(claim(0, 1)).expect("cas"), Takeover::Lost);
    assert_eq!(store.take_over(claim(1, 0)).expect("cas"), Takeover::Lost);
    assert_eq!(store.take_over(claim(0, 0)).expect("cas"), Takeover::Won);
    assert_eq!(store.take_over(claim(0, 0)).expect("cas"), Takeover::Lost);
    assert_eq!(store.head().expect("head"), claim(1, 0));
}

#[test]
fn an_owner_whose_epoch_was_taken_over_reads_and_writes_nothing() {
    fn is_lost<T>(refused: &Result<T, Error>) -> bool {
        matches!(refused, Err(Error::EpochLost))
    }

    let (dir, mut store) = service();
    store
        .append(Epoch::ZERO, &[reporting(1, 2)])
        .expect("append");
    store.write_snapshot(snapshot(1, b"s")).expect("snapshot");
    // On another connection, as in a handoff, so `store` learns of it only
    // from the file.
    let mut successor =
        Store::open_existing(&service_file(&dir), WalCheckpoints::Sqlite, TEST_TABLES)
            .expect("open successor");
    assert_eq!(
        successor.take_over(claim(0, 1)).expect("cas"),
        Takeover::Won
    );

    assert!(is_lost(&store.append(Epoch::ZERO, &[reporting(2, 1)])));
    assert!(
        is_lost(&store.write_snapshot(snapshot(1, b"s"))),
        "refused even where one is stored already"
    );
    let mut ran = false;
    let fold = FoldArgs {
        epoch: Epoch::ZERO,
        inbox: TEST_INBOX,
        after: FactNumber::ZERO,
        through: FactNumber::new(1),
    };
    assert!(is_lost(&store.fold(fold, |_| {
        ran = true;
        Ok(())
    })));
    assert!(!ran, "`fold` ran its closure");
    assert!(is_lost(&store.write_owned(Epoch::ZERO, |_| {
        ran = true;
        Ok(())
    })));
    assert!(!ran, "`write_owned` ran its closure");
    assert!(is_lost(&store.read_owned(Epoch::ZERO, |_| {
        ran = true;
        Ok(())
    })));
    assert!(!ran, "`read_owned` ran its closure");

    assert_eq!(store.head().expect("head"), claim(1, 1));
    assert_eq!(numbers(&facts(&store)), [(1, 1), (2, 1)]);
    assert_eq!(
        store.facts_folded(TEST_INBOX).expect("folded"),
        FactNumber::ZERO
    );
}

#[test]
fn the_current_owner_reads_a_position_and_writes_in_one_transaction() {
    let (_dir, mut store) = service();
    assert_eq!(store.take_over(claim(0, 0)).expect("cas"), Takeover::Won);
    let position = store
        .write_owned::<FactNumber, Error>(Epoch::new(1), |tx| {
            let position = facts_folded_in(tx, TEST_INBOX)?;
            tx.execute("INSERT INTO folded (fact) VALUES (99)", [])?;
            Ok(position)
        })
        .expect("write owned");
    assert_eq!(position, FactNumber::ZERO);
    assert_eq!(folded_rows(&store), [99]);
}

#[test]
fn racing_takeovers_have_one_winner() {
    let dir = scratch();
    let path = service_file(&dir);
    drop(open(&path));
    let racers = 8;
    let barrier = Arc::new(Barrier::new(racers));
    let handles: Vec<_> = (0..racers)
        .map(|_| {
            let path = path.clone();
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                let mut store = open(&path);
                barrier.wait();
                store.take_over(claim(0, 0)).expect("cas")
            })
        })
        .collect();
    let winners = handles
        .into_iter()
        .map(|h| h.join().expect("join"))
        .filter(|&outcome| outcome == Takeover::Won)
        .count();
    assert_eq!(winners, 1);
}

#[test]
fn a_failed_batch_writes_no_entries_and_no_facts() {
    let (_dir, mut store) = service();
    store
        .append(Epoch::ZERO, &[reporting(1, 2)])
        .expect("append");
    let duplicate = store.append(Epoch::ZERO, &[reporting(2, 2), reporting(1, 2)]);
    assert!(matches!(
        duplicate,
        Err(Error::Duplicate(origin)) if origin == entry(1).origin
    ));
    let within = store.append(Epoch::ZERO, &[reporting(3, 2), reporting(3, 2)]);
    assert!(matches!(within, Err(Error::Duplicate(_))));
    assert_eq!(store.head().expect("head"), claim(0, 1));
    assert_eq!(logged(&store), [(Seq::new(1), entry(1))]);
    store
        .append(Epoch::ZERO, &[reporting(4, 1)])
        .expect("append");
    assert_eq!(numbers(&facts(&store)), [(1, 1), (2, 1), (3, 2)]);
}

#[test]
fn callers_pick_their_keys_independently() {
    let (_dir, mut store) = service();
    let one = entry(1);
    let Origin::Caller { key, .. } = one.origin else {
        unreachable!("a caller's entry");
    };
    let other = LogEntry {
        origin: Origin::Caller {
            caller: CallerId::from(9),
            key,
        },
        ..one.clone()
    };
    store
        .append(Epoch::ZERO, &[one.clone(), other.clone()])
        .expect("append");
    assert_eq!(logged(&store), [(Seq::new(1), one), (Seq::new(2), other)]);
}

fn change(n: u64) -> LogEntry {
    LogEntry {
        origin: Origin::Change(ChangeSeq::new(n).expect("small")),
        ..entry(n)
    }
}

#[test]
fn changes_are_logged_beside_commands_once_each() {
    let (_dir, mut store) = service();
    let zero = LogEntry {
        origin: Origin::Caller {
            caller: CallerId::from(0),
            key: IdempotencyKey::v7(millis(0), [0; 10]),
        },
        ..entry(0)
    };
    let entries = [entry(1), change(1), zero.clone(), change(2)];
    store.append(Epoch::ZERO, &entries).expect("append");
    assert!(matches!(
        store.append(Epoch::ZERO, &[change(1)]),
        Err(Error::Duplicate(Origin::Change(seq))) if seq.get() == 1
    ));
    let read: Vec<LogEntry> = logged(&store).into_iter().map(|(_, e)| e).collect();
    assert_eq!(read, entries);
}

#[test]
fn a_corrupt_row_is_an_error_not_a_wrong_value() {
    for corruption in [
        "caller_id = -1",
        "applied_at = -5",
        "idempotency_key = zeroblob(16)",
        "idempotency_key = zeroblob(15)",
    ] {
        let (dir, mut store) = service();
        store
            .append(Epoch::ZERO, &[entry(1), entry(2)])
            .expect("append");
        rusqlite::Connection::open(service_file(&dir))
            .expect("open")
            .execute_batch(&format!(
                "UPDATE command_log SET {corruption} WHERE seq = 2"
            ))
            .expect("corrupt");
        let mut seen = Vec::new();
        let result = store.for_each_entry(Seq::new(0), |seq, _| -> Result<(), Error> {
            seen.push(seq);
            Ok(())
        });
        assert!(matches!(result, Err(Error::Sqlite(_))), "{corruption}");
        assert_eq!(seen, [Seq::new(1)], "{corruption}");
    }
}

#[test]
fn entries_are_read_after_a_position_until_the_reader_stops() {
    let (_dir, mut store) = service();
    let entries: Vec<LogEntry> = (1..=5).map(entry).collect();
    store.append(Epoch::ZERO, &entries).expect("append");
    let mut seen = Vec::new();
    let stopped = store.for_each_entry(Seq::new(2), |seq, logged| {
        assert_eq!(
            logged,
            entries[usize::try_from(seq.get()).expect("small") - 1]
        );
        seen.push(seq);
        if seq == Seq::new(4) {
            return Err(Error::NoSnapshot(None));
        }
        Ok(())
    });
    assert!(matches!(stopped, Err(Error::NoSnapshot(None))));
    assert_eq!(seen, [Seq::new(3), Seq::new(4)]);
}

/// The head of the page after `after`, and which entries it holds.
fn page_after(store: &Store, after: u64) -> (Claim, Vec<u64>) {
    let page = store
        .entries_after(Seq::new(after), Limit::new(2))
        .expect("page");
    let entries = page.entries.iter().map(|stored| stored.seq.get()).collect();
    (page.head, entries)
}

#[test]
fn the_log_is_read_in_pages_after_a_snapshot_read_without_it() {
    let (_dir, mut store) = service();
    assert!(matches!(
        store.restore_snapshot(None),
        Err(Error::NoSnapshot(None))
    ));
    store
        .write_snapshot(snapshot(0, b"genesis"))
        .expect("snapshot");
    let entries: Vec<LogEntry> = (1..=5).map(change).collect();
    store.append(Epoch::ZERO, &entries).expect("append");

    assert_eq!(
        store.restore_snapshot(None).expect("latest snapshot"),
        StoredSnapshot {
            epoch: Epoch::ZERO,
            snapshot: Seq::ZERO,
            data: b"genesis".to_vec(),
            log_head: Seq::new(5),
        }
    );
    for (after, expected) in [(0, vec![1, 2]), (2, vec![3, 4]), (4, vec![5])] {
        assert_eq!(page_after(&store, after), (claim(0, 5), expected));
    }
}

#[test]
fn a_page_after_dropped_entries_starts_at_the_first_kept_or_is_empty() {
    for (appended, expected) in [(5, vec![4, 5]), (3, vec![])] {
        let (_dir, mut store) = service();
        let entries: Vec<LogEntry> = (1..=appended).map(change).collect();
        store.append(Epoch::ZERO, &entries).expect("append");
        store
            .write_snapshot(dropping_snapshot(3))
            .expect("snapshot");
        assert_eq!(page_after(&store, 0), (claim(0, appended), expected));
    }
}
