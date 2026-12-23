use pepa_store::facts_folded_in;

use super::*;

/// Moves `inbox`'s fold position under epoch 0 and writes nothing else.
fn move_position(
    store: &mut Store,
    inbox: InboxName,
    after: FactNumber,
    through: FactNumber,
) -> Result<(), Error> {
    let fold = FoldArgs {
        epoch: Epoch::ZERO,
        inbox,
        after,
        through,
    };
    store.fold(fold, |_| Ok(()))
}

#[test]
fn facts_are_numbered_on_across_appends_and_name_their_entry() {
    let (_dir, mut store) = service();
    store
        .append(Epoch::ZERO, &[reporting(1, 2), reporting(2, 0)])
        .expect("append");
    store
        .append(Epoch::ZERO, &[reporting(3, 1)])
        .expect("append");
    let stored = facts(&store);
    assert_eq!(numbers(&stored), [(1, 1), (2, 1), (3, 3)]);
    assert_eq!(stored[2].fact, reporting(3, 1).facts[0]);
    assert_eq!(
        store.heads().expect("heads"),
        Heads {
            log: Seq::new(3),
            facts: FactNumber::new(3),
        }
    );
}

#[test]
fn facts_are_read_a_few_at_a_time_from_the_last_one_folded() {
    let (_dir, mut store) = service();
    store
        .append(Epoch::ZERO, &[reporting(1, 5)])
        .expect("append");
    fold_through(&mut store, Epoch::ZERO, FactNumber::new(1)).expect("fold");
    let folded = store.facts_folded(TEST_INBOX).expect("folded");
    let some = store.facts_after(folded, Limit::new(3)).expect("facts");
    assert_eq!(numbers(&some), [(2, 1), (3, 1), (4, 1)]);
    let rest = store
        .facts_after(some[2].number, Limit::new(3))
        .expect("facts");
    assert_eq!(numbers(&rest), [(5, 1)]);
}

#[test]
fn a_fact_not_folded_outlives_its_entry_until_it_is() {
    let (_dir, mut store) = service();
    store
        .append(Epoch::ZERO, &[reporting(1, 2), reporting(2, 2)])
        .expect("append");
    fold_through(&mut store, Epoch::ZERO, FactNumber::new(1)).expect("fold");
    store
        .write_snapshot(dropping_snapshot(2))
        .expect("snapshot");
    assert_eq!(logged(&store), []);
    assert_eq!(numbers(&facts(&store)), [(2, 1), (3, 2), (4, 2)]);
    fold_through(&mut store, Epoch::ZERO, FactNumber::new(4)).expect("fold");
    store
        .write_snapshot(dropping_snapshot(2))
        .expect("snapshot");
    assert_eq!(facts(&store), []);
}

#[test]
fn an_entry_s_many_facts_go_with_it_and_later_ones_keep_their_numbers() {
    let (_dir, mut store) = service();
    store
        .append(
            Epoch::ZERO,
            &[
                reporting(1, 2_500),
                reporting(2, 2),
                reporting(3, 0),
                reporting(4, 0),
                reporting(5, 0),
            ],
        )
        .expect("append");
    move_position(
        &mut store,
        TEST_INBOX,
        FactNumber::ZERO,
        FactNumber::new(2_502),
    )
    .expect("fold them all");
    store
        .write_snapshot(dropping_snapshot(1))
        .expect("snapshot");
    assert_eq!(numbers(&facts(&store)), [(2_501, 2), (2_502, 2)]);
    // Enough snapshots that the one at 1, whose tail holds facts, goes.
    for at in 3..=5 {
        store
            .write_snapshot(dropping_snapshot(at))
            .expect("snapshot");
    }
    assert_eq!(facts(&store), []);
    store
        .append(Epoch::ZERO, &[reporting(6, 1)])
        .expect("append");
    assert_eq!(
        numbers(&facts(&store)),
        [(2_503, 6)],
        "a dropped number isn't given again"
    );
}

#[test]
fn a_fact_is_kept_until_the_slowest_inbox_has_folded_it() {
    const OTHER: InboxName = InboxName::new("other");
    const TWO_INBOXES: AppTables = AppTables {
        migrations: TEST_TABLES.migrations,
        inboxes: &[TEST_INBOX, OTHER],
    };

    let dir = scratch();
    let mut store =
        Store::open(&service_file(&dir), WalCheckpoints::Sqlite, TWO_INBOXES).expect("open");
    store
        .append(Epoch::ZERO, &[reporting(1, 2), reporting(2, 2)])
        .expect("append");
    move_position(&mut store, OTHER, FactNumber::ZERO, FactNumber::new(1)).expect("fold other");
    fold_through(&mut store, Epoch::ZERO, FactNumber::new(3)).expect("fold test past other");
    assert_eq!(
        store.facts_folded(OTHER).expect("other"),
        FactNumber::new(1)
    );
    assert_eq!(store.unfolded_facts().expect("unfolded"), FactCount::new(3));

    store
        .write_snapshot(dropping_snapshot(2))
        .expect("snapshot");
    assert_eq!(logged(&store), []);
    assert_eq!(numbers(&facts(&store)), [(2, 1), (3, 2), (4, 2)]);

    move_position(&mut store, OTHER, FactNumber::new(1), FactNumber::new(4))
        .expect("fold other past test");
    assert_eq!(
        store.facts_folded(TEST_INBOX).expect("test"),
        FactNumber::new(3)
    );
    assert_eq!(store.unfolded_facts().expect("unfolded"), FactCount::new(1));

    store
        .write_snapshot(dropping_snapshot(2))
        .expect("snapshot again");
    assert_eq!(numbers(&facts(&store)), [(4, 2)]);
}

#[test]
fn every_connection_counts_the_facts_not_folded_yet() {
    let (dir, mut store) = service();
    let path = service_file(&dir);
    let sibling = Store::open_existing(&path, WalCheckpoints::Sqlite, TEST_TABLES).expect("open");
    let reader = open_read_only(&path);
    let assert_unfolded = |expected| {
        assert_eq!(sibling.unfolded_facts().expect("unfolded"), expected);
        let read = reader.snapshot::<_, Error>(Store::unfolded_facts);
        assert_eq!(read.expect("snapshot"), expected);
    };
    assert_unfolded(FactCount::ZERO);
    store
        .append(Epoch::ZERO, &[reporting(1, 5)])
        .expect("append");
    assert_unfolded(FactCount::new(5));
    fold_through(&mut store, Epoch::ZERO, FactNumber::new(3)).expect("fold 3");
    assert_unfolded(FactCount::new(2));
}

#[test]
fn a_service_with_no_inbox_drops_facts_with_their_entries() {
    let dir = scratch();
    let mut store =
        Store::open(&service_file(&dir), WalCheckpoints::Sqlite, AppTables::NONE).expect("open");

    store
        .append(
            Epoch::ZERO,
            &[reporting(1, 2), reporting(2, 2), reporting(3, 1)],
        )
        .expect("append");
    assert_eq!(store.unfolded_facts().expect("unfolded"), FactCount::ZERO);

    store
        .write_snapshot(dropping_snapshot(2))
        .expect("snapshot at 2");
    assert_eq!(numbers(&facts(&store)), [(5, 3)]);

    // Enough snapshots that the one at 2 goes and entry 3's fact is dropped too.
    for at in 3..=6 {
        if at > 3 {
            store.append(Epoch::ZERO, &[entry(at)]).expect("append");
        }
        store
            .write_snapshot(dropping_snapshot(at))
            .expect("snapshot");
    }
    assert_eq!(facts(&store), []);
}

#[test]
fn an_inbox_the_service_lacks_has_no_position_and_folds_nothing() {
    let (_dir, mut store) = service();
    let missing = InboxName::new("missing");
    let is_unknown = |refused| matches!(refused, Err(Error::UnknownInbox(name)) if name == missing);
    assert!(is_unknown(store.facts_folded(missing)));
    assert!(is_unknown(store.write_owned(Epoch::ZERO, |tx| {
        facts_folded_in(tx, missing)
    })));
    assert!(matches!(
        move_position(&mut store, missing, FactNumber::ZERO, FactNumber::ZERO),
        Err(Error::UnknownInbox(name)) if name == missing
    ));
}

/// A service whose test inbox folded the first of its three facts.
fn service_folded_through_1_of_3() -> (TempDir, Store) {
    let (dir, mut store) = service();
    store
        .append(Epoch::ZERO, &[reporting(1, 3)])
        .expect("append");
    fold_through(&mut store, Epoch::ZERO, FactNumber::new(1)).expect("fold 1");
    (dir, store)
}

#[test]
fn a_fold_not_from_the_inbox_s_position_to_a_later_stored_fact_is_refused() {
    let (_dir, mut store) = service_folded_through_1_of_3();
    for (after, through) in [(0, 2), (2, 3), (1, 0), (1, 4)] {
        let (after, through) = (FactNumber::new(after), FactNumber::new(through));
        let refused = move_position(&mut store, TEST_INBOX, after, through);
        assert!(
            matches!(refused, Err(Error::FoldOutOfOrder { .. })),
            "after {after:?} through {through:?}"
        );
    }
    assert_eq!(
        store.facts_folded(TEST_INBOX).expect("folded"),
        FactNumber::new(1)
    );
}

#[test]
fn a_fold_or_owned_write_that_fails_rolls_back() {
    #[derive(Debug)]
    enum AppError {
        Store,
        Refused,
    }
    impl From<Error> for AppError {
        fn from(_: Error) -> Self {
            Self::Store
        }
    }
    fn write_then_fail(tx: &rusqlite::Transaction<'_>) -> Result<(), AppError> {
        tx.execute("INSERT INTO folded (fact) VALUES (2)", [])
            .map_err(Error::from)?;
        Err(AppError::Refused)
    }

    let (_dir, mut store) = service_folded_through_1_of_3();
    let fold = FoldArgs {
        epoch: Epoch::ZERO,
        inbox: TEST_INBOX,
        after: FactNumber::new(1),
        through: FactNumber::new(3),
    };
    assert!(matches!(
        store.fold(fold, write_then_fail),
        Err(AppError::Refused)
    ));
    assert!(matches!(
        store.write_owned(Epoch::ZERO, write_then_fail),
        Err(AppError::Refused)
    ));
    assert_eq!(
        store.facts_folded(TEST_INBOX).expect("folded"),
        FactNumber::new(1)
    );
    assert_eq!(folded_rows(&store), [1]);
}

#[test]
fn read_owned_sees_one_commit_while_another_connection_writes() {
    let (dir, mut writer) = service();
    let reader = Store::open_existing(&service_file(&dir), WalCheckpoints::Sqlite, TEST_TABLES)
        .expect("open reader");
    writer
        .append(Epoch::ZERO, &[reporting(1, 2)])
        .expect("append");
    let (before_write, after_write) = reader
        .read_owned::<_, Error>(Epoch::ZERO, |store| {
            let before = store.unfolded_facts()?;
            fold_through(&mut writer, Epoch::ZERO, FactNumber::new(2))?;
            Ok((before, store.unfolded_facts()?))
        })
        .expect("read owned");
    assert_eq!(before_write, FactCount::new(2));
    assert_eq!(after_write, FactCount::new(2));
}
