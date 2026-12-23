use pepa_store::Takeover;

use super::*;

#[test]
fn read_only_store_is_send() {
    fn assert_send<T: Send>() {}
    assert_send::<ReadOnlyStore>();
}

#[test]
fn a_read_only_store_rejects_writes() {
    let (dir, _writer) = service();
    let refused = open_read_only(&service_file(&dir))
        .snapshot(|store| -> Result<_, Error> {
            Ok(store
                .connection()
                .execute("UPDATE service SET epoch = 1", []))
        })
        .expect("snapshot");
    assert!(
        matches!(&refused, Err(rusqlite::Error::SqliteFailure(e, _))
            if e.code == rusqlite::ErrorCode::ReadOnly),
        "{refused:?}"
    );
}

/// The entries, facts, fold position and folded rows `store` sees.
fn seen(store: &Store) -> (usize, usize, FactNumber, Vec<u64>) {
    (
        logged(store).len(),
        facts(store).len(),
        store.facts_folded(TEST_INBOX).expect("folded"),
        folded_rows(store),
    )
}

#[test]
fn a_snapshot_sees_one_commit_throughout_while_writes_go_on() {
    let (dir, mut writer) = service();
    let reader = open_read_only(&service_file(&dir));
    writer
        .append(Epoch::ZERO, &[reporting(1, 1)])
        .expect("append 1");
    fold_through(&mut writer, Epoch::ZERO, FactNumber::new(1)).expect("fold 1");

    let (before, during) = reader
        .snapshot(|store| -> Result<_, Error> {
            let before = seen(store);
            writer.append(Epoch::ZERO, &[reporting(2, 2)])?;
            fold_through(&mut writer, Epoch::ZERO, FactNumber::new(3))?;
            Ok((before, seen(store)))
        })
        .expect("snapshot");
    assert_eq!(before, (1, 1, FactNumber::new(1), vec![1]));
    assert_eq!(before, during);

    let after = reader
        .snapshot(|store| -> Result<_, Error> { Ok(seen(store)) })
        .expect("next snapshot");
    assert_eq!(after, (2, 3, FactNumber::new(3), vec![1, 2, 3]));
}

#[test]
fn opening_and_reading_do_not_wait_for_an_active_writer() {
    let (dir, mut writer) = service();
    let path = service_file(&dir);
    writer
        .append(Epoch::ZERO, &[reporting(1, 1)])
        .expect("append");
    fold_through(&mut writer, Epoch::ZERO, FactNumber::new(1)).expect("fold");

    let mut locker = rusqlite::Connection::open(&path).expect("open locker");
    let write_lock = locker
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .expect("write lock");
    write_lock
        .execute("UPDATE service SET log_head = 99", [])
        .expect("uncommitted write");
    let reader = open_read_only(&path);
    let (head, folded, rows) = reader
        .snapshot(|store| -> Result<_, Error> {
            Ok((
                store.head()?,
                store.facts_folded(TEST_INBOX)?,
                folded_rows(store),
            ))
        })
        .expect("reads beside a writer");
    drop(write_lock);

    assert_eq!(head, claim(0, 1));
    assert_eq!(folded, FactNumber::new(1));
    assert_eq!(rows, [1]);
}

#[test]
fn a_failed_snapshot_rolls_back_and_leaves_the_reader_usable() {
    #[derive(Debug, PartialEq, Eq)]
    enum CallerError {
        Store(String),
        Aborted,
    }
    impl From<Error> for CallerError {
        fn from(e: Error) -> Self {
            Self::Store(e.to_string())
        }
    }

    let (dir, mut writer) = service();
    let reader = open_read_only(&service_file(&dir));
    writer
        .append(Epoch::ZERO, &[reporting(1, 1)])
        .expect("append");

    let failed: Result<(), CallerError> = reader.snapshot(|store| {
        assert_eq!(store.head()?, claim(0, 1));
        Err(CallerError::Aborted)
    });
    assert_eq!(failed, Err(CallerError::Aborted));

    writer
        .append(Epoch::ZERO, &[reporting(2, 1)])
        .expect("append 2");
    let head = reader
        .snapshot(Store::head)
        .expect("snapshot after failure");
    assert_eq!(head, claim(0, 2));
}

#[test]
fn a_non_wal_file_is_not_opened_read_only() {
    let dir = scratch();
    let path = service_file(&dir);
    let conn = rusqlite::Connection::open(&path).expect("open");
    conn.pragma_update(None, "user_version", pepa_store::schema().get())
        .expect("version");
    drop(conn);
    assert!(matches!(
        ReadOnlyStore::open(&path, TEST_TABLES),
        Err(Error::NotWal(_))
    ));
}

#[test]
fn a_file_a_takeover_migrated_opens_read_only() {
    let (_dir, path) = service_file_without_tables();
    let mut unmigrated =
        Store::open_unmigrated(&path, WalCheckpoints::Sqlite, TEST_TABLES).expect("open");
    assert_eq!(
        unmigrated.take_over(claim(0, 0)).expect("take over"),
        Takeover::Won
    );
    let reader = open_read_only(&path);
    assert_eq!(reader.snapshot(Store::head).expect("head"), claim(1, 0));
}
