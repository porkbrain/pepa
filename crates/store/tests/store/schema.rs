use pepa_primitives::ChangeSeq;
use pepa_store::{SchemaVersion, Takeover};

use super::*;

/// Every way to open a service's file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Opener {
    Open,
    OpenExisting,
    OpenUnmigrated,
    OpenUnmigratedWithExtra,
    OpenCopy,
    OpenReadOnly,
}

impl Opener {
    /// But for the one of a build with [`EXTRA`], which knows one schema more.
    const OF_THIS_BUILD: [Self; 5] = [
        Self::Open,
        Self::OpenExisting,
        Self::OpenUnmigrated,
        Self::OpenCopy,
        Self::OpenReadOnly,
    ];

    fn refusal(self, path: &Path) -> Error {
        let checkpoints = WalCheckpoints::Sqlite;
        let opened = match self {
            Self::Open => Store::open(path, checkpoints, TEST_TABLES).map(drop),
            Self::OpenExisting => Store::open_existing(path, checkpoints, TEST_TABLES).map(drop),
            Self::OpenUnmigrated => {
                Store::open_unmigrated(path, checkpoints, TEST_TABLES).map(drop)
            }
            Self::OpenUnmigratedWithExtra => {
                Store::open_unmigrated_with_extra(path, checkpoints, EXTRA, TEST_TABLES).map(drop)
            }
            Self::OpenCopy => {
                let copies = scratch();
                Store::open_copy(path, &copies.path().join("copy.sqlite"), TEST_TABLES).map(drop)
            }
            Self::OpenReadOnly => ReadOnlyStore::open(path, TEST_TABLES).map(drop),
        };
        match opened {
            Err(refusal) => refusal,
            Ok(()) => panic!("{self:?} opened the file"),
        }
    }
}

/// A framework migration this build lacks.
const EXTRA: &[&str] = &["ALTER TABLE service ADD COLUMN extra INTEGER NOT NULL DEFAULT 7;"];

/// Opens unmigrated, for a build with [`EXTRA`].
fn open_with_extra(path: &Path) -> Store {
    Store::open_unmigrated_with_extra(path, WalCheckpoints::Sqlite, EXTRA, TEST_TABLES)
        .expect("open unmigrated")
}

/// A closed service's file, after `change`.
fn changed_service_file(change: &str) -> (TempDir, PathBuf) {
    let (dir, store) = service();
    drop(store);
    let path = service_file(&dir);
    rusqlite::Connection::open(&path)
        .expect("open")
        .execute_batch(change)
        .expect("change");
    (dir, path)
}

/// A file in WAL mode that no migration was applied to.
fn uninitialized_file() -> (TempDir, PathBuf) {
    let dir = scratch();
    let path = service_file(&dir);
    rusqlite::Connection::open(&path)
        .expect("create")
        .execute_batch("PRAGMA journal_mode = WAL;")
        .expect("wal");
    (dir, path)
}

/// Fails on a missing file rather than creating one at version 0.
fn user_version(path: &Path) -> i64 {
    rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .expect("open")
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .expect("user_version")
}

#[test]
fn a_framework_schema_this_build_doesnt_know_is_refused_however_it_is_opened() {
    for version in [pepa_store::schema().get() + 1, -1] {
        let (_dir, path) = changed_service_file(&format!("PRAGMA user_version = {version};"));
        for opener in Opener::OF_THIS_BUILD {
            let refusal = opener.refusal(&path);
            assert!(
                matches!(refusal, Error::UnknownSchema(v) if v.get() == version),
                "{opener:?} at {version}: {refusal:?}"
            );
        }
    }
}

#[test]
fn a_framework_schema_too_old_is_refused_by_every_opener_that_doesnt_migrate_it() {
    let (_dir, path) = uninitialized_file();
    for (opener, at_least) in [
        (Opener::OpenExisting, pepa_store::schema()),
        (Opener::OpenReadOnly, pepa_store::schema()),
        (Opener::OpenUnmigrated, pepa_store::oldest_schema()),
        (Opener::OpenUnmigratedWithExtra, pepa_store::oldest_schema()),
        (Opener::OpenCopy, pepa_store::oldest_schema()),
    ] {
        let refusal = opener.refusal(&path);
        assert!(
            matches!(
                refusal,
                Error::BehindSchema { have, expected } if have == SchemaVersion::new(0) && expected == at_least
            ),
            "{opener:?}: {refusal:?}"
        );
    }
}

#[test]
fn an_app_schema_this_build_doesnt_know_is_refused_however_it_is_opened() {
    for version in [TEST_TABLES.schema().get() + 1, -1] {
        let (_dir, path) =
            changed_service_file(&format!("UPDATE service SET app_schema = {version};"));
        for opener in Opener::OF_THIS_BUILD {
            let refusal = opener.refusal(&path);
            assert!(
                matches!(refusal, Error::UnknownAppSchema(v) if v.get() == version),
                "{opener:?} at {version}: {refusal:?}"
            );
        }
    }
}

#[test]
fn an_app_schema_behind_the_apps_migrations_is_refused_where_nothing_would_migrate_it() {
    let (_dir, path) = service_file_without_tables();
    for opener in [Opener::OpenExisting, Opener::OpenReadOnly] {
        let refusal = opener.refusal(&path);
        assert!(
            matches!(
                refusal,
                Error::BehindAppSchema { have, expected }
                    if (have, expected) == (AppSchemaVersion::new(0), AppSchemaVersion::new(1))
            ),
            "{opener:?}: {refusal:?}"
        );
    }
}

#[test]
fn only_open_creates_a_missing_file() {
    let dir = scratch();
    let missing = service_file(&dir);
    for opener in Opener::OF_THIS_BUILD {
        if opener != Opener::Open {
            let refusal = opener.refusal(&missing);
            assert!(
                matches!(refusal, Error::Sqlite(_)),
                "{opener:?}: {refusal:?}"
            );
            assert!(!missing.exists(), "{opener:?} created it");
        }
    }
    open(&missing);
    assert!(missing.exists());
}

#[test]
fn a_new_service_starts_at_epoch_zero_with_an_empty_log() {
    let (_dir, store) = service();
    assert_eq!(store.head().expect("head"), claim(0, 0));
    assert_eq!(
        store.persisted_schema().expect("schema"),
        pepa_store::schema()
    );
    assert_eq!(
        store.app_schema().expect("app schema"),
        TEST_TABLES.schema()
    );
    assert!(matches!(store.restore(None), Err(Error::NoSnapshot(None))));
}

#[test]
fn a_new_store_is_in_wal_mode() {
    let (_dir, store) = service();
    let mode: String = store
        .connection()
        .pragma_query_value(None, "journal_mode", |row| row.get(0))
        .expect("journal mode");
    assert_eq!(mode, "wal");
}

#[test]
fn opening_a_file_that_lacks_nothing_writes_nothing() {
    let (dir, store) = service();
    drop(store);
    let path = service_file(&dir);
    let mut writer = rusqlite::Connection::open(&path).expect("open");
    let held = writer
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .expect("write lock");
    open(&path);
    drop(held);
}

#[test]
fn a_file_that_cant_be_in_wal_mode_is_refused() {
    assert!(matches!(
        Store::open(Path::new(":memory:"), WalCheckpoints::Sqlite, TEST_TABLES),
        Err(Error::NotWal(mode)) if mode == "memory"
    ));
}

#[test]
fn a_copy_restores_like_the_original_and_leaves_it_alone() {
    let (dir, mut store) = service();
    store
        .write_snapshot(snapshot(0, b"zero"))
        .expect("snapshot");
    store
        .append(Epoch::ZERO, &[entry(1), entry(2)])
        .expect("append");
    let copy = dir.path().join("copy.sqlite");
    let mut copied = Store::open_copy(&service_file(&dir), &copy, TEST_TABLES).expect("copy");
    assert_eq!(
        copied.restore(None).expect("copy"),
        store.restore(None).expect("original")
    );
    copied
        .append(Epoch::ZERO, &[entry(3)])
        .expect("append to the copy");
    assert_eq!(store.head().expect("head"), claim(0, 2));
    assert!(matches!(
        Store::open_copy(&service_file(&dir), &copy, TEST_TABLES),
        Err(Error::Sqlite(_))
    ));
}

#[test]
fn a_refused_copy_is_left_as_old_as_the_original() {
    let (dir, path) = uninitialized_file();
    let copy = dir.path().join("copy.sqlite");
    assert!(Store::open_copy(&path, &copy, TEST_TABLES).is_err());
    assert_eq!(user_version(&copy), 0);
}

#[test]
fn a_copy_applies_pending_app_migrations_without_touching_the_source() {
    let (dir, path) = service_file_without_tables();
    let source = Store::open(&path, WalCheckpoints::Sqlite, AppTables::NONE).expect("open source");
    let copied =
        Store::open_copy(&path, &dir.path().join("copy.sqlite"), TEST_TABLES).expect("open copy");
    assert_eq!(copied.app_schema().expect("copy"), TEST_TABLES.schema());
    assert_eq!(
        source.app_schema().expect("source"),
        AppSchemaVersion::new(0)
    );
}

/// A failing migration rolls back its table changes and leaves `user_version`
/// at the version before it.
#[test]
fn a_failed_migration_leaves_the_version_before_it() {
    let dir = scratch();
    let path = service_file(&dir);
    let conn = rusqlite::Connection::open(&path).expect("open");
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         CREATE TABLE snapshots (seq INTEGER PRIMARY KEY, taken_at INTEGER);",
    )
    .expect("a broken version 0 store");
    assert!(matches!(
        Store::open(&path, WalCheckpoints::Sqlite, TEST_TABLES),
        Err(Error::Sqlite(_))
    ));
    assert_eq!(user_version(&path), 0);
    assert!(conn.prepare("SELECT epoch FROM service").is_err());
}

#[test]
fn a_store_opened_unmigrated_restores_beside_a_writer_and_before_a_takeover() {
    let (_dir, path) = service_file_without_tables();
    let mut base = Store::open(&path, WalCheckpoints::Sqlite, AppTables::NONE).expect("open base");
    base.write_snapshot(WriteSnapshotArgs {
        taken_at: day(1),
        ..snapshot(0, &[7])
    })
    .expect("snapshot");
    base.append(Epoch::ZERO, &[entry(5)]).expect("append");
    drop(base);

    let mut writer = rusqlite::Connection::open(&path).expect("open raw");
    let write_lock = writer
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .expect("write lock");
    let store = open_with_extra(&path);
    drop(write_lock);

    assert_eq!(
        store.persisted_schema().expect("schema"),
        pepa_store::schema()
    );
    assert_eq!(
        store.app_schema().expect("app schema"),
        AppSchemaVersion::new(0)
    );
    let restored = store.restore(None).expect("restore");
    assert_eq!(restored.data, [7]);
    assert_eq!(restored.tail, [entry(5)]);
    assert_eq!(
        store.snapshot_taken_at(Seq::ZERO).expect("taken at"),
        Some(day(1))
    );
    assert_eq!(logged(&store), [(Seq::new(1), entry(5))]);
}

#[test]
fn connections_opened_before_a_migrating_takeover_append_and_snapshot_after_it() {
    let (_dir, path) = service_file_without_tables();
    let (mut takeover, mut appender, mut snapshotter) = (
        open_with_extra(&path),
        open_with_extra(&path),
        open_with_extra(&path),
    );
    assert_eq!(
        takeover.take_over(claim(0, 0)).expect("take over"),
        Takeover::Won
    );

    let change = LogEntry {
        origin: Origin::Change(ChangeSeq::new(1).expect("change seq")),
        ..reporting(6, 2)
    };
    assert_eq!(
        appender.append(Epoch::new(1), &[change]).expect("append"),
        Seq::new(1)
    );
    assert_eq!(numbers(&facts(&appender)), [(1, 1), (2, 1)]);
    snapshotter
        .write_snapshot(WriteSnapshotArgs {
            epoch: Epoch::new(1),
            taken_at: day(2),
            ..snapshot(1, b"migrated")
        })
        .expect("snapshot");
    assert_eq!(
        appender.snapshot_taken_at(Seq::new(1)).expect("taken at"),
        Some(day(2))
    );
}

#[test]
fn app_migrations_apply_in_the_takeover_after_the_frameworks() {
    const FW_EXTRA: &[&str] = &["CREATE TABLE fw_extra (id INTEGER PRIMARY KEY) STRICT;"];

    let (_dir, path) = service_file_without_tables();

    let two_step = AppTables {
        migrations: &[
            "CREATE TABLE folded (fact INTEGER PRIMARY KEY) STRICT;",
            "ALTER TABLE folded ADD COLUMN note TEXT NOT NULL DEFAULT '';
             INSERT INTO fw_extra (id) VALUES (1);",
        ],
        inboxes: &[TEST_INBOX],
    };

    let mut store =
        Store::open_unmigrated_with_extra(&path, WalCheckpoints::Sqlite, FW_EXTRA, two_step)
            .expect("open unmigrated");
    assert_eq!(
        store.app_schema().expect("before"),
        AppSchemaVersion::new(0)
    );
    assert!(
        store
            .connection()
            .prepare("SELECT fact FROM folded")
            .is_err()
    );

    assert_eq!(
        store.take_over(claim(0, 0)).expect("take over"),
        Takeover::Won
    );
    assert_eq!(
        store.persisted_schema().expect("framework after"),
        SchemaVersion::new(pepa_store::schema().get() + 1)
    );
    assert_eq!(store.app_schema().expect("after"), AppSchemaVersion::new(2));
    assert_eq!(
        store.facts_folded(TEST_INBOX).expect("inbox added"),
        FactNumber::ZERO
    );
    store
        .connection()
        .execute("INSERT INTO folded (fact, note) VALUES (1, 'ok')", [])
        .expect("both app migrations applied");
}

#[test]
fn a_framework_migration_added_later_applies_to_a_file_that_has_app_tables() {
    let (dir, mut store) = service();
    store
        .append(Epoch::ZERO, &[reporting(1, 1)])
        .expect("append");
    fold_through(&mut store, Epoch::ZERO, FactNumber::new(1)).expect("fold");
    drop(store);

    let mut upgraded = open_with_extra(&service_file(&dir));
    assert_eq!(
        upgraded.persisted_schema().expect("schema"),
        pepa_store::schema()
    );
    assert_eq!(
        upgraded.take_over(claim(0, 1)).expect("take over"),
        Takeover::Won
    );
    assert_eq!(
        upgraded.persisted_schema().expect("upgraded schema"),
        SchemaVersion::new(pepa_store::schema().get() + 1)
    );
    assert_eq!(
        upgraded.app_schema().expect("app schema kept"),
        TEST_TABLES.schema()
    );
    let extra: i64 = upgraded
        .connection()
        .query_row("SELECT extra FROM service", [], |row| row.get(0))
        .expect("extra column");
    assert_eq!(extra, 7);
    assert_eq!(
        upgraded.facts_folded(TEST_INBOX).expect("inbox kept"),
        FactNumber::new(1)
    );
    assert_eq!(folded_rows(&upgraded), [1]);
}

/// Checks `store` has the framework's schema of this build, and none of the
/// app's tables or inboxes. `case` names it in a failure.
fn assert_not_migrated(store: &Store, case: &str) {
    assert_eq!(
        store.persisted_schema().expect("schema"),
        pepa_store::schema(),
        "{case}"
    );
    assert_eq!(
        store.app_schema().expect("app schema"),
        AppSchemaVersion::new(0),
        "{case}"
    );
    assert!(
        store
            .connection()
            .prepare("SELECT fact FROM folded")
            .is_err(),
        "{case}"
    );
    let folded = store.facts_folded(TEST_INBOX);
    assert!(
        matches!(folded, Err(Error::UnknownInbox(name)) if name == TEST_INBOX),
        "{case}: {folded:?}"
    );
}

#[test]
fn a_lost_takeover_migrates_nothing() {
    let (_dir, path) = service_file_without_tables();
    let mut candidate = open_with_extra(&path);
    assert_eq!(
        candidate.take_over(claim(9, 0)).expect("lost takeover"),
        Takeover::Lost
    );
    assert_not_migrated(&candidate, "lost takeover");
}

const BROKEN_TABLES: AppTables = AppTables {
    migrations: &[
        "CREATE TABLE folded (fact INTEGER PRIMARY KEY) STRICT;",
        "CREATE TABLE folded (fact INTEGER PRIMARY KEY) STRICT;",
    ],
    inboxes: &[TEST_INBOX],
};

#[test]
fn a_failed_app_migration_in_open_leaves_only_the_frameworks_tables() {
    let dir = scratch();
    let path = service_file(&dir);
    assert!(matches!(
        Store::open(&path, WalCheckpoints::Sqlite, BROKEN_TABLES),
        Err(Error::Sqlite(_))
    ));
    let opened = Store::open(&path, WalCheckpoints::Sqlite, AppTables::NONE).expect("open");
    assert_not_migrated(&opened, "failed open");
}

#[test]
fn a_takeover_whose_framework_or_app_migration_fails_changes_nothing() {
    const BROKEN_EXTRA: &[&str] =
        &["ALTER TABLE snapshots ADD COLUMN taken_at INTEGER NOT NULL DEFAULT 0;"];

    for (broken, extra, tables) in [
        ("framework", BROKEN_EXTRA, TEST_TABLES),
        ("app", EXTRA, BROKEN_TABLES),
    ] {
        let (_dir, path) = service_file_without_tables();
        let mut candidate =
            Store::open_unmigrated_with_extra(&path, WalCheckpoints::Sqlite, extra, tables)
                .expect("open unmigrated");
        let refused = candidate.take_over(claim(0, 0));
        assert!(
            matches!(refused, Err(Error::Sqlite(_))),
            "{broken}: {refused:?}"
        );
        assert_eq!(candidate.head().expect("head"), claim(0, 0), "{broken}");
        assert_not_migrated(&candidate, broken);
    }
}

#[test]
fn a_takeover_adds_a_new_inbox_at_zero_and_keeps_the_others_positions() {
    const SECOND: InboxName = InboxName::new("second");
    const WITH_SECOND: AppTables = AppTables {
        migrations: TEST_TABLES.migrations,
        inboxes: &[TEST_INBOX, SECOND],
    };
    const ONLY_SECOND: AppTables = AppTables {
        migrations: TEST_TABLES.migrations,
        inboxes: &[SECOND],
    };

    let (dir, mut store) = service();
    let path = service_file(&dir);
    store
        .append(Epoch::ZERO, &[reporting(1, 3)])
        .expect("append");
    fold_through(&mut store, Epoch::ZERO, FactNumber::new(2)).expect("fold 2");
    drop(store);

    let mut successor = Store::open_unmigrated(&path, WalCheckpoints::Sqlite, WITH_SECOND)
        .expect("open unmigrated");
    assert_eq!(
        successor.take_over(claim(0, 1)).expect("take over"),
        Takeover::Won
    );
    assert_eq!(
        successor.facts_folded(TEST_INBOX).expect("first kept"),
        FactNumber::new(2)
    );
    assert_eq!(
        successor.facts_folded(SECOND).expect("second at zero"),
        FactNumber::ZERO
    );

    // Dropping an inbox from `AppTables` leaves its existing row alone.
    let later = Store::open(&path, WalCheckpoints::Sqlite, ONLY_SECOND).expect("open later");
    assert_eq!(
        later.facts_folded(TEST_INBOX).expect("old inbox kept"),
        FactNumber::new(2)
    );
    assert_eq!(
        later.facts_folded(SECOND).expect("second kept"),
        FactNumber::ZERO
    );
}
