//! SQLite connection helpers, migration runners and primitive column conversions.

use std::fmt;
use std::path::Path;

use rusqlite::types::{Assign, FromSql, FromSqlError, FromSqlResult, ValueRef};
use rusqlite::{Connection, OpenFlags, ToSql, Transaction, TransactionBehavior};
use serde::Deserialize;

pub use crate::conf::BUSY_TIMEOUT;
use crate::conf::CACHED_STATEMENTS;
use crate::{CallerId, ChangeSeq, Epoch, Freeze, IdempotencyKey, OutOfRange, Seq, Timestamp};

/// Number of migrations applied to a SQLite database, stored in `PRAGMA user_version`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SchemaVersion(i64);

impl SchemaVersion {
    #[must_use]
    pub const fn new(version: i64) -> Self {
        Self(version)
    }

    #[must_use]
    pub const fn get(self) -> i64 {
        self.0
    }
}

impl fmt::Display for SchemaVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Debug)]
pub enum OpenError {
    UnknownSchema(SchemaVersion),
    /// The file's schema is behind this build's, and the caller didn't ask to
    /// migrate it.
    BehindSchema {
        have: SchemaVersion,
        expected: SchemaVersion,
    },
    /// The journal mode SQLite fell back to.
    NotWal(String),
    Sqlite(rusqlite::Error),
}

impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownSchema(version) => write!(f, "unknown schema version {version}"),
            Self::BehindSchema { have, expected } => write!(
                f,
                "database schema is at version {have}, behind this build's {expected}"
            ),
            Self::NotWal(mode) => write!(f, "the database is in {mode} journal mode, not WAL"),
            Self::Sqlite(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for OpenError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Sqlite(e) => Some(e),
            _ => None,
        }
    }
}

impl From<rusqlite::Error> for OpenError {
    fn from(e: rusqlite::Error) -> Self {
        Self::Sqlite(e)
    }
}

/// Who folds the write-ahead log back into the file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WalCheckpoints {
    #[default]
    Sqlite,
    /// Litestream, which backs the file up from the log, so SQLite must
    /// leave it alone.
    Litestream,
}

/// How much of what was committed a power cut may lose.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Durability {
    /// Every commit syncs the write-ahead log, for a file written rarely.
    SyncEveryCommit,
    /// Only a checkpoint syncs, so a commit survives a crash of the process
    /// but a power cut may lose the last ones, for a file written in bursts.
    SyncAtCheckpoint,
}

/// Opens a file in WAL mode at `durability`, and applies the `migrations` it
/// lacks. Migrations are only ever appended to.
///
/// # Errors
///
/// Fails if SQLite does, or if the file has a schema this build doesn't know.
pub fn open(
    path: &Path,
    migrations: &[&str],
    checkpoints: WalCheckpoints,
    durability: Durability,
) -> Result<Connection, OpenError> {
    let mut conn = Connection::open(path)?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    conn.set_prepared_statement_cache_capacity(CACHED_STATEMENTS.get());
    let mode: String =
        conn.pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get(0))?;
    if !mode.eq_ignore_ascii_case("wal") {
        return Err(OpenError::NotWal(mode));
    }
    configure_writes(&conn, checkpoints, durability)?;
    migrate(&mut conn, migrations)?;
    Ok(conn)
}

/// Opens an existing file in WAL mode at `durability` without creating or
/// migrating it.
///
/// # Errors
///
/// Fails if the file doesn't exist or SQLite fails, if it isn't in WAL mode,
/// or if its schema is behind or ahead of `migrations`.
pub fn open_existing(
    path: &Path,
    migrations: &[&str],
    checkpoints: WalCheckpoints,
    durability: Durability,
) -> Result<Connection, OpenError> {
    let expected = SchemaVersion::new(i64::try_from(migrations.len()).unwrap_or(i64::MAX));
    open_unmigrated(path, migrations, expected, checkpoints, durability)
}

/// Opens an existing file in WAL mode at `durability` without creating or
/// migrating it, accepting any schema from `at_least` up to `migrations` so
/// [`migrate_in`] can apply the rest in a later transaction.
///
/// # Panics
///
/// Panics if `at_least` is negative or exceeds `migrations.len()`.
///
/// # Errors
///
/// Fails if the file doesn't exist or SQLite fails, if it isn't in WAL mode,
/// if its schema is behind `at_least`, or if its schema is ahead of
/// `migrations`.
pub fn open_unmigrated(
    path: &Path,
    migrations: &[&str],
    at_least: SchemaVersion,
    checkpoints: WalCheckpoints,
    durability: Durability,
) -> Result<Connection, OpenError> {
    assert!(
        usize::try_from(at_least.0).is_ok_and(|min| min <= migrations.len()),
        "at_least ({at_least}) must be in 0..={}",
        migrations.len(),
    );
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    conn.set_prepared_statement_cache_capacity(CACHED_STATEMENTS.get());
    let mode: String = conn.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
    if !mode.eq_ignore_ascii_case("wal") {
        return Err(OpenError::NotWal(mode));
    }
    let version: i64 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    match usize::try_from(version) {
        Ok(applied) if applied <= migrations.len() && version >= at_least.0 => {}
        Ok(applied) if applied <= migrations.len() => {
            return Err(OpenError::BehindSchema {
                have: SchemaVersion::new(version),
                expected: at_least,
            });
        }
        _ => return Err(OpenError::UnknownSchema(SchemaVersion::new(version))),
    }
    configure_writes(&conn, checkpoints, durability)?;
    Ok(conn)
}

/// Copies `path` to a new file at `copy` with `VACUUM INTO`, without writing
/// to `path`, and returns the copied snapshot's schema version.
///
/// `VACUUM INTO` writes `copy` in rollback journal mode rather than WAL, so
/// open `copy` with [`open`] before [`open_existing`] or [`open_read_only`].
///
/// # Errors
///
/// Fails if SQLite does, or if `copy` exists or isn't UTF-8.
pub fn copy(path: &Path, copy: &Path) -> Result<SchemaVersion, OpenError> {
    let source = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    source.busy_timeout(BUSY_TIMEOUT)?;
    let into = copy
        .to_str()
        .ok_or_else(|| rusqlite::Error::InvalidPath(copy.to_owned()))?;
    source.execute("VACUUM INTO ?1", [into])?;
    let copied = Connection::open_with_flags(
        copy,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    let version: i64 = copied.pragma_query_value(None, "user_version", |row| row.get(0))?;
    Ok(SchemaVersion::new(version))
}

fn configure_writes(
    conn: &Connection,
    checkpoints: WalCheckpoints,
    durability: Durability,
) -> rusqlite::Result<()> {
    let synchronous = match durability {
        Durability::SyncEveryCommit => "FULL",
        Durability::SyncAtCheckpoint => "NORMAL",
    };
    conn.pragma_update(None, "synchronous", synchronous)?;
    if checkpoints == WalCheckpoints::Litestream {
        conn.pragma_update(None, "wal_autocheckpoint", 0)?;
    }
    Ok(())
}

/// Opens an existing WAL database read-only so reads do not wait on writes.
/// A read-write connection must remain open on the file because a read-only
/// connection cannot create the WAL index.
///
/// # Errors
///
/// Fails if SQLite does, if the file isn't in WAL mode, or if its schema
/// differs from `migrations`.
pub fn open_read_only(path: &Path, migrations: &[&str]) -> Result<Connection, OpenError> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    conn.set_prepared_statement_cache_capacity(CACHED_STATEMENTS.get());
    let mode: String = conn.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
    if !mode.eq_ignore_ascii_case("wal") {
        return Err(OpenError::NotWal(mode));
    }
    let version: i64 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    let expected = SchemaVersion::new(i64::try_from(migrations.len()).unwrap_or(i64::MAX));
    match usize::try_from(version) {
        Ok(applied) if applied == migrations.len() => Ok(conn),
        Ok(applied) if applied < migrations.len() => Err(OpenError::BehindSchema {
            have: SchemaVersion::new(version),
            expected,
        }),
        _ => Err(OpenError::UnknownSchema(SchemaVersion::new(version))),
    }
}

/// Applies the `migrations` the file lacks inside `tx`, so they commit or roll
/// back with the caller's write.
///
/// Start `tx` with [`TransactionBehavior::Immediate`] (or `Exclusive`):
/// upgrading a deferred read transaction to a write lock returns `SQLITE_BUSY`
/// immediately without waiting for [`BUSY_TIMEOUT`].
///
/// # Errors
///
/// Fails if SQLite does, or if the file has a schema ahead of `migrations`.
pub fn migrate_in(tx: &Transaction<'_>, migrations: &[&str]) -> Result<(), OpenError> {
    let mut version: i64 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
    let applied = usize::try_from(version)
        .ok()
        .filter(|&applied| applied <= migrations.len())
        .ok_or(OpenError::UnknownSchema(SchemaVersion::new(version)))?;
    for migration in &migrations[applied..] {
        tx.execute_batch(migration)?;
        version += 1;
        tx.pragma_update(None, "user_version", version)?;
    }
    Ok(())
}

/// Each migration runs in its own transaction, so a failing one leaves the
/// file at the version before it. A file that lacks none is only read, taking
/// no write lock.
fn migrate(conn: &mut Connection, migrations: &[&str]) -> Result<(), OpenError> {
    let version: i64 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if usize::try_from(version).is_ok_and(|applied| applied == migrations.len()) {
        return Ok(());
    }
    loop {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version: i64 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
        let applied = usize::try_from(version)
            .ok()
            .filter(|&applied| applied <= migrations.len())
            .ok_or(OpenError::UnknownSchema(SchemaVersion::new(version)))?;
        let Some(migration) = migrations.get(applied) else {
            return Ok(());
        };
        tx.execute_batch(migration)?;
        tx.pragma_update(None, "user_version", version + 1)?;
        tx.commit()?;
    }
}

fn to_sql(n: u64, assign: Assign<'_>) -> rusqlite::Result<()> {
    let signed = i64::try_from(n)
        .map_err(|_| rusqlite::Error::ToSqlConversionFailure(Box::new(OutOfRange)))?;
    assign.assign_int(signed)
}

fn from_sql<T: TryFrom<u64>>(value: ValueRef<'_>) -> FromSqlResult<T> {
    let n = i64::column_result(value)?;
    u64::try_from(n)
        .ok()
        .and_then(|n| T::try_from(n).ok())
        .ok_or(FromSqlError::OutOfRange(n))
}

impl ToSql for Timestamp {
    fn to_sql(&self, assign: Assign<'_>) -> rusqlite::Result<()> {
        to_sql(self.0, assign)
    }
}

impl FromSql for Timestamp {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        from_sql(value)
    }
}

impl ToSql for CallerId {
    fn to_sql(&self, assign: Assign<'_>) -> rusqlite::Result<()> {
        to_sql(self.0, assign)
    }
}

impl FromSql for CallerId {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        from_sql(value)
    }
}

impl ToSql for ChangeSeq {
    fn to_sql(&self, assign: Assign<'_>) -> rusqlite::Result<()> {
        to_sql(self.0, assign)
    }
}

impl FromSql for ChangeSeq {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        from_sql(value)
    }
}

impl ToSql for Epoch {
    fn to_sql(&self, assign: Assign<'_>) -> rusqlite::Result<()> {
        to_sql(self.get(), assign)
    }
}

impl FromSql for Epoch {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        let n = i64::column_result(value)?;
        u64::try_from(n)
            .map(Self::new)
            .map_err(|_| FromSqlError::OutOfRange(n))
    }
}

impl ToSql for Seq {
    fn to_sql(&self, assign: Assign<'_>) -> rusqlite::Result<()> {
        to_sql(self.get(), assign)
    }
}

impl FromSql for Seq {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        let n = i64::column_result(value)?;
        u64::try_from(n)
            .map(Self::new)
            .map_err(|_| FromSqlError::OutOfRange(n))
    }
}

impl ToSql for Freeze {
    fn to_sql(&self, assign: Assign<'_>) -> rusqlite::Result<()> {
        (*self == Self::Frozen).to_sql(assign)
    }
}

impl FromSql for Freeze {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        Ok(if bool::column_result(value)? {
            Self::Frozen
        } else {
            Self::Unfrozen
        })
    }
}

impl ToSql for IdempotencyKey {
    fn to_sql(&self, assign: Assign<'_>) -> rusqlite::Result<()> {
        self.0.to_sql(assign)
    }
}

impl FromSql for IdempotencyKey {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        let bytes = <[u8; 16]>::column_result(value)?;
        Self::try_from(bytes).map_err(|e| FromSqlError::Other(Box::new(e)))
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use tempfile::TempDir;

    use super::*;

    struct Scratch(TempDir);

    impl Scratch {
        fn new() -> Self {
            Self(tempfile::tempdir().expect("scratch dir"))
        }

        fn db(&self) -> PathBuf {
            self.0.path().join("test.sqlite")
        }
    }

    const V1: &[&str] = &["CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL);"];
    const V3: &[&str] = &[
        "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL);",
        "ALTER TABLE items ADD COLUMN note TEXT NOT NULL DEFAULT '';",
        "CREATE TABLE extras (id INTEGER PRIMARY KEY);",
    ];

    fn open_migrated(path: &Path, migrations: &[&str]) -> Connection {
        open(
            path,
            migrations,
            WalCheckpoints::Sqlite,
            Durability::SyncAtCheckpoint,
        )
        .expect("open")
    }

    /// Creates a file at [`V1`] with one item.
    fn seed_v1(path: &Path) {
        open_migrated(path, V1)
            .execute("INSERT INTO items (id, name) VALUES (1, 'one')", [])
            .expect("insert");
    }

    /// Opens a file at [`V1`] for a build with [`V3`].
    fn open_v1_unmigrated(path: &Path) -> Connection {
        open_unmigrated(
            path,
            V3,
            SchemaVersion::new(1),
            WalCheckpoints::Sqlite,
            Durability::SyncAtCheckpoint,
        )
        .expect("open unmigrated")
    }

    #[test]
    fn rolling_back_migrate_in_rolls_back_ddl_and_user_version() {
        let scratch = Scratch::new();
        let path = scratch.db();
        seed_v1(&path);
        let mut conn = open_v1_unmigrated(&path);
        {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .expect("immediate tx");
            migrate_in(&tx, V3).expect("migrate in tx");
            let in_tx_version: i64 = tx
                .pragma_query_value(None, "user_version", |row| row.get(0))
                .expect("in-tx version");
            assert_eq!(in_tx_version, 3);
        }

        let version: i64 = conn
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .expect("rolled-back version");
        assert_eq!(version, 1);
        assert!(conn.prepare("SELECT note FROM items").is_err());
        assert!(conn.prepare("SELECT id FROM extras").is_err());
    }

    #[test]
    fn connections_opened_before_migrate_in_see_the_committed_schema() {
        let scratch = Scratch::new();
        let path = scratch.db();
        seed_v1(&path);
        let mut writer = open_v1_unmigrated(&path);
        let sibling = open_v1_unmigrated(&path);
        let before: String = sibling
            .prepare_cached("SELECT name FROM items WHERE id = 1")
            .expect("cache query")
            .query_row([], |row| row.get(0))
            .expect("read before");
        assert_eq!(before, "one");

        let tx = writer
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .expect("immediate tx");
        migrate_in(&tx, V3).expect("migrate");
        tx.commit().expect("commit");

        let after: String = sibling
            .prepare_cached("SELECT name FROM items WHERE id = 1")
            .expect("cached query")
            .query_row([], |row| row.get(0))
            .expect("read after");
        assert_eq!(after, "one");
        sibling
            .execute("INSERT INTO extras (id) VALUES (7)", [])
            .expect("write new table on pre-opened sibling");
        let note: String = sibling
            .query_row("SELECT note FROM items WHERE id = 1", [], |row| row.get(0))
            .expect("read new column on pre-opened sibling");
        assert_eq!(note, "");
    }

    #[test]
    fn stored_primitives_read_back_as_written() {
        const VALUES: &[&str] = &[
            "CREATE TABLE vals (ts INTEGER, caller INTEGER, seq INTEGER, epoch INTEGER, log_seq INTEGER, frozen INTEGER, key BLOB);",
        ];

        let scratch = Scratch::new();
        let path = scratch.db();
        let conn = open(
            &path,
            VALUES,
            WalCheckpoints::Litestream,
            Durability::SyncEveryCommit,
        )
        .expect("open");
        let ts = Timestamp::try_from(1234_u64).expect("ts");
        let caller = CallerId::from(9_u32);
        let seq = ChangeSeq::try_from(42_u64).expect("seq");
        let epoch = Epoch::new(7);
        let log_seq = Seq::new(99);
        let key = IdempotencyKey::v7(ts, [3; 10]);
        conn.execute(
            "INSERT INTO vals VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            rusqlite::params![ts, caller, seq, epoch, log_seq, Freeze::Frozen, key],
        )
        .expect("insert");
        assert!(
            conn.execute(
                "INSERT INTO vals VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                rusqlite::params![
                    ts,
                    caller,
                    seq,
                    Epoch::new(u64::MAX),
                    log_seq,
                    Freeze::Unfrozen,
                    key
                ],
            )
            .is_err()
        );
        let got: (
            Timestamp,
            CallerId,
            ChangeSeq,
            Epoch,
            Seq,
            Freeze,
            IdempotencyKey,
        ) = open_read_only(&path, VALUES)
            .expect("read-only")
            .query_row(
                "SELECT ts, caller, seq, epoch, log_seq, frozen, key FROM vals",
                [],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                    ))
                },
            )
            .expect("select");
        assert_eq!(got, (ts, caller, seq, epoch, log_seq, Freeze::Frozen, key));
    }

    #[test]
    fn a_file_at_this_builds_schema_opens_without_migrating_and_one_behind_it_is_refused() {
        let scratch = Scratch::new();
        let path = scratch.db();
        let _writer = open_migrated(&path, V1);
        open_read_only(&path, V1).expect("read-only");
        assert!(matches!(
            open_read_only(&path, V3),
            Err(OpenError::BehindSchema {
                have,
                expected,
            }) if have == SchemaVersion::new(1) && expected == SchemaVersion::new(3)
        ));
        let existing = |migrations| {
            open_existing(
                &path,
                migrations,
                WalCheckpoints::Sqlite,
                Durability::SyncAtCheckpoint,
            )
        };
        existing(V1).expect("existing");
        assert!(matches!(existing(V3), Err(OpenError::BehindSchema { .. })));
    }

    fn pragma(conn: &Connection, name: &str) -> i64 {
        conn.pragma_query_value(None, name, |row| row.get(0))
            .expect("pragma")
    }

    #[test]
    fn each_durability_sets_how_often_sqlite_syncs() {
        for (durability, synchronous) in [
            (Durability::SyncEveryCommit, 2),
            (Durability::SyncAtCheckpoint, 1),
        ] {
            let scratch = Scratch::new();
            let conn = open(&scratch.db(), V1, WalCheckpoints::Sqlite, durability).expect("open");
            assert_eq!(pragma(&conn, "synchronous"), synchronous, "{durability:?}");
        }
    }

    #[test]
    fn only_litestream_turns_sqlites_checkpoints_off() {
        for (checkpoints, pages) in [
            (WalCheckpoints::Sqlite, 1000),
            (WalCheckpoints::Litestream, 0),
        ] {
            let scratch = Scratch::new();
            let conn =
                open(&scratch.db(), V1, checkpoints, Durability::SyncAtCheckpoint).expect("open");
            assert_eq!(
                pragma(&conn, "wal_autocheckpoint"),
                pages,
                "{checkpoints:?}"
            );
        }
    }

    #[test]
    fn a_copy_has_the_schema_and_rows_of_the_original() {
        let scratch = Scratch::new();
        seed_v1(&scratch.db());
        let copied = scratch.0.path().join("copied.sqlite");
        assert_eq!(
            copy(&scratch.db(), &copied).expect("copy"),
            SchemaVersion::new(1)
        );
        let name: String = Connection::open_with_flags(&copied, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .expect("open the copy")
            .query_row("SELECT name FROM items WHERE id = 1", [], |row| row.get(0))
            .expect("read the copy");
        assert_eq!(name, "one");
    }

    #[test]
    fn only_an_error_of_sqlites_has_a_source() {
        use std::error::Error as _;

        assert!(OpenError::NotWal("memory".to_owned()).source().is_none());
        assert!(
            OpenError::from(rusqlite::Error::InvalidQuery)
                .source()
                .is_some()
        );
    }
}
