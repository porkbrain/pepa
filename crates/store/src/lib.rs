#![doc = include_str!("../README.md")]

use std::borrow::Cow;
use std::fmt;
use std::path::Path;
use std::thread;

use pepa_primitives::sqlite::{self, Durability, OpenError};
pub use pepa_primitives::sqlite::{SchemaVersion, WalCheckpoints};
use pepa_primitives::{CallerId, ChangeSeq, Claim, Epoch, IdempotencyKey, Limit, Seq, Timestamp};
pub use rusqlite;
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

use crate::conf::{DROPPED_AT_ONCE, KEPT_SNAPSHOTS, RESTS_BETWEEN_DROPS};

mod conf;

/// Only ever appended to. Because [`Store::restore`] and
/// [`Store::snapshot_taken_at`] run before [`Store::take_over`] migrates, they
/// must keep reading schemas back to [`OLDEST_SCHEMA`].
const MIGRATIONS: &[&str] = &[include_str!("../migrations/0001-create.sql")];

/// The oldest framework schema [`Store::open_unmigrated`] and
/// [`Store::open_copy`] accept before migrating to [`schema`].
const OLDEST_SCHEMA: SchemaVersion = SchemaVersion::new(1);

/// The schema this build migrates a store to.
#[must_use]
#[expect(clippy::missing_panics_doc, reason = "a few migrations")]
pub fn schema() -> SchemaVersion {
    SchemaVersion::new(i64::try_from(MIGRATIONS.len()).expect("a few"))
}

/// The oldest framework schema this build opens unmigrated or copies.
#[must_use]
pub const fn oldest_schema() -> SchemaVersion {
    OLDEST_SCHEMA
}

/// Creates a store file with the first migration's tables, marked as being at
/// `version`, for tests of a build meeting a schema it is ahead of or behind.
/// Nothing may be at `path` yet.
///
/// # Errors
///
/// Fails if SQLite does, or if a file at `path` isn't a store this build can
/// open.
#[cfg(feature = "testing")]
pub fn create_marked_as(path: &Path, version: SchemaVersion) -> Result<()> {
    let conn = sqlite::open(
        path,
        &MIGRATIONS[..1],
        WalCheckpoints::Sqlite,
        Durability::SyncAtCheckpoint,
    )?;
    conn.pragma_update(None, "user_version", version.get())?;
    Ok(())
}

/// Number of app migrations applied, persisted in `service.app_schema`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AppSchemaVersion(i64);

impl AppSchemaVersion {
    #[must_use]
    pub const fn new(version: i64) -> Self {
        Self(version)
    }

    #[must_use]
    pub const fn get(self) -> i64 {
        self.0
    }
}

impl fmt::Display for AppSchemaVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// The tables and inboxes an app stores beside the framework's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppTables {
    pub migrations: &'static [&'static str],
    pub inboxes: &'static [InboxName],
}

impl AppTables {
    pub const NONE: Self = Self {
        migrations: &[],
        inboxes: &[],
    };

    /// The app schema version this description migrates a store to.
    #[must_use]
    #[expect(clippy::missing_panics_doc, reason = "a few migrations")]
    pub fn schema(self) -> AppSchemaVersion {
        AppSchemaVersion::new(i64::try_from(self.migrations.len()).expect("a few"))
    }
}

/// A count of stored facts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FactCount(u64);

impl FactCount {
    pub const ZERO: Self = Self(0);

    #[must_use]
    pub const fn new(count: u64) -> Self {
        Self(count)
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Where [`Store::fold`] moves an inbox's fold position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FoldArgs {
    pub epoch: Epoch,
    pub inbox: InboxName,
    /// The last fact folded when the inbox read the facts it folded.
    pub after: FactNumber,
    /// The last fact folded into this write.
    pub through: FactNumber,
}

/// A day, in the milliseconds timestamps are stored in.
const DAY_MILLIS: u64 = 24 * 60 * 60 * 1000;
const LOG_AFTER: &str = "SELECT seq, applied_at, caller_id, idempotency_key, change_seq,
                         command, result FROM command_log WHERE seq > ?1 ORDER BY seq";
const LOG_AFTER_LIMITED: &str = "SELECT seq, applied_at, caller_id, idempotency_key, change_seq,
                                 command, result FROM command_log WHERE seq > ?1 ORDER BY seq
                                 LIMIT ?2";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("the epoch has moved on")]
    EpochLost,
    #[error("snapshot at {at} is ahead of the log head {head}")]
    AheadOfLog { at: Seq, head: Seq },
    #[error("snapshot at {at} is behind the newest snapshot at {newest}")]
    BehindSnapshot { at: Seq, newest: Seq },
    #[error("{0:?} is already logged")]
    Duplicate(Origin),
    #[error("the facts after {after} up to {through} aren't the next to fold")]
    FoldOutOfOrder {
        after: FactNumber,
        through: FactNumber,
    },
    #[error("unknown inbox {0}")]
    UnknownInbox(InboxName),
    #[error("no snapshot {0:?}")]
    NoSnapshot(Option<Seq>),
    #[error("corrupt command log: expected {expected}, found {found:?}")]
    CorruptLog { expected: Seq, found: Option<Seq> },
    #[error("unknown schema version {0}")]
    UnknownSchema(SchemaVersion),
    #[error("database schema is at version {have}, behind this build's {expected}")]
    BehindSchema {
        have: SchemaVersion,
        expected: SchemaVersion,
    },
    #[error("unknown app schema version {0}")]
    UnknownAppSchema(AppSchemaVersion),
    #[error("app schema is at version {have}, behind this build's {expected}")]
    BehindAppSchema {
        have: AppSchemaVersion,
        expected: AppSchemaVersion,
    },
    #[error("the database is in {0} journal mode, not WAL")]
    NotWal(String),
    #[error("the snapshot is stored, and dropping old ones failed: {0}")]
    Retention(Box<Error>),
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
}

impl From<OpenError> for Error {
    fn from(e: OpenError) -> Self {
        match e {
            OpenError::UnknownSchema(version) => Self::UnknownSchema(version),
            OpenError::BehindSchema { have, expected } => Self::BehindSchema { have, expected },
            OpenError::NotWal(mode) => Self::NotWal(mode),
            OpenError::Sqlite(e) => Self::Sqlite(e),
        }
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    pub applied_at: Timestamp,
    pub origin: Origin,
    pub command: Vec<u8>,
    pub result: Vec<u8>,
    /// Facts emitted with the entry. Empty when read back from `command_log`;
    /// [`Store::facts_after`] reads stored facts separately.
    pub facts: Vec<Fact>,
}

/// Fact payload emitted for one caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fact {
    pub caller_id: CallerId,
    pub data: Vec<u8>,
}

/// An inbox's name in the store's `inboxes` table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct InboxName(&'static str);

impl InboxName {
    #[must_use]
    pub const fn new(name: &'static str) -> Self {
        Self(name)
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        self.0
    }
}

impl fmt::Display for InboxName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

/// Monotonic fact sequence number across the service, starting at 1.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FactNumber(u64);

impl FactNumber {
    /// Before the first.
    pub const ZERO: Self = Self(0);

    #[must_use]
    pub const fn new(number: u64) -> Self {
        Self(number)
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for FactNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// A fact as stored: its number, and the log entry that reported it, which
/// may be dropped before the fact is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredFact {
    pub number: FactNumber,
    pub seq: Seq,
    pub fact: Fact,
}

/// Where the log and its facts end, as one read sees them. A fact reported
/// since the last entry, which the next one stores, takes the number after
/// `facts` plus its place in line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Heads {
    pub log: Seq,
    pub facts: FactNumber,
}

/// Where a logged entry came from. Each is logged at most once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    Caller {
        caller: CallerId,
        key: IdempotencyKey,
    },
    /// An outside change, numbered in order.
    Change(ChangeSeq),
}

/// Sentinel `caller_id` stored for [`Origin::Change`] rows alongside non-UUIDv7
/// 16-byte keys that cannot collide with caller command keys.
const NO_CALLER: CallerId = CallerId::new(0).expect("0 is a caller id");

impl Origin {
    /// `(caller_id, idempotency_key)` columns, unique together in `command_log`.
    fn columns(self) -> (CallerId, [u8; 16]) {
        match self {
            Self::Caller { caller, key } => (caller, key.into()),
            Self::Change(seq) => (NO_CALLER, u128::from(seq.get()).to_be_bytes()),
        }
    }

    fn change_seq(self) -> Option<ChangeSeq> {
        match self {
            Self::Caller { .. } => None,
            Self::Change(seq) => Some(seq),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Restore {
    pub epoch: Epoch,
    pub snapshot: Seq,
    pub data: Vec<u8>,
    /// Entries after the snapshot, in order.
    pub tail: Vec<LogEntry>,
}

/// A stored snapshot and the store's head as of the same read, without loading
/// the log tail.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredSnapshot {
    pub epoch: Epoch,
    pub snapshot: Seq,
    pub data: Vec<u8>,
    pub log_head: Seq,
}

/// A command log entry as stored, paired with its [`Seq`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredEntry {
    pub seq: Seq,
    pub entry: LogEntry,
}

/// A bounded page of command log entries and the store's [`Claim`] as of the
/// same read transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogPage {
    pub head: Claim,
    pub entries: Vec<StoredEntry>,
}

#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Takeover {
    Won,
    /// The claim is stale.
    Lost,
}

#[derive(Debug, Clone, Copy)]
pub struct WriteSnapshotArgs<'a> {
    pub epoch: Epoch,
    /// The log position the state in `data` covers.
    pub at: Seq,
    pub data: &'a [u8],
    pub taken_at: Timestamp,
    /// Log entries applied before it may go once a kept snapshot covers
    /// them, and so may snapshots taken before it, but for the newest few.
    pub keep_log_from: Timestamp,
}

#[derive(Debug)]
pub struct Store {
    conn: Connection,
    migrations: Cow<'static, [&'static str]>,
    tables: AppTables,
}

impl Store {
    /// Opens the service's database, creating or migrating the framework's and
    /// `tables`'s schemas and adding any missing inbox rows.
    ///
    /// # Errors
    ///
    /// Fails if SQLite does, or if the file has a framework or app schema this
    /// build doesn't know.
    pub fn open(path: &Path, checkpoints: WalCheckpoints, tables: AppTables) -> Result<Self> {
        let mut conn = sqlite::open(path, MIGRATIONS, checkpoints, Durability::SyncAtCheckpoint)?;
        ensure_app_tables(&mut conn, tables)?;
        Ok(Self {
            conn,
            migrations: Cow::Borrowed(MIGRATIONS),
            tables,
        })
    }

    /// Opens an existing service database at this build's framework and app
    /// schemas without creating or migrating it, for connections opened after
    /// [`Store::take_over`].
    ///
    /// # Errors
    ///
    /// Fails if the file doesn't exist or SQLite fails, if it isn't in WAL
    /// mode, or if its framework or app schema is behind or ahead of this
    /// build's.
    pub fn open_existing(
        path: &Path,
        checkpoints: WalCheckpoints,
        tables: AppTables,
    ) -> Result<Self> {
        let conn =
            sqlite::open_existing(path, MIGRATIONS, checkpoints, Durability::SyncAtCheckpoint)?;
        check_app_schema_exact(&conn, tables)?;
        Ok(Self {
            conn,
            migrations: Cow::Borrowed(MIGRATIONS),
            tables,
        })
    }

    /// Opens an existing service database without creating or migrating it, so
    /// any pending framework or app migrations run only when
    /// [`Store::take_over`] wins.
    ///
    /// # Errors
    ///
    /// Fails if the file doesn't exist or SQLite fails, if it isn't in WAL
    /// mode, if its framework schema is behind [`oldest_schema`] or ahead of
    /// [`schema`], or if its app schema is ahead of `tables`.
    pub fn open_unmigrated(
        path: &Path,
        checkpoints: WalCheckpoints,
        tables: AppTables,
    ) -> Result<Self> {
        let conn = sqlite::open_unmigrated(
            path,
            MIGRATIONS,
            OLDEST_SCHEMA,
            checkpoints,
            Durability::SyncAtCheckpoint,
        )?;
        check_app_schema_not_ahead(&conn, tables)?;
        Ok(Self {
            conn,
            migrations: Cow::Borrowed(MIGRATIONS),
            tables,
        })
    }

    /// Opens as [`Store::open_unmigrated`] does for a build with `extra`
    /// migrations appended after [`schema`].
    ///
    /// # Errors
    ///
    /// As [`Store::open_unmigrated`].
    #[cfg(feature = "testing")]
    pub fn open_unmigrated_with_extra(
        path: &Path,
        checkpoints: WalCheckpoints,
        extra: &[&'static str],
        tables: AppTables,
    ) -> Result<Self> {
        let mut migrations = MIGRATIONS.to_vec();
        migrations.extend_from_slice(extra);
        let conn = sqlite::open_unmigrated(
            path,
            &migrations,
            OLDEST_SCHEMA,
            checkpoints,
            Durability::SyncAtCheckpoint,
        )?;
        check_app_schema_not_ahead(&conn, tables)?;
        Ok(Self {
            conn,
            migrations: Cow::Owned(migrations),
            tables,
        })
    }

    /// The schema version currently persisted in `PRAGMA user_version`.
    ///
    /// # Errors
    ///
    /// Fails if SQLite does.
    #[cfg(feature = "testing")]
    pub fn persisted_schema(&self) -> Result<SchemaVersion> {
        Ok(self
            .conn
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .map(SchemaVersion::new)?)
    }

    /// The app schema version currently persisted in `service.app_schema`.
    ///
    /// # Errors
    ///
    /// Fails if SQLite does.
    pub fn app_schema(&self) -> Result<AppSchemaVersion> {
        Ok(app_schema_of(&self.conn)?)
    }

    /// The underlying connection for an app's reads on its own tables.
    /// Writes go through [`Store::fold`] and [`Store::write_owned`].
    #[must_use]
    pub fn connection(&self) -> &Connection {
        &self.conn
    }

    /// Copies the database at `path` to a new file at `copy`, without writing
    /// to `path`, and opens the copy with SQLite's checkpoints, applying any
    /// pending framework or `tables` migrations on the copy while refusing a
    /// framework schema behind [`oldest_schema`]. A check then sees the service
    /// as a cold start would, while the service runs.
    ///
    /// # Errors
    ///
    /// Fails if SQLite does, if `copy` exists or isn't UTF-8, if the file's
    /// framework schema is behind [`oldest_schema`] or ahead of [`schema`], or
    /// if its app schema is ahead of `tables`.
    pub fn open_copy(path: &Path, copy: &Path, tables: AppTables) -> Result<Self> {
        let have = sqlite::copy(path, copy)?;
        let expected = OLDEST_SCHEMA;
        if (SchemaVersion::new(0)..expected).contains(&have) {
            return Err(Error::BehindSchema { have, expected });
        }
        Self::open(copy, WalCheckpoints::Sqlite, tables)
    }

    /// # Errors
    ///
    /// Fails if SQLite does.
    pub fn head(&self) -> Result<Claim> {
        Ok(head(&self.conn)?)
    }

    /// # Errors
    ///
    /// Fails if SQLite does.
    pub fn heads(&self) -> Result<Heads> {
        Ok(self
            .conn
            .prepare_cached("SELECT log_head, fact_head FROM service")?
            .query_row([], |row| {
                Ok(Heads {
                    log: Seq::new(row.get(0)?),
                    facts: FactNumber(row.get(1)?),
                })
            })?)
    }

    /// Runs `work` in one read-only WAL snapshot transaction after verifying
    /// `epoch` still owns the service.
    ///
    /// Every read in `work` sees one consistent pre-takeover commit without
    /// taking a write lock, so an in-flight reader cannot observe torn writes
    /// or newer-version rows committed by a successor.
    ///
    /// # Errors
    ///
    /// [`Error::EpochLost`] if `epoch` no longer owns the service, or any error
    /// from SQLite or `work`.
    pub fn read_owned<T, E: From<Error>>(
        &self,
        epoch: Epoch,
        work: impl FnOnce(&Self) -> Result<T, E>,
    ) -> Result<T, E> {
        let tx = self.conn.unchecked_transaction().map_err(Error::from)?;
        owned_head(&tx, epoch).map_err(E::from)?;
        let done = work(self)?;
        tx.commit().map_err(Error::from)?;
        Ok(done)
    }

    /// The takeover compare-and-set, applying any pending migrations in the
    /// same immediate transaction when the claim wins.
    ///
    /// # Errors
    ///
    /// Fails if SQLite does, or if a pending migration fails (rolling back the
    /// epoch change with it). When committing fails, the outcome is unknown.
    pub fn take_over(&mut self, claim: Claim) -> Result<Takeover> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let changed = tx.execute(
            "UPDATE service SET epoch = epoch + 1 WHERE epoch = ?1 AND log_head = ?2",
            params![claim.epoch.get(), claim.log_head.get()],
        )?;
        if changed == 0 {
            return Ok(Takeover::Lost);
        }
        sqlite::migrate_in(&tx, &self.migrations)?;
        migrate_app_in(&tx, self.tables)?;
        tx.commit()?;
        Ok(Takeover::Won)
    }

    /// The last fact `inbox` folded, zero before the first.
    ///
    /// # Errors
    ///
    /// [`Error::UnknownInbox`] if the store has no such inbox, or if SQLite
    /// fails.
    pub fn facts_folded(&self, inbox: InboxName) -> Result<FactNumber> {
        facts_folded_in(&self.conn, inbox)
    }

    /// Stored facts not yet folded by the inbox furthest behind, or zero when
    /// the store has no inbox.
    ///
    /// # Errors
    ///
    /// Fails if SQLite does.
    pub fn unfolded_facts(&self) -> Result<FactCount> {
        Ok(self
            .conn
            .prepare_cached(
                "SELECT CASE
                     WHEN min_folded IS NULL THEN 0
                     ELSE MAX(0, service.fact_head - min_folded)
                 END
                 FROM service, (SELECT MIN(facts_folded) AS min_folded FROM inboxes)",
            )?
            .query_row([], |row| row.get(0).map(FactCount))?)
    }

    /// First `at_most` facts after `after`, in order, closing the read before
    /// returning so folding and checkpoints can proceed between pages.
    ///
    /// # Errors
    ///
    /// Fails if SQLite does.
    pub fn facts_after(&self, after: FactNumber, at_most: Limit) -> Result<Vec<StoredFact>> {
        Ok(self
            .conn
            .prepare_cached(
                "SELECT number, seq, caller_id, data FROM facts WHERE number > ?1
                 ORDER BY number LIMIT ?2",
            )?
            .query_map(params![after.get(), at_most.get()], stored_fact)?
            .collect::<rusqlite::Result<_>>()?)
    }

    /// Checks `args.epoch`, moves `args.inbox`'s fold position from
    /// `args.after` to `args.through`, runs `write`, and commits, all in one
    /// immediate transaction. An error from `write` rolls all of it back.
    ///
    /// # Errors
    ///
    /// [`Error::EpochLost`] if `args.epoch` no longer owns the service,
    /// [`Error::UnknownInbox`] if `args.inbox` has no row,
    /// [`Error::FoldOutOfOrder`] unless `args.after` is its position and
    /// `args.through` is between it and `fact_head`, or any error from SQLite
    /// or `write`.
    pub fn fold<E: From<Error>>(
        &mut self,
        args: FoldArgs,
        write: impl FnOnce(&Transaction<'_>) -> Result<(), E>,
    ) -> Result<(), E> {
        let FoldArgs {
            epoch,
            inbox,
            after,
            through,
        } = args;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(Error::from)?;
        owned_head(&tx, epoch).map_err(E::from)?;
        let current = facts_folded_in(&tx, inbox).map_err(E::from)?;
        let fact_head = tx
            .prepare_cached("SELECT fact_head FROM service")
            .map_err(Error::from)?
            .query_row([], |row| row.get(0).map(FactNumber))
            .map_err(Error::from)?;
        if current != after || through < after || through > fact_head {
            return Err(Error::FoldOutOfOrder { after, through }.into());
        }
        tx.prepare_cached("UPDATE inboxes SET facts_folded = ?2 WHERE name = ?1")
            .map_err(Error::from)?
            .execute(params![inbox.as_str(), through.get()])
            .map_err(Error::from)?;
        write(&tx)?;
        tx.commit().map_err(Error::from)?;
        Ok(())
    }

    /// Runs `write` in one immediate transaction after checking `epoch` still
    /// owns the service.
    ///
    /// # Errors
    ///
    /// [`Error::EpochLost`] if `epoch` no longer owns the service, or any error
    /// from SQLite or `write`.
    pub fn write_owned<T, E: From<Error>>(
        &mut self,
        epoch: Epoch,
        write: impl FnOnce(&Transaction<'_>) -> Result<T, E>,
    ) -> Result<T, E> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(Error::from)?;
        owned_head(&tx, epoch).map_err(E::from)?;
        let done = write(&tx)?;
        tx.commit().map_err(Error::from)?;
        Ok(done)
    }

    /// Appends a batch with its facts and returns the new log head.
    ///
    /// # Errors
    ///
    /// [`Error::EpochLost`] if `epoch` no longer owns the service, and
    /// [`Error::Duplicate`] if an entry's origin is already logged, also
    /// earlier in the batch. Nothing is written then.
    pub fn append(&mut self, epoch: Epoch, entries: &[LogEntry]) -> Result<Seq> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let head = owned_head(&tx, epoch)?;
        let mut seq = head.get();
        let mut number: u64 = tx
            .prepare_cached("SELECT fact_head FROM service")?
            .query_row([], |row| row.get(0))?;
        {
            let mut insert_fact = tx.prepare_cached(
                "INSERT INTO facts (number, seq, caller_id, data) VALUES (?1, ?2, ?3, ?4)",
            )?;
            let mut insert = tx.prepare_cached(
                "INSERT INTO command_log
                 (seq, applied_at, caller_id, idempotency_key, change_seq, command, result)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            )?;
            for entry in entries {
                let (caller_id, key) = entry.origin.columns();
                seq += 1;
                let inserted = insert.execute(params![
                    seq,
                    entry.applied_at,
                    caller_id,
                    key,
                    entry.origin.change_seq(),
                    entry.command,
                    entry.result,
                ]);
                match inserted {
                    // The origin's UNIQUE index: the only one an insert at
                    // the next seq can break.
                    Err(rusqlite::Error::SqliteFailure(e, _))
                        if e.extended_code.get() == rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE =>
                    {
                        return Err(Error::Duplicate(entry.origin));
                    }
                    inserted => inserted?,
                };
                for Fact { caller_id, data } in &entry.facts {
                    number += 1;
                    insert_fact.execute(params![number, seq, caller_id, data])?;
                }
            }
        }
        tx.prepare_cached("UPDATE service SET log_head = ?1, fact_head = ?2")?
            .execute(params![seq, number])?;
        tx.commit()?;
        Ok(Seq::new(seq))
    }

    /// Stores a snapshot at `at` (replacing an existing snapshot at `at` only
    /// when its bytes differ), then drops expired snapshots, facts and log
    /// entries.
    ///
    /// # Errors
    ///
    /// [`Error::EpochLost`] if `epoch` no longer owns the service,
    /// [`Error::AheadOfLog`] if `at` is past the log head,
    /// [`Error::BehindSnapshot`] if it is before the newest snapshot, and
    /// [`Error::Retention`] if only the dropping failed.
    pub fn write_snapshot(&mut self, args: WriteSnapshotArgs<'_>) -> Result<()> {
        let WriteSnapshotArgs {
            epoch,
            at,
            data,
            taken_at,
            keep_log_from,
        } = args;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let head = owned_head(&tx, epoch)?;
        if at > head {
            return Err(Error::AheadOfLog { at, head });
        }
        let newest: Option<u64> =
            tx.query_row("SELECT MAX(seq) FROM snapshots", [], |row| row.get(0))?;
        if let Some(newest) = newest
            && at.get() < newest
        {
            return Err(Error::BehindSnapshot {
                at,
                newest: Seq::new(newest),
            });
        }
        // Leave an identical snapshot and its original `taken_at` intact, while
        // allowing an upgraded or corrected snapshot to replace differing bytes
        // at the same sequence.
        tx.execute(
            "INSERT INTO snapshots (seq, data, taken_at) VALUES (?1, ?2, ?3)
             ON CONFLICT(seq) DO UPDATE SET data = excluded.data, taken_at = excluded.taken_at
             WHERE data != excluded.data",
            params![at.get(), data, taken_at],
        )?;
        tx.commit()?;
        self.keep(epoch, keep_log_from)
            .map_err(|e| Error::Retention(Box::new(e)))
    }

    /// Drops the snapshots and log entries a write leaves behind. Each step
    /// is its own short transaction, so an append waiting for the write lock
    /// never waits for a large scan or deletion.
    fn keep(&mut self, epoch: Epoch, keep_log_from: Timestamp) -> Result<()> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let head = owned_head(&tx, epoch)?;
        tx.execute(
            "DELETE FROM snapshots
             WHERE seq NOT IN (SELECT seq FROM snapshots ORDER BY seq DESC LIMIT ?1)
             AND seq NOT IN (SELECT MIN(seq) FROM snapshots WHERE taken_at >= ?2
                             GROUP BY taken_at / ?3)",
            params![KEPT_SNAPSHOTS.get(), keep_log_from, DAY_MILLIS],
        )?;
        let oldest_snapshot: Option<u64> =
            tx.query_row("SELECT MIN(seq) FROM snapshots", [], |row| row.get(0))?;
        tx.commit()?;
        let Some(oldest_snapshot) = oldest_snapshot else {
            return Ok(());
        };
        // Scan for the first retained log entry outside the write transaction.
        let first_kept: Option<u64> = self
            .conn
            .query_row(
                "SELECT seq FROM command_log
                 WHERE seq <= ?1 AND applied_at >= ?2
                 ORDER BY seq LIMIT 1",
                params![oldest_snapshot, keep_log_from],
                |row| row.get(0),
            )
            .optional()?;
        let last_dropped = match first_kept {
            Some(seq) => oldest_snapshot.min(seq.saturating_sub(1)),
            None => oldest_snapshot.min(head.get()),
        };
        if last_dropped == 0 {
            return Ok(());
        }
        self.drop_facts_through(epoch, Seq::new(last_dropped))?;
        self.drop_in_steps(
            epoch,
            "DELETE FROM command_log WHERE seq IN
                 (SELECT seq FROM command_log WHERE seq <= ?1 ORDER BY seq LIMIT ?2)",
            params![last_dropped, DROPPED_AT_ONCE.get()],
        )
    }

    /// Drops the folded facts of every entry up to `seq`. One not yet folded
    /// by every inbox stays, and outlives its entry until a later cleanup;
    /// with no inbox, every fact of the dropped entries goes. In steps of so
    /// many facts, not entries, as one entry after a quiet spell may report
    /// any number of them.
    fn drop_facts_through(&mut self, epoch: Epoch, seq: Seq) -> Result<()> {
        // Numbers rise with entries, so the facts to drop are the oldest.
        // With none to keep yet, those appended meanwhile start past the cap
        // (the slowest inbox's position, or `fact_head` with no inbox), and
        // no step scans them.
        let first_kept: u64 = self.conn.query_row(
            "WITH cap(n) AS (
                 SELECT COALESCE((SELECT MIN(facts_folded) FROM inboxes), fact_head)
                 FROM service
             )
             SELECT COALESCE(
                 (SELECT number FROM facts, cap WHERE seq > ?1 AND number <= cap.n
                  ORDER BY number LIMIT 1),
                 (SELECT n + 1 FROM cap))",
            params![seq.get()],
            |row| row.get(0),
        )?;
        self.drop_in_steps(
            epoch,
            "DELETE FROM facts WHERE number IN
                 (SELECT number FROM facts WHERE seq <= ?1 AND number < ?2
                  ORDER BY number LIMIT ?3)",
            params![seq.get(), first_kept, DROPPED_AT_ONCE.get()],
        )
    }

    /// Runs `delete`, which drops at most [`DROPPED_AT_ONCE`] rows, until
    /// none are left, each time in a transaction of its own and with a rest
    /// before the next, in which a waiting append gets its turn.
    fn drop_in_steps(
        &mut self,
        epoch: Epoch,
        delete: &str,
        params: &[&dyn rusqlite::ToSql],
    ) -> Result<()> {
        loop {
            let tx = self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            owned_head(&tx, epoch)?;
            let dropped = tx.prepare_cached(delete)?.execute(params)?;
            tx.commit()?;
            if dropped < DROPPED_AT_ONCE.get() {
                return Ok(());
            }
            thread::sleep(RESTS_BETWEEN_DROPS);
        }
    }

    /// Opens a read transaction when not already inside one
    /// ([`Store::read_owned`] or [`ReadOnlyStore::snapshot`]), so an outer
    /// snapshot is reused rather than nesting `BEGIN`.
    fn read_transaction(&self) -> Result<Option<rusqlite::Transaction<'_>>> {
        Ok(self
            .conn
            .is_autocommit()
            .then(|| self.conn.unchecked_transaction())
            .transpose()?)
    }

    /// Hands `each` the facts after `after`, in order, one at a time.
    /// Stops at the first error.
    ///
    /// Holds one read transaction for the whole scan, which blocks `WAL`
    /// checkpoints on a live store; use [`Self::open_copy`] or
    /// [`Self::facts_after`] when scanning a running service's store.
    ///
    /// # Errors
    ///
    /// Fails if SQLite or `each` does.
    pub fn for_each_fact<E: From<Error>>(
        &self,
        after: FactNumber,
        mut each: impl FnMut(StoredFact) -> Result<(), E>,
    ) -> Result<(), E> {
        let _tx = self.read_transaction()?;
        let mut statement = self
            .conn
            .prepare(
                "SELECT number, seq, caller_id, data FROM facts WHERE number > ?1 ORDER BY number",
            )
            .map_err(Error::from)?;
        let rows = statement
            .query_map(params![after.0], stored_fact)
            .map_err(Error::from)?;
        for row in rows {
            each(row.map_err(Error::from)?)?;
        }
        Ok(())
    }

    /// Hands `each` the log entries after `after`, in order, one at a time,
    /// so the whole log is never in memory. Stops at the first error.
    ///
    /// Holds one read transaction for the whole scan, which blocks `WAL`
    /// checkpoints on a live store; use [`Self::open_copy`] or
    /// [`Self::entries_after`] when scanning a running service's store.
    ///
    /// # Errors
    ///
    /// Fails if SQLite or `each` does.
    pub fn for_each_entry<E: From<Error>>(
        &self,
        after: Seq,
        mut each: impl FnMut(Seq, LogEntry) -> Result<(), E>,
    ) -> Result<(), E> {
        let _tx = self.read_transaction()?;
        let mut statement = self.conn.prepare(LOG_AFTER).map_err(Error::from)?;
        let rows = statement
            .query_map(params![after.get()], seq_and_entry)
            .map_err(Error::from)?;
        for row in rows {
            let (seq, entry) = row.map_err(Error::from)?;
            each(seq, entry)?;
        }
        Ok(())
    }

    /// The first log entries after `after`, in order, paired with the store's
    /// [`Claim`] from the same read transaction. Leaves no read open once it
    /// returns, so replaying the batch doesn't hold back checkpoints.
    ///
    /// # Errors
    ///
    /// Fails if SQLite does.
    pub fn entries_after(&self, after: Seq, at_most: Limit) -> Result<LogPage> {
        let _tx = self.read_transaction()?;
        let head = head(&self.conn)?;
        let entries = self
            .conn
            .prepare_cached(LOG_AFTER_LIMITED)?
            .query_map(params![after.get(), at_most.get()], |row| {
                let (seq, entry) = seq_and_entry(row)?;
                Ok(StoredEntry { seq, entry })
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(LogPage { head, entries })
    }

    /// When the snapshot at `at` was taken, or `None` when there is none.
    ///
    /// # Errors
    ///
    /// Fails if SQLite does.
    pub fn snapshot_taken_at(&self, at: Seq) -> Result<Option<Timestamp>> {
        Ok(self
            .conn
            .query_row(
                "SELECT taken_at FROM snapshots WHERE seq = ?1",
                params![at.get()],
                |row| row.get(0),
            )
            .optional()?)
    }

    fn query_snapshot(&self, at: Option<Seq>) -> Result<(Seq, Vec<u8>)> {
        let row = match at {
            Some(seq) => self
                .conn
                .prepare_cached("SELECT seq, data FROM snapshots WHERE seq = ?1")?
                .query_row(params![seq.get()], |row| {
                    Ok((Seq::new(row.get(0)?), row.get(1)?))
                })
                .optional()?,
            None => self
                .conn
                .prepare_cached("SELECT seq, data FROM snapshots ORDER BY seq DESC LIMIT 1")?
                .query_row([], |row| Ok((Seq::new(row.get(0)?), row.get(1)?)))
                .optional()?,
        };
        row.ok_or(Error::NoSnapshot(at))
    }

    /// Reads a snapshot, the latest when `at` is `None`, with the store's head
    /// and without loading the log tail.
    ///
    /// # Errors
    ///
    /// [`Error::NoSnapshot`] if there is no such snapshot, or
    /// [`Error::CorruptLog`] if the snapshot is ahead of `service.log_head`.
    pub fn restore_snapshot(&self, at: Option<Seq>) -> Result<StoredSnapshot> {
        let _tx = self.read_transaction()?;
        let (snapshot, data) = self.query_snapshot(at)?;
        let head = head(&self.conn)?;
        if snapshot > head.log_head {
            return Err(Error::CorruptLog {
                expected: head.log_head,
                found: Some(snapshot),
            });
        }
        Ok(StoredSnapshot {
            epoch: head.epoch,
            snapshot,
            data,
            log_head: head.log_head,
        })
    }

    /// Reads a snapshot, the latest when `at` is `None`, with the contiguous
    /// log tail up to `service.log_head`.
    ///
    /// # Errors
    ///
    /// [`Error::NoSnapshot`] if there is no such snapshot, or
    /// [`Error::CorruptLog`] if any tail entry between `snapshot` and
    /// `service.log_head` is missing or out of sequence.
    pub fn restore(&self, at: Option<Seq>) -> Result<Restore> {
        let _tx = self.read_transaction()?;
        let (snapshot, data) = self.query_snapshot(at)?;
        let head = head(&self.conn)?;
        if snapshot > head.log_head {
            return Err(Error::CorruptLog {
                expected: head.log_head,
                found: Some(snapshot),
            });
        }
        let mut stmt = self.conn.prepare_cached(LOG_AFTER)?;
        let rows = stmt.query_map(params![snapshot.get()], seq_and_entry)?;
        let mut expected = snapshot;
        let mut tail = Vec::new();
        for row in rows {
            let (seq, entry) = row?;
            let next = expected.next();
            if seq != next {
                return Err(Error::CorruptLog {
                    expected: next,
                    found: Some(seq),
                });
            }
            expected = seq;
            tail.push(entry);
        }
        if expected != head.log_head {
            return Err(Error::CorruptLog {
                expected: expected.next(),
                found: None,
            });
        }
        Ok(Restore {
            epoch: head.epoch,
            snapshot,
            data,
            tail,
        })
    }
}

/// The file [`Store`] opened, read-only. In WAL mode its reads see the last
/// commit and don't wait for a write under way.
#[derive(Debug)]
pub struct ReadOnlyStore(Store);

impl ReadOnlyStore {
    /// Opens an existing service database read-only. A read-write [`Store`]
    /// must stay open on the file, as a read-only connection cannot create the
    /// write-ahead log.
    ///
    /// # Errors
    ///
    /// Fails if SQLite does, if the file isn't in WAL mode, or if its
    /// framework or app schema isn't this build's, as before a [`Store`]
    /// opened or migrated it.
    pub fn open(path: &Path, tables: AppTables) -> Result<Self> {
        let conn = sqlite::open_read_only(path, MIGRATIONS)?;
        check_app_schema_exact(&conn, tables)?;
        Ok(Self(Store {
            conn,
            migrations: Cow::Borrowed(MIGRATIONS),
            tables,
        }))
    }

    /// Runs `work` in one read transaction, so its statements all see the same
    /// commit while writes go on.
    ///
    /// # Errors
    ///
    /// Fails if SQLite or `work` does.
    pub fn snapshot<T, E: From<Error>>(
        &self,
        work: impl FnOnce(&Store) -> Result<T, E>,
    ) -> Result<T, E> {
        let snapshot = self.0.conn.unchecked_transaction().map_err(Error::from)?;
        let done = work(&self.0)?;
        snapshot.commit().map_err(Error::from)?;
        Ok(done)
    }

    /// Whether the underlying read-only connection finished its last snapshot
    /// cleanly and can still read `service`.
    #[must_use]
    pub fn is_healthy(&self) -> bool {
        self.0.conn.is_autocommit() && self.0.head().is_ok()
    }
}

/// The last fact `inbox` folded on `conn`, for callers reading the position
/// inside [`Store::write_owned`].
///
/// # Errors
///
/// [`Error::UnknownInbox`] if the store has no such inbox, or if SQLite fails.
pub fn facts_folded_in(conn: &Connection, inbox: InboxName) -> Result<FactNumber> {
    conn.prepare_cached("SELECT facts_folded FROM inboxes WHERE name = ?1")?
        .query_row(params![inbox.as_str()], |row| row.get(0).map(FactNumber))
        .optional()?
        .ok_or(Error::UnknownInbox(inbox))
}

fn head(conn: &Connection) -> rusqlite::Result<Claim> {
    conn.prepare_cached("SELECT epoch, log_head FROM service")?
        .query_row([], |row| {
            Ok(Claim {
                epoch: Epoch::new(row.get(0)?),
                log_head: Seq::new(row.get(1)?),
            })
        })
}

fn app_schema_of(conn: &Connection) -> rusqlite::Result<AppSchemaVersion> {
    conn.query_row("SELECT app_schema FROM service", [], |row| row.get(0))
        .map(AppSchemaVersion)
}

fn check_app_schema_exact(conn: &Connection, tables: AppTables) -> Result<()> {
    let have = app_schema_of(conn)?;
    let expected = tables.schema();
    match usize::try_from(have.0) {
        Ok(applied) if applied == tables.migrations.len() => Ok(()),
        Ok(applied) if applied < tables.migrations.len() => {
            Err(Error::BehindAppSchema { have, expected })
        }
        _ => Err(Error::UnknownAppSchema(have)),
    }
}

fn check_app_schema_not_ahead(conn: &Connection, tables: AppTables) -> Result<()> {
    let have = app_schema_of(conn)?;
    if usize::try_from(have.0).is_ok_and(|applied| applied <= tables.migrations.len()) {
        Ok(())
    } else {
        Err(Error::UnknownAppSchema(have))
    }
}

fn has_all_inboxes(conn: &Connection, inboxes: &[InboxName]) -> rusqlite::Result<bool> {
    if inboxes.is_empty() {
        return Ok(true);
    }
    let mut exists =
        conn.prepare_cached("SELECT EXISTS (SELECT 1 FROM inboxes WHERE name = ?1)")?;
    for inbox in inboxes {
        if !exists.query_row(params![inbox.as_str()], |row| row.get::<_, bool>(0))? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn ensure_app_tables(conn: &mut Connection, tables: AppTables) -> Result<()> {
    let have = app_schema_of(conn)?;
    let applied = usize::try_from(have.0)
        .ok()
        .filter(|&applied| applied <= tables.migrations.len())
        .ok_or(Error::UnknownAppSchema(have))?;
    if applied == tables.migrations.len() && has_all_inboxes(conn, tables.inboxes)? {
        return Ok(());
    }
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    migrate_app_in(&tx, tables)?;
    tx.commit()?;
    Ok(())
}

fn migrate_app_in(tx: &Transaction<'_>, tables: AppTables) -> Result<()> {
    let mut version: i64 = tx.query_row("SELECT app_schema FROM service", [], |row| row.get(0))?;
    let applied = usize::try_from(version)
        .ok()
        .filter(|&applied| applied <= tables.migrations.len())
        .ok_or(Error::UnknownAppSchema(AppSchemaVersion(version)))?;
    for migration in &tables.migrations[applied..] {
        tx.execute_batch(migration)?;
        version += 1;
        tx.execute("UPDATE service SET app_schema = ?1", params![version])?;
    }
    let mut insert =
        tx.prepare_cached("INSERT OR IGNORE INTO inboxes (name, facts_folded) VALUES (?1, 0)")?;
    for inbox in tables.inboxes {
        insert.execute(params![inbox.as_str()])?;
    }
    Ok(())
}

fn stored_fact(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredFact> {
    Ok(StoredFact {
        number: FactNumber(row.get(0)?),
        seq: Seq::new(row.get(1)?),
        fact: Fact {
            caller_id: row.get(2)?,
            data: row.get(3)?,
        },
    })
}

/// A row of [`LOG_AFTER`].
fn seq_and_entry(row: &rusqlite::Row<'_>) -> rusqlite::Result<(Seq, LogEntry)> {
    let origin = match row.get(4)? {
        Some(seq) => Origin::Change(seq),
        None => Origin::Caller {
            caller: row.get(2)?,
            key: row.get(3)?,
        },
    };
    let entry = LogEntry {
        applied_at: row.get(1)?,
        origin,
        command: row.get(5)?,
        result: row.get(6)?,
        facts: Vec::new(),
    };
    Ok((Seq::new(row.get(0)?), entry))
}

fn owned_head(conn: &Connection, epoch: Epoch) -> Result<Seq> {
    let current = head(conn)?;
    if current.epoch == epoch {
        Ok(current.log_head)
    } else {
        Err(Error::EpochLost)
    }
}
