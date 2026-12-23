use std::path::{Path, PathBuf};
use std::time::Duration;

use pepa_primitives::{CallerId, Claim, Epoch, IdempotencyKey, Limit, Seq, Timestamp};
use pepa_store::{
    AppSchemaVersion, AppTables, Error, Fact, FactCount, FactNumber, FoldArgs, Heads, InboxName,
    LogEntry, Origin, ReadOnlyStore, Store, StoredFact, WalCheckpoints, WriteSnapshotArgs,
};
use tempfile::TempDir;

const TEST_INBOX: InboxName = InboxName::new("test");
const TEST_TABLES: AppTables = AppTables {
    migrations: &["CREATE TABLE folded (fact INTEGER PRIMARY KEY) STRICT;"],
    inboxes: &[TEST_INBOX],
};

/// On tmpfs where there is one, since fsync there is free and these tests
/// check what is stored, not that it survives a power cut.
fn scratch() -> TempDir {
    TempDir::new_in("/dev/shm")
        .or_else(|_| TempDir::new())
        .expect("temp dir")
}

fn entry(n: u64) -> LogEntry {
    LogEntry {
        applied_at: millis(1_000 + n),
        origin: Origin::Caller {
            caller: CallerId::new(n % 3).expect("small"),
            key: IdempotencyKey::v7(millis(n), [0; 10]),
        },
        command: vec![1, 2, u8::try_from(n % 256).expect("fits")],
        result: vec![u8::try_from(n % 7).expect("fits")],
        facts: Vec::new(),
    }
}

/// [`entry`] `n` with so many facts.
fn reporting(n: u64, facts: u32) -> LogEntry {
    let fact = |i: u32| Fact {
        caller_id: CallerId::from(i % 3),
        data: [n.to_be_bytes().as_slice(), &i.to_be_bytes()].concat(),
    };
    LogEntry {
        facts: (0..facts).map(fact).collect(),
        ..entry(n)
    }
}

fn facts(store: &Store) -> Vec<StoredFact> {
    let mut facts = Vec::new();
    store
        .for_each_fact(FactNumber::ZERO, |fact| -> Result<(), Error> {
            facts.push(fact);
            Ok(())
        })
        .expect("facts");
    facts
}

/// Each fact's number, and its entry's.
fn numbers(facts: &[StoredFact]) -> Vec<(u64, u64)> {
    facts
        .iter()
        .map(|stored| (stored.number.get(), stored.seq.get()))
        .collect()
}

/// Folds `TEST_INBOX` through `through` under `epoch`, inserting one row per
/// fact into `folded`.
fn fold_through(store: &mut Store, epoch: Epoch, through: FactNumber) -> Result<(), Error> {
    let after = store.facts_folded(TEST_INBOX)?;
    store.fold(
        FoldArgs {
            epoch,
            inbox: TEST_INBOX,
            after,
            through,
        },
        |tx| -> Result<(), Error> {
            let mut insert = tx.prepare_cached("INSERT INTO folded (fact) VALUES (?1)")?;
            for number in (after.get() + 1)..=through.get() {
                insert.execute([number])?;
            }
            Ok(())
        },
    )
}

fn folded_rows(store: &Store) -> Vec<u64> {
    store
        .connection()
        .prepare("SELECT fact FROM folded ORDER BY fact")
        .expect("prepare")
        .query_map([], |row| row.get(0))
        .expect("query")
        .collect::<Result<_, _>>()
        .expect("rows")
}

fn logged(store: &Store) -> Vec<(Seq, LogEntry)> {
    let mut logged = Vec::new();
    store
        .for_each_entry(Seq::new(0), |seq, entry| -> Result<(), Error> {
            logged.push((seq, entry));
            Ok(())
        })
        .expect("entries");
    logged
}

fn millis(millis: u64) -> Timestamp {
    Timestamp::since_unix_epoch(Duration::from_millis(millis))
}

const DAY: Duration = Duration::from_hours(24);

fn day(n: u64) -> Timestamp {
    Timestamp::since_unix_epoch(DAY * u32::try_from(n).expect("fits"))
}

fn service_file(dir: &TempDir) -> PathBuf {
    dir.path().join("service.sqlite")
}

fn open(path: &Path) -> Store {
    Store::open(path, WalCheckpoints::Sqlite, TEST_TABLES).expect("open")
}

fn open_read_only(path: &Path) -> ReadOnlyStore {
    ReadOnlyStore::open(path, TEST_TABLES).expect("open read-only")
}

fn service() -> (TempDir, Store) {
    let dir = scratch();
    let store = open(&service_file(&dir));
    (dir, store)
}

/// The file of a service whose app had no tables or inboxes yet, closed.
fn service_file_without_tables() -> (TempDir, PathBuf) {
    let dir = scratch();
    let path = service_file(&dir);
    Store::open(&path, WalCheckpoints::Sqlite, AppTables::NONE).expect("open");
    (dir, path)
}

/// By the owner of epoch 0, taken long ago, keeping the whole log.
fn snapshot(at: u64, data: &[u8]) -> WriteSnapshotArgs<'_> {
    WriteSnapshotArgs {
        epoch: Epoch::ZERO,
        at: Seq::new(at),
        data,
        taken_at: Timestamp::MIN,
        keep_log_from: Timestamp::MIN,
    }
}

/// As [`snapshot`], but keeping no log entry it covers.
fn dropping_snapshot(at: u64) -> WriteSnapshotArgs<'static> {
    WriteSnapshotArgs {
        keep_log_from: Timestamp::MAX,
        ..snapshot(at, b"s")
    }
}

fn claim(epoch: u64, log_head: u64) -> Claim {
    Claim {
        epoch: Epoch::new(epoch),
        log_head: Seq::new(log_head),
    }
}

mod facts;
mod log;
mod model;
mod read_only;
mod schema;
mod snapshots;
