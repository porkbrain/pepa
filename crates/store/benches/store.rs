//! The log's hot paths on a real file: the simulation thread's appends of
//! batches, alone and with the facts an entry reports,
//! and the cold start's read of a snapshot with the log after it.

use std::path::Path;
use std::sync::mpsc::{self, TryRecvError};
use std::thread;
use std::time::Duration;

use divan::counter::ItemsCount;
use divan::{AllocProfiler, Bencher};
use pepa_primitives::{CallerId, Epoch, IdempotencyKey, Seq, Timestamp};
use pepa_store::{
    AppTables, Error, Fact, FactNumber, FoldArgs, InboxName, LogEntry, Origin, Store,
    WalCheckpoints, WriteSnapshotArgs,
};
use rusqlite::{Connection, Transaction, TransactionBehavior};
use tempfile::TempDir;

const BENCH_INBOX: InboxName = InboxName::new("bench");
const BENCH_TABLES: AppTables = AppTables {
    migrations: &["CREATE TABLE items (
            caller_id INTEGER NOT NULL,
            number INTEGER NOT NULL,
            data BLOB NOT NULL,
            PRIMARY KEY (caller_id, number)
        ) STRICT, WITHOUT ROWID;"],
    inboxes: &[BENCH_INBOX],
};

#[global_allocator]
static ALLOC: AllocProfiler = AllocProfiler::system();

fn main() {
    divan::main();
}

/// A command and result of a typical size, with a key of its own.
fn entry(n: u64) -> LogEntry {
    let at = Timestamp::since_unix_epoch(Duration::from_millis(n));
    LogEntry {
        applied_at: at,
        origin: Origin::Caller {
            caller: CallerId::from(u32::try_from(n % 300).unwrap_or(0)),
            key: IdempotencyKey::v7(at, [0; 10]),
        },
        command: vec![7; 64],
        result: vec![3; 32],
        facts: Vec::new(),
    }
}

/// In the system's temporary directory, which is on disk unless it is tmpfs.
fn store(checkpoints: WalCheckpoints) -> (TempDir, Store) {
    let dir = TempDir::new().unwrap_or_else(|e| panic!("temp dir: {e}"));
    let store = Store::open(
        &dir.path().join("service.sqlite"),
        checkpoints,
        BENCH_TABLES,
    )
    .unwrap_or_else(|e| panic!("{e}"));
    (dir, store)
}

#[divan::bench(args = [1, 16, 1024], sample_count = 50)]
fn append(bencher: Bencher, batch: u64) {
    let (_dir, mut store) = store(WalCheckpoints::Sqlite);
    let mut next = 0;
    bencher
        .counter(ItemsCount::new(batch))
        .with_inputs(|| {
            let entries: Vec<LogEntry> = (next..next + batch).map(entry).collect();
            next += batch;
            entries
        })
        .bench_local_values(|entries| {
            store
                .append(Epoch::ZERO, &entries)
                .unwrap_or_else(|e| panic!("{e}"))
        });
}

/// How many facts each logged entry stores.
#[derive(Clone, Copy)]
struct FactsPerEntry(u32);

fn entry_with_facts(n: u64, FactsPerEntry(facts): FactsPerEntry) -> LogEntry {
    let fact = |n: u32| Fact {
        caller_id: CallerId::from(n % 300),
        data: vec![5; 64],
    };
    LogEntry {
        facts: (0..facts).map(fact).collect(),
        ..entry(n)
    }
}

fn append_storing(bencher: Bencher, facts: FactsPerEntry, store: &mut Store, ready: impl Fn()) {
    // Untimed, as the first append prepares the statements.
    store
        .append(Epoch::ZERO, &[entry_with_facts(0, facts)])
        .unwrap_or_else(|e| panic!("{e}"));
    let mut next = 0;
    bencher
        .with_inputs(|| {
            next += 1;
            ready();
            [entry_with_facts(next, facts)]
        })
        .bench_local_values(|entries| {
            store
                .append(Epoch::ZERO, &entries)
                .unwrap_or_else(|e| panic!("{e}"))
        });
}

#[divan::bench(args = [0, 1, 1_000], sample_count = 1_000, sample_size = 1)]
fn append_with_facts(bencher: Bencher, facts: u32) {
    let (_dir, mut store) = store(WalCheckpoints::Litestream);
    append_storing(bencher, FactsPerEntry(facts), &mut store, || {});
}

/// The entry after a quiet spell stores every fact pending since the last.
#[divan::bench(args = [100_000], sample_count = 20, sample_size = 1)]
fn append_after_a_quiet_spell(bencher: Bencher, facts: u32) {
    let (_dir, mut store) = store(WalCheckpoints::Litestream);
    append_storing(bencher, FactsPerEntry(facts), &mut store, || {});
}

/// How long the inbox rests between transactions. SQLite's waiters poll,
/// ever less often, so without a rest an append can wait for seconds.
const INBOX_RESTS: Duration = Duration::from_millis(1);

/// Beside an inbox catching up, which writes this many items a
/// transaction. Each append starts while one is open, so the median is
/// mostly SQLite's first poll; the slowest sample is the one to watch.
#[divan::bench(args = [100, 300], sample_count = 200, sample_size = 1)]
fn append_beside_an_inbox(bencher: Bencher, items: u32) {
    let (dir, mut store) = store(WalCheckpoints::Litestream);
    let mut inbox = inbox(dir.path()).unwrap_or_else(|e| panic!("{e}"));
    let (ask, asked) = mpsc::channel();
    let (open, opened) = mpsc::channel();
    thread::scope(|scope| {
        scope.spawn(move || {
            for start in (0..).step_by(items as usize) {
                let tx = inbox
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .unwrap_or_else(|e| panic!("{e}"));
                match asked.try_recv() {
                    Ok(()) => open.send(()).unwrap_or_else(|e| panic!("{e}")),
                    Err(TryRecvError::Empty) => {}
                    Err(TryRecvError::Disconnected) => return,
                }
                write_items(&tx, start..start + items)
                    .and_then(|()| tx.commit())
                    .unwrap_or_else(|e| panic!("{e}"));
                thread::sleep(INBOX_RESTS);
            }
        });
        append_storing(bencher, FactsPerEntry(1), &mut store, || {
            ask.send(()).unwrap_or_else(|e| panic!("{e}"));
            opened.recv().unwrap_or_else(|e| panic!("{e}"));
        });
        drop(ask);
    });
}

/// A connection of the inbox's own to the store's file, not a [`Store`], as
/// the bench must know when its transaction is open.
fn inbox(dir: &Path) -> rusqlite::Result<Connection> {
    let conn = Connection::open(dir.join("service.sqlite"))?;
    conn.execute_batch(
        "PRAGMA synchronous = NORMAL;
         PRAGMA wal_autocheckpoint = 0;",
    )?;
    Ok(conn)
}

fn write_items(tx: &Transaction<'_>, numbers: std::ops::Range<u32>) -> rusqlite::Result<()> {
    let mut insert = tx.prepare_cached(
        "INSERT INTO items (caller_id, number, data) VALUES (?1, ?2, zeroblob(128))",
    )?;
    for number in numbers {
        insert.execute([number % 300, number])?;
    }
    Ok(())
}

/// A store while another connection to it drops its old log.
struct Cleaned {
    store: Store,
    cleanup: Option<thread::JoinHandle<()>>,
    _dir: TempDir,
}

impl Cleaned {
    /// A store of `entries` old entries with a fact each, once the first
    /// step of dropping them all is through.
    fn new(entries: u64) -> Self {
        let (dir, mut store) = store(WalCheckpoints::Litestream);
        for start in (0..entries).step_by(1024) {
            let batch: Vec<LogEntry> = (start..entries.min(start + 1024))
                .map(|n| entry_with_facts(n, FactsPerEntry(1)))
                .collect();
            store
                .append(Epoch::ZERO, &batch)
                .unwrap_or_else(|e| panic!("{e}"));
        }
        store
            .fold::<Error>(
                FoldArgs {
                    epoch: Epoch::ZERO,
                    inbox: BENCH_INBOX,
                    after: FactNumber::ZERO,
                    through: FactNumber::new(entries),
                },
                |_| Ok(()),
            )
            .unwrap_or_else(|e| panic!("{e}"));
        let path = dir.path().join("service.sqlite");
        let mut cleaner = Store::open(&path, WalCheckpoints::Litestream, BENCH_TABLES)
            .unwrap_or_else(|e| panic!("{e}"));
        let reader = Connection::open(&path).unwrap_or_else(|e| panic!("{e}"));
        let cleanup = thread::spawn(move || {
            cleaner
                .write_snapshot(WriteSnapshotArgs {
                    epoch: Epoch::ZERO,
                    at: Seq::new(entries),
                    data: &[0; 1024],
                    taken_at: Timestamp::MIN,
                    keep_log_from: Timestamp::MAX,
                })
                .unwrap_or_else(|e| panic!("{e}"));
        });
        let first_is_there = || -> bool {
            reader
                .query_row(
                    "SELECT EXISTS (SELECT 1 FROM facts WHERE number = 1)",
                    [],
                    |row| row.get(0),
                )
                .unwrap_or_else(|e| panic!("{e}"))
        };
        while first_is_there() {
            thread::yield_now();
        }
        Self {
            store,
            cleanup: Some(cleanup),
            _dir: dir,
        }
    }
}

impl Drop for Cleaned {
    fn drop(&mut self) {
        if let Some(cleanup) = self.cleanup.take() {
            cleanup
                .join()
                .unwrap_or_else(|_| panic!("the cleanup failed"));
        }
    }
}

/// An append that comes while a snapshot's cleanup drops a long old log, at
/// moments spread over all its steps, the facts' and then the entries', and
/// the rests between them.
#[divan::bench(args = [100_000], sample_count = 100, sample_size = 1)]
fn append_beside_a_cleanup(bencher: Bencher, old: u64) {
    let mut delays = (0..).map(|n: u64| Duration::from_micros(n * 3_500));
    bencher
        .with_inputs(|| {
            let cleaned = Cleaned::new(old);
            thread::sleep(delays.next().unwrap_or_default());
            (cleaned, [entry(old)])
        })
        .bench_local_values(|(mut cleaned, entries)| {
            cleaned
                .store
                .append(Epoch::ZERO, &entries)
                .unwrap_or_else(|e| panic!("{e}"));
            cleaned
        });
}

#[divan::bench(args = [1_000, 100_000], sample_count = 20)]
fn restore(bencher: Bencher, tail: u64) {
    let (_dir, mut store) = store(WalCheckpoints::Sqlite);
    store
        .write_snapshot(WriteSnapshotArgs {
            epoch: Epoch::ZERO,
            at: Seq::ZERO,
            data: &[0; 1024],
            taken_at: Timestamp::MIN,
            keep_log_from: Timestamp::MIN,
        })
        .unwrap_or_else(|e| panic!("{e}"));
    for start in (0..tail).step_by(1024) {
        let entries: Vec<LogEntry> = (start..tail.min(start + 1024)).map(entry).collect();
        store
            .append(Epoch::ZERO, &entries)
            .unwrap_or_else(|e| panic!("{e}"));
    }
    bencher
        .counter(ItemsCount::new(tail))
        .bench_local(|| store.restore(None).unwrap_or_else(|e| panic!("{e}")));
}
