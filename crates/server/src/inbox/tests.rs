use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pepa_frames::{Encoded, Reply, ReqId};
use pepa_lifecycle::{Claim, Epoch, Seq};
use pepa_primitives::sqlite::WalCheckpoints;
use pepa_primitives::{CallerId, IdempotencyKey, Limit, Timestamp, U53};
use pepa_runtime::{
    FoldEnded, Folded, Inbox, InboxWriteError, PendingFactsAt, SettledCopy, Unreadable,
};
use pepa_store::rusqlite::{self, Transaction, params};
use pepa_store::{
    AppTables, Fact as StoreFact, FactCount, FactNumber, InboxName, LogEntry, Origin, Store,
    StoredFact, Takeover,
};
use serde::Serialize;
use tempfile::TempDir;
use tokio::sync::mpsc as tokio_mpsc;

use super::{
    ConnectionId, InboxClients, InboxClientsArgs, InboxEvent, InboxHandle, InboxHooks,
    InboxHooksArgs, InboxMark, InboxThread, ItemCount, Marked, PushChanged, PushConnected,
    RestBetweenWrites, Retry, ServedInbox, ShowArgs, ShowError, Shown, TakeMark, channel,
    collect_until,
};
use crate::conf::INBOX_REST_BETWEEN_WRITES;
use crate::testing::scratch;

const ITEMS_INBOX: InboxName = InboxName::new("items");
const ITEMS_TABLES: AppTables = AppTables {
    migrations: &[
        "CREATE TABLE items (fact INTEGER PRIMARY KEY, caller_id INTEGER NOT NULL, marked INTEGER NOT NULL DEFAULT 0) STRICT;",
    ],
    inboxes: &[ITEMS_INBOX],
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum ItemCommandResult {
    Done,
}

/// Deliberately `Clone` without `Copy` to verify `ServedInbox::Mark` requires
/// only `Clone`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct MarkThrough(FactNumber);

#[derive(Debug, Clone, PartialEq, Eq)]
enum PushRecord {
    Changed {
        caller: CallerId,
        through: FactNumber,
        pushed: Vec<(FactNumber, bool)>,
    },
    Connected {
        connections: Vec<ConnectionId>,
        through: FactNumber,
        pushed: Vec<(FactNumber, bool)>,
    },
    Marked {
        caller: CallerId,
        mark: FactNumber,
        through: FactNumber,
        had_last: bool,
        fresh: Vec<(FactNumber, bool)>,
        already_replied: bool,
    },
}

/// A connection that opens while the inbox works, and the inbox it tells.
#[derive(Debug)]
struct OpensLate {
    connection: ConnectionId,
    caller: CallerId,
    inbox: InboxHandle<ItemsInbox>,
}

#[derive(Debug)]
struct FakeClients {
    connections: Mutex<Vec<(ConnectionId, CallerId)>>,
    /// Opens on the inbox thread just before it next lists the connections.
    opens_before_next_listing: Mutex<Option<OpensLate>>,
    pushes: mpsc::Sender<PushRecord>,
    /// Where a mark's reply arrives, so its push can tell whether it came first.
    mark_replies: Mutex<Option<tokio_mpsc::Receiver<Encoded<Reply<ItemCommandResult>>>>>,
}

impl FakeClients {
    fn new() -> (Arc<Self>, Receiver<PushRecord>) {
        let (tx, rx) = mpsc::channel();
        (
            Arc::new(Self {
                connections: Mutex::new(Vec::new()),
                opens_before_next_listing: Mutex::new(None),
                pushes: tx,
                mark_replies: Mutex::new(None),
            }),
            rx,
        )
    }

    fn connect(&self, id: ConnectionId, caller: CallerId) {
        self.connections.lock().expect("lock").push((id, caller));
    }

    fn disconnect(&self, id: ConnectionId) {
        self.connections
            .lock()
            .expect("lock")
            .retain(|&(conn, _)| conn != id);
    }

    fn mark_reply(&self) -> Encoded<Reply<ItemCommandResult>> {
        let mut replies = self.mark_replies.lock().expect("lock");
        let replies = replies.as_mut().expect("a mark was sent");
        replies.blocking_recv().expect("mark reply")
    }
}

impl InboxClients for FakeClients {
    fn online(&self) -> BTreeSet<CallerId> {
        self.connections
            .lock()
            .expect("lock")
            .iter()
            .map(|&(_, caller)| caller)
            .collect()
    }

    fn online_connections(&self) -> Vec<(ConnectionId, CallerId)> {
        let opens = self.opens_before_next_listing.lock().expect("lock").take();
        if let Some(late) = opens {
            self.connect(late.connection, late.caller);
            late.inbox.connected(late.connection, late.caller);
        }
        self.connections.lock().expect("lock").clone()
    }
}

#[derive(Debug, Clone)]
struct ItemsInbox {
    items_per_write: Limit,
    write_durations: Arc<Mutex<Vec<Duration>>>,
}

impl ItemsInbox {
    fn default_cap() -> Self {
        Self {
            items_per_write: Limit::new(100),
            write_durations: Arc::default(),
        }
    }
}

impl Inbox for ItemsInbox {
    const NAME: InboxName = ITEMS_INBOX;
    type Batch = Vec<(FactNumber, CallerId)>;

    fn fold(&self, _store: &Store, after: FactNumber, facts: &[StoredFact]) -> Folded<Self::Batch> {
        let mut through = after;
        let mut batch = Vec::new();
        for (index, stored) in facts.iter().enumerate() {
            if stored.fact.data.first() == Some(&0xff) {
                return Folded {
                    through,
                    batch,
                    ended: FoldEnded::Unreadable(Unreadable {
                        number: stored.number,
                        seq: stored.seq,
                        why: "unreadable item fact".to_owned(),
                    }),
                };
            }
            if !stored.fact.data.is_empty() {
                batch.push((stored.number, stored.fact.caller_id));
            }
            through = stored.number;
            if batch.len() == self.items_per_write.get() && index + 1 < facts.len() {
                return Folded {
                    through,
                    batch,
                    ended: FoldEnded::Short,
                };
            }
        }
        Folded {
            through,
            batch,
            ended: FoldEnded::Whole,
        }
    }

    fn write(
        &self,
        tx: &Transaction<'_>,
        _through: FactNumber,
        batch: &Self::Batch,
    ) -> Result<(), InboxWriteError> {
        let mut insert =
            tx.prepare_cached("INSERT INTO items (fact, caller_id) VALUES (?1, ?2)")?;
        for &(fact, caller_id) in batch {
            insert.execute(params![fact.get(), caller_id])?;
        }
        Ok(())
    }
}

impl ServedInbox for ItemsInbox {
    const TABLES: AppTables = ITEMS_TABLES;
    type Clients = FakeClients;
    type CommandResult = ItemCommandResult;
    type Mark = MarkThrough;
    type Shown = Vec<(FactNumber, bool)>;
    type Pushed = Vec<(FactNumber, bool)>;
    const PUSHED_AT_MOST: Limit = Limit::new(100);

    fn mark_applied() -> Self::CommandResult {
        ItemCommandResult::Done
    }

    fn callers_in(batch: &Self::Batch) -> BTreeSet<CallerId> {
        batch.iter().map(|&(_, caller_id)| caller_id).collect()
    }

    fn items_in(batch: &Self::Batch) -> ItemCount {
        ItemCount::new(batch.len())
    }

    fn take_mark(&self, store: &mut Store, taken: TakeMark<Self::Mark>) -> pepa_store::Result<()> {
        store.write_owned(taken.epoch, |tx| {
            tx.execute(
                "UPDATE items SET marked = 1 WHERE caller_id = ?1 AND fact <= ?2",
                params![taken.mark.caller, taken.mark.mark.0.get()],
            )?;
            Ok(())
        })
    }

    fn show(&self, store: &Store, args: ShowArgs<'_>) -> Result<Shown<Self::Shown>, ShowError> {
        let mut through = store.facts_folded(ITEMS_INBOX)?;
        for &(number, _) in args.pending {
            if args.stuck.is_some_and(|stuck| number >= stuck) {
                break;
            }
            through = through.max(number);
        }
        let mut stmt = store
            .connection()
            .prepare_cached(
                "SELECT fact, marked FROM items WHERE caller_id = ?1 ORDER BY fact LIMIT ?2",
            )
            .map_err(pepa_store::Error::from)?;
        let mut shown = Vec::with_capacity(args.asks.len());
        for &(caller, at_most) in args.asks {
            let mut rows: Vec<(FactNumber, bool)> = stmt
                .query_map(params![caller, at_most.get()], |row| {
                    Ok((FactNumber::new(row.get(0)?), row.get::<_, i64>(1)? != 0))
                })
                .map_err(pepa_store::Error::from)?
                .collect::<rusqlite::Result<_>>()
                .map_err(pepa_store::Error::from)?;
            for &(number, fact) in args.pending {
                if args.stuck.is_some_and(|stuck| number >= stuck) {
                    break;
                }
                if rows.len() < at_most.get()
                    && fact.caller_id == caller
                    && !fact.data.is_empty()
                    && fact.data.first() != Some(&0xff)
                {
                    rows.push((number, false));
                }
            }
            shown.push(rows);
        }
        Ok(Shown { shown, through })
    }

    fn pushed(shown: Self::Shown) -> Self::Pushed {
        shown
    }

    fn push_changed(&self, clients: &Self::Clients, changed: PushChanged<'_, Self>) {
        let _ = clients.pushes.send(PushRecord::Changed {
            caller: changed.caller,
            through: changed.through,
            pushed: changed.pushed.clone(),
        });
    }

    fn push_connected(&self, clients: &Self::Clients, connected: PushConnected<'_, Self>) {
        let _ = clients.pushes.send(PushRecord::Connected {
            connections: connected.connections.to_vec(),
            through: connected.through,
            pushed: connected.pushed.clone(),
        });
    }

    fn push_marked(&self, clients: &Self::Clients, marked: Marked<'_, Self>) {
        let mark_replies = clients.mark_replies.lock().expect("lock");
        let _ = clients.pushes.send(PushRecord::Marked {
            caller: marked.caller,
            mark: marked.mark.0,
            through: marked.through,
            had_last: marked.last.is_some(),
            fresh: marked.fresh.clone(),
            already_replied: mark_replies
                .as_ref()
                .is_some_and(|replies| !replies.is_empty()),
        });
    }

    fn record_write_duration(&self, elapsed: Duration) {
        self.write_durations.lock().expect("lock").push(elapsed);
    }
}

fn stored_items(store: &Store) -> Vec<(FactNumber, CallerId)> {
    store
        .connection()
        .prepare("SELECT fact, caller_id FROM items ORDER BY fact")
        .expect("prepare")
        .query_map([], |row| Ok((FactNumber::new(row.get(0)?), row.get(1)?)))
        .expect("query")
        .collect::<rusqlite::Result<_>>()
        .expect("rows")
}

fn log_entry(seq: u64, facts: Vec<(CallerId, Vec<u8>)>) -> LogEntry {
    LogEntry {
        applied_at: Timestamp::since_unix_epoch(Duration::from_secs(1_000 + seq)),
        origin: Origin::Caller {
            caller: CallerId::from(1_u32),
            key: IdempotencyKey::v7(
                Timestamp::since_unix_epoch(Duration::from_secs(1_000 + seq)),
                [0; 10],
            ),
        },
        command: vec![1],
        result: vec![1],
        facts: facts
            .into_iter()
            .map(|(caller_id, data)| StoreFact { caller_id, data })
            .collect(),
    }
}

fn observed_hooks(rest: RestBetweenWrites) -> (Arc<InboxHooks>, Receiver<InboxEvent>) {
    let (tx, rx) = mpsc::channel();
    (InboxHooks::observed_with_rest(tx, rest), rx)
}

fn hooked_inbox(
    inbox: ItemsInbox,
    path: PathBuf,
    hooks: Arc<InboxHooks>,
) -> InboxThread<ItemsInbox> {
    InboxThread::with_hooks(InboxHooksArgs {
        inbox,
        path,
        checkpoints: WalCheckpoints::Sqlite,
        hooks,
    })
}

/// A fact `ItemsInbox` can't fold.
const UNREADABLE: [u8; 1] = [0xff];

/// A store under epoch 1 that the test appends facts to, as the simulation
/// does, for an inbox to fold.
struct TestStore {
    path: PathBuf,
    store: Store,
    epoch: Epoch,
    log_head: Seq,
    _dir: TempDir,
}

impl TestStore {
    fn open() -> Self {
        let dir = scratch();
        let path = dir.path().join("service.sqlite");
        Self {
            store: open_epoch_one(&path),
            path,
            epoch: Epoch::new(1),
            log_head: Seq::ZERO,
            _dir: dir,
        }
    }

    /// Appends one log entry with these facts.
    fn append(&mut self, facts: Vec<(CallerId, Vec<u8>)>) {
        self.log_head = self.log_head.next();
        self.store
            .append(self.epoch, &[log_entry(self.log_head.get(), facts)])
            .expect("append");
    }

    fn take_over(&mut self) {
        let claim = Claim {
            epoch: self.epoch,
            log_head: self.log_head,
        };
        assert_eq!(
            self.store.take_over(claim).expect("take over"),
            Takeover::Won
        );
        self.epoch = self.epoch.next();
    }

    /// An inbox of this store that rests nowhere, and what it reports.
    fn inbox(&self) -> (InboxThread<ItemsInbox>, Receiver<InboxEvent>) {
        let (hooks, events) = observed_hooks(RestBetweenWrites::Skip);
        let inbox = hooked_inbox(ItemsInbox::default_cap(), self.path.clone(), hooks);
        (inbox, events)
    }

    fn folded(&self) -> FactNumber {
        self.store.facts_folded(ITEMS_INBOX).expect("folded")
    }
}

/// `count` facts of `caller`, each an item.
fn items_of(caller: CallerId, count: usize) -> Vec<(CallerId, Vec<u8>)> {
    vec![(caller, vec![1]); count]
}

/// The items of `caller` made from the first `count` facts.
fn items_through(caller: CallerId, count: u64) -> Vec<(FactNumber, CallerId)> {
    (1..=count).map(|n| (FactNumber::new(n), caller)).collect()
}

/// A mark sent by `caller` through the last fact it was shown.
fn mark_through(caller: CallerId, shown: FactNumber) -> InboxMark<MarkThrough> {
    InboxMark {
        caller,
        shown,
        mark: MarkThrough(shown),
    }
}

fn open_epoch_one(path: &Path) -> Store {
    let mut store = Store::open(path, WalCheckpoints::Sqlite, ITEMS_TABLES).expect("open");
    assert_eq!(
        store
            .take_over(Claim {
                epoch: Epoch::ZERO,
                log_head: Seq::ZERO,
            })
            .expect("take over"),
        Takeover::Won
    );
    store
}

#[test]
fn starts_no_thread_or_connection_until_start_after_takeover() {
    let dir = scratch();
    let path = dir.path().join("service.sqlite");
    let (hooks, rx) = observed_hooks(RestBetweenWrites::Skip);
    let items = ItemsInbox::default_cap();
    let durations = Arc::clone(&items.write_durations);

    // Even before the database file exists, constructing the handle opens nothing.
    let mut inbox = hooked_inbox(items, path.clone(), hooks);
    assert!(!inbox.is_spawned());
    assert!(!path.exists());
    inbox.wake();
    assert!(!inbox.is_spawned());
    assert!(rx.try_recv().is_err());

    let mut store = open_epoch_one(&path);
    store
        .append(
            Epoch::new(1),
            &[log_entry(1, vec![(CallerId::from(1_u32), vec![1])])],
        )
        .expect("append");

    // Still nothing until start(epoch) after takeover.
    assert!(!inbox.is_spawned());
    assert_eq!(
        store.facts_folded(ITEMS_INBOX).expect("folded"),
        FactNumber::ZERO
    );

    inbox.start(Epoch::new(1));
    assert!(inbox.is_spawned());
    let events = collect_until(&rx, |e| e == InboxEvent::CaughtUp(FactNumber::new(1)));
    assert!(events.contains(&InboxEvent::Opened));
    assert_eq!(
        store.facts_folded(ITEMS_INBOX).expect("folded"),
        FactNumber::new(1)
    );
    assert_eq!(store.unfolded_facts().expect("unfolded"), FactCount::ZERO);
    assert_eq!(
        stored_items(&store),
        [(FactNumber::new(1), CallerId::from(1_u32))]
    );
    assert_eq!(durations.lock().expect("lock").len(), 1);
}

#[test]
fn requests_to_an_inbox_dropped_are_dropped_unanswered_or_answered_retry() {
    let dir = scratch();
    let inbox = InboxThread::new(
        ItemsInbox::default_cap(),
        dir.path().join("service.sqlite"),
        WalCheckpoints::Sqlite,
    );
    let handle = inbox.handle();
    let caller = CallerId::from(1_u32);
    let before = handle.shown(caller, Limit::new(1));

    let (reply_tx, mut reply_rx) = tokio_mpsc::channel(4);
    let mark = |req_id: u32| {
        let slot = reply_tx.clone().try_reserve_owned().expect("permit");
        handle.mark_connection(
            mark_through(caller, FactNumber::ZERO),
            ReqId(U53::from(req_id)),
            slot,
        );
    };
    let mut assert_answered_retry = |req_id: u32| {
        let reply = reply_rx.try_recv().expect("retry reply");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(reply.as_str()).expect("json"),
            serde_json::json!({"reply": {"req_id": req_id, "error": "retry"}})
        );
    };

    mark(7);
    drop(inbox);
    assert!(before.blocking_recv().is_err());
    assert_answered_retry(7);

    let after = handle.shown(caller, Limit::new(1));
    assert!(after.blocking_recv().is_err());
    mark(8);
    assert_answered_retry(8);
}

#[test]
fn folds_more_items_than_a_write_takes_in_capped_transactions_with_rests_between() {
    let mut store = TestStore::open();
    let caller = CallerId::from(1_u32);
    store.append(items_of(caller, 250));

    let (tx, rx) = mpsc::channel();
    let hooks = Arc::new(InboxHooks {
        // Read past the write cap so `ItemsInbox::fold` cuts batches `Short`
        // on a partial page rather than looping only on `PageRead::Full`.
        facts_per_read: Limit::new(300),
        rest_between_writes: RestBetweenWrites::Sleep(INBOX_REST_BETWEEN_WRITES),
        events: Some(tx),
    });
    let mut inbox = hooked_inbox(
        ItemsInbox {
            items_per_write: Limit::new(40),
            write_durations: Arc::default(),
        },
        store.path.clone(),
        hooks,
    );
    inbox.start(Epoch::new(1));

    let events = collect_until(&rx, |e| e == InboxEvent::CaughtUp(FactNumber::new(250)));
    let batches: Vec<(u64, u64, usize)> = events
        .iter()
        .filter_map(|event| match *event {
            InboxEvent::BatchWritten {
                after,
                through,
                items,
            } => Some((after.get(), through.get(), items.get())),
            _ => None,
        })
        .collect();
    assert_eq!(
        batches,
        [
            (0, 40, 40),
            (40, 80, 40),
            (80, 120, 40),
            (120, 160, 40),
            (160, 200, 40),
            (200, 240, 40),
            (240, 250, 10),
        ]
    );

    let rests: Vec<Duration> = events
        .iter()
        .filter_map(|event| match *event {
            InboxEvent::Rested(elapsed) => Some(elapsed),
            _ => None,
        })
        .collect();
    assert!(
        rests.len() >= batches.len() - 1,
        "expected a rest between catch-up batches, got {rests:?}"
    );
    assert!(
        rests
            .iter()
            .all(|&elapsed| elapsed >= INBOX_REST_BETWEEN_WRITES),
        "expected each rest to wait at least {INBOX_REST_BETWEEN_WRITES:?}, got {rests:?}"
    );

    assert_eq!(store.folded(), FactNumber::new(250));
    assert_eq!(stored_items(&store.store), items_through(caller, 250));
}

#[test]
fn empty_facts_advance_facts_folded_without_writing_items() {
    let mut store = TestStore::open();
    store.append(vec![
        (CallerId::from(1_u32), Vec::new()),
        (CallerId::from(2_u32), Vec::new()),
    ]);

    let (mut inbox, rx) = store.inbox();
    inbox.start(Epoch::new(1));

    let events = collect_until(&rx, |e| e == InboxEvent::CaughtUp(FactNumber::new(2)));
    assert!(events.contains(&InboxEvent::BatchWritten {
        after: FactNumber::ZERO,
        through: FactNumber::new(2),
        items: ItemCount::ZERO,
    }));
    assert_eq!(store.folded(), FactNumber::new(2));
    assert_eq!(stored_items(&store.store), []);
}

#[test]
fn a_new_inbox_thread_continues_after_the_last_folded_fact() {
    let mut store = TestStore::open();
    let caller = CallerId::from(1_u32);
    store.append(items_of(caller, 2));
    {
        let (mut inbox, rx) = store.inbox();
        inbox.start(Epoch::new(1));
        collect_until(&rx, |e| e == InboxEvent::CaughtUp(FactNumber::new(2)));
    }

    store.take_over();
    store.append(items_of(caller, 1));

    let (mut inbox, rx) = store.inbox();
    inbox.start(Epoch::new(2));
    let events = collect_until(&rx, |e| e == InboxEvent::CaughtUp(FactNumber::new(3)));
    let first_write = events.iter().find_map(|e| match *e {
        InboxEvent::BatchWritten { after, through, .. } => Some((after, through)),
        _ => None,
    });
    assert_eq!(first_write, Some((FactNumber::new(2), FactNumber::new(3))));
    assert_eq!(stored_items(&store.store), items_through(caller, 3));
}

#[test]
fn takes_new_epoch_on_predecessor_resume_and_recovers_from_epoch_lost() {
    let mut store = TestStore::open();
    let caller = CallerId::from(1_u32);
    store.append(items_of(caller, 1));

    let (mut inbox, rx) = store.inbox();
    inbox.start(Epoch::new(1));
    collect_until(&rx, |e| e == InboxEvent::CaughtUp(FactNumber::new(1)));

    // Predecessor drains, pauses, wins resume takeover to epoch 2, and starts again.
    inbox.pause();
    store.take_over();
    store.append(items_of(caller, 1));
    inbox.start(Epoch::new(2));
    let events = collect_until(&rx, |e| e == InboxEvent::CaughtUp(FactNumber::new(2)));
    assert!(
        !events.contains(&InboxEvent::Opened),
        "predecessor resume must reuse the existing inbox thread"
    );
    assert_eq!(store.folded(), FactNumber::new(2));

    // If the store's epoch advances while the inbox still holds epoch 2, its
    // read fails with EpochLost and it pauses until start(Epoch(3)).
    store.take_over();
    store.append(items_of(caller, 1));
    inbox.wake();
    collect_until(&rx, |e| e == InboxEvent::EpochLost(Epoch::new(2)));
    assert_eq!(store.folded(), FactNumber::new(2));

    inbox.start(Epoch::new(3));
    collect_until(&rx, |e| e == InboxEvent::CaughtUp(FactNumber::new(3)));
    assert_eq!(store.folded(), FactNumber::new(3));
    assert_eq!(stored_items(&store.store), items_through(caller, 3));
}

#[test]
fn stops_at_unfoldable_fact_after_flushing_prior_facts_while_service_runs_on() {
    let mut store = TestStore::open();
    let caller = CallerId::from(1_u32);
    let mut facts = items_of(caller, 3);
    facts.push((caller, UNREADABLE.to_vec()));
    facts.extend(items_of(caller, 1));
    store.append(facts);

    let (mut inbox, rx) = store.inbox();
    inbox.start(Epoch::new(1));

    let events = collect_until(&rx, |e| e == InboxEvent::Halted(FactNumber::new(4)));
    assert!(events.contains(&InboxEvent::BatchWritten {
        after: FactNumber::ZERO,
        through: FactNumber::new(3),
        items: ItemCount::new(3),
    }));
    assert_eq!(store.folded(), FactNumber::new(3));
    assert_eq!(
        store.store.unfolded_facts().expect("unfolded"),
        FactCount::new(2)
    );
    assert_eq!(stored_items(&store.store), items_through(caller, 3));

    // The service continues appending facts normally while the inbox stays halted.
    store.append(items_of(caller, 1));
    inbox.wake();
    inbox.start(Epoch::new(1));
    // The thread folds before it answers, so any fold the wakes caused is done.
    let _ = inbox
        .handle()
        .shown(caller, Limit::new(10))
        .blocking_recv()
        .expect("answered")
        .expect("shown while halted");
    assert_eq!(store.folded(), FactNumber::new(3));
    assert_eq!(
        store.store.unfolded_facts().expect("unfolded"),
        FactCount::new(3)
    );
}

#[test]
fn stale_epoch_read_returns_epoch_lost_without_halting_on_successor_data() {
    let mut store = TestStore::open();
    let caller = CallerId::from(1_u32);

    let (mut inbox, rx) = store.inbox();
    inbox.start(Epoch::new(1));
    collect_until(&rx, |e| e == InboxEvent::CaughtUp(FactNumber::ZERO));

    // A successor takes over and stores a newer-version/unreadable fact under epoch 2.
    store.take_over();
    store.append(vec![(caller, UNREADABLE.to_vec())]);

    // Waking the predecessor's inbox must report EpochLost inside `read_owned`,
    // never reading the successor's fact or emitting a false Halted.
    inbox.wake();
    let events = collect_until(&rx, |e| e == InboxEvent::EpochLost(Epoch::new(1)));
    assert!(
        events.iter().all(|e| !matches!(e, InboxEvent::Halted(_))),
        "stale epoch must not falsely halt on successor data: {events:?}"
    );
}

#[test]
fn pushes_to_clients_on_welcome_fold_mark_and_reconnect_after_leaving() {
    let mut store = TestStore::open();
    let caller = CallerId::from(1_u32);
    store.append(items_of(caller, 1));

    let (clients, pushes_rx) = FakeClients::new();
    let (handle, control) = channel();
    let c1 = ConnectionId::ZERO;
    clients.connect(c1, caller);
    let args = InboxClientsArgs {
        inbox: ItemsInbox::default_cap(),
        path: store.path.clone(),
        checkpoints: WalCheckpoints::Sqlite,
        control,
        clients: Arc::clone(&clients),
    };
    assert!(format!("{args:?}").contains("InboxControl"));
    let mut inbox = InboxThread::for_clients(args);
    inbox.start(Epoch::new(1));

    // Initial prime pushes `Changed` since `last_shown` had nothing for `caller`.
    assert_eq!(
        pushes_rx.recv().expect("initial push"),
        PushRecord::Changed {
            caller,
            through: FactNumber::new(1),
            pushed: vec![(FactNumber::new(1), false)],
        }
    );

    // A second connection opening while nothing changed gets `Connected` alone.
    let c2 = c1.next();
    clients.connect(c2, caller);
    handle.connected(c2, caller);
    assert_eq!(
        pushes_rx.recv().expect("second connection push"),
        PushRecord::Connected {
            connections: vec![c2],
            through: FactNumber::new(1),
            pushed: vec![(FactNumber::new(1), false)],
        }
    );

    // Applying a mark over a connection pushes `Marked` before sending `Done` on the reply slot.
    let (reply_tx, reply_rx) = tokio_mpsc::channel(2);
    *clients.mark_replies.lock().expect("lock") = Some(reply_rx);
    let slot = reply_tx.try_reserve_owned().expect("permit");
    handle.mark_connection(
        mark_through(caller, FactNumber::new(1)),
        ReqId(U53::from(3_u32)),
        slot,
    );
    assert_eq!(
        pushes_rx.recv().expect("marked push"),
        PushRecord::Marked {
            caller,
            mark: FactNumber::new(1),
            through: FactNumber::new(1),
            had_last: true,
            fresh: vec![(FactNumber::new(1), true)],
            already_replied: false,
        }
    );
    let reply = clients.mark_reply();
    let reply_json: serde_json::Value = serde_json::from_str(reply.as_str()).expect("json");
    assert_eq!(
        reply_json,
        serde_json::json!({"reply": {"req_id": 3, "ok": "done"}})
    );

    // Once all connections close and `left` has been processed before a later
    // reconnect, `last_shown` forgets `caller` and primes afresh via `Changed`.
    clients.disconnect(c1);
    clients.disconnect(c2);
    handle.left(caller);
    let _ = handle
        .shown(caller, Limit::new(1))
        .blocking_recv()
        .expect("answered")
        .expect("shown after leave");
    let c3 = c2.next();
    clients.connect(c3, caller);
    handle.connected(c3, caller);
    assert_eq!(
        pushes_rx.recv().expect("fresh push after reconnect"),
        PushRecord::Changed {
            caller,
            through: FactNumber::new(1),
            pushed: vec![(FactNumber::new(1), true)],
        }
    );
}

#[test]
fn a_connection_welcomed_during_start_up_is_pushed_its_snapshot_again_by_its_own_notice() {
    let mut store = TestStore::open();
    let caller = CallerId::from(1_u32);
    store.append(items_of(caller, 1));
    let (clients, pushes) = FakeClients::new();
    let (handle, control) = channel();
    let connection = ConnectionId::ZERO;
    *clients.opens_before_next_listing.lock().expect("lock") = Some(OpensLate {
        connection,
        caller,
        inbox: handle.clone(),
    });
    let mut inbox = InboxThread::for_clients(InboxClientsArgs {
        inbox: ItemsInbox::default_cap(),
        path: store.path.clone(),
        checkpoints: WalCheckpoints::Sqlite,
        control,
        clients: Arc::clone(&clients),
    });
    inbox.start(Epoch::new(1));

    let through = FactNumber::new(1);
    let items = vec![(through, false)];
    assert_eq!(
        pushes.recv().expect("start-up push to every connection"),
        PushRecord::Changed {
            caller,
            through,
            pushed: items.clone(),
        }
    );
    // The notice was queued before that push, so the round that takes it is over
    // once a second request is answered.
    for _ in 0..2 {
        let _ = handle
            .shown(caller, Limit::new(1))
            .blocking_recv()
            .expect("answered")
            .expect("shown");
    }
    // Redundant but harmless, as a snapshot replaces the one before it.
    assert_eq!(
        pushes.try_iter().collect::<Vec<_>>(),
        [PushRecord::Connected {
            connections: vec![connection],
            through,
            pushed: items,
        }]
    );
}

#[test]
fn a_fact_stored_while_its_caller_is_connected_pushes_the_new_item() {
    let mut store = TestStore::open();
    let caller = CallerId::from(1_u32);
    let (clients, pushes) = FakeClients::new();
    let (_handle, control) = channel();
    clients.connect(ConnectionId::ZERO, caller);
    let mut inbox = InboxThread::for_clients(InboxClientsArgs {
        inbox: ItemsInbox::default_cap(),
        path: store.path.clone(),
        checkpoints: WalCheckpoints::Sqlite,
        control,
        clients: Arc::clone(&clients),
    });
    inbox.start(Epoch::new(1));
    assert_eq!(
        pushes.recv().expect("initial push"),
        PushRecord::Changed {
            caller,
            through: FactNumber::ZERO,
            pushed: vec![],
        }
    );

    store.append(items_of(caller, 1));
    inbox.wake_callers([caller]);
    assert_eq!(
        pushes.recv().expect("push of the new item"),
        PushRecord::Changed {
            caller,
            through: FactNumber::new(1),
            pushed: vec![(FactNumber::new(1), false)],
        }
    );
}

#[test]
fn paused_inbox_answers_retry_to_shown_and_mark_requests() {
    let store = TestStore::open();
    let caller = CallerId::from(1_u32);

    let (hooks, rx) = observed_hooks(RestBetweenWrites::Skip);
    assert!(format!("{hooks:?}").contains("InboxHooks"));
    let mut inbox = hooked_inbox(ItemsInbox::default_cap(), store.path.clone(), hooks);
    let handle = inbox.handle();
    assert!(format!("{inbox:?}").contains("spawned: false"));
    assert!(format!("{handle:?}").contains("InboxHandle"));

    inbox.start(Epoch::new(1));
    collect_until(&rx, |e| e == InboxEvent::CaughtUp(FactNumber::ZERO));

    inbox.pause();
    let shown = handle.shown(caller, Limit::new(10));
    assert_eq!(shown.blocking_recv().expect("answered"), Err(Retry));
    let marked = handle.mark(mark_through(caller, FactNumber::ZERO));
    assert_eq!(marked.blocking_recv().expect("answered"), Err(Retry));
}

#[test]
fn hand_over_surfaces_pending_facts_and_ignores_identical_repeats() {
    let store = TestStore::open();
    let caller = CallerId::from(1_u32);

    let (mut inbox, rx) = store.inbox();
    let handle = inbox.handle();
    inbox.start(Epoch::new(1));
    collect_until(&rx, |e| e == InboxEvent::CaughtUp(FactNumber::ZERO));

    let pending = [StoreFact {
        caller_id: caller,
        data: vec![7],
    }];
    for _ in 0..2 {
        inbox.hand_over(PendingFactsAt {
            follows: Seq::ZERO,
            copy: SettledCopy::nth(1),
            facts: &pending,
        });
    }
    collect_until(&rx, |e| e == InboxEvent::HandedOver(FactCount::new(1)));
    assert!(
        rx.try_recv().is_err(),
        "identical repeat emits no second handover"
    );

    let with_pending = handle
        .shown(caller, Limit::new(10))
        .blocking_recv()
        .expect("answered")
        .expect("shown");
    assert_eq!(with_pending.through, FactNumber::new(1));
    assert_eq!(with_pending.shown, [(FactNumber::new(1), false)]);
}

#[test]
fn halted_inbox_applies_marks_before_stuck_fact_and_answers_retry_at_or_past_it() {
    let mut store = TestStore::open();
    let caller = CallerId::from(1_u32);
    store.append(vec![(caller, vec![1]), (caller, UNREADABLE.to_vec())]);

    let (mut inbox, rx) = store.inbox();
    let handle = inbox.handle();
    inbox.start(Epoch::new(1));
    collect_until(&rx, |e| e == InboxEvent::Halted(FactNumber::new(2)));

    let before = handle.mark(mark_through(caller, FactNumber::new(1)));
    assert_eq!(before.blocking_recv().expect("answered"), Ok(()));
    let at_stuck = handle.mark(mark_through(caller, FactNumber::new(2)));
    assert_eq!(at_stuck.blocking_recv().expect("answered"), Err(Retry));
}

#[test]
fn a_handover_not_taken_while_paused_is_replaced_by_the_next() {
    let store = TestStore::open();
    let caller = CallerId::from(1_u32);

    let (mut inbox, rx) = store.inbox();
    let handle = inbox.handle();
    inbox.start(Epoch::new(1));
    collect_until(&rx, |e| e == InboxEvent::CaughtUp(FactNumber::ZERO));

    inbox.pause();
    let pending = [
        StoreFact {
            caller_id: caller,
            data: vec![1],
        },
        StoreFact {
            caller_id: caller,
            data: vec![2],
        },
        StoreFact {
            caller_id: caller,
            data: vec![3],
        },
    ];
    inbox.hand_over(PendingFactsAt {
        follows: Seq::ZERO,
        copy: SettledCopy::nth(1),
        facts: &pending[..1],
    });
    inbox.hand_over(PendingFactsAt {
        follows: Seq::ZERO,
        copy: SettledCopy::nth(1),
        facts: &pending[..2],
    });
    assert_eq!(
        handle
            .shown(caller, Limit::new(10))
            .blocking_recv()
            .expect("answered"),
        Err(Retry)
    );
    assert_eq!(
        handle
            .mark(mark_through(caller, FactNumber::ZERO))
            .blocking_recv()
            .expect("answered"),
        Err(Retry)
    );

    inbox.start(Epoch::new(1));
    let two = handle
        .shown(caller, Limit::new(10))
        .blocking_recv()
        .expect("answered")
        .expect("shown");
    assert_eq!(two.through, FactNumber::new(2));
    assert_eq!(
        two.shown,
        [(FactNumber::new(1), false), (FactNumber::new(2), false)]
    );

    inbox.hand_over(PendingFactsAt {
        follows: Seq::ZERO,
        copy: SettledCopy::nth(1),
        facts: &pending,
    });
    let three = handle
        .shown(caller, Limit::new(10))
        .blocking_recv()
        .expect("answered")
        .expect("shown");
    assert_eq!(three.through, FactNumber::new(3));
    assert_eq!(
        three.shown,
        [
            (FactNumber::new(1), false),
            (FactNumber::new(2), false),
            (FactNumber::new(3), false),
        ]
    );
}

#[test]
fn a_halted_inbox_ignores_handed_over_facts_past_the_stuck_fact() {
    let mut store = TestStore::open();
    let caller = CallerId::from(1_u32);
    store.append(vec![
        (caller, vec![1]),
        (caller, vec![2]),
        (caller, vec![3]),
        (caller, UNREADABLE.to_vec()),
        (caller, vec![5]),
    ]);

    let (mut inbox, rx) = store.inbox();
    let handle = inbox.handle();
    inbox.start(Epoch::new(1));
    collect_until(&rx, |e| e == InboxEvent::Halted(FactNumber::new(4)));

    let pending = [StoreFact {
        caller_id: caller,
        data: vec![6],
    }];
    inbox.hand_over(PendingFactsAt {
        follows: Seq::new(1),
        copy: SettledCopy::nth(1),
        facts: &pending,
    });

    let before = handle
        .shown(caller, Limit::new(10))
        .blocking_recv()
        .expect("answered")
        .expect("shown");
    assert_eq!(before.through, FactNumber::new(3));
    assert_eq!(
        before.shown,
        [
            (FactNumber::new(1), false),
            (FactNumber::new(2), false),
            (FactNumber::new(3), false),
        ]
    );

    assert_eq!(
        handle
            .mark(mark_through(caller, FactNumber::new(3)))
            .blocking_recv()
            .expect("answered"),
        Ok(())
    );
    let marked = handle
        .shown(caller, Limit::new(10))
        .blocking_recv()
        .expect("answered")
        .expect("shown");
    assert_eq!(
        marked.shown,
        [
            (FactNumber::new(1), true),
            (FactNumber::new(2), true),
            (FactNumber::new(3), true),
        ]
    );

    assert_eq!(
        handle
            .mark(mark_through(caller, FactNumber::new(4)))
            .blocking_recv()
            .expect("answered"),
        Err(Retry)
    );
    assert_eq!(
        handle
            .mark(mark_through(caller, FactNumber::new(6)))
            .blocking_recv()
            .expect("answered"),
        Err(Retry)
    );
    assert_eq!(store.folded(), FactNumber::new(3));
}
