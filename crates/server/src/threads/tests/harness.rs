use std::collections::BTreeSet;
use std::sync::mpsc::{Receiver, channel, sync_channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use pepa_example_counter::{
    AdditionsInbox, Counter, CounterAnswer, CounterChange, CounterCommand, CounterDelta, OpenRoom,
    RoomId, RoomRulesVersion, RoomSeed, RoomStake, TABLES,
};
use pepa_frames::{Encoded, Reply, ReqId};
use pepa_lifecycle::{Epoch, Input, Seq};
use pepa_primitives::sqlite::WalCheckpoints;
use pepa_primitives::{CallerId, ChangeSeq, IdempotencyKey, Limit, Timestamp, U53};
use pepa_runtime::{ChangeEntry, Envelope, Live, Projections, Submission};
use pepa_store::{LogEntry, Store, Takeover, WriteSnapshotArgs};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::sync::{mpsc, oneshot};
use tracing::Span;

use super::counter_service::{
    Balance, BalancesShown, CounterClients, Frames, RecordingObserver, ServedAdditions, TestBans,
};
use crate::events::{Event, Queue};
use crate::inbox::{InboxEvent, InboxHandle, InboxHooks, InboxHooksArgs, InboxThread};
use crate::pushes::ServiceOnlyPush;
use crate::testing::scratch;
use crate::threads::{
    Changes, ChangesOutcome, Pending, Simulation, SimulationArgs, SnapshotJob, Work,
    WrittenSnapshot,
};
use crate::time::held::{HeldWall, WakingSender};

pub(super) type CounterWork = Work<CounterCommand, CounterAnswer, CounterChange>;

type CounterSimulation<P> = Simulation<
    Counter,
    P,
    ServiceOnlyPush,
    Balance,
    Frames,
    InboxThread<ServedAdditions>,
    TestBans,
    (),
    RecordingObserver,
>;

pub(super) const EPOCH: Epoch = Epoch::new(1);

/// Who sends the tests' commands and takes part in their rooms.
pub(super) const CALLER: CallerId = CallerId::new(1).expect("small");

/// What [`CALLER`] stakes in each of [`room`]'s rooms.
pub(super) const STAKE: u32 = 4;

/// Where each test's wall clock starts.
pub(super) fn wall_at_start() -> Timestamp {
    Timestamp::since_unix_epoch(Duration::from_hours(500_000))
}

pub(super) fn add(delta: i64) -> CounterCommand {
    CounterCommand::Add(CounterDelta::new(delta))
}

/// A room [`CALLER`] alone stakes in, refunded at `deadline`.
pub(super) fn room(id: u64, deadline: Timestamp) -> OpenRoom {
    OpenRoom {
        room: RoomId::new(id),
        participants: BTreeSet::from([CALLER]),
        stake: RoomStake::new(STAKE),
        seed: RoomSeed::new(id),
        rules_version: RoomRulesVersion::new(1),
        deadline,
    }
}

pub(super) fn change(seq: u64, change: CounterChange) -> ChangeEntry<CounterChange> {
    ChangeEntry {
        seq: ChangeSeq::new(seq).expect("small"),
        change,
    }
}

pub(super) fn changes(
    entries: &[(u64, CounterChange)],
) -> (Changes<CounterChange>, oneshot::Receiver<ChangesOutcome>) {
    let (reply, outcome) = oneshot::channel();
    let changes = Changes {
        entries: entries.iter().map(|&(seq, to)| change(seq, to)).collect(),
        reply,
        span: Span::none(),
    };
    (changes, outcome)
}

/// The reply to command `n` that leaves the caller at `value`.
pub(super) fn answered(n: u8, value: i64) -> Value {
    json!({"reply": {"req_id": n, "ok": {"Value": value}}})
}

pub(super) fn refused(n: u8, code: &str) -> Value {
    json!({"reply": {"req_id": n, "error": code}})
}

/// What a process before the simulation logged: the entries, and the counter
/// they add up to.
#[derive(Debug, Default)]
pub(super) struct History {
    pub(super) counter: Envelope<Counter>,
    pub(super) entries: Vec<LogEntry>,
}

impl History {
    pub(super) fn new() -> Self {
        Self::default()
    }

    pub(super) fn command(
        mut self,
        at: Timestamp,
        caller: CallerId,
        command: CounterCommand,
    ) -> Self {
        let tag = u8::try_from(100 + self.entries.len()).expect("a few entries");
        let submission = Submission {
            caller,
            key: IdempotencyKey::v7(at, [tag; 10]),
            command,
        };
        let applied = self.counter.apply_batch(at, &[submission]);
        assert_eq!(applied.entries.len(), 1, "{:?}", applied.replies);
        self.entries.extend(applied.entries);
        self
    }

    /// [`CALLER`] gets 100 and opens a room for each deadline, numbered from 1.
    pub(super) fn rooms(self, at: Timestamp, deadlines: &[Timestamp]) -> Self {
        let mut history = self.command(at, CALLER, add(100));
        for (id, &deadline) in (1..).zip(deadlines) {
            history = history.command(at, CALLER, CounterCommand::OpenRoom(room(id, deadline)));
            assert!(
                history.counter.app().room(RoomId::new(id)).is_some(),
                "opened"
            );
        }
        history
    }

    pub(super) fn change(mut self, at: Timestamp, seq: u64, to: CounterChange) -> Self {
        let applied = self.counter.apply_changes(at, &[change(seq, to)]);
        assert_eq!(applied.entries.len(), 1);
        self.entries.extend(applied.entries);
        self
    }

    pub(super) fn head(&self) -> Seq {
        self.counter.applied()
    }
}

/// What a simulation reports to and is seen through.
struct Outside {
    dir: TempDir,
    /// A connection of the test's own to the simulation's store.
    observer: Store,
    wall: Arc<HeldWall>,
    clients: Arc<CounterClients>,
    events: mpsc::Receiver<Event>,
    snapshots: Receiver<SnapshotJob>,
    written_snapshot: Arc<WrittenSnapshot>,
    inbox: InboxHandle<ServedAdditions>,
    inbox_events: Receiver<InboxEvent>,
    recorded: Arc<RecordingObserver>,
    standing_restored: Receiver<Counter>,
}

/// A simulation of `state` on a new store that epoch 1 owns, holding the
/// snapshot of an empty counter.
fn simulation<P: Projections<Counter>>(
    state: Live<Counter>,
    running: Option<Epoch>,
    projections: impl FnOnce(Arc<CounterClients>) -> P,
) -> (CounterSimulation<P>, Outside) {
    let dir = scratch();
    let path = dir.path().join("service.sqlite");
    let mut observer = Store::open(&path, WalCheckpoints::Sqlite, TABLES).expect("open");
    let pepa_runtime::Snapshot { at, data } = Envelope::<Counter>::default().snapshot();
    observer
        .write_snapshot(WriteSnapshotArgs {
            epoch: Epoch::ZERO,
            at,
            data: &data,
            taken_at: Timestamp::MIN,
            keep_log_from: Timestamp::MIN,
        })
        .expect("genesis");
    let head = observer.head().expect("head");
    assert_eq!(observer.take_over(head).expect("take over"), Takeover::Won);

    let wall = HeldWall::starting_at(wall_at_start());
    let clients = Arc::new(CounterClients::on_held_wall(Arc::clone(&wall)));
    let (sender, events) = mpsc::channel(64);
    let (snapshot_sender, snapshots) = sync_channel(4);
    let (inbox_sender, inbox_events) = channel();
    let written_snapshot = Arc::new(WrittenSnapshot::none());
    let recorded = Arc::new(RecordingObserver::default());
    let (standing, standing_restored) = TestBans::new();
    let inbox = InboxThread::with_hooks(InboxHooksArgs {
        inbox: ServedAdditions(AdditionsInbox {
            additions_per_write: Limit::new(100),
        }),
        path: path.clone(),
        checkpoints: WalCheckpoints::Sqlite,
        hooks: InboxHooks::observed(inbox_sender),
    });
    let outside = Outside {
        dir,
        observer,
        wall,
        events,
        snapshots,
        written_snapshot: Arc::clone(&written_snapshot),
        inbox: inbox.handle(),
        inbox_events,
        recorded: Arc::clone(&recorded),
        standing_restored,
        clients: Arc::clone(&clients),
    };
    let simulation = Simulation::new(SimulationArgs {
        store: Store::open(&path, WalCheckpoints::Sqlite, TABLES).expect("open"),
        inbox,
        snapshots: snapshot_sender,
        queue: Queue::new(sender),
        projections: projections(Arc::clone(&clients)),
        clients,
        state,
        running,
        written_snapshot,
        standing,
        observer: recorded,
    });
    (simulation, outside)
}

/// A running simulation the test calls itself, with no thread, so it can look
/// at its state between calls.
pub(super) struct AtHand {
    pub(super) simulation: CounterSimulation<BalancesShown>,
    pub(super) observer: Store,
    pub(super) inbox: InboxHandle<ServedAdditions>,
    pub(super) inbox_events: Receiver<InboxEvent>,
    // Kept so that what the simulation sends has somewhere to go.
    _events: mpsc::Receiver<Event>,
    _snapshots: Receiver<SnapshotJob>,
    _dir: TempDir,
}

impl AtHand {
    pub(super) fn after(history: &History) -> Self {
        let state = Live::from_envelope(history.counter.clone());
        let (simulation, mut outside) = simulation(state, Some(EPOCH), BalancesShown::new);
        pepa_runtime::append(&mut outside.observer, EPOCH, &history.entries).expect("logged");
        Self {
            simulation,
            observer: outside.observer,
            inbox: outside.inbox,
            inbox_events: outside.inbox_events,
            _events: outside.events,
            _snapshots: outside.snapshots,
            _dir: outside.dir,
        }
    }

    /// Moves the service's time on to `at` and wakes the simulation for what
    /// came due.
    pub(super) fn wake_at(&mut self, at: Timestamp) {
        self.simulation.clients().time().reach(at);
        self.simulation.push_due();
    }
}

/// Commands' replies go here while the simulation's thread runs; it closes with
/// the thread, so a wait for a reply that can't come fails.
type RepliesSender = Arc<Mutex<Option<mpsc::Sender<Encoded<Reply<CounterAnswer>>>>>>;

struct CloseReplies(RepliesSender);

impl Drop for CloseReplies {
    fn drop(&mut self) {
        // A panic here, in a thread already panicking, would abort the tests.
        if let Ok(mut sender) = self.0.lock() {
            *sender = None;
        }
    }
}

/// The simulation on a thread of its own, and all it reads and writes.
pub(super) struct Harness {
    pub(super) observer: Store,
    pub(super) wall: Arc<HeldWall>,
    pub(super) clients: Arc<CounterClients>,
    pub(super) snapshots: Receiver<SnapshotJob>,
    pub(super) written_snapshot: Arc<WrittenSnapshot>,
    pub(super) inbox: InboxHandle<ServedAdditions>,
    pub(super) inbox_events: Receiver<InboxEvent>,
    pub(super) recorded: Arc<RecordingObserver>,
    /// Each counter the bans were told was restored.
    pub(super) standing_restored: Receiver<Counter>,
    pub(super) replies: mpsc::Receiver<Encoded<Reply<CounterAnswer>>>,
    replies_sender: RepliesSender,
    work: WakingSender<CounterWork>,
    events: mpsc::Receiver<Event>,
    thread: std::thread::JoinHandle<()>,
    dir: TempDir,
}

/// What is left once the simulation did everything sent to it and ended.
pub(super) struct Finished {
    pub(super) observer: Store,
    pub(super) events: mpsc::Receiver<Event>,
    _dir: TempDir,
}

impl Finished {
    pub(super) fn log_head(&self) -> Seq {
        self.observer.head().expect("head").log_head
    }
}

impl Harness {
    pub(super) fn start() -> Self {
        Self::start_showing(BalancesShown::new)
    }

    pub(super) fn start_showing<P: Projections<Counter> + Send + 'static>(
        projections: impl FnOnce(Arc<CounterClients>) -> P,
    ) -> Self {
        let state = Live::new(Counter::default());
        let (mut simulation, outside) = simulation(state, None, projections);
        let (work, receiver) = outside.wall.channel();
        let waiter = outside.wall.waiter();
        let (sender, replies) = mpsc::channel(64);
        let replies_sender = Arc::new(Mutex::new(Some(sender)));
        let close_replies = CloseReplies(Arc::clone(&replies_sender));
        let thread = std::thread::spawn(move || {
            let _waiter = waiter;
            let _close_replies = close_replies;
            simulation.run(&receiver);
        });
        Self {
            observer: outside.observer,
            wall: outside.wall,
            clients: outside.clients,
            snapshots: outside.snapshots,
            written_snapshot: outside.written_snapshot,
            inbox: outside.inbox,
            inbox_events: outside.inbox_events,
            recorded: outside.recorded,
            standing_restored: outside.standing_restored,
            replies,
            replies_sender,
            work,
            events: outside.events,
            thread,
            dir: outside.dir,
        }
    }

    /// Command `n` of [`CALLER`], keyed now.
    pub(super) fn command(&self, n: u8, command: CounterCommand) -> CounterWork {
        self.command_keyed(self.wall.now(), n, command)
    }

    pub(super) fn command_keyed(
        &self,
        created: Timestamp,
        n: u8,
        command: CounterCommand,
    ) -> CounterWork {
        Work::Command(Pending {
            submission: Submission {
                caller: CALLER,
                key: IdempotencyKey::v7(created, [n; 10]),
                command,
            },
            req_id: ReqId(U53::from(u32::from(n))),
            slot: self
                .replies_sender
                .lock()
                .expect("lock")
                .clone()
                .expect("running")
                .try_reserve_owned()
                .expect("room"),
            received: Instant::now(),
            span: Span::none(),
        })
    }

    /// Queues the work together: the thread is held until the last of it is
    /// queued.
    pub(super) fn send(&self, work: impl IntoIterator<Item = CounterWork>) {
        let (release, released) = channel();
        self.work.send(Work::Hold(released)).expect("running");
        for work in work {
            self.work.send(work).expect("running");
        }
        drop(release);
    }

    /// Waits until the simulation did all sent before.
    pub(super) fn settle(&self) {
        let (done, reached) = oneshot::channel();
        self.work.send(Work::Barrier(done)).expect("running");
        reached.blocking_recv().expect("barrier reached");
    }

    /// Logs `history` as an earlier process did.
    pub(super) fn log(&mut self, history: &History) {
        pepa_runtime::append(&mut self.observer, EPOCH, &history.entries).expect("logged");
    }

    pub(super) fn restore(&mut self) {
        self.send([Work::Restore(None, Span::none())]);
        let input = self.input();
        let Input::Restored(restored) = input else {
            panic!("{input:?}");
        };
        let head = self.observer.head().expect("head");
        assert_eq!(restored.log_head, head.log_head);
    }

    /// Another process takes the store over.
    pub(super) fn lose_the_epoch(&mut self) {
        let head = self.observer.head().expect("head");
        assert_eq!(
            self.observer.take_over(head).expect("take over"),
            Takeover::Won
        );
    }

    pub(super) fn input(&mut self) -> Input {
        match self.events.blocking_recv().expect("an event") {
            Event::Input(input) => input,
            other @ (Event::Successor { .. } | Event::PermanentFailure(_)) => panic!("{other:?}"),
        }
    }

    pub(super) fn no_input_waits(&mut self) -> bool {
        self.events.try_recv().is_err()
    }

    pub(super) fn reply(&mut self) -> Value {
        let text = self.replies.blocking_recv().expect("a reply").into_string();
        serde_json::from_str(&text).expect("json")
    }

    /// The balance waiting for `caller`'s connections, none once they closed.
    pub(super) fn balance_shown(&self, caller: CallerId) -> Option<i64> {
        self.clients
            .projection_pushed(caller, Balance)
            .map(|text| text.as_str().parse().expect("a number"))
    }

    /// The freeze in the service view last pushed to everyone.
    pub(super) fn freeze_shown(&self) -> Option<Value> {
        self.clients
            .shared_pushed(ServiceOnlyPush::Service)
            .map(|text| {
                let view: Value = serde_json::from_str(text.as_str()).expect("json");
                view["service"]["freeze"].clone()
            })
    }

    pub(super) fn finish(self) -> Finished {
        drop(self.work);
        self.thread.join().expect("joined");
        Finished {
            observer: self.observer,
            events: self.events,
            _dir: self.dir,
        }
    }

    /// The simulation ended, and neither answered a command nor took a snapshot
    /// of all it was sent.
    pub(super) fn ended_without_a_reply_or_a_snapshot(mut self) {
        // Ends a simulation that ran on, too, so it fails below and never hangs.
        drop(self.work);
        self.thread.join().expect("joined");
        assert!(self.snapshots.try_recv().is_err(), "a snapshot");
        assert!(self.replies.blocking_recv().is_none(), "no reply");
    }
}
