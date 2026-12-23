//! Where an inbox's pushes land on the socket beside a reply, and which marks
//! reach it, with a real inbox thread folding the facts of a [`Counter`].

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use futures_util::StreamExt;
use pepa_example_counter::{
    ADDITIONS_INBOX, Addition, AdditionsInbox, Counter, CounterAnswer, CounterCommand,
    CounterDelta, CounterValue, TABLES,
};
use pepa_frames::{Outcome, ReqId};
use pepa_lifecycle::{Claim, Epoch, Intake, Seq};
use pepa_primitives::sqlite::WalCheckpoints;
use pepa_primitives::{CallerId, IdempotencyKey, Limit};
use pepa_runtime::{Folded, Inbox, InboxWriteError, Live};
use pepa_store::rusqlite::{self, Transaction, params};
use pepa_store::{AppTables, FactNumber, InboxName, Store, StoredFact, Takeover};
use serde::Deserialize;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::mpsc as tokio_mpsc;
use tokio_tungstenite::tungstenite::Message;

use super::super::*;
use super::harness::{ClientsOf, Setup, TestServer, TestSocket, refused_with, say, token};
use crate::conf::COMMAND_BURST;
use crate::inbox::{
    ConnectionId, InboxClients, InboxClientsArgs, InboxMark, InboxThread, ItemCount, Marked,
    PushChanged, PushConnected, ServedInbox, ShowArgs, ShowError, Shown, TakeMark, channel,
};
use crate::inbox_slot::PendingMarks;
use crate::testing::scratch;
use crate::threads::Pending;
use crate::ws::WireMessage;

const EPOCH: Epoch = Epoch::new(1);

/// A connection picks at random between a reply and a push that both wait, so
/// this many rounds don't all pick the push by luck.
const ROUNDS: u32 = 20;

/// An addition, a mark and a read.
const REQUESTS_PER_ROUND: u32 = 3;

// A request over the burst is refused, and never reaches who the test waits for.
const _: () = assert!((ROUNDS * REQUESTS_PER_ROUND) as usize <= COMMAND_BURST.get());

#[derive(Debug)]
pub(super) struct AdditionsFrames;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ClientFrame {
    Request(pepa_frames::Request<CounterCommand>),
    MarkAdditions { req_id: ReqId, through: u64 },
}

impl ClientFrames for AdditionsFrames {
    type Command = CounterCommand;
    type Reply = CounterAnswer;
    type Mark = FactNumber;
    type MarkSummary = ();

    fn decode(
        &self,
        text: &str,
    ) -> Result<DecodedFrame<CounterCommand, FactNumber>, FrameDecodeError> {
        Ok(
            match serde_json::from_str(text).map_err(|_| FrameDecodeError)? {
                ClientFrame::Request(request) => DecodedFrame::Command {
                    req_id: request.req_id,
                    idempotency_key: request.idempotency_key,
                    command: request.command,
                },
                ClientFrame::MarkAdditions { req_id, through } => DecodedFrame::InboxMark {
                    req_id,
                    mark: FactNumber::new(through),
                },
            },
        )
    }

    fn encode_inbox_marks(&self, marks: PendingMarks<FactNumber, ()>) -> String {
        let facts: Vec<u64> = marks.marks.into_iter().map(FactNumber::get).collect();
        marked(&facts).to_string()
    }
}

/// The server's connections, telling the test what the inbox thread does to
/// them.
#[derive(Debug)]
struct WatchedClients {
    clients: Arc<ClientsOf<AdditionsFrames>>,
    /// The last fact in each snapshot, once it waits to be written.
    snapshots: mpsc::Sender<FactNumber>,
    /// Each mark the inbox took, as its push waits for the test's go.
    marks_to_push: tokio_mpsc::UnboundedSender<FactNumber>,
    /// Lets the inbox push the mark it took.
    push_mark: Mutex<mpsc::Receiver<()>>,
}

impl InboxClients for WatchedClients {
    fn online(&self) -> BTreeSet<CallerId> {
        self.clients.online()
    }

    fn online_connections(&self) -> Vec<(ConnectionId, CallerId)> {
        self.clients.online_connections()
    }
}

/// Shows each caller the facts of their additions. Marks are pushed and not
/// kept.
#[derive(Debug)]
struct ShownAdditions {
    additions: AdditionsInbox,
    /// Each mark as the inbox takes it.
    taken: mpsc::Sender<InboxMark<FactNumber>>,
}

impl Inbox for ShownAdditions {
    const NAME: InboxName = ADDITIONS_INBOX;
    type Batch = Vec<Addition>;

    fn fold(&self, store: &Store, after: FactNumber, facts: &[StoredFact]) -> Folded<Self::Batch> {
        self.additions.fold(store, after, facts)
    }

    fn write(
        &self,
        tx: &Transaction<'_>,
        through: FactNumber,
        batch: &Self::Batch,
    ) -> Result<(), InboxWriteError> {
        self.additions.write(tx, through, batch)
    }
}

fn snapshot(facts: &[FactNumber]) -> WireMessage {
    let facts: Vec<u64> = facts.iter().map(|fact| fact.get()).collect();
    WireMessage::from(additions(&facts).to_string())
}

impl ServedInbox for ShownAdditions {
    const TABLES: AppTables = TABLES;
    type Clients = WatchedClients;
    type CommandResult = CounterAnswer;
    type Mark = FactNumber;
    type Shown = Vec<FactNumber>;
    type Pushed = Vec<FactNumber>;
    const PUSHED_AT_MOST: Limit = Limit::new(100);

    fn mark_applied() -> CounterAnswer {
        CounterAnswer::Value(CounterValue::new(0))
    }

    fn callers_in(batch: &Self::Batch) -> BTreeSet<CallerId> {
        batch.iter().map(|addition| addition.caller_id).collect()
    }

    fn items_in(batch: &Self::Batch) -> ItemCount {
        ItemCount::new(batch.len())
    }

    fn take_mark(&self, _store: &mut Store, taken: TakeMark<FactNumber>) -> pepa_store::Result<()> {
        let _ = self.taken.send(taken.mark);
        Ok(())
    }

    fn show(&self, store: &Store, args: ShowArgs<'_>) -> Result<Shown<Self::Shown>, ShowError> {
        let mut additions = store
            .connection()
            .prepare_cached(
                "SELECT fact FROM additions WHERE caller_id = ?1 ORDER BY fact LIMIT ?2",
            )
            .map_err(pepa_store::Error::from)?;
        let shown = args
            .asks
            .iter()
            .map(|&(caller, at_most)| {
                additions
                    .query_map(params![caller, at_most.get()], |row| {
                        Ok(FactNumber::new(row.get(0)?))
                    })?
                    .collect::<rusqlite::Result<_>>()
            })
            .collect::<rusqlite::Result<_>>()
            .map_err(pepa_store::Error::from)?;
        Ok(Shown {
            shown,
            through: store.facts_folded(ADDITIONS_INBOX)?,
        })
    }

    fn pushed(shown: Self::Shown) -> Self::Pushed {
        shown
    }

    fn push_changed(&self, clients: &WatchedClients, changed: PushChanged<'_, Self>) {
        clients.clients.push_inbox(
            changed.caller,
            changed.through,
            &snapshot(changed.pushed),
            &(),
        );
        let _ = clients.snapshots.send(changed.through);
    }

    fn push_connected(&self, clients: &WatchedClients, connected: PushConnected<'_, Self>) {
        for &connection in connected.connections {
            let message = snapshot(connected.pushed);
            clients
                .clients
                .push_inbox_to(connection, connected.through, message, ());
        }
    }

    fn push_marked(&self, clients: &WatchedClients, marked: Marked<'_, Self>) {
        let _ = clients.marks_to_push.send(marked.mark);
        let _ = clients.push_mark.lock().expect("lock").recv();
        clients
            .clients
            .push_inbox_mark(marked.caller, &marked.mark, &());
    }
}

/// One caller's socket to a server whose simulation the test plays.
///
/// The connection's task runs only inside `runtime.block_on`, so whatever the
/// inbox thread and the test do between two of those waits for it together.
struct AdditionsServer {
    // Dropped before the runtime, which waits for the clock it holds.
    server: TestServer<AdditionsFrames>,
    runtime: Runtime,
    socket: TestSocket,
    caller: CallerId,
    last_request: u32,
    counter: Live<Counter>,
    store: Store,
    // Dropped before the inbox, whose thread may wait on it while joined.
    push_mark: mpsc::Sender<()>,
    inbox: InboxThread<ShownAdditions>,
    snapshots: mpsc::Receiver<FactNumber>,
    marks_to_push: tokio_mpsc::UnboundedReceiver<FactNumber>,
    taken: mpsc::Receiver<InboxMark<FactNumber>>,
    _dir: TempDir,
}

impl AdditionsServer {
    fn start() -> Self {
        let mut server = Self::connected();
        server.inbox.start(EPOCH);
        server
    }

    /// With the caller's socket open and the inbox not started yet.
    fn connected() -> Self {
        let dir = scratch();
        let path = dir.path().join("service.sqlite");
        let mut store = Store::open(&path, WalCheckpoints::Sqlite, TABLES).expect("open");
        let claim = Claim {
            epoch: Epoch::ZERO,
            log_head: Seq::ZERO,
        };
        assert_eq!(store.take_over(claim).expect("take over"), Takeover::Won);

        let runtime = Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let caller = CallerId::from(1);
        let (handle, control) = channel();
        let (server, socket) = runtime.block_on(async {
            let server = Setup {
                timeouts: ConnectionTimeouts::all(Duration::from_hours(1)),
                ..Setup::with(AdditionsFrames, handle)
            }
            .start();
            let mut socket = server.open(&token(1)).await;
            frames_until(&mut socket, |frame| frame.get("welcome").is_some()).await;
            (server, socket)
        });
        // As the simulation does on restoring; inbox pushes wait for it.
        server.push_service(0);
        server.clients.prime_waiting(caller);

        let (snapshot_pushed, snapshots) = mpsc::channel();
        let (report_mark, marks_to_push) = tokio_mpsc::unbounded_channel();
        let (push_mark, mark_released) = mpsc::channel();
        let (report_taken, taken) = mpsc::channel();
        let inbox = InboxThread::for_clients(InboxClientsArgs {
            inbox: ShownAdditions {
                additions: AdditionsInbox {
                    additions_per_write: Limit::new(100),
                },
                taken: report_taken,
            },
            path,
            checkpoints: WalCheckpoints::Sqlite,
            control,
            clients: Arc::new(WatchedClients {
                clients: Arc::clone(&server.clients),
                snapshots: snapshot_pushed,
                marks_to_push: report_mark,
                push_mark: Mutex::new(mark_released),
            }),
        });
        Self {
            server,
            runtime,
            socket,
            caller,
            last_request: 0,
            counter: Live::new(Counter::default()),
            store,
            inbox,
            snapshots,
            marks_to_push,
            taken,
            push_mark,
            _dir: dir,
        }
    }

    fn next_request(&mut self) -> u32 {
        self.last_request += 1;
        self.last_request
    }

    /// Sends a command, and returns it as the simulation gets it.
    fn submit(&mut self, command: &CounterCommand) -> Pending<CounterCommand, CounterAnswer> {
        let req_id = self.next_request();
        let now = self.server.clients.time().now();
        let mut tag = [0; 10];
        tag[..4].copy_from_slice(&req_id.to_be_bytes());
        let key = IdempotencyKey::v7(now, tag);
        let request = json!({
            "request": {
                "req_id": req_id,
                "idempotency_key": uuid::Uuid::from_bytes(key.into()),
                "command": command,
            }
        });
        self.runtime.block_on(async {
            say(&mut self.socket, &request).await;
            self.server.command().await
        })
    }

    /// Sends an addition, and answers it once the inbox has pushed the fact it
    /// stored. Returns what the socket got before the reply.
    ///
    /// The real simulation replies without waiting for the inbox, so a
    /// command's own push may follow its reply. Waiting here pins only that a
    /// push already waiting goes first.
    fn add(&mut self, stores: FactNumber) -> Vec<Value> {
        let (pending, answer) = self.store_addition();
        let req_id = self.last_request;
        self.inbox.wake_callers([self.caller]);
        while self.snapshots.recv().expect("the inbox pushes") < stores {}
        pending.reply(Outcome::Ok(answer));

        self.frames_before_reply(req_id)
    }

    /// Sends an addition and stores its fact, for the caller to answer.
    fn store_addition(&mut self) -> (Pending<CounterCommand, CounterAnswer>, CounterAnswer) {
        let pending = self.submit(&CounterCommand::Add(CounterDelta::new(1)));
        let now = self.server.clients.time().now();
        let mut applied = self
            .counter
            .apply_batch(now, std::slice::from_ref(&pending.submission));
        pepa_runtime::append(&mut self.store, EPOCH, &applied.entries).expect("append");
        let answer = applied.replies.pop().expect("one reply").expect("applied");
        (pending, answer)
    }

    /// Sends a mark and no more.
    fn send_mark(&mut self, through: FactNumber) -> u32 {
        let req_id = self.next_request();
        let mark = mark_frame(req_id, through);
        self.runtime.block_on(say(&mut self.socket, &mark));
        req_id
    }

    /// Waits until the inbox is past every mark sent it so far: it answers
    /// what it is asked in order, and this asks it what the caller is shown.
    fn inbox_caught_up(&self) {
        self.inbox
            .handle()
            .shown(self.caller, Limit::new(1))
            .blocking_recv()
            .expect("answered")
            .expect("shown");
    }

    /// Sends a read and answers it. Returns what the socket got before the
    /// reply, which no request sent earlier was answered ahead of.
    fn read(&mut self) -> Vec<Value> {
        let read = self.submit(&CounterCommand::Read);
        read.reply(Outcome::Ok(CounterAnswer::Value(CounterValue::new(0))));
        self.frames_before_reply(self.last_request)
    }

    /// Sends a mark, and reads on only once the inbox has both pushed and
    /// answered it. Returns what the socket got before the reply.
    ///
    /// Panics if the mark is answered before it is pushed.
    fn mark(&mut self, through: FactNumber) -> Vec<Value> {
        let req_id = self.next_request();
        let mark = mark_frame(req_id, through);
        let taken = self.runtime.block_on(async {
            say(&mut self.socket, &mark).await;
            tokio::select! {
                taken = self.marks_to_push.recv() => taken,
                frames = frames_until(&mut self.socket, is_reply) => {
                    panic!("answered before the mark's push: {frames:?}")
                }
            }
        });
        assert_eq!(taken, Some(through));

        // Replies are written in the order they are made, so had the inbox
        // answered the mark it hasn't pushed yet, that reply would come first.
        self.read();

        self.push_mark.send(()).expect("the inbox waits");
        self.inbox_caught_up();

        self.frames_before_reply(req_id)
    }

    fn frames_before_reply(&mut self, req_id: u32) -> Vec<Value> {
        let mut frames = self
            .runtime
            .block_on(frames_until(&mut self.socket, is_reply));
        let reply = frames.pop().expect("a reply");
        assert_eq!(
            reply["reply"]["req_id"],
            json!(req_id),
            "another request was answered first: {reply}"
        );
        assert!(reply["reply"].get("ok").is_some(), "refused: {reply}");
        frames
    }
}

fn is_reply(frame: &Value) -> bool {
    frame.get("reply").is_some()
}

fn mark_frame(req_id: u32, through: FactNumber) -> Value {
    json!({ "mark_additions": { "req_id": req_id, "through": through.get() } })
}

/// The push of the caller's additions, by their facts.
fn additions(facts: &[u64]) -> Value {
    json!({ "additions": facts })
}

/// The push of the marks on these facts.
fn marked(facts: &[u64]) -> Value {
    json!({ "additions_marked": facts })
}

/// Reads frames until `last` holds for one, and returns them all.
async fn frames_until(socket: &mut TestSocket, last: impl Fn(&Value) -> bool) -> Vec<Value> {
    let mut frames = Vec::new();
    loop {
        let message = socket.next().await.expect("open").expect("ws ok");
        let Message::Text(text) = message else {
            continue;
        };
        let frame: Value = serde_json::from_str(&text).expect("json");
        let done = last(&frame);
        frames.push(frame);
        if done {
            return frames;
        }
    }
}

#[test]
fn an_inbox_push_waiting_when_a_command_is_answered_arrives_on_the_socket_before_the_reply() {
    let mut server = AdditionsServer::start();
    for round in 1..=u64::from(ROUNDS) {
        let before_reply = server.add(FactNumber::new(round));
        let facts: Vec<u64> = (1..=round).collect();
        assert!(
            before_reply.contains(&additions(&facts)),
            "round {round}: the reply overtook the addition's push, after {before_reply:?}"
        );
    }
}

#[test]
fn a_marks_push_arrives_on_the_socket_before_the_marks_reply() {
    let mut server = AdditionsServer::start();
    for round in 1..=u64::from(ROUNDS) {
        let addition = FactNumber::new(round);
        server.add(addition);
        let before_reply = server.mark(addition);
        assert!(
            before_reply.contains(&marked(&[round])),
            "round {round}: the reply overtook the mark's push, after {before_reply:?}"
        );
    }
}

/// The facts these frames mark, which must be pushes of marks all.
fn marks_in(frames: &[Value]) -> Vec<u64> {
    let facts = |frame: &Value| {
        let facts = frame["additions_marked"].as_array();
        let facts = facts.unwrap_or_else(|| panic!("no push of marks: {frame}"));
        facts
            .iter()
            .map(|fact| fact.as_u64().expect("a fact"))
            .collect::<Vec<_>>()
    };
    frames.iter().flat_map(facts).collect()
}

/// A mark names the last fact its page was shown, which a page that was shown
/// nothing can't.
#[test]
fn a_mark_sent_before_the_first_inbox_push_waits_for_it_and_is_taken_as_of_its_fact() {
    let mut server = AdditionsServer::connected();
    for _ in 0..2 {
        let (pending, answer) = server.store_addition();
        pending.reply(Outcome::Ok(answer));
        server.frames_before_reply(server.last_request);
    }
    let (first, second) = (FactNumber::new(1), FactNumber::new(2));

    let early = server.send_mark(first);
    // Read after the mark, so the connection had the mark by then.
    assert_eq!(server.read(), [] as [Value; 0]);

    // Neither mark's push is held back.
    for _ in 0..2 {
        server.push_mark.send(()).expect("the inbox waits");
    }
    server.inbox.start(EPOCH);
    let shown = additions(&[1, 2]);
    let until_shown = server
        .runtime
        .block_on(frames_until(&mut server.socket, |frame| *frame == shown));
    assert_eq!(until_shown, [shown], "the mark overtook the first push");

    // The inbox takes marks in the order they reach it, so one that the
    // connection had dropped would leave this one the first answered.
    let late = server.send_mark(second);
    // The connection may write two marks waiting together as one push.
    let mut pushed = marks_in(&server.frames_before_reply(early));
    assert!(pushed.contains(&1), "answered before its push: {pushed:?}");
    pushed.extend(marks_in(&server.frames_before_reply(late)));
    assert_eq!(pushed, [1, 2]);
    let caller = server.caller;
    let taken_as_of = |mark| InboxMark {
        caller,
        shown: second,
        mark,
    };
    assert_eq!(server.taken.try_recv(), Ok(taken_as_of(first)));
    assert_eq!(server.taken.try_recv(), Ok(taken_as_of(second)));
}

#[test]
fn a_mark_sent_while_the_service_is_frozen_is_taken_and_pushed() {
    let mut server = AdditionsServer::start();
    server.add(FactNumber::new(1));
    server.server.clients.set_intake(Intake::RejectFrozen);
    server.push_mark.send(()).expect("the inbox waits");
    let mark = server.send_mark(FactNumber::new(1));
    assert_eq!(server.frames_before_reply(mark), [marked(&[1])]);
}

#[test]
fn a_mark_sent_while_the_service_takes_no_requests_is_answered_retry_and_never_taken() {
    let mut server = AdditionsServer::start();
    server.add(FactNumber::new(1));
    server.server.clients.set_intake(Intake::RejectRetry);
    // A mark that got through would be pushed and answered.
    server.push_mark.send(()).expect("the inbox waits");
    let refused = server.send_mark(FactNumber::new(1));
    let frames = server
        .runtime
        .block_on(frames_until(&mut server.socket, is_reply));
    assert_eq!(frames, [refused_with(refused as usize, "retry")]);

    server.inbox_caught_up();
    assert!(server.taken.try_recv().is_err(), "taken all the same");
}
