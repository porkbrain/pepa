//! The inbox thread, which folds stored facts into an inbox's tables, takes
//! caller marks, works out what a caller is shown and pushes updates to
//! connected sockets.
//!
//! It opens its own `SQLite` connection only after takeover, when its tables
//! and its row in `inboxes` exist, rests [`INBOX_REST_BETWEEN_WRITES`]
//! between catch-up transactions, and takes the new epoch when a predecessor
//! resumes. Stopped at a fact it can't fold, it folds no more while the service
//! runs on, and still shows the items before that fact and takes marks on
//! them.
//!
//! A mark names the last fact the page was shown. It waits until that fact is
//! folded, and the write that folds it applies it, so the items it marks are
//! those the page was shown; until then it counts in what is shown.
//!
//! The simulation thread hands it the facts pending in memory, which no entry
//! stored yet, each time they change. It takes them before it reads the store,
//! and numbers them in the read that works out what is shown, which checks they
//! still follow the log's head, so none is missing or doubled as an entry
//! stores them.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use pepa_frames::{Encoded, ErrorCode, Outcome, Reply, ReqId};
use pepa_lifecycle::Epoch;
use pepa_primitives::sqlite::WalCheckpoints;
use pepa_primitives::{CallerId, Limit};
use pepa_runtime::{FoldNext, Inbox, PendingFactsAt, ReadBatchArgs};
use pepa_store::{AppTables, FactNumber, Store};
use serde::Serialize;
use tokio::sync::mpsc::OwnedPermit;
#[cfg(any(test, feature = "testing"))]
use tokio::sync::oneshot;

use crate::conf::{
    INBOX_FACTS_PER_READ, INBOX_REST_BETWEEN_WRITES, INBOX_RETRY_FIRST, INBOX_RETRY_MAX,
};

mod pending;

use pending::{Handed, PendingFacts};

/// Identifies one registered client socket within a process.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ConnectionId(u64);

impl ConnectionId {
    pub const ZERO: Self = Self(0);

    #[must_use]
    pub const fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

/// Where the reply to one client request goes, reserved before the message is
/// read.
pub type ReplySlot<R> = OwnedPermit<Encoded<Reply<R>>>;

/// Count of inbox items written in one fold batch.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ItemCount(usize);

impl ItemCount {
    pub const ZERO: Self = Self(0);

    #[must_use]
    pub const fn new(count: usize) -> Self {
        Self(count)
    }

    #[must_use]
    pub const fn get(self) -> usize {
        self.0
    }
}

/// Connected callers and open sockets an [`InboxThread`] pushes live updates
/// to.
pub trait InboxClients: Send + Sync + 'static {
    /// Callers with at least one connection now, closing ones included.
    fn online(&self) -> BTreeSet<CallerId>;

    /// Open connections and their authenticated callers, for priming after
    /// start or resume.
    fn online_connections(&self) -> Vec<(ConnectionId, CallerId)>;
}

impl InboxClients for () {
    fn online(&self) -> BTreeSet<CallerId> {
        BTreeSet::new()
    }

    fn online_connections(&self) -> Vec<(ConnectionId, CallerId)> {
        Vec::new()
    }
}

/// What [`InboxThread`] needs of an [`Inbox`] beyond folding: its tables,
/// marks, shown items, command-result confirmation and client pushes.
pub trait ServedInbox: Inbox + Send + 'static {
    const TABLES: AppTables;
    type Clients: InboxClients;
    type CommandResult: Serialize + Send + 'static;
    type Mark: Clone + Send + 'static;
    /// What a caller is shown.
    type Shown: Send + 'static;
    /// What of it a push holds, compared to push only what changed.
    type Pushed: PartialEq + Send;
    /// How many items a push shows.
    const PUSHED_AT_MOST: Limit;

    /// Successful command result confirming an applied mark on a connection.
    fn mark_applied() -> Self::CommandResult;
    fn callers_in(batch: &Self::Batch) -> BTreeSet<CallerId>;
    fn items_in(batch: &Self::Batch) -> ItemCount;

    /// Applies `taken` under the owning epoch.
    ///
    /// # Errors
    ///
    /// Returns [`pepa_store::Error::EpochLost`] when the epoch moved on, or any
    /// `SQLite` error from writing the mark.
    fn take_mark(&self, store: &mut Store, taken: TakeMark<Self::Mark>) -> pepa_store::Result<()>;

    /// One answer per ask, in order.
    ///
    /// # Errors
    ///
    /// Returns [`ShowError::Store`] on `SQLite` or epoch errors, or
    /// [`ShowError::Other`] when decoding stored rows fails.
    fn show(&self, store: &Store, args: ShowArgs<'_>) -> Result<Shown<Self::Shown>, ShowError>;

    fn pushed(shown: Self::Shown) -> Self::Pushed;

    /// To every connection of `changed.caller`.
    fn push_changed(&self, clients: &Self::Clients, changed: PushChanged<'_, Self>);

    /// To `connected.connections` only, which were just welcomed.
    fn push_connected(&self, clients: &Self::Clients, connected: PushConnected<'_, Self>);

    /// After a mark was taken; `last` is what `caller` was pushed before it.
    fn push_marked(&self, clients: &Self::Clients, marked: Marked<'_, Self>);

    /// Records how long writing a non-empty fold batch took, so each binary
    /// records under its own metric namespace.
    fn record_write_duration(&self, _elapsed: Duration) {}
}

/// Inputs to [`ServedInbox::take_mark`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TakeMark<M> {
    pub epoch: Epoch,
    pub mark: InboxMark<M>,
}

/// Inputs to [`ServedInbox::show`].
#[derive(Debug)]
pub struct ShowArgs<'a> {
    pub asks: &'a [(CallerId, Limit)],
    /// Pending facts from the simulation, numbered after the stored ones.
    pub pending: &'a [(FactNumber, &'a pepa_store::Fact)],
    pub stuck: Option<FactNumber>,
    pub facts_per_read: Limit,
}

/// What [`ServedInbox::show`] worked out, and the last fact it took in.
#[derive(Debug)]
pub struct Shown<S> {
    pub shown: Vec<S>,
    pub through: FactNumber,
}

/// Errors from [`ServedInbox::show`].
#[derive(Debug, thiserror::Error)]
pub enum ShowError {
    #[error(transparent)]
    Store(#[from] pepa_store::Error),
    #[error("{0}")]
    Other(#[source] Box<dyn std::error::Error + Send + Sync + 'static>),
}

/// Inputs to [`ServedInbox::push_changed`].
#[derive(Debug)]
pub struct PushChanged<'a, I: ServedInbox + ?Sized> {
    pub caller: CallerId,
    pub through: FactNumber,
    pub pushed: &'a I::Pushed,
}

/// Inputs to [`ServedInbox::push_connected`].
#[derive(Debug)]
pub struct PushConnected<'a, I: ServedInbox + ?Sized> {
    pub connections: &'a [ConnectionId],
    pub through: FactNumber,
    pub pushed: &'a I::Pushed,
}

/// Inputs to [`ServedInbox::push_marked`].
#[derive(Debug)]
pub struct Marked<'a, I: ServedInbox + ?Sized> {
    pub caller: CallerId,
    pub mark: I::Mark,
    pub through: FactNumber,
    pub last: Option<&'a I::Pushed>,
    pub fresh: &'a I::Pushed,
}

/// The inbox side of the shared control state created by [`channel`].
pub struct InboxControl<I: ServedInbox>(Arc<Control<I>>);

impl<I: ServedInbox> fmt::Debug for InboxControl<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("InboxControl").finish_non_exhaustive()
    }
}

/// Creates a handle for connections to send marks and presence to an inbox
/// created later with [`InboxThread::for_clients`].
#[must_use]
pub fn channel<I: ServedInbox>() -> (InboxHandle<I>, InboxControl<I>) {
    let control = Arc::new(Control::new());
    (
        InboxHandle {
            control: Arc::clone(&control),
        },
        InboxControl(control),
    )
}

/// Inputs to [`InboxThread::for_clients`].
pub struct InboxClientsArgs<I: ServedInbox> {
    pub inbox: I,
    pub path: PathBuf,
    pub checkpoints: WalCheckpoints,
    pub control: InboxControl<I>,
    pub clients: Arc<I::Clients>,
}

impl<I: ServedInbox + fmt::Debug> fmt::Debug for InboxClientsArgs<I>
where
    I::Clients: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InboxClientsArgs")
            .field("inbox", &self.inbox)
            .field("path", &self.path)
            .field("checkpoints", &self.checkpoints)
            .field("control", &self.control)
            .field("clients", &self.clients)
            .finish()
    }
}

/// Inputs to [`InboxThread::with_hooks`].
#[derive(Debug)]
pub struct InboxHooksArgs<I> {
    pub inbox: I,
    pub path: PathBuf,
    pub checkpoints: WalCheckpoints,
    pub hooks: Arc<InboxHooks>,
}

/// Owns the inbox thread and its wakeup state.
///
/// The thread and its `SQLite` connection start lazily on the first
/// [`Self::start`] after takeover. Dropping it stops and joins the thread.
pub struct InboxThread<I: ServedInbox> {
    inbox: Option<I>,
    path: PathBuf,
    checkpoints: WalCheckpoints,
    control: Arc<Control<I>>,
    clients: Option<Arc<I::Clients>>,
    thread: Option<JoinHandle<()>>,
    handed: Handed,
    hooks: Arc<InboxHooks>,
}

impl<I: ServedInbox> fmt::Debug for InboxThread<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InboxThread")
            .field("path", &self.path)
            .field("checkpoints", &self.checkpoints)
            .field("spawned", &self.thread.is_some())
            .finish_non_exhaustive()
    }
}

struct Control<I: ServedInbox> {
    state: Mutex<State<I>>,
    wake: Condvar,
}

/// Whether [`Runner::push_updates`] primes every open connection or only
/// changed callers and newly welcomed connections.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum PushScope {
    #[default]
    Changed,
    All,
}

/// Whether [`Runner::push_updates`] succeeded or hit a transient store error
/// while the epoch is still live.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PushOutcome {
    Ok,
    Transient,
}

struct State<I: ServedInbox> {
    /// The epoch to write under, or `None` while paused or after losing an
    /// epoch until the next [`InboxThread::start`].
    epoch: Option<Epoch>,
    /// Set when facts were appended or when a start/resume asks for a sweep.
    dirty: bool,
    /// Set when the owner drops, so the thread exits promptly, or once the
    /// thread has ended; requests are then dropped unanswered.
    shutdown: bool,
    /// Handed over and not taken yet; a newer handover replaces it.
    pending: Option<PendingFacts>,
    /// Marks to take and callers to show, in the order they came.
    requests: Vec<Request<I>>,
    /// Prime every open connection after start, resume or a transient push
    /// failure.
    push_scope: PushScope,
    /// Newly welcomed connections that need their initial snapshot.
    connected: Vec<(ConnectionId, CallerId)>,
    /// Callers whose last connection closed, to forget from `last_shown`.
    left: BTreeSet<CallerId>,
    /// Online callers whose stored facts were just appended.
    dirty_callers: BTreeSet<CallerId>,
}

impl<I: ServedInbox> Default for State<I> {
    fn default() -> Self {
        Self {
            epoch: None,
            dirty: false,
            shutdown: false,
            pending: None,
            requests: Vec::new(),
            push_scope: PushScope::Changed,
            connected: Vec::new(),
            left: BTreeSet::new(),
            dirty_callers: BTreeSet::new(),
        }
    }
}

/// Where a mark's confirmation goes.
enum MarkReply<R> {
    #[cfg(any(test, feature = "testing"))]
    Oneshot(oneshot::Sender<Result<(), Retry>>),
    Connection {
        req_id: ReqId,
        slot: ReplySlot<R>,
    },
}

impl<R: Serialize> MarkReply<R> {
    fn send(self, result: Result<(), Retry>, applied: impl FnOnce() -> R) {
        match self {
            #[cfg(any(test, feature = "testing"))]
            Self::Oneshot(reply) => {
                let _gone = reply.send(result);
            }
            Self::Connection { req_id, slot } => {
                let outcome = match result {
                    Ok(()) => Outcome::Ok(applied()),
                    Err(Retry) => Outcome::Error(ErrorCode::Retry),
                };
                slot.send(pepa_frames::reply(req_id, outcome));
            }
        }
    }

    fn shutdown(self) {
        match self {
            #[cfg(any(test, feature = "testing"))]
            Self::Oneshot(reply) => drop(reply),
            Self::Connection { req_id, slot } => {
                slot.send(pepa_frames::reply(req_id, Outcome::Error(ErrorCode::Retry)));
            }
        }
    }
}

/// What a connection or test asks of the inbox thread through an [`InboxHandle`].
enum Request<I: ServedInbox> {
    Mark {
        mark: InboxMark<I::Mark>,
        reply: MarkReply<I::CommandResult>,
    },
    #[cfg(any(test, feature = "testing"))]
    Shown {
        caller: CallerId,
        at_most: Limit,
        reply: oneshot::Sender<Result<ShownItems<I::Shown>, Retry>>,
    },
}

/// A caller's mark, and the last fact their page was shown before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InboxMark<M> {
    pub caller: CallerId,
    pub shown: FactNumber,
    pub mark: M,
}

/// The inbox can't take or answer this now, as it is paused, lost its epoch,
/// failed to read or write, or is stopped short of the fact a mark names;
/// ask again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retry;

/// What a caller is shown of an inbox's items, and the last fact it was made
/// of, which a mark sent from it names.
#[cfg(any(test, feature = "testing"))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShownItems<S> {
    pub shown: S,
    pub through: FactNumber,
}

/// Asks the inbox thread for marks, connections and what a caller is shown,
/// without waiting for it.
pub struct InboxHandle<I: ServedInbox> {
    control: Arc<Control<I>>,
}

impl<I: ServedInbox> Clone for InboxHandle<I> {
    fn clone(&self) -> Self {
        Self {
            control: Arc::clone(&self.control),
        }
    }
}

impl<I: ServedInbox> fmt::Debug for InboxHandle<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InboxHandle").finish_non_exhaustive()
    }
}

impl<I: ServedInbox> InboxHandle<I> {
    /// Whether the inbox thread can still accept mark requests.
    #[must_use]
    pub fn is_available(&self) -> bool {
        !self
            .control
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .shutdown
    }

    /// Takes `mark`, pushing its update before answering `slot`.
    pub fn mark_connection(
        &self,
        mark: InboxMark<I::Mark>,
        req_id: ReqId,
        slot: ReplySlot<I::CommandResult>,
    ) {
        self.ask(Request::Mark {
            mark,
            reply: MarkReply::Connection { req_id, slot },
        });
    }

    /// Tells the inbox a caller's connection was welcomed and needs its
    /// initial snapshot.
    pub fn connected(&self, connection: ConnectionId, caller: CallerId) {
        let mut state = self
            .control
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if state.shutdown {
            return;
        }
        state.connected.push((connection, caller));
        self.control.wake.notify_one();
    }

    /// Tells the inbox a caller's last connection closed.
    pub fn left(&self, caller: CallerId) {
        let mut state = self
            .control
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if state.shutdown {
            return;
        }
        state.left.insert(caller);
        self.control.wake.notify_one();
    }

    /// Takes `mark`, which is applied once the fact it names is folded.
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn mark(&self, mark: InboxMark<I::Mark>) -> oneshot::Receiver<Result<(), Retry>> {
        let (reply, answer) = oneshot::channel();
        self.ask(Request::Mark {
            mark,
            reply: MarkReply::Oneshot(reply),
        });
        answer
    }

    /// Up to `at_most` of `caller`'s newest items, as they are shown.
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn shown(
        &self,
        caller: CallerId,
        at_most: Limit,
    ) -> oneshot::Receiver<Result<ShownItems<I::Shown>, Retry>> {
        let (reply, answer) = oneshot::channel();
        self.ask(Request::Shown {
            caller,
            at_most,
            reply,
        });
        answer
    }

    fn ask(&self, request: Request<I>) {
        let mut state = self
            .control
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if state.shutdown {
            drop(state);
            shutdown_request(request);
            return;
        }
        state.requests.push(request);
        self.control.wake.notify_one();
    }
}

impl<I: ServedInbox> Control<I> {
    fn new() -> Self {
        Self {
            state: Mutex::new(State::default()),
            wake: Condvar::new(),
        }
    }
}

/// What the thread takes from [`State`] when it wakes.
struct Taken<I: ServedInbox> {
    /// Whether to fold the facts stored since.
    fold: bool,
    requests: Vec<Request<I>>,
    push_scope: PushScope,
    connected: Vec<(ConnectionId, CallerId)>,
    left: BTreeSet<CallerId>,
    dirty_callers: BTreeSet<CallerId>,
}

/// What one catch-up sweep ended in.
enum FoldOutcome {
    CaughtUp,
    PausedOrShutdown,
    EpochLost(Epoch),
    /// Stopped at this fact, which it can't fold.
    Halt(FactNumber),
    Transient(pepa_store::Error),
}

impl<I: ServedInbox> InboxThread<I> {
    /// Prepares an inbox for `path` without opening a connection or spawning
    /// a thread until [`Self::start`].
    #[must_use]
    pub fn new(inbox: I, path: PathBuf, checkpoints: WalCheckpoints) -> Self {
        Self::with_hooks(InboxHooksArgs {
            inbox,
            path,
            checkpoints,
            hooks: Arc::new(InboxHooks::production()),
        })
    }

    /// Prepares an inbox wired to `args.clients` and the pre-created
    /// `args.control`.
    #[must_use]
    pub fn for_clients(args: InboxClientsArgs<I>) -> Self {
        Self {
            inbox: Some(args.inbox),
            path: args.path,
            checkpoints: args.checkpoints,
            control: args.control.0,
            clients: Some(args.clients),
            thread: None,
            handed: Handed::default(),
            hooks: Arc::new(InboxHooks::production()),
        }
    }

    /// Prepares an inbox with explicit read limits, rest behaviour and
    /// optional test event taps.
    #[must_use]
    pub fn with_hooks(args: InboxHooksArgs<I>) -> Self {
        Self {
            inbox: Some(args.inbox),
            path: args.path,
            checkpoints: args.checkpoints,
            control: Arc::new(Control::new()),
            clients: None,
            thread: None,
            handed: Handed::default(),
            hooks: args.hooks,
        }
    }

    /// Starts the inbox thread on the first takeover, or updates its epoch and
    /// wakes it when a predecessor resumes.
    ///
    /// # Panics
    ///
    /// If the operating system refuses to spawn the inbox thread on the first
    /// call.
    pub fn start(&mut self, epoch: Epoch) {
        {
            let mut state = self
                .control
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state.epoch = Some(epoch);
            state.dirty = true;
            state.push_scope = PushScope::All;
            self.control.wake.notify_one();
        }
        if self.thread.is_none() {
            let inbox = self.inbox.take().expect("inbox moved once on first start");
            let path = self.path.clone();
            let checkpoints = self.checkpoints;
            let control = Arc::clone(&self.control);
            let clients = self.clients.clone();
            let hooks = Arc::clone(&self.hooks);
            let handle = std::thread::Builder::new()
                .name("inbox".to_owned())
                .spawn(move || {
                    if let Some(mut runner) = Runner::open(&RunArgs {
                        inbox: &inbox,
                        path: &path,
                        checkpoints,
                        control: &control,
                        clients: clients.as_deref(),
                        hooks: &hooks,
                    }) {
                        runner.run();
                    }
                    let unanswered = {
                        let mut state =
                            control.state.lock().unwrap_or_else(PoisonError::into_inner);
                        state.shutdown = true;
                        std::mem::take(&mut state.requests)
                    };
                    shutdown_requests(unanswered);
                })
                .expect("spawning the inbox thread");
            self.thread = Some(handle);
        }
    }

    /// Pauses folding while the simulation is drained or stopped.
    pub fn pause(&self) {
        let mut state = self
            .control
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.epoch = None;
        self.control.wake.notify_one();
    }

    /// Wakes the inbox after an append that stored facts.
    pub fn wake(&self) {
        self.wake_callers(std::iter::empty());
    }

    /// Wakes the inbox after an append that stored facts for `callers`.
    pub fn wake_callers(&self, callers: impl IntoIterator<Item = CallerId>) {
        let mut state = self
            .control
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let before = state.dirty_callers.len();
        state.dirty_callers.extend(callers);
        let grew = state.dirty_callers.len() > before;
        if !state.dirty || grew {
            state.dirty = true;
            self.control.wake.notify_one();
        }
    }

    /// Hands over the facts pending in memory if they changed since the last
    /// handover, and wakes the thread. The thread never holds the lock this
    /// takes across a read or write of the store, so the simulation never
    /// waits for one.
    pub fn hand_over(&mut self, pending: PendingFactsAt<'_>) {
        let Some(facts) = self.handed.changed(pending) else {
            return;
        };
        #[cfg(any(test, feature = "testing"))]
        let count = facts.count();
        // Dropped once the lock is let go, as it may hold the last handle on
        // many facts.
        let _replaced = {
            let mut state = self
                .control
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            self.control.wake.notify_one();
            state.pending.replace(facts)
        };
        // Once the thread can take them, so a request sent on seeing the
        // event is answered with them.
        #[cfg(any(test, feature = "testing"))]
        self.hooks.record(InboxEvent::HandedOver(count));
    }

    /// Returns a handle to ask the thread for marks, presence updates and what
    /// a caller is shown.
    #[must_use]
    pub fn handle(&self) -> InboxHandle<I> {
        InboxHandle {
            control: Arc::clone(&self.control),
        }
    }

    #[cfg(test)]
    #[must_use]
    pub fn is_spawned(&self) -> bool {
        self.thread.is_some()
    }
}

fn shutdown_request<I: ServedInbox>(request: Request<I>) {
    match request {
        Request::Mark { reply, .. } => reply.shutdown(),
        #[cfg(any(test, feature = "testing"))]
        Request::Shown { .. } => {}
    }
}

fn shutdown_requests<I: ServedInbox>(requests: Vec<Request<I>>) {
    for request in requests {
        shutdown_request(request);
    }
}

impl<I: ServedInbox> Drop for InboxThread<I> {
    fn drop(&mut self) {
        // Answered with Retry or dropped outside the lock, as no thread may
        // be left to handle them.
        let unanswered = {
            let mut state = self
                .control
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state.shutdown = true;
            state.epoch = None;
            self.control.wake.notify_all();
            std::mem::take(&mut state.requests)
        };
        shutdown_requests(unanswered);
        if !std::thread::panicking()
            && let Some(thread) = self.thread.take()
        {
            let _ = thread.join();
        }
    }
}

/// Whether [`InboxThread`] sleeps between back-to-back catch-up transactions
/// or skips the sleep in deterministic tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestBetweenWrites {
    Sleep(Duration),
    #[cfg(any(test, feature = "testing"))]
    Skip,
}

/// Configurable limits and optional test observation points for [`InboxThread`].
pub struct InboxHooks {
    pub facts_per_read: Limit,
    pub rest_between_writes: RestBetweenWrites,
    #[cfg(any(test, feature = "testing"))]
    pub events: Option<std::sync::mpsc::Sender<InboxEvent>>,
}

impl fmt::Debug for InboxHooks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InboxHooks")
            .field("facts_per_read", &self.facts_per_read)
            .field("rest_between_writes", &self.rest_between_writes)
            .finish_non_exhaustive()
    }
}

/// Lifecycle and fold milestones emitted by an [`InboxThread`] to test
/// observers.
#[cfg(any(test, feature = "testing"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InboxEvent {
    Opened,
    BatchWritten {
        after: FactNumber,
        through: FactNumber,
        items: ItemCount,
    },
    Rested(Duration),
    CaughtUp(FactNumber),
    /// The simulation handed over this many pending facts.
    HandedOver(pepa_store::FactCount),
    EpochLost(Epoch),
    Halted(FactNumber),
}

impl InboxHooks {
    #[must_use]
    pub const fn production() -> Self {
        Self {
            facts_per_read: INBOX_FACTS_PER_READ,
            rest_between_writes: RestBetweenWrites::Sleep(INBOX_REST_BETWEEN_WRITES),
            #[cfg(any(test, feature = "testing"))]
            events: None,
        }
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn observed(events: std::sync::mpsc::Sender<InboxEvent>) -> Arc<Self> {
        Self::observed_with_rest(events, RestBetweenWrites::Skip)
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn observed_with_rest(
        events: std::sync::mpsc::Sender<InboxEvent>,
        rest_between_writes: RestBetweenWrites,
    ) -> Arc<Self> {
        Arc::new(Self {
            facts_per_read: INBOX_FACTS_PER_READ,
            rest_between_writes,
            events: Some(events),
        })
    }

    #[cfg(any(test, feature = "testing"))]
    fn record(&self, event: InboxEvent) {
        if let Some(sender) = &self.events {
            let _ = sender.send(event);
        }
    }
}

/// Waits for events from `rx` until `stop` matches one, and returns them all.
///
/// # Panics
///
/// If every sender is dropped before an event matches.
#[cfg(any(test, feature = "testing"))]
pub fn collect_until(
    rx: &std::sync::mpsc::Receiver<InboxEvent>,
    mut stop: impl FnMut(InboxEvent) -> bool,
) -> Vec<InboxEvent> {
    let mut seen = Vec::new();
    loop {
        let event = rx
            .recv()
            .unwrap_or_else(|_| panic!("the inbox's events ended early; saw {seen:?}"));
        seen.push(event);
        if stop(event) {
            return seen;
        }
    }
}

struct RunArgs<'a, I: ServedInbox> {
    inbox: &'a I,
    path: &'a Path,
    checkpoints: WalCheckpoints,
    control: &'a Control<I>,
    clients: Option<&'a I::Clients>,
    hooks: &'a InboxHooks,
}

/// Inputs to [`Runner::push_updates`].
struct PushUpdatesArgs<'a, C> {
    clients: &'a C,
    scope: PushScope,
    connected: Vec<(ConnectionId, CallerId)>,
    dirty_callers: &'a BTreeSet<CallerId>,
}

/// Thread-local execution context owning the inbox's `SQLite` connection,
/// handed-over pending facts, cached per-caller pushed views, and stuck cursor.
struct Runner<'a, I: ServedInbox> {
    inbox: &'a I,
    control: &'a Control<I>,
    clients: Option<&'a I::Clients>,
    hooks: &'a InboxHooks,
    store: Store,
    pending: PendingFacts,
    last_shown: BTreeMap<CallerId, I::Pushed>,
    /// The first fact the inbox can't fold, once it stopped there.
    stuck: Option<FactNumber>,
}

impl<'a, I: ServedInbox> Runner<'a, I> {
    fn open(args: &RunArgs<'a, I>) -> Option<Self> {
        let store = open_store::<I>(args.path, args.checkpoints, args.control)?;
        #[cfg(any(test, feature = "testing"))]
        args.hooks.record(InboxEvent::Opened);
        Some(Self {
            inbox: args.inbox,
            control: args.control,
            clients: args.clients,
            hooks: args.hooks,
            store,
            pending: PendingFacts::default(),
            last_shown: BTreeMap::new(),
            stuck: None,
        })
    }

    fn run(&mut self) {
        let mut retry_delay = INBOX_RETRY_FIRST;
        loop {
            let Some(mut taken) = wait_for_work(self.control, &mut self.pending) else {
                return;
            };
            let mut transient = None;
            if taken.fold && self.stuck.is_none() {
                match self.fold_until_caught_up(&mut taken.dirty_callers) {
                    FoldOutcome::CaughtUp | FoldOutcome::PausedOrShutdown => {}
                    FoldOutcome::EpochLost(lost) => self.lose_epoch(lost),
                    FoldOutcome::Halt(at) => self.stuck = Some(at),
                    FoldOutcome::Transient(err) => transient = Some(err),
                }
            }
            if let Some(clients) = self.clients
                && !taken.left.is_empty()
            {
                let online = clients.online();
                for caller in taken.left {
                    if !online.contains(&caller) {
                        self.last_shown.remove(&caller);
                    }
                }
            }
            let answer_outcome = self.answer(taken.requests);
            let push_outcome = match self.clients {
                Some(clients) => self.push_updates(PushUpdatesArgs {
                    clients,
                    scope: taken.push_scope,
                    connected: taken.connected,
                    dirty_callers: &taken.dirty_callers,
                }),
                None => PushOutcome::Ok,
            };
            let had_push_failure =
                answer_outcome == PushOutcome::Transient || push_outcome == PushOutcome::Transient;
            if transient.is_none() && !had_push_failure {
                retry_delay = INBOX_RETRY_FIRST;
            }
            if transient.is_some() || had_push_failure {
                if let Some(err) = &transient {
                    tracing::warn!(%err, "inbox failed transiently, retrying");
                }
                if !wait_backoff(self.control, retry_delay) {
                    return;
                }
                retry_delay = (retry_delay * 2).min(INBOX_RETRY_MAX);
                if transient.is_some() {
                    mark_dirty(self.control);
                }
            }
        }
    }

    /// Takes the marks in the order they came (pushing each accepted mark to
    /// the caller's connections before confirming it), then works out what each
    /// caller asked for is shown, in one read, so it holds every mark taken.
    fn answer(&mut self, requests: Vec<Request<I>>) -> PushOutcome {
        let mut outcome = PushOutcome::Ok;
        #[cfg(any(test, feature = "testing"))]
        let mut shown = Vec::new();
        for request in requests {
            match request {
                Request::Mark { mark, reply } => {
                    let mut result = self.take_mark(mark.clone());
                    if result.is_ok()
                        && let Some(clients) = self.clients
                        && self.push_after_mark(clients, mark).is_err()
                    {
                        if current_epoch(self.control).is_some() {
                            set_push_all(self.control);
                            outcome = PushOutcome::Transient;
                        }
                        result = Err(Retry);
                    }
                    reply.send(result, I::mark_applied);
                }
                #[cfg(any(test, feature = "testing"))]
                Request::Shown {
                    caller,
                    at_most,
                    reply,
                } => shown.push((caller, at_most, reply)),
            }
        }
        #[cfg(any(test, feature = "testing"))]
        if !shown.is_empty() {
            let asks: Vec<(CallerId, Limit)> = shown
                .iter()
                .map(|&(caller, at_most, _)| (caller, at_most))
                .collect();
            match self.show(&asks) {
                Ok(answers) => {
                    for ((.., reply), item) in shown.into_iter().zip(answers.shown) {
                        let _gone = reply.send(Ok(ShownItems {
                            shown: item,
                            through: answers.through,
                        }));
                    }
                }
                Err(Retry) => {
                    for (.., reply) in shown {
                        let _gone = reply.send(Err(Retry));
                    }
                }
            }
        }
        outcome
    }

    /// Pushes an update after a mark was taken and remembers the new pushed value.
    fn push_after_mark(
        &mut self,
        clients: &I::Clients,
        mark: InboxMark<I::Mark>,
    ) -> Result<(), Retry> {
        let mut answers = self.show(&[(mark.caller, I::PUSHED_AT_MOST)])?;
        let Some(shown_item) = answers.shown.pop() else {
            return Err(Retry);
        };
        let fresh = I::pushed(shown_item);
        self.inbox.push_marked(
            clients,
            Marked {
                caller: mark.caller,
                mark: mark.mark,
                through: answers.through,
                last: self.last_shown.get(&mark.caller),
                fresh: &fresh,
            },
        );
        self.last_shown.insert(mark.caller, fresh);
        Ok(())
    }

    /// Pushes updated snapshots to online callers whose items changed and
    /// initial snapshots to newly welcomed connections.
    fn push_updates(&mut self, args: PushUpdatesArgs<'_, I::Clients>) -> PushOutcome {
        let PushUpdatesArgs {
            clients,
            scope,
            connected,
            dirty_callers,
        } = args;
        let mut new_conns: BTreeMap<CallerId, Vec<ConnectionId>> = BTreeMap::new();
        if scope == PushScope::All {
            for (conn_id, caller) in clients.online_connections() {
                new_conns.entry(caller).or_default().push(conn_id);
            }
        }
        for (conn_id, caller) in connected {
            let list = new_conns.entry(caller).or_default();
            if !list.contains(&conn_id) {
                list.push(conn_id);
            }
        }
        let mut callers: BTreeSet<CallerId> = new_conns.keys().copied().collect();
        if !dirty_callers.is_empty() {
            let online = clients.online();
            for &caller in dirty_callers {
                if online.contains(&caller) {
                    callers.insert(caller);
                }
            }
        }
        if callers.is_empty() {
            return PushOutcome::Ok;
        }
        let asks: Vec<(CallerId, Limit)> = callers
            .iter()
            .map(|&caller| (caller, I::PUSHED_AT_MOST))
            .collect();
        let Ok(answers) = self.show(&asks) else {
            if current_epoch(self.control).is_some() {
                set_push_all(self.control);
                return PushOutcome::Transient;
            }
            return PushOutcome::Ok;
        };
        for (caller, shown_item) in callers.into_iter().zip(answers.shown) {
            let fresh = I::pushed(shown_item);
            if self.last_shown.get(&caller) != Some(&fresh) {
                self.inbox.push_changed(
                    clients,
                    PushChanged {
                        caller,
                        through: answers.through,
                        pushed: &fresh,
                    },
                );
                self.last_shown.insert(caller, fresh);
            } else if let Some(connections) = new_conns.get(&caller) {
                self.inbox.push_connected(
                    clients,
                    PushConnected {
                        connections,
                        through: answers.through,
                        pushed: &fresh,
                    },
                );
            }
        }
        PushOutcome::Ok
    }

    /// Takes a mark under the current epoch, unless it names a fact at or past
    /// the one the inbox stopped at, which it can't apply until a build folds
    /// that fact.
    fn take_mark(&mut self, mark: InboxMark<I::Mark>) -> Result<(), Retry> {
        let Some(epoch) = current_epoch(self.control) else {
            return Err(Retry);
        };
        if self.stuck.is_some_and(|stuck| mark.shown >= stuck) {
            return Err(Retry);
        }
        match self
            .inbox
            .take_mark(&mut self.store, TakeMark { epoch, mark })
        {
            Ok(()) => Ok(()),
            Err(pepa_store::Error::EpochLost) => {
                self.lose_epoch(epoch);
                Err(Retry)
            }
            Err(err) => {
                tracing::warn!(%err, "inbox couldn't take a mark");
                Err(Retry)
            }
        }
    }

    /// What each of `asks` is shown, read in one snapshot with pending facts
    /// from the simulation numbered after the stored ones.
    fn show(&self, asks: &[(CallerId, Limit)]) -> Result<Shown<I::Shown>, Retry> {
        let Some(epoch) = current_epoch(self.control) else {
            return Err(Retry);
        };
        let read = self.store.read_owned::<_, ShowError>(epoch, |store| {
            // In the read that folds them, so an entry that stores them meanwhile
            // shows them stored and not also pending.
            let heads = store.heads()?;
            let pending: Vec<(FactNumber, &pepa_store::Fact)> =
                self.pending.numbered(heads).into_iter().flatten().collect();
            self.inbox.show(
                store,
                ShowArgs {
                    asks,
                    pending: &pending,
                    stuck: self.stuck,
                    facts_per_read: self.hooks.facts_per_read,
                },
            )
        });
        match read {
            Ok(shown) => Ok(shown),
            Err(ShowError::Store(pepa_store::Error::EpochLost)) => {
                self.lose_epoch(epoch);
                Err(Retry)
            }
            Err(err) => {
                tracing::warn!(%err, "inbox couldn't work out the items shown");
                Err(Retry)
            }
        }
    }

    fn lose_epoch(&self, lost: Epoch) {
        clear_stale_epoch(self.control, lost);
        #[cfg(any(test, feature = "testing"))]
        self.hooks.record(InboxEvent::EpochLost(lost));
    }

    fn fold_until_caught_up(&mut self, folded_callers: &mut BTreeSet<CallerId>) -> FoldOutcome {
        loop {
            let Some(epoch) = current_epoch(self.control) else {
                return FoldOutcome::PausedOrShutdown;
            };
            let read = pepa_runtime::read_batch(
                &self.store,
                self.inbox,
                ReadBatchArgs {
                    epoch,
                    facts_per_read: self.hooks.facts_per_read,
                },
            );
            let read = match read {
                Ok(read) => read,
                Err(pepa_store::Error::EpochLost) => return FoldOutcome::EpochLost(epoch),
                Err(err) => return FoldOutcome::Transient(err),
            };

            let writes = read.folded.through != read.after;
            let started = writes.then(Instant::now);
            let round = pepa_runtime::write_batch(&mut self.store, self.inbox, epoch, read);
            if let Some(started) = started {
                self.inbox.record_write_duration(started.elapsed());
            }
            if let Some(written) = round.written {
                folded_callers.extend(I::callers_in(&written.batch));
                #[cfg(any(test, feature = "testing"))]
                self.hooks.record(InboxEvent::BatchWritten {
                    after: written.after,
                    through: written.through,
                    items: I::items_in(&written.batch),
                });
            }
            match round.next {
                FoldNext::More => {
                    if !rest_between_writes(self.control, self.hooks) {
                        return FoldOutcome::PausedOrShutdown;
                    }
                }
                FoldNext::CaughtUp(through) => {
                    #[cfg(any(test, feature = "testing"))]
                    {
                        self.hooks.record(InboxEvent::CaughtUp(through));
                    }
                    #[cfg(not(any(test, feature = "testing")))]
                    let _ = through;
                    return FoldOutcome::CaughtUp;
                }
                FoldNext::EpochLost => return FoldOutcome::EpochLost(epoch),
                FoldNext::Retry(err) => return FoldOutcome::Transient(err),
                FoldNext::Stopped(at) => return self.halt(at),
            }
        }
    }

    #[cfg_attr(
        not(any(test, feature = "testing")),
        expect(clippy::unused_self, reason = "only tests record Halted events")
    )]
    fn halt(&self, at: FactNumber) -> FoldOutcome {
        #[cfg(any(test, feature = "testing"))]
        self.hooks.record(InboxEvent::Halted(at));
        FoldOutcome::Halt(at)
    }
}

/// Opens the inbox's own `SQLite` connection, retrying transient `SQLite`
/// failures with backoff and stopping without affecting the service on
/// permanent schema mismatches.
fn open_store<I: ServedInbox>(
    path: &Path,
    checkpoints: WalCheckpoints,
    control: &Control<I>,
) -> Option<Store> {
    let mut retry_delay = INBOX_RETRY_FIRST;
    loop {
        if is_shutting_down(control) {
            return None;
        }
        match Store::open_existing(path, checkpoints, I::TABLES) {
            Ok(store) => return Some(store),
            Err(
                err @ (pepa_store::Error::UnknownSchema(_)
                | pepa_store::Error::BehindSchema { .. }
                | pepa_store::Error::UnknownAppSchema(_)
                | pepa_store::Error::BehindAppSchema { .. }
                | pepa_store::Error::NotWal(_)),
            ) => {
                tracing::error!(%err, "opening inbox store; stopping inbox while service runs on");
                return None;
            }
            Err(err) => {
                tracing::warn!(%err, "opening inbox store, retrying");
                if !wait_backoff(control, retry_delay) {
                    return None;
                }
                retry_delay = (retry_delay * 2).min(INBOX_RETRY_MAX);
            }
        }
    }
}

fn is_shutting_down<I: ServedInbox>(control: &Control<I>) -> bool {
    control
        .state
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .shutdown
}

fn current_epoch<I: ServedInbox>(control: &Control<I>) -> Option<Epoch> {
    let state = control.state.lock().unwrap_or_else(PoisonError::into_inner);
    if state.shutdown { None } else { state.epoch }
}

/// Waits for facts to fold, connection changes or a page's requests, then
/// takes them with any facts handed over since, before the store is read:
/// taken after, they could follow an entry that read doesn't see yet.
/// Requests are taken without an epoch too, to be answered "retry".
fn wait_for_work<I: ServedInbox>(
    control: &Control<I>,
    pending: &mut PendingFacts,
) -> Option<Taken<I>> {
    let mut state = control.state.lock().unwrap_or_else(PoisonError::into_inner);
    loop {
        if state.shutdown {
            return None;
        }
        let has_epoch = state.epoch.is_some();
        let fold = state.dirty && has_epoch;
        let push = has_epoch
            && (state.push_scope == PushScope::All
                || state.pending.is_some()
                || !state.connected.is_empty()
                || !state.left.is_empty()
                || !state.dirty_callers.is_empty());
        if fold || push || !state.requests.is_empty() {
            if fold {
                state.dirty = false;
            }
            let requests = std::mem::take(&mut state.requests);
            let push_scope = if has_epoch {
                std::mem::take(&mut state.push_scope)
            } else {
                PushScope::Changed
            };
            let connected = if has_epoch {
                std::mem::take(&mut state.connected)
            } else {
                Vec::new()
            };
            let left = if has_epoch {
                std::mem::take(&mut state.left)
            } else {
                BTreeSet::new()
            };
            let mut dirty_callers = if has_epoch {
                std::mem::take(&mut state.dirty_callers)
            } else {
                BTreeSet::new()
            };
            let handed = if has_epoch {
                state.pending.take()
            } else {
                None
            };
            // Freed outside the lock the simulation's handover takes.
            drop(state);
            if let Some(handed) = handed {
                dirty_callers.extend(pending.callers());
                dirty_callers.extend(handed.callers());
                drop(std::mem::replace(pending, handed));
            }
            return Some(Taken {
                fold,
                requests,
                push_scope,
                connected,
                left,
                dirty_callers,
            });
        }
        state = control
            .wake
            .wait(state)
            .unwrap_or_else(PoisonError::into_inner);
    }
}

/// Clears `lost` only if no newer [`InboxThread::start`] has already installed
/// a replacement epoch.
fn clear_stale_epoch<I: ServedInbox>(control: &Control<I>, lost: Epoch) {
    let mut state = control.state.lock().unwrap_or_else(PoisonError::into_inner);
    if state.epoch == Some(lost) {
        state.epoch = None;
    }
}

fn mark_dirty<I: ServedInbox>(control: &Control<I>) {
    let mut state = control.state.lock().unwrap_or_else(PoisonError::into_inner);
    state.dirty = true;
}

fn set_push_all<I: ServedInbox>(control: &Control<I>) {
    let mut state = control.state.lock().unwrap_or_else(PoisonError::into_inner);
    state.push_scope = PushScope::All;
}

/// Waits `delay` before retrying a transient failure, returning `false` on
/// shutdown.
fn wait_backoff<I: ServedInbox>(control: &Control<I>, delay: Duration) -> bool {
    let deadline = Instant::now() + delay;
    let mut state = control.state.lock().unwrap_or_else(PoisonError::into_inner);
    loop {
        if state.shutdown {
            return false;
        }
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            return true;
        };
        let (guard, timeout) = control
            .wake
            .wait_timeout(state, remaining)
            .unwrap_or_else(PoisonError::into_inner);
        state = guard;
        if timeout.timed_out() {
            return !state.shutdown;
        }
    }
}

/// Rests between back-to-back catch-up transactions so `SQLite`'s polling
/// write-lock waiters let waiting appends through. Ignores `dirty` wakes so
/// continuous appends cannot shorten the rest; returns `false` on pause or
/// shutdown.
fn rest_between_writes<I: ServedInbox>(control: &Control<I>, hooks: &InboxHooks) -> bool {
    match hooks.rest_between_writes {
        RestBetweenWrites::Sleep(delay) => {
            let started = Instant::now();
            let rested = sleep_through_wakes(control, started + delay);
            #[cfg(any(test, feature = "testing"))]
            if rested {
                hooks.record(InboxEvent::Rested(started.elapsed()));
            }
            rested
        }
        #[cfg(any(test, feature = "testing"))]
        RestBetweenWrites::Skip => current_epoch(control).is_some(),
    }
}

/// Sleeps until `deadline`, returning `false` as soon as the inbox pauses or
/// shuts down.
fn sleep_through_wakes<I: ServedInbox>(control: &Control<I>, deadline: Instant) -> bool {
    let mut state = control.state.lock().unwrap_or_else(PoisonError::into_inner);
    loop {
        if state.shutdown || state.epoch.is_none() {
            return false;
        }
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            return true;
        };
        let (guard, _) = control
            .wake
            .wait_timeout(state, remaining)
            .unwrap_or_else(PoisonError::into_inner);
        state = guard;
    }
}

#[cfg(test)]
mod tests;
