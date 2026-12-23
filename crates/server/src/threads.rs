//! Store-owning worker threads (`store` takeover, `simulation`, and
//! `snapshot writer`), outside-change polling hooks, and `SQLite` store size
//! measurement.

#[cfg(any(test, feature = "testing"))]
pub mod work_reader;

use std::fmt;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, SyncSender, sync_channel};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

use pepa_frames::{ErrorCode, Outcome, ReqId};
use pepa_lifecycle::{
    Claim, Entries, Epoch, FollowError, Input, Restored, RoomHandover, Seq, SnapshotHash,
    StepFailure,
};
use pepa_primitives::sqlite::WalCheckpoints;
use pepa_primitives::{Bytes, CallerId, ChangeSeq, Freeze, Timestamp};
use pepa_runtime::conf::FOLLOW_ENTRIES_PER_READ;
use pepa_runtime::{
    Abort, App, AppliedBatch, CatchUpProgress, ChangeEntry, CheckFingerprintArgs, ConnectionLogged,
    FingerprintNeed, FollowBatchArgs, Live, ProjectionArgs, Projections, Rejection, ReplayToArgs,
    Submission,
};
use pepa_store::{AppTables, FactCount, LogEntry, ReadOnlyStore, Store, WriteSnapshotArgs};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tracing::Span;
use tracing::field::Empty;

use crate::clients::{ClientFrames, Clients, ClientsObserver};
use crate::conf::MAX_BATCH;
use crate::events::Queue;
use crate::inbox::ReplySlot;
use crate::inbox_slot::{NoInbox, SimulationInbox};
use crate::pushes::{ProjectionPartKey, SharedPushKey};
use crate::rooms::{CommandSink, NoRooms, ServiceRooms};
use crate::standing::StandingSource;
use crate::ws::WireMessage;

/// Count of commands processed in one simulation batch.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BatchSize(usize);

impl BatchSize {
    #[must_use]
    pub const fn new(count: usize) -> Self {
        Self(count)
    }

    #[must_use]
    pub const fn get(self) -> usize {
        self.0
    }
}

/// Count of commands sharing one [`CommandOutcome`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CommandCount(u64);

impl CommandCount {
    #[must_use]
    pub const fn new(count: u64) -> Self {
        Self(count)
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Count of outside changes applied in one batch.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ChangeCount(u64);

impl ChangeCount {
    #[must_use]
    pub const fn new(count: u64) -> Self {
        Self(count)
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Count of remembered recent commands in the simulation envelope.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RecentCount(usize);

impl RecentCount {
    #[must_use]
    pub const fn new(count: usize) -> Self {
        Self(count)
    }

    #[must_use]
    pub const fn get(self) -> usize {
        self.0
    }
}

/// How the simulation answered a command in a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandOutcome {
    Applied,
    Retried,
    Expired,
    Frozen,
    Retry,
    TooFast,
}

impl CommandOutcome {
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Applied => "applied",
            Self::Retried => "retried",
            Self::Expired => "expired",
            Self::Frozen => "frozen",
            Self::Retry => "retry",
            Self::TooFast => "too_fast",
        }
    }
}

/// Which `SQLite` store file [`StoreMeter`] measured.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreFileKind {
    Db,
    Wal,
}

impl StoreFileKind {
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Db => "db",
            Self::Wal => "wal",
        }
    }
}

/// Observer hooks for simulation, takeover and snapshot metrics.
pub trait SimulationObserver: fmt::Debug + Send + Sync + 'static {
    fn on_takeover(&self, _elapsed: Duration) {}
    fn on_restore_replayed(&self, _entries: Entries) {}
    fn on_snapshot_encode(&self, _elapsed: Duration) {}
    fn on_snapshot_write(&self, _elapsed: Duration) {}
    fn on_snapshot_written(&self, _bytes: Bytes, _taken_at: Timestamp) {}
    fn on_snapshot_last_written(&self, _taken_at: Timestamp) {}
    fn on_snapshot_failed(&self) {}
    fn on_entries_since_snapshot(&self, _entries: Entries) {}
    fn on_recent_commands(&self, _count: RecentCount) {}
    fn on_changes_applied(&self, _count: ChangeCount) {}
    fn on_batch_taken(&self, _size: BatchSize, _oldest_wait: Option<Duration>) {}
    fn on_batch_apply(&self, _elapsed: Duration) {}
    fn on_batch_append(&self, _elapsed: Duration) {}
    fn on_command_outcome(&self, _outcome: CommandOutcome, _count: CommandCount) {}
    fn on_simulation_busy(&self, _elapsed: Duration) {}
}

impl SimulationObserver for () {}

/// Observer hooks for periodic store file-size and unfolded-fact probes.
pub trait StoreMeterObserver: Send + Sync + 'static {
    fn on_store_file_bytes(&self, _kind: StoreFileKind, _bytes: Bytes) {}
    fn on_unfolded_facts(&self, _unfolded: FactCount) {}
}

impl StoreMeterObserver for () {}

/// Monotonic identifier fencing log-following [`Work`] items sent by background
/// `tokio` tasks so a task aborted mid-poll cannot mutate [`Simulation`] state
/// after [`Work::DropFollowed`] or [`Work::ReplayTo`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct FollowSession(u64);

impl FollowSession {
    pub const ZERO: Self = Self(0);

    #[must_use]
    pub const fn next(self) -> Self {
        Self(self.0.wrapping_add(1))
    }
}

/// Outcome of one background follow step after
/// [`pepa_lifecycle::FromSuccessor::ReadyToSwitch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FollowAfterReadyOutcome {
    Behind,
    CaughtUp,
    Stopped,
}

/// Work items sent to [`Simulation::run`].
#[derive(Debug)]
pub enum Work<Cmd, Ans, Ch> {
    Restore(Option<Seq>, Span),
    BeginFollow(FollowSession),
    CatchUpSnapshot {
        session: FollowSession,
        reply: oneshot::Sender<Result<CatchUpProgress, FollowError>>,
        span: Span,
    },
    FollowBatch {
        session: FollowSession,
        reply: oneshot::Sender<Result<CatchUpProgress, FollowError>>,
        span: Span,
    },
    FollowAfterReady {
        session: FollowSession,
        reply: oneshot::Sender<FollowAfterReadyOutcome>,
        span: Span,
    },
    CheckFingerprint {
        session: FollowSession,
        seq: Seq,
        sha256: SnapshotHash,
        span: Span,
    },
    DropFollowed,
    ReplayTo(Seq, Span),
    Start(Epoch),
    StartWithRooms {
        epoch: Epoch,
        rooms: RoomHandover,
    },
    Stop(Span),
    Snapshot(Epoch, Span),
    Fingerprint(Epoch, Span),
    Command(Pending<Cmd, Ans>),
    InternalCommand(InternalCommand<Cmd, Ans>),
    Changes(Changes<Ch>),
    Connected(CallerId),
    Left(CallerId),
    #[cfg(any(test, feature = "testing"))]
    Fence,
    #[cfg(any(test, feature = "testing"))]
    Hold(Receiver<()>),
    #[cfg(any(test, feature = "testing"))]
    Barrier(oneshot::Sender<()>),
}

/// Outside changes sent to [`Simulation`] and a reply channel reporting how far
/// they got.
#[derive(Debug)]
pub struct Changes<Ch> {
    pub entries: Vec<ChangeEntry<Ch>>,
    pub reply: oneshot::Sender<ChangesOutcome>,
    pub span: Span,
}

/// Outcome of submitting a page of outside changes to [`Simulation`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangesOutcome {
    Applied,
    /// The simulation is not running commands right now; retry later.
    NotRunning,
}

/// Internal message-submitted command (such as a room settling its result)
/// awaiting a typed [`pepa_runtime::Reply`].
#[derive(Debug)]
pub struct InternalCommand<Cmd, Ans> {
    pub submission: Submission<Cmd>,
    pub reply: oneshot::Sender<pepa_runtime::Reply<Ans>>,
    pub received: Instant,
    pub span: Span,
}

enum QueuedCommand<Cmd, Ans> {
    Client(Pending<Cmd, Ans>),
    Internal(InternalCommand<Cmd, Ans>),
}

impl<Cmd, Ans: serde::Serialize> QueuedCommand<Cmd, Ans> {
    fn received(&self) -> Instant {
        match self {
            Self::Client(pending) => pending.received,
            Self::Internal(internal) => internal.received,
        }
    }

    fn reply_retry(self) {
        match self {
            Self::Client(pending) => pending.reply(Outcome::Error(ErrorCode::Retry)),
            Self::Internal(internal) => {
                let _ = internal.reply.send(Err(Rejection::Retry));
            }
        }
    }

    fn into_parts(self) -> (Submission<Cmd>, ReplyTo<Ans>) {
        match self {
            Self::Client(pending) => pending.into_parts(),
            Self::Internal(internal) => (
                internal.submission,
                ReplyTo::Internal {
                    reply: internal.reply,
                    span: internal.span,
                },
            ),
        }
    }
}

/// A command waiting for the simulation thread, and where its reply goes.
#[derive(Debug)]
pub struct Pending<Cmd, Ans> {
    pub submission: Submission<Cmd>,
    pub req_id: ReqId,
    pub slot: ReplySlot<Ans>,
    pub received: Instant,
    pub span: Span,
}

impl<Cmd, Ans: serde::Serialize> Pending<Cmd, Ans> {
    pub fn reply(self, outcome: Outcome<Ans>) {
        self.into_parts().1.send_client(outcome);
    }

    fn into_parts(self) -> (Submission<Cmd>, ReplyTo<Ans>) {
        (
            self.submission,
            ReplyTo::Client {
                req_id: self.req_id,
                slot: self.slot,
                span: self.span,
            },
        )
    }
}

enum ReplyTo<Ans> {
    Client {
        req_id: ReqId,
        slot: ReplySlot<Ans>,
        span: Span,
    },
    Internal {
        reply: oneshot::Sender<pepa_runtime::Reply<Ans>>,
        span: Span,
    },
}

impl<Ans: serde::Serialize> ReplyTo<Ans> {
    fn send_client(self, outcome: Outcome<Ans>) {
        if let Self::Client { req_id, slot, span } = self {
            if let Outcome::Error(code) = &outcome {
                span.record("outcome", tracing::field::debug(code));
            }
            slot.send(pepa_frames::reply(req_id, outcome));
        }
    }

    fn send_reply(self, reply: pepa_runtime::Reply<Ans>) {
        match self {
            Self::Client { .. } => {
                let outcome = match reply {
                    Ok(result) => Outcome::Ok(result),
                    Err(rejection) => Outcome::Error(ErrorCode::from(rejection)),
                };
                self.send_client(outcome);
            }
            Self::Internal {
                reply: sender,
                span,
            } => {
                if let Err(rejection) = &reply {
                    span.record("outcome", tracing::field::debug(rejection));
                }
                let _ = sender.send(reply);
            }
        }
    }
}

/// Takeover request sent to the dedicated `store` thread.
#[derive(Debug)]
pub struct TakeOver {
    pub claim: Claim,
    pub reply: oneshot::Sender<Input>,
    pub span: Span,
}

/// Receivers handed from [`RealPorts`](crate::RealPorts) to [`start_threads`] on
/// `Effect::Prepare`.
#[derive(Debug)]
pub struct Receivers<Cmd, Ans, Ch, IC> {
    pub simulation: Receiver<Work<Cmd, Ans, Ch>>,
    pub takeovers: Receiver<TakeOver>,
    pub inbox: IC,
}

/// Read-only view of applied [`ChangeSeq`] and [`Freeze`] exposed to outside
/// change pollers.
pub trait ChangeState: Send + Sync + 'static {
    fn applied_change(&self) -> ChangeSeq;
    fn freeze(&self) -> Freeze;
}

impl<S, P, F, O> ChangeState for Clients<S, P, F, O>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    fn applied_change(&self) -> ChangeSeq {
        Clients::applied_change(self)
    }

    fn freeze(&self) -> Freeze {
        Clients::freeze(self)
    }
}

/// Returned by [`ChangeSink::apply`] when the simulation thread has exited.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SinkClosed;

type ChangeSubmitFn<Ch> = dyn Fn(Vec<ChangeEntry<Ch>>, Span) -> Result<oneshot::Receiver<ChangesOutcome>, SinkClosed>
    + Send
    + Sync;

/// Handle passed to [`ChangePoller::spawn`] for reading applied change state and
/// submitting fetched change pages to [`Simulation`].
pub struct ChangeSink<Ch> {
    state: Arc<dyn ChangeState>,
    submit: Arc<ChangeSubmitFn<Ch>>,
}

impl<Ch> Clone for ChangeSink<Ch> {
    fn clone(&self) -> Self {
        Self {
            state: Arc::clone(&self.state),
            submit: Arc::clone(&self.submit),
        }
    }
}

impl<Ch> fmt::Debug for ChangeSink<Ch> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChangeSink").finish_non_exhaustive()
    }
}

impl<Ch: Send + 'static> ChangeSink<Ch> {
    #[must_use]
    pub fn new<Cmd: Send + 'static, Ans: Send + 'static>(
        state: Arc<dyn ChangeState>,
        simulation: Sender<Work<Cmd, Ans, Ch>>,
    ) -> Self {
        Self {
            state,
            submit: Arc::new(move |entries, span| {
                let (reply, outcome) = oneshot::channel();
                simulation
                    .send(Work::Changes(Changes {
                        entries,
                        reply,
                        span,
                    }))
                    .map_err(|_| SinkClosed)?;
                Ok(outcome)
            }),
        }
    }

    #[must_use]
    pub fn applied(&self) -> ChangeSeq {
        self.state.applied_change()
    }

    #[must_use]
    pub fn freeze(&self) -> Freeze {
        self.state.freeze()
    }

    /// Submits `entries` to the simulation thread and awaits their outcome.
    ///
    /// # Errors
    ///
    /// Returns [`SinkClosed`] if the simulation thread has exited.
    pub async fn apply(
        &self,
        entries: Vec<ChangeEntry<Ch>>,
        span: Span,
    ) -> Result<ChangesOutcome, SinkClosed> {
        let rx = (self.submit)(entries, span)?;
        rx.await.map_err(|_| SinkClosed)
    }
}

/// Outside-change poller started on `Effect::StartAccepting` and aborted on
/// `Effect::StopAccepting`.
pub trait ChangePoller<Ch: Send + 'static>: Send + 'static {
    fn spawn(self, sink: ChangeSink<Ch>) -> Option<JoinHandle<()>>;
}

impl<Ch: Send + 'static> ChangePoller<Ch> for () {
    fn spawn(self, _sink: ChangeSink<Ch>) -> Option<JoinHandle<()>> {
        None
    }
}

impl<Ch: Send + 'static, T: ChangePoller<Ch>> ChangePoller<Ch> for Option<T> {
    fn spawn(self, sink: ChangeSink<Ch>) -> Option<JoinHandle<()>> {
        self.and_then(|poller| poller.spawn(sink))
    }
}

#[derive(Debug)]
struct SnapshotPosition {
    stored: Option<Seq>,
    written_by_self: Option<Seq>,
    applied: Seq,
}

/// Shared tracker of the latest stored snapshot position and latest applied log
/// sequence between [`Simulation`] and [`write_snapshots`].
#[derive(Debug)]
pub struct WrittenSnapshot(Mutex<SnapshotPosition>);

impl WrittenSnapshot {
    #[must_use]
    pub fn none() -> Self {
        Self(Mutex::new(SnapshotPosition {
            stored: None,
            written_by_self: None,
            applied: Seq::ZERO,
        }))
    }

    #[must_use]
    pub fn get(&self) -> Option<Seq> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).stored
    }

    #[must_use]
    pub(crate) fn written_by_self(&self) -> Option<Seq> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .written_by_self
    }

    pub fn set_written<O: SimulationObserver>(&self, at: Seq, observer: &O) {
        let since = {
            let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            state.stored = Some(at);
            state.written_by_self = Some(at);
            state.applied.since(at)
        };
        observer.on_entries_since_snapshot(since);
    }

    pub fn set_applied<O: SimulationObserver>(&self, applied: Seq, observer: &O) {
        let since = {
            let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            state.applied = applied;
            applied.since(state.stored.unwrap_or(Seq::ZERO))
        };
        observer.on_entries_since_snapshot(since);
    }

    pub fn set_restored<O: SimulationObserver>(&self, snapshot: Seq, applied: Seq, observer: &O) {
        let since = {
            let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            state.stored = Some(snapshot);
            state.written_by_self = None;
            state.applied = applied;
            applied.since(snapshot)
        };
        observer.on_entries_since_snapshot(since);
    }

    pub fn clear(&self) {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        state.stored = None;
        state.written_by_self = None;
        state.applied = Seq::ZERO;
    }
}

/// An encoded snapshot handed from [`Simulation`] to [`write_snapshots`].
#[derive(Debug)]
pub struct SnapshotJob {
    pub epoch: Epoch,
    pub at: Seq,
    pub data: Vec<u8>,
    pub fingerprint: FingerprintNeed,
    pub taken_at: Timestamp,
    pub span: Span,
}

/// Spawns a named OS thread.
///
/// # Panics
///
/// Panics if the OS refuses to create the thread.
pub(crate) fn spawn_thread(
    name: &str,
    f: impl FnOnce() + Send + 'static,
) -> std::thread::JoinHandle<()> {
    std::thread::Builder::new()
        .name(name.to_owned())
        .spawn(f)
        .expect("spawning a thread")
}

/// Inputs to [`write_snapshots`].
#[derive(Debug)]
pub struct WriteSnapshotsArgs<'a, O: SimulationObserver = ()> {
    pub store: &'a mut Store,
    pub to_write: Receiver<SnapshotJob>,
    pub queue: &'a Queue,
    pub written_snapshot: &'a WrittenSnapshot,
    pub keep_log: Duration,
    pub observer: &'a O,
}

/// Drains `args.to_write` onto `args.store`, running log retention and
/// notifying the lifecycle driver. Aborts the process if a snapshot is ahead of
/// the stored log.
pub fn write_snapshots<O: SimulationObserver>(args: WriteSnapshotsArgs<'_, O>) {
    let WriteSnapshotsArgs {
        store,
        to_write,
        queue,
        written_snapshot,
        keep_log,
        observer,
    } = args;
    for SnapshotJob {
        epoch,
        at,
        data,
        fingerprint,
        taken_at,
        span,
    } in to_write
    {
        let _span = span.enter();
        let write_args = WriteSnapshotArgs {
            epoch,
            at,
            data: &data,
            taken_at,
            keep_log_from: taken_at.saturating_sub(keep_log),
        };
        let started = Instant::now();
        let written = pepa_runtime::write_snapshot(store, write_args, fingerprint);
        observer.on_snapshot_write(started.elapsed());
        match written {
            Ok(input) => {
                if let Input::SnapshotWritten { seq, .. } = input {
                    written_snapshot.set_written(seq, observer);
                    observer.on_snapshot_written(Bytes::new(data.len() as u64), taken_at);
                } else {
                    observer.on_snapshot_failed();
                }
                queue.send_blocking(input);
            }
            Err(Abort(e)) => {
                tracing::error!(%e, "memory is ahead of the log");
                std::process::abort();
            }
        }
    }
}

/// Periodically samples `SQLite` database and WAL sizes plus unfolded inbox
/// fact counts off the simulation and inbox threads.
#[derive(Debug)]
pub struct StoreMeter<O: StoreMeterObserver = ()> {
    path: PathBuf,
    tables: AppTables,
    reader: Option<ReadOnlyStore>,
    observer: Arc<O>,
}

impl StoreMeter<()> {
    #[must_use]
    pub fn new(path: PathBuf, tables: AppTables) -> Self {
        Self::with_observer(path, tables, Arc::new(()))
    }
}

impl<O: StoreMeterObserver> StoreMeter<O> {
    #[must_use]
    pub fn with_observer(path: PathBuf, tables: AppTables, observer: Arc<O>) -> Self {
        Self {
            path,
            tables,
            reader: None,
            observer,
        }
    }

    pub async fn measure(&mut self) {
        measure_store_files(&self.path, &*self.observer).await;
        let path = self.path.clone();
        let tables = self.tables;
        let reader = self.reader.take();
        if let Ok((reader, unfolded)) =
            tokio::task::spawn_blocking(move || read_unfolded(&path, tables, reader)).await
        {
            self.reader = reader;
            if let Some(unfolded) = unfolded {
                self.observer.on_unfolded_facts(unfolded);
            }
        }
    }
}

fn read_unfolded(
    path: &Path,
    tables: AppTables,
    mut reader: Option<ReadOnlyStore>,
) -> (Option<ReadOnlyStore>, Option<FactCount>) {
    let was_open = reader.is_some();
    if reader.is_none() {
        match ReadOnlyStore::open(path, tables) {
            Ok(opened) => reader = Some(opened),
            Err(_) => return (None, None),
        }
    }
    let Some(opened) = reader.as_ref() else {
        return (None, None);
    };
    match opened.snapshot::<_, pepa_store::Error>(Store::unfolded_facts) {
        Ok(unfolded) => (reader, Some(unfolded)),
        Err(err) => {
            if was_open {
                tracing::warn!(%err, "reading unfolded facts for metrics");
            } else {
                tracing::debug!(%err, "reading unfolded facts before store is ready");
            }
            (None, None)
        }
    }
}

async fn measure_store_files<O: StoreMeterObserver>(path: &Path, observer: &O) {
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    for (kind, file_path) in [
        (StoreFileKind::Db, path),
        (StoreFileKind::Wal, Path::new(&wal)),
    ] {
        if let Ok(metadata) = tokio::fs::metadata(file_path).await {
            observer.on_store_file_bytes(kind, Bytes::new(metadata.len()));
        }
    }
}

struct Gathered<T, W> {
    batch: Vec<T>,
    next: Option<W>,
}

fn gather<T, W>(
    batch: Vec<T>,
    work: &Receiver<W>,
    mut take: impl FnMut(W, &mut Vec<T>) -> Option<W>,
) -> Gathered<T, W> {
    let mut gathered = Gathered { batch, next: None };
    while gathered.batch.len() < MAX_BATCH.get() {
        let Ok(item) = work.try_recv() else { break };
        if let Some(other) = take(item, &mut gathered.batch) {
            gathered.next = Some(other);
            break;
        }
    }
    gathered
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CallerSocket {
    Welcomed(CallerId),
    LastClosed(CallerId),
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum DueWake {
    #[default]
    Ready,
    Stalled,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum FollowHealth {
    #[default]
    Healthy,
    Poisoned,
}

/// Inputs to [`Simulation::new`].
pub struct SimulationArgs<A, P, S, PK, F, I = NoInbox, St = (), CO = (), SO = ()>
where
    A: App,
    P: Projections<A>,
    S: SharedPushKey,
    PK: ProjectionPartKey,
    F: ClientFrames<Command = A::Command, Reply = A::Answer>,
    I: SimulationInbox,
    St: StandingSource<A>,
    CO: ClientsObserver<S>,
    SO: SimulationObserver,
{
    pub store: Store,
    pub inbox: I,
    pub snapshots: SyncSender<SnapshotJob>,
    pub queue: Queue,
    pub clients: Arc<Clients<S, PK, F, CO>>,
    pub state: Live<A>,
    pub running: Option<Epoch>,
    pub written_snapshot: Arc<WrittenSnapshot>,
    pub projections: P,
    pub standing: St,
    pub observer: Arc<SO>,
}

impl<A, P, S, PK, F, I, St, CO, SO> fmt::Debug for SimulationArgs<A, P, S, PK, F, I, St, CO, SO>
where
    A: App,
    P: Projections<A>,
    S: SharedPushKey,
    PK: ProjectionPartKey,
    F: ClientFrames<Command = A::Command, Reply = A::Answer>,
    I: SimulationInbox,
    St: StandingSource<A>,
    CO: ClientsObserver<S>,
    SO: SimulationObserver,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SimulationArgs")
            .field("running", &self.running)
            .finish_non_exhaustive()
    }
}

/// Single-threaded deterministic simulation runner driving an [`App`], its
/// [`Projections`], its `SQLite` command log and an optional [`SimulationInbox`].
pub struct Simulation<A, P, S, PK, F, I = NoInbox, St = (), CO = (), SO = (), R = NoRooms>
where
    A: App,
    P: Projections<A>,
    S: SharedPushKey,
    PK: ProjectionPartKey,
    F: ClientFrames<Command = A::Command, Reply = A::Answer>,
    I: SimulationInbox,
    St: StandingSource<A>,
    CO: ClientsObserver<S>,
    SO: SimulationObserver,
    R: ServiceRooms<A::Command, A::Answer>,
{
    store: Store,
    inbox: I,
    snapshots: SyncSender<SnapshotJob>,
    queue: Queue,
    clients: Arc<Clients<S, PK, F, CO>>,
    initial_app: A,
    state: Live<A>,
    restored_snapshot: Option<Seq>,
    restored_hash: Option<(Seq, SnapshotHash)>,
    follow_session: Option<FollowSession>,
    follow_health: FollowHealth,
    running: Option<Epoch>,
    written_snapshot: Arc<WrittenSnapshot>,
    due_wake: DueWake,
    projections: P,
    standing: St,
    observer: Arc<SO>,
    rooms: Arc<R>,
    command_sink: Option<CommandSink<A::Command, A::Answer>>,
}

impl<A, P, S, PK, F, I, St, CO, SO, R> fmt::Debug for Simulation<A, P, S, PK, F, I, St, CO, SO, R>
where
    A: App,
    P: Projections<A>,
    S: SharedPushKey,
    PK: ProjectionPartKey,
    F: ClientFrames<Command = A::Command, Reply = A::Answer>,
    I: SimulationInbox,
    St: StandingSource<A>,
    CO: ClientsObserver<S>,
    SO: SimulationObserver,
    R: ServiceRooms<A::Command, A::Answer>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Simulation")
            .field("running", &self.running)
            .finish_non_exhaustive()
    }
}

enum Next<W> {
    Work(W),
    Due,
    Closed,
}

type WorkOf<A> = Work<<A as App>::Command, <A as App>::Answer, <A as App>::Change>;
type UnpackedBatch<A> = (
    Vec<Submission<<A as App>::Command>>,
    Vec<ReplyTo<<A as App>::Answer>>,
);

impl<A, P, S, PK, F, I, St, CO, SO> Simulation<A, P, S, PK, F, I, St, CO, SO, NoRooms>
where
    A: App,
    P: Projections<A>,
    S: SharedPushKey,
    PK: ProjectionPartKey,
    F: ClientFrames<Command = A::Command, Reply = A::Answer>,
    I: SimulationInbox,
    St: StandingSource<A>,
    CO: ClientsObserver<S>,
    SO: SimulationObserver,
    A::Command: Send + 'static,
    A::Answer: Send + 'static,
{
    #[must_use]
    pub fn new(args: SimulationArgs<A, P, S, PK, F, I, St, CO, SO>) -> Self {
        let initial_app = args.state.logged().app().clone();
        Self {
            store: args.store,
            inbox: args.inbox,
            snapshots: args.snapshots,
            queue: args.queue,
            clients: args.clients,
            initial_app,
            state: args.state,
            restored_snapshot: None,
            restored_hash: None,
            follow_session: None,
            follow_health: FollowHealth::Healthy,
            running: args.running,
            written_snapshot: args.written_snapshot,
            due_wake: DueWake::Ready,
            projections: args.projections,
            standing: args.standing,
            observer: args.observer,
            rooms: Arc::new(NoRooms),
            command_sink: None,
        }
    }
}

impl<A, P, S, PK, F, I, St, CO, SO, R> Simulation<A, P, S, PK, F, I, St, CO, SO, R>
where
    A: App,
    P: Projections<A>,
    S: SharedPushKey,
    PK: ProjectionPartKey,
    F: ClientFrames<Command = A::Command, Reply = A::Answer>,
    I: SimulationInbox,
    St: StandingSource<A>,
    CO: ClientsObserver<S>,
    SO: SimulationObserver,
    R: ServiceRooms<A::Command, A::Answer>,
    A::Command: Send + 'static,
    A::Answer: Send + 'static,
{
    #[must_use]
    pub fn with_rooms<R2: ServiceRooms<A::Command, A::Answer>>(
        self,
        rooms: Arc<R2>,
        command_sink: CommandSink<A::Command, A::Answer>,
    ) -> Simulation<A, P, S, PK, F, I, St, CO, SO, R2> {
        Simulation {
            store: self.store,
            inbox: self.inbox,
            snapshots: self.snapshots,
            queue: self.queue,
            clients: self.clients,
            initial_app: self.initial_app,
            state: self.state,
            restored_snapshot: self.restored_snapshot,
            restored_hash: self.restored_hash,
            follow_session: self.follow_session,
            follow_health: self.follow_health,
            running: self.running,
            written_snapshot: self.written_snapshot,
            due_wake: self.due_wake,
            projections: self.projections,
            standing: self.standing,
            observer: self.observer,
            rooms,
            command_sink: Some(command_sink),
        }
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn state(&self) -> &Live<A> {
        &self.state
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn state_mut(&mut self) -> &mut Live<A> {
        &mut self.state
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn store(&self) -> &Store {
        &self.store
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn inbox(&self) -> &I {
        &self.inbox
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn set_inbox(&mut self, inbox: I) {
        self.inbox = inbox;
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn start_epoch(&mut self, epoch: Epoch) {
        self.start(epoch, None);
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn hand_over_pending_facts(&mut self) {
        self.hand_over_pending();
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn projections(&self) -> &P {
        &self.projections
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn clients(&self) -> &Arc<Clients<S, PK, F, CO>> {
        &self.clients
    }

    pub fn run(&mut self, work: &Receiver<Work<A::Command, A::Answer, A::Change>>) {
        let mut next = None;
        loop {
            let item = match next.take().map_or_else(|| self.next(work), Next::Work) {
                Next::Work(item) => {
                    self.due_wake = DueWake::Ready;
                    item
                }
                Next::Due => {
                    let pushed_at = self.push_due();
                    self.hand_over_pending();
                    if let Some(due) = self.earliest_due()
                        && due <= pushed_at
                    {
                        tracing::error!(?due, ?pushed_at, "due wake did not advance");
                        self.due_wake = DueWake::Stalled;
                    }
                    continue;
                }
                Next::Closed => return,
            };
            let busy = Instant::now();
            if self.handle_work(item, work, &mut next).is_break() {
                return;
            }
            self.hand_over_pending();
            self.observer.on_simulation_busy(busy.elapsed());
        }
    }

    fn handle_work(
        &mut self,
        item: WorkOf<A>,
        work: &Receiver<WorkOf<A>>,
        next: &mut Option<WorkOf<A>>,
    ) -> ControlFlow<()> {
        match item {
            Work::Command(first) => {
                self.gather_and_apply(QueuedCommand::Client(first), work, next)?;
            }
            Work::InternalCommand(first) => {
                self.gather_and_apply(QueuedCommand::Internal(first), work, next)?;
            }
            Work::Restore(at, span) => self.restore(at, &span),
            Work::BeginFollow(session) => {
                self.follow_session = Some(session);
                self.follow_health = FollowHealth::Healthy;
            }
            Work::CatchUpSnapshot {
                session,
                reply,
                span,
            } => self.catch_up_snapshot(session, reply, &span),
            Work::FollowBatch {
                session,
                reply,
                span,
            } => self.follow_batch(session, reply, &span),
            Work::FollowAfterReady {
                session,
                reply,
                span,
            } => self.follow_after_ready(session, reply, &span),
            Work::CheckFingerprint {
                session,
                seq,
                sha256,
                span,
            } => self.check_fingerprint(session, seq, sha256, &span),
            Work::DropFollowed => self.drop_followed(),
            Work::ReplayTo(to, span) => self.replay_to(to, &span),
            Work::Start(epoch) => self.start(epoch, None),
            Work::StartWithRooms { epoch, rooms } => self.start(epoch, Some(rooms)),
            Work::Stop(span) => {
                let _span = span.enter();
                self.running = None;
                let rooms = self.rooms.pause();
                self.inbox.pause();
                self.projections.stopped();
                let head = self.state.logged().applied();
                self.queue
                    .send_blocking(Input::SimulationStopped { head, rooms });
            }
            Work::Changes(changes) => self.changes(changes)?,
            Work::Connected(caller) => {
                *next = self.connections(CallerSocket::Welcomed(caller), work)?;
            }
            Work::Left(caller) => {
                *next = self.connections(CallerSocket::LastClosed(caller), work)?;
            }
            #[cfg(any(test, feature = "testing"))]
            test @ (Work::Fence | Work::Hold(_) | Work::Barrier(_)) => Self::test_work(test),
            Work::Snapshot(epoch, span) => self.snapshot(epoch, span, FingerprintNeed::No)?,
            Work::Fingerprint(epoch, span) => self.snapshot(epoch, span, FingerprintNeed::Yes)?,
        }
        ControlFlow::Continue(())
    }

    #[cfg(any(test, feature = "testing"))]
    fn test_work(test: Work<A::Command, A::Answer, A::Change>) {
        match test {
            Work::Hold(released) => {
                let _ = released.recv();
            }
            Work::Barrier(done) => {
                let _ = done.send(());
            }
            _ => {}
        }
    }

    fn hand_over_pending(&mut self) {
        self.inbox.hand_over(self.state.pending_facts());
    }

    fn earliest_due(&self) -> Option<Timestamp> {
        self.running.and_then(|_| self.projections.next_due())
    }

    fn next(
        &self,
        work: &Receiver<Work<A::Command, A::Answer, A::Change>>,
    ) -> Next<Work<A::Command, A::Answer, A::Change>> {
        let due = (self.due_wake == DueWake::Ready)
            .then(|| self.earliest_due())
            .flatten();
        let Some(due) = due else {
            return work.recv().map_or(Next::Closed, Next::Work);
        };
        match self.clients.time().recv_until(work, due) {
            Ok(item) => Next::Work(item),
            Err(RecvTimeoutError::Timeout) => Next::Due,
            Err(RecvTimeoutError::Disconnected) => Next::Closed,
        }
    }

    pub fn push_due(&mut self) -> Timestamp {
        let busy = Instant::now();
        let now = self.clients.time().now();
        let online = self.clients.online_outboxes();
        self.projections.push_due(ProjectionArgs {
            state: &mut self.state,
            online: &online,
            now,
        });
        self.observer.on_simulation_busy(busy.elapsed());
        now
    }

    fn start(&mut self, epoch: Epoch, rooms: Option<RoomHandover>) {
        tracing::info!(?epoch, "simulation running");
        self.follow_session = None;
        self.running = Some(epoch);
        if let Some(sink) = &self.command_sink {
            self.rooms.start(epoch, rooms, sink.clone());
        }
        self.inbox.start(epoch);
        let now = self.clients.time().now();
        let online = self.clients.online_outboxes();
        self.projections.started(ProjectionArgs {
            state: &mut self.state,
            online: &online,
            now,
        });
    }

    pub fn push_changed(&mut self, now: Timestamp) {
        let online = self.clients.online_outboxes();
        self.projections.push_changed(ProjectionArgs {
            state: &mut self.state,
            online: &online,
            now,
        });
    }

    fn append(&mut self, epoch: Epoch, entries: &[LogEntry]) -> ControlFlow<()> {
        if entries.is_empty() {
            return ControlFlow::Continue(());
        }
        if let Err(fatal) = pepa_runtime::append(&mut self.store, epoch, entries) {
            self.running = None;
            self.inbox.pause();
            self.queue.send_blocking(Input::Fatal(fatal));
            return ControlFlow::Break(());
        }
        if entries.iter().any(|entry| !entry.facts.is_empty()) {
            self.inbox.wake_callers(
                entries
                    .iter()
                    .flat_map(|entry| entry.facts.iter().map(|fact| fact.caller_id)),
            );
        }
        ControlFlow::Continue(())
    }

    fn measure_state(&self) {
        let logged = self.state.logged();
        self.observer
            .on_recent_commands(RecentCount::new(logged.recent().len()));
        self.written_snapshot
            .set_applied(logged.applied(), &*self.observer);
    }

    fn check_snapshot_epoch(&mut self, epoch: Epoch) -> Result<(), ControlFlow<()>> {
        match self.store.head() {
            Ok(head) if head.epoch != epoch => {
                self.running = None;
                self.inbox.pause();
                self.queue
                    .send_blocking(Input::Fatal(pepa_lifecycle::Fatal::EpochLost));
                Err(ControlFlow::Break(()))
            }
            Ok(_) => Ok(()),
            Err(e) => {
                tracing::error!(%e, "checking epoch on snapshot");
                self.queue.send_blocking(Input::SnapshotFailed);
                Err(ControlFlow::Continue(()))
            }
        }
    }

    fn snapshot(
        &mut self,
        epoch: Epoch,
        span: Span,
        fingerprint: FingerprintNeed,
    ) -> ControlFlow<()> {
        let at = self.state.logged().applied();
        if self.written_snapshot.written_by_self() == Some(at) {
            if let Err(flow) = self.check_snapshot_epoch(epoch) {
                return flow;
            }
            span.record("at", at.get());
            span.record("bytes", 0);
            let sha256 = (fingerprint == FingerprintNeed::Yes).then(|| {
                let started = Instant::now();
                let pepa_runtime::Snapshot { data, .. } =
                    span.in_scope(|| self.state.logged().snapshot());
                self.observer.on_snapshot_encode(started.elapsed());
                pepa_runtime::hash_snapshot(&data)
            });
            self.measure_state();
            self.queue
                .send_blocking(Input::SnapshotWritten { seq: at, sha256 });
            return ControlFlow::Continue(());
        }
        let started = Instant::now();
        let pepa_runtime::Snapshot { at, data } = span.in_scope(|| self.state.logged().snapshot());
        self.observer.on_snapshot_encode(started.elapsed());
        if let Some((restored_at, restored_sha256)) = self.restored_hash
            && restored_at == at
        {
            let current_sha256 = pepa_runtime::hash_snapshot(&data);
            if current_sha256 == restored_sha256 {
                if let Err(flow) = self.check_snapshot_epoch(epoch) {
                    return flow;
                }
                span.record("at", at.get());
                span.record("bytes", 0);
                self.written_snapshot.set_written(at, &*self.observer);
                self.measure_state();
                let sha256 = (fingerprint == FingerprintNeed::Yes).then_some(current_sha256);
                self.queue
                    .send_blocking(Input::SnapshotWritten { seq: at, sha256 });
                return ControlFlow::Continue(());
            }
        }
        span.record("at", at.get());
        span.record("bytes", data.len());
        self.measure_state();
        let snapshot = SnapshotJob {
            epoch,
            at,
            data,
            fingerprint,
            taken_at: self.clients.time().now(),
            span,
        };
        if self.snapshots.send(snapshot).is_err() {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn drop_followed(&mut self) {
        self.state = Live::new(self.initial_app.clone());
        self.restored_snapshot = None;
        self.restored_hash = None;
        self.follow_session = None;
        self.follow_health = FollowHealth::Healthy;
        self.written_snapshot.clear();
    }

    fn catch_up_snapshot(
        &mut self,
        session: FollowSession,
        reply: oneshot::Sender<Result<CatchUpProgress, FollowError>>,
        span: &Span,
    ) {
        if self.follow_session != Some(session) {
            return;
        }
        let _span = span.enter();
        self.follow_health = FollowHealth::Healthy;
        let state = &mut self.state;
        let result = pepa_runtime::catch_up_snapshot(&self.store, |snapshot, data| {
            state.restore(snapshot, data, &[])
        });
        match result {
            Ok(done) => {
                self.restored_snapshot = Some(done.snapshot);
                self.written_snapshot
                    .set_restored(done.snapshot, done.snapshot, &*self.observer);
                let _ = reply.send(Ok(done.progress));
            }
            Err(err) => {
                self.drop_followed();
                let _ = reply.send(Err(err));
            }
        }
    }

    fn follow_batch(
        &mut self,
        session: FollowSession,
        reply: oneshot::Sender<Result<CatchUpProgress, FollowError>>,
        span: &Span,
    ) {
        if self.follow_session != Some(session) {
            return;
        }
        let _span = span.enter();
        let logged = self.state.logged();
        let args = FollowBatchArgs {
            applied: logged.applied(),
            freeze: logged.freeze(),
            at_most: FOLLOW_ENTRIES_PER_READ,
        };
        let state = &mut self.state;
        match pepa_runtime::follow_batch(&self.store, args, |entry| state.replay(entry)) {
            Ok(done) => {
                self.measure_state();
                let _ = reply.send(Ok(done.progress));
            }
            Err(err) => {
                self.drop_followed();
                let _ = reply.send(Err(err));
            }
        }
    }

    fn follow_after_ready(
        &mut self,
        session: FollowSession,
        reply: oneshot::Sender<FollowAfterReadyOutcome>,
        span: &Span,
    ) {
        let _span = span.enter();
        if self.follow_session != Some(session) || self.follow_health == FollowHealth::Poisoned {
            let _ = reply.send(FollowAfterReadyOutcome::Stopped);
            return;
        }
        let logged = self.state.logged();
        let args = FollowBatchArgs {
            applied: logged.applied(),
            freeze: logged.freeze(),
            at_most: FOLLOW_ENTRIES_PER_READ,
        };
        let state = &mut self.state;
        if let Ok(done) = pepa_runtime::follow_batch(&self.store, args, |entry| state.replay(entry))
        {
            self.measure_state();
            let outcome = match done.progress {
                CatchUpProgress::Behind => FollowAfterReadyOutcome::Behind,
                CatchUpProgress::CaughtUp => FollowAfterReadyOutcome::CaughtUp,
            };
            let _ = reply.send(outcome);
        } else {
            self.drop_followed();
            self.follow_health = FollowHealth::Poisoned;
            let _ = reply.send(FollowAfterReadyOutcome::Stopped);
        }
    }

    fn check_fingerprint(
        &mut self,
        session: FollowSession,
        seq: Seq,
        sha256: SnapshotHash,
        span: &Span,
    ) {
        if self.follow_session != Some(session) {
            return;
        }
        let _span = span.enter();
        let args = CheckFingerprintArgs {
            applied: self.state.logged().applied(),
            seq,
            expected: sha256,
            at_most: FOLLOW_ENTRIES_PER_READ,
        };
        let observer = &*self.observer;
        let input = pepa_runtime::check_fingerprint(
            &self.store,
            &mut self.state,
            args,
            Live::replay,
            |state| {
                let started = Instant::now();
                let snap = state.logged().snapshot();
                observer.on_snapshot_encode(started.elapsed());
                pepa_runtime::hash_snapshot(&snap.data)
            },
        );
        if input == Input::FingerprintMatched {
            self.written_snapshot.set_written(seq, &*self.observer);
            self.measure_state();
            tracing::info!(
                seq = seq.get(),
                %sha256,
                "replayed state matches predecessor fingerprint"
            );
        } else {
            self.drop_followed();
        }
        self.queue.send_blocking(input);
    }

    fn restore(&mut self, at: Option<Seq>, span: &Span) {
        let _span = span.enter();
        self.follow_session = None;
        self.follow_health = FollowHealth::Healthy;
        self.restored_hash = None;
        self.written_snapshot.clear();
        let mut restored_hash = None;
        let step = pepa_runtime::restore(&self.store, at, |snapshot, data, tail| {
            if tail.is_empty() {
                restored_hash = Some((snapshot, pepa_runtime::hash_snapshot(data)));
            }
            self.state.restore(snapshot, data, tail)
        });
        let Input::Restored(restored) = step.input else {
            if let Some(reason) = step.permanent_reason {
                self.queue.send_permanent_failure(reason);
            } else {
                self.queue.send_blocking(step.input);
            }
            return;
        };
        self.restored_snapshot = Some(restored.snapshot);
        self.restored_hash = restored_hash;
        self.standing.on_restored(self.state.logged().app());
        self.show_restored(restored);
    }

    fn replay_to(&mut self, to: Seq, span: &Span) {
        let _span = span.enter();
        self.follow_session = None;
        if std::mem::replace(&mut self.follow_health, FollowHealth::Healthy)
            == FollowHealth::Poisoned
        {
            self.queue
                .send_blocking(Input::StepFailed(StepFailure::Transient));
            return;
        }
        let logged = self.state.logged();
        let args = ReplayToArgs {
            snapshot: self
                .restored_snapshot
                .or_else(|| self.written_snapshot.get())
                .unwrap_or(Seq::ZERO),
            applied: logged.applied(),
            freeze: logged.freeze(),
            through: to,
            at_most: pepa_runtime::conf::FOLLOW_ENTRIES_PER_READ,
        };
        let step = pepa_runtime::replay_to(&self.store, args, |entry| self.state.replay(entry));
        match step.input {
            Input::Restored(restored) => {
                let replayed = restored.log_head.since(args.applied);
                tracing::info!(replayed = replayed.get(), "replayed the log to the switch");
                self.standing.on_restored(self.state.logged().app());
                self.show_restored(restored);
            }
            input => match step.permanent_reason {
                Some(reason) => self.queue.send_permanent_failure(reason),
                None => self.queue.send_blocking(input),
            },
        }
    }

    fn show_restored(&mut self, restored: Restored) {
        let latest_snapshot = self
            .written_snapshot
            .get()
            .filter(|&written| written > restored.snapshot)
            .unwrap_or(restored.snapshot);
        self.written_snapshot.set_restored(
            latest_snapshot,
            self.state.logged().applied(),
            &*self.observer,
        );
        let replayed = restored.log_head.since(restored.snapshot);
        self.observer.on_restore_replayed(replayed);
        match self.store.snapshot_taken_at(latest_snapshot) {
            Ok(Some(taken_at)) => self.observer.on_snapshot_last_written(taken_at),
            Ok(None) => {}
            Err(e) => tracing::warn!(%e, "reading when the snapshot was taken"),
        }
        self.measure_state();
        let logged = self.state.logged();
        self.clients.time().reach(logged.clock());
        let standings = self.standing.restored_standings(logged.app());
        self.clients
            .restored(logged.last_change(), logged.freeze(), standings);
        self.push_service();
        let now = self.clients.time().now();
        let online = self.clients.online_outboxes();
        self.projections.restored(ProjectionArgs {
            state: &mut self.state,
            online: &online,
            now,
        });
        self.queue.send_blocking(Input::Restored(restored));
    }

    pub fn changes(&mut self, changes: Changes<A::Change>) -> ControlFlow<()> {
        let Changes {
            entries,
            reply,
            span,
        } = changes;
        let _span = span.enter();
        let Some(epoch) = self.running else {
            let _ = reply.send(ChangesOutcome::NotRunning);
            return ControlFlow::Continue(());
        };
        let was = self.state.logged().freeze();
        let now = self.clients.time().now();
        let applied = self.state.apply_changes(now, &entries);
        self.append(epoch, &applied.entries)?;
        let froze = self.tell_of_freeze(was);
        let standings = self.standing.changed_standings(applied.notes);
        self.clients
            .changed(self.state.logged().last_change(), &standings);
        if froze {
            self.push_service();
        }
        if !applied.entries.is_empty() {
            self.rooms.on_committed(&applied.entries);
            self.push_changed(now);
        }
        self.observer
            .on_changes_applied(ChangeCount::new(applied.entries.len() as u64));
        let _ = reply.send(ChangesOutcome::Applied);
        self.measure_state();
        ControlFlow::Continue(())
    }

    fn tell_of_freeze(&mut self, was: Freeze) -> bool {
        let now = self.state.logged().freeze();
        match (was, now) {
            (Freeze::Unfrozen, Freeze::Frozen) => self.queue.send_blocking(Input::FreezeApplied),
            (Freeze::Frozen, Freeze::Unfrozen) => self.queue.send_blocking(Input::UnfreezeApplied),
            _ => return false,
        }
        self.clients.set_freeze(now);
        true
    }

    fn connections(
        &mut self,
        first: CallerSocket,
        work: &Receiver<WorkOf<A>>,
    ) -> ControlFlow<(), Option<WorkOf<A>>> {
        let gathered = gather(vec![first], work, |w, batch| match w {
            Work::Connected(caller) => {
                batch.push(CallerSocket::Welcomed(caller));
                None
            }
            Work::Left(caller) => {
                batch.push(CallerSocket::LastClosed(caller));
                None
            }
            other => Some(other),
        });
        if self.running.is_some() {
            let now = self.clients.time().now();
            let online = self.clients.online_outboxes();
            let mut welcomed = Vec::new();
            for socket in &gathered.batch {
                match *socket {
                    CallerSocket::Welcomed(caller) => welcomed.push(caller),
                    CallerSocket::LastClosed(caller) => {
                        if !online.contains_key(&caller) {
                            self.projections.caller_left(caller, now);
                        }
                    }
                }
            }
            self.connected(&welcomed)?;
        }
        ControlFlow::Continue(gathered.next)
    }

    pub fn connected(&mut self, callers: &[CallerId]) -> ControlFlow<()> {
        let Some(epoch) = self.running else {
            return ControlFlow::Continue(());
        };
        let now = self.clients.time().now();
        let entries: Vec<_> = callers
            .iter()
            .filter_map(|&caller| self.state.connected(now, caller))
            .collect();
        if entries.is_empty() {
            let online = self.clients.online_outboxes();
            self.projections.push_connections(
                ProjectionArgs {
                    state: &mut self.state,
                    online: &online,
                    now,
                },
                ConnectionLogged::No,
            );
            return ControlFlow::Continue(());
        }
        self.append(epoch, &entries)?;
        self.rooms.on_committed(&entries);
        let online = self.clients.online_outboxes();
        self.projections.push_connections(
            ProjectionArgs {
                state: &mut self.state,
                online: &online,
                now,
            },
            ConnectionLogged::Yes,
        );
        self.measure_state();
        ControlFlow::Continue(())
    }

    fn gather_and_apply(
        &mut self,
        first: QueuedCommand<A::Command, A::Answer>,
        work: &Receiver<WorkOf<A>>,
        next: &mut Option<WorkOf<A>>,
    ) -> ControlFlow<()> {
        let gathered = gather(vec![first], work, |w, batch| match w {
            Work::Command(pending) => {
                batch.push(QueuedCommand::Client(pending));
                None
            }
            Work::InternalCommand(internal) => {
                batch.push(QueuedCommand::Internal(internal));
                None
            }
            other => Some(other),
        });
        *next = gathered.next;
        let oldest_wait = gathered.batch.first().map(|p| p.received().elapsed());
        self.observer
            .on_batch_taken(BatchSize::new(gathered.batch.len()), oldest_wait);
        self.batch_items(gathered.batch)
    }

    pub fn batch(&mut self, batch: Vec<Pending<A::Command, A::Answer>>) -> ControlFlow<()> {
        self.batch_items(batch.into_iter().map(QueuedCommand::Client).collect())
    }

    fn batch_items(&mut self, batch: Vec<QueuedCommand<A::Command, A::Answer>>) -> ControlFlow<()> {
        let span = tracing::debug_span!(
            "sim_batch",
            size = batch.len(),
            applied = Empty,
            rejected = Empty
        );
        let _span = span.enter();
        let Some(epoch) = self.running else {
            self.observer
                .on_command_outcome(CommandOutcome::Retry, CommandCount::new(batch.len() as u64));
            for item in batch {
                item.reply_retry();
            }
            return ControlFlow::Continue(());
        };
        let (submissions, reply_to): UnpackedBatch<A> =
            batch.into_iter().map(QueuedCommand::into_parts).unzip();
        let started = Instant::now();
        let now = self.clients.time().now();
        let AppliedBatch { replies, entries } = self.state.apply_batch(now, &submissions);
        self.observer.on_batch_apply(started.elapsed());
        if !entries.is_empty() {
            let started = Instant::now();
            let appended = self.append(epoch, &entries);
            self.observer.on_batch_append(started.elapsed());
            appended?;
            self.rooms.on_committed(&entries);
            self.push_changed(now);
        }
        let mut rejected = 0_u64;
        for (reply_to, reply) in reply_to.into_iter().zip(replies) {
            if let Err(rejection) = &reply {
                rejected += 1;
                let outcome = match rejection {
                    Rejection::Frozen => CommandOutcome::Frozen,
                    Rejection::Retry => CommandOutcome::Retry,
                    Rejection::Expired => CommandOutcome::Expired,
                    Rejection::TooFast => CommandOutcome::TooFast,
                };
                self.observer
                    .on_command_outcome(outcome, CommandCount::new(1));
            }
            reply_to.send_reply(reply);
        }
        let applied = entries.len() as u64;
        self.observer
            .on_command_outcome(CommandOutcome::Applied, CommandCount::new(applied));
        self.observer.on_command_outcome(
            CommandOutcome::Retried,
            CommandCount::new(submissions.len() as u64 - applied - rejected),
        );
        span.record("applied", applied);
        span.record("rejected", rejected);
        self.measure_state();
        ControlFlow::Continue(())
    }

    fn push_service(&self) {
        let encoded = pepa_frames::service(self.state.logged().freeze());
        self.clients
            .push_shared_kind(S::SERVICE, WireMessage::from(encoded.into_string()));
    }
}

/// Inputs to [`start_threads`].
pub struct StartThreadsArgs<A, S, PK, F, CO, SO, R, Build>
where
    A: App + Send + 'static,
    A::Command: Send,
    A::Answer: Send,
    A::Change: Send,
    A::ChangeNote: Send,
    S: SharedPushKey,
    PK: ProjectionPartKey,
    F: ClientFrames<Command = A::Command, Reply = A::Answer>,
    CO: ClientsObserver<S>,
    SO: SimulationObserver,
    R: ServiceRooms<A::Command, A::Answer>,
{
    pub path: PathBuf,
    pub checkpoints: WalCheckpoints,
    pub tables: AppTables,
    pub keep_log: Duration,
    pub takeovers: Receiver<TakeOver>,
    pub simulation_work: Receiver<WorkOf<A>>,
    pub simulation_sender: Weak<Sender<WorkOf<A>>>,
    pub queue: Queue,
    pub clients: Arc<Clients<S, PK, F, CO>>,
    pub rooms: Arc<R>,
    pub observer: Arc<SO>,
    pub build: Build,
}

impl<A, S, PK, F, CO, SO, R, Build> fmt::Debug for StartThreadsArgs<A, S, PK, F, CO, SO, R, Build>
where
    A: App + Send + 'static,
    A::Command: Send,
    A::Answer: Send,
    A::Change: Send,
    A::ChangeNote: Send,
    S: SharedPushKey,
    PK: ProjectionPartKey,
    F: ClientFrames<Command = A::Command, Reply = A::Answer>,
    CO: ClientsObserver<S>,
    SO: SimulationObserver,
    R: ServiceRooms<A::Command, A::Answer>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StartThreadsArgs")
            .field("path", &self.path)
            .field("checkpoints", &self.checkpoints)
            .field("keep_log", &self.keep_log)
            .finish_non_exhaustive()
    }
}

/// Join handles for the `"store"`, `"simulation"` and `"snapshot writer"`
/// threads started by [`start_threads`].
#[derive(Debug)]
pub struct CoreThreads {
    store: std::thread::JoinHandle<()>,
    simulation: std::thread::JoinHandle<()>,
    snapshot_writer: std::thread::JoinHandle<()>,
}

impl CoreThreads {
    pub fn join(self) {
        let _ = self.store.join();
        let _ = self.simulation.join();
        let _ = self.snapshot_writer.join();
    }
}

/// Opens unmigrated `SQLite` connections for the `store`, `simulation` and
/// `snapshot writer` threads and spawns all three.
///
/// # Errors
///
/// Returns any [`pepa_store::Error`] encountered while opening the three connections.
pub fn start_threads<A, P, S, PK, F, I, St, CO, SO, R, Build>(
    args: StartThreadsArgs<A, S, PK, F, CO, SO, R, Build>,
) -> Result<CoreThreads, pepa_store::Error>
where
    A: App + Send + 'static,
    A::Command: Send,
    A::Answer: Send,
    A::Change: Send,
    A::ChangeNote: Send,
    P: Projections<A> + Send + 'static,
    S: SharedPushKey,
    PK: ProjectionPartKey,
    F: ClientFrames<Command = A::Command, Reply = A::Answer>,
    I: SimulationInbox,
    St: StandingSource<A>,
    CO: ClientsObserver<S>,
    SO: SimulationObserver,
    R: ServiceRooms<A::Command, A::Answer>,
    Build: FnOnce() -> (A, P, St, I) + Send + 'static,
{
    let StartThreadsArgs {
        path,
        checkpoints,
        tables,
        keep_log,
        takeovers,
        simulation_work,
        simulation_sender,
        queue,
        clients,
        rooms,
        observer,
        build,
    } = args;
    let mut takeover_store = Store::open_unmigrated(&path, checkpoints, tables)?;
    let simulation_store = Store::open_unmigrated(&path, checkpoints, tables)?;
    let mut snapshot_store = Store::open_unmigrated(&path, checkpoints, tables)?;
    let (snapshots, to_write) = sync_channel(1);
    let written_snapshot = Arc::new(WrittenSnapshot::none());

    let takeover_observer = Arc::clone(&observer);
    let store_handle = spawn_thread("store", move || {
        for TakeOver { claim, reply, span } in takeovers {
            let _span = span.enter();
            let started = Instant::now();
            let input = pepa_runtime::take_over(&mut takeover_store, claim);
            takeover_observer.on_takeover(started.elapsed());
            let _ = reply.send(input);
        }
    });

    let (initial_app, projections, standing, inbox) = build();
    let simulation_queue = queue.clone();
    let simulation_written = Arc::clone(&written_snapshot);
    let simulation_observer = Arc::clone(&observer);
    let clock_clients = Arc::clone(&clients);
    let command_sink = CommandSink::new(
        Arc::new(move || clock_clients.time().now()),
        simulation_sender,
    );
    let simulation_handle = spawn_thread("simulation", move || {
        let mut simulation = Simulation::new(SimulationArgs {
            store: simulation_store,
            inbox,
            snapshots,
            queue: simulation_queue,
            clients,
            state: Live::new(initial_app),
            running: None,
            written_snapshot: simulation_written,
            projections,
            standing,
            observer: simulation_observer,
        })
        .with_rooms(rooms, command_sink);
        simulation.run(&simulation_work);
    });

    let snapshot_handle = spawn_thread("snapshot writer", move || {
        write_snapshots(WriteSnapshotsArgs {
            store: &mut snapshot_store,
            to_write,
            queue: &queue,
            written_snapshot: &written_snapshot,
            keep_log,
            observer: &*observer,
        });
    });
    Ok(CoreThreads {
        store: store_handle,
        simulation: simulation_handle,
        snapshot_writer: snapshot_handle,
    })
}

#[cfg(test)]
mod tests;
