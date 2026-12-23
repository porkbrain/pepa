//! Per-connection mailbox for coalesced inbox snapshots and mark updates, plus
//! optional-inbox traits ([`NoInbox`], [`ConnectionInbox`], [`SimulationInbox`],
//! [`InboxWiring`]) so services without an inbox spawn no thread or `SQLite`
//! connection.

use std::marker::PhantomData;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use pepa_frames::{ErrorCode, Outcome, ReqId};
use pepa_lifecycle::Epoch;
use pepa_primitives::CallerId;
use pepa_primitives::sqlite::WalCheckpoints;
use pepa_runtime::PendingFactsAt;
use pepa_store::FactNumber;
use serde::Serialize;
use tokio::sync::Notify;

use crate::conf::MAX_PENDING_INBOX_MARKS;
use crate::inbox::{
    ConnectionId, InboxClientsArgs, InboxControl, InboxHandle, InboxMark, InboxThread, ReplySlot,
    ServedInbox, channel,
};
use crate::ws::WireMessage;

/// Returned by [`InboxSlot::push_mark`] when a connection's unread marks reach
/// [`MAX_PENDING_INBOX_MARKS`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TooSlow;

/// Marks coalesced while waiting to be written to a socket, paired with the
/// latest unread/unmarked summary after them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingMarks<M, U> {
    pub marks: Vec<M>,
    pub summary: U,
}

/// One frame a connection task writes from its [`InboxSlot`].
#[derive(Debug)]
pub enum InboxFrame<M, U> {
    Snapshot {
        through: FactNumber,
        message: WireMessage,
    },
    Marks(PendingMarks<M, U>),
}

#[derive(Debug, Default)]
enum Pending<M, U> {
    #[default]
    Nothing,
    Snapshot {
        through: FactNumber,
        message: WireMessage,
        /// Marks taken after the snapshot before this connection wrote it.
        marks: Option<PendingMarks<M, U>>,
    },
    Marks(PendingMarks<M, U>),
}

/// Shared between a connection's entry in [`Clients`](crate::Clients) and its
/// socket task.
#[derive(Debug)]
pub struct InboxSlot<M, U> {
    pending: Mutex<Pending<M, U>>,
    notify: Notify,
}

impl<M, U> Default for InboxSlot<M, U> {
    fn default() -> Self {
        Self {
            pending: Mutex::new(Pending::Nothing),
            notify: Notify::new(),
        }
    }
}

impl<M, U> InboxSlot<M, U> {
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Pending<M, U>> {
        self.pending.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Replaces any older snapshot with `message`. Queued marks survive with
    /// the new snapshot's `summary` so a mark on an item older than the newest
    /// snapshot still reaches the client.
    pub fn push_snapshot(&self, through: FactNumber, message: WireMessage, summary: U) {
        let mut pending = self.lock();
        let kept_marks = match std::mem::take(&mut *pending) {
            Pending::Nothing | Pending::Snapshot { marks: None, .. } => None,
            Pending::Marks(mut marks)
            | Pending::Snapshot {
                marks: Some(mut marks),
                ..
            } => {
                marks.summary = summary;
                Some(marks)
            }
        };
        *pending = Pending::Snapshot {
            through,
            message,
            marks: kept_marks,
        };
        drop(pending);
        self.notify.notify_one();
    }

    /// Appends `mark` and updates `summary` without re-sending item bodies.
    ///
    /// # Errors
    ///
    /// Returns [`TooSlow`] if [`MAX_PENDING_INBOX_MARKS`] are already queued.
    pub fn push_mark(&self, mark: M, summary: U) -> Result<(), TooSlow> {
        let mut pending = self.lock();
        match &mut *pending {
            Pending::Nothing => {
                *pending = Pending::Marks(PendingMarks {
                    marks: vec![mark],
                    summary,
                });
            }
            Pending::Marks(marks)
            | Pending::Snapshot {
                marks: Some(marks), ..
            } => {
                if marks.marks.len() >= MAX_PENDING_INBOX_MARKS.get() {
                    return Err(TooSlow);
                }
                marks.marks.push(mark);
                marks.summary = summary;
            }
            Pending::Snapshot {
                marks: marks @ None,
                ..
            } => {
                *marks = Some(PendingMarks {
                    marks: vec![mark],
                    summary,
                });
            }
        }
        drop(pending);
        self.notify.notify_one();
        Ok(())
    }

    #[must_use]
    pub fn drain_ready(&self) -> Vec<InboxFrame<M, U>> {
        match std::mem::take(&mut *self.lock()) {
            Pending::Nothing => Vec::new(),
            Pending::Snapshot {
                through,
                message,
                marks,
            } => {
                let mut frames = Vec::with_capacity(1 + usize::from(marks.is_some()));
                frames.push(InboxFrame::Snapshot { through, message });
                if let Some(marks) = marks {
                    frames.push(InboxFrame::Marks(marks));
                }
                frames
            }
            Pending::Marks(marks) => vec![InboxFrame::Marks(marks)],
        }
    }
}

/// The socket task's receiver end of an [`InboxSlot`].
#[derive(Debug)]
pub struct InboxReceiver<M, U> {
    slot: Arc<InboxSlot<M, U>>,
}

impl<M, U> InboxReceiver<M, U> {
    #[must_use]
    pub fn new(slot: Arc<InboxSlot<M, U>>) -> Self {
        Self { slot }
    }

    #[must_use]
    pub fn drain_ready(&self) -> Vec<InboxFrame<M, U>> {
        self.slot.drain_ready()
    }

    /// Waits for at least one frame to write. Cancel safe: nothing is removed
    /// from the slot until this returns.
    pub async fn next(&self) -> Vec<InboxFrame<M, U>> {
        loop {
            let mut notified = std::pin::pin!(self.slot.notify.notified());
            notified.as_mut().enable();
            let ready = self.drain_ready();
            if !ready.is_empty() {
                return ready;
            }
            notified.await;
        }
    }
}

/// Stand-in inbox used when a service runs without a [`ServedInbox`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct NoInbox;

/// Connection-side handle for sending mark requests and caller presence to an
/// optional inbox thread.
pub trait ConnectionInbox<M, R>: Clone + Send + Sync + 'static {
    fn is_available(&self) -> bool {
        true
    }
    fn mark_connection(&self, mark: InboxMark<M>, req_id: ReqId, slot: ReplySlot<R>);
    fn connected(&self, connection: ConnectionId, caller: CallerId);
    fn left(&self, caller: CallerId);
}

impl<I: ServedInbox> ConnectionInbox<I::Mark, I::CommandResult> for InboxHandle<I> {
    fn is_available(&self) -> bool {
        InboxHandle::is_available(self)
    }

    fn mark_connection(
        &self,
        mark: InboxMark<I::Mark>,
        req_id: ReqId,
        slot: ReplySlot<I::CommandResult>,
    ) {
        InboxHandle::mark_connection(self, mark, req_id, slot);
    }

    fn connected(&self, connection: ConnectionId, caller: CallerId) {
        InboxHandle::connected(self, connection, caller);
    }

    fn left(&self, caller: CallerId) {
        InboxHandle::left(self, caller);
    }
}

impl<M: Send + 'static, R: Serialize + Send + 'static> ConnectionInbox<M, R> for NoInbox {
    fn is_available(&self) -> bool {
        false
    }

    fn mark_connection(&self, _mark: InboxMark<M>, req_id: ReqId, slot: ReplySlot<R>) {
        slot.send(pepa_frames::reply(req_id, Outcome::Error(ErrorCode::Retry)));
    }

    fn connected(&self, _connection: ConnectionId, _caller: CallerId) {}

    fn left(&self, _caller: CallerId) {}
}

/// Simulation-side driver hooks for an optional inbox thread.
pub trait SimulationInbox: Send + 'static {
    fn start(&mut self, epoch: Epoch);
    fn pause(&self);
    fn wake_callers(&self, callers: impl IntoIterator<Item = CallerId>);
    fn hand_over(&mut self, pending: PendingFactsAt<'_>);
}

impl<I: ServedInbox> SimulationInbox for InboxThread<I> {
    fn start(&mut self, epoch: Epoch) {
        InboxThread::start(self, epoch);
    }

    fn pause(&self) {
        InboxThread::pause(self);
    }

    fn wake_callers(&self, callers: impl IntoIterator<Item = CallerId>) {
        InboxThread::wake_callers(self, callers);
    }

    fn hand_over(&mut self, pending: PendingFactsAt<'_>) {
        InboxThread::hand_over(self, pending);
    }
}

impl SimulationInbox for NoInbox {
    fn start(&mut self, _epoch: Epoch) {}
    fn pause(&self) {}
    fn wake_callers(&self, _callers: impl IntoIterator<Item = CallerId>) {}
    fn hand_over(&mut self, _pending: PendingFactsAt<'_>) {}
}

/// Connects a service's connection-side inbox handle and simulation-side inbox
/// runner, implemented for [`ServedInboxWiring`] and [`NoInbox`].
pub trait InboxWiring<C, M, R>: Send + 'static {
    type Handle: ConnectionInbox<M, R>;
    type Control: Send + 'static;
    type SimInbox: SimulationInbox;
    type Config: Send + 'static;

    fn channel() -> (Self::Handle, Self::Control);

    fn build(
        config: Self::Config,
        path: PathBuf,
        checkpoints: WalCheckpoints,
        control: Self::Control,
        clients: Arc<C>,
    ) -> Self::SimInbox;
}

impl<C, M, R> InboxWiring<C, M, R> for NoInbox
where
    C: Send + Sync + 'static,
    M: Send + 'static,
    R: Serialize + Send + 'static,
{
    type Handle = Self;
    type Control = Self;
    type SimInbox = Self;
    type Config = Self;

    fn channel() -> (Self::Handle, Self::Control) {
        (Self, Self)
    }

    fn build(
        _config: Self::Config,
        _path: PathBuf,
        _checkpoints: WalCheckpoints,
        _control: Self::Control,
        _clients: Arc<C>,
    ) -> Self::SimInbox {
        Self
    }
}

/// [`InboxWiring`] adapter for services backed by a [`ServedInbox`].
#[derive(Debug)]
pub struct ServedInboxWiring<I>(PhantomData<fn() -> I>);

impl<I: ServedInbox> InboxWiring<I::Clients, I::Mark, I::CommandResult> for ServedInboxWiring<I> {
    type Handle = InboxHandle<I>;
    type Control = InboxControl<I>;
    type SimInbox = InboxThread<I>;
    type Config = I;

    fn channel() -> (Self::Handle, Self::Control) {
        channel()
    }

    fn build(
        inbox: I,
        path: PathBuf,
        checkpoints: WalCheckpoints,
        control: Self::Control,
        clients: Arc<I::Clients>,
    ) -> Self::SimInbox {
        InboxThread::for_clients(InboxClientsArgs {
            inbox,
            path,
            checkpoints,
            control,
            clients,
        })
    }
}

#[cfg(test)]
mod tests;
