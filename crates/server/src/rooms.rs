//! In-process room socket upgrade routing, lifecycle handover hooks and
//! message-only settlement command submission.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::mpsc::Sender;
use std::sync::{Arc, Weak};
use std::time::Instant;

use pepa_frames::Close;
use pepa_lifecycle::{Epoch, RoomHandover};
use pepa_primitives::{Bytes, CallerId, Timestamp};
use pepa_runtime::Submission;
use pepa_store::LogEntry;
use tokio::sync::{oneshot, watch};
use tracing::Span;

use crate::clients::connection::whole_due;
use crate::clients::reasons::Ending;
use crate::clients::{ConnectionTimeouts, ServerClose, Upgraded};
use crate::threads::{InternalCommand, SinkClosed, Work};
use crate::ws::{BinaryMessage, DataKind, Socket, WireMessage, WirePayload, pieces_of};

type ClockFn = dyn Fn() -> Timestamp + Send + Sync;
type CommandSubmitFn<Cmd, Ans> = dyn Fn(Submission<Cmd>, Span) -> Result<oneshot::Receiver<pepa_runtime::Reply<Ans>>, SinkClosed>
    + Send
    + Sync;

/// Message-only handle allowing an in-process room to submit deterministic
/// settlement commands to [`Simulation`](crate::Simulation) without reading
/// application state.
pub struct CommandSink<Cmd, Ans> {
    now: Arc<ClockFn>,
    submit: Arc<CommandSubmitFn<Cmd, Ans>>,
}

impl<Cmd, Ans> Clone for CommandSink<Cmd, Ans> {
    fn clone(&self) -> Self {
        Self {
            now: Arc::clone(&self.now),
            submit: Arc::clone(&self.submit),
        }
    }
}

impl<Cmd, Ans> fmt::Debug for CommandSink<Cmd, Ans> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommandSink").finish_non_exhaustive()
    }
}

impl<Cmd: Send + 'static, Ans: Send + 'static> CommandSink<Cmd, Ans> {
    #[must_use]
    pub fn new<Ch: Send + 'static>(
        now: Arc<ClockFn>,
        simulation: Weak<Sender<Work<Cmd, Ans, Ch>>>,
    ) -> Self {
        Self {
            now,
            submit: Arc::new(move |submission, span| {
                let sender = simulation.upgrade().ok_or(SinkClosed)?;
                let (reply, outcome) = oneshot::channel();
                sender
                    .send(Work::InternalCommand(InternalCommand {
                        submission,
                        reply,
                        received: Instant::now(),
                        span,
                    }))
                    .map_err(|_| SinkClosed)?;
                Ok(outcome)
            }),
        }
    }

    /// Current monotonic service timestamp for constructing settlement
    /// idempotency keys.
    #[must_use]
    pub fn now(&self) -> Timestamp {
        (self.now)()
    }

    /// Submits `submission` to the simulation thread and awaits its reply.
    ///
    /// # Errors
    ///
    /// Returns [`SinkClosed`] if the simulation thread has exited.
    pub async fn submit(
        &self,
        submission: Submission<Cmd>,
        span: Span,
    ) -> Result<pepa_runtime::Reply<Ans>, SinkClosed> {
        let rx = (self.submit)(submission, span)?;
        rx.await.map_err(|_| SinkClosed)
    }
}

/// Boxed future returned by [`RoomSockets::serve`].
pub type RoomFuture<'a> = Pin<Box<dyn Future<Output = RoomSocketEnd> + Send + 'a>>;

/// Authenticated `WebSocket` upgrade handed to [`RoomSockets::serve`].
#[derive(Debug)]
pub struct RoomUpgrade<'a> {
    pub path: String,
    pub caller: CallerId,
    pub socket: &'a mut Socket<Upgraded>,
    pub close: watch::Receiver<Option<ServerClose>>,
    pub timeouts: ConnectionTimeouts,
}

impl RoomUpgrade<'_> {
    /// Compresses (when negotiated and worthwhile), fragments and flushes a
    /// [`BinaryMessage`], aborting promptly if `self.close` fires or a piece
    /// exceeds `self.timeouts`.
    ///
    /// # Errors
    ///
    /// Returns [`RoomSocketEnd::Closed`] if the server closed the connection,
    /// or [`RoomSocketEnd::Disconnected`] if writing fails or times out.
    pub async fn send_binary(&mut self, message: &BinaryMessage) -> Result<(), RoomSocketEnd> {
        let payload = message.payload(self.socket.compression());
        self.send_payload(DataKind::Binary, payload).await
    }

    /// Compresses (when negotiated and worthwhile), fragments and flushes a
    /// UTF-8 [`WireMessage`], aborting promptly if `self.close` fires or a
    /// piece exceeds `self.timeouts`.
    ///
    /// # Errors
    ///
    /// Returns [`RoomSocketEnd::Closed`] if the server closed the connection,
    /// or [`RoomSocketEnd::Disconnected`] if writing fails or times out.
    pub async fn send_text(&mut self, message: &WireMessage) -> Result<(), RoomSocketEnd> {
        let payload = message.payload(self.socket.compression());
        self.send_payload(DataKind::Text, payload).await
    }

    async fn send_payload(
        &mut self,
        kind: DataKind,
        payload: WirePayload,
    ) -> Result<(), RoomSocketEnd> {
        let bytes = Bytes::new(payload.bytes.len() as u64);
        let whole = tokio::time::Instant::now() + whole_due(bytes, &self.timeouts);
        for piece in pieces_of(kind, payload.bytes, payload.encoding) {
            if let Some(reason) = *self.close.borrow_and_update() {
                return Err(RoomSocketEnd::Closed(reason));
            }
            let due = whole.min(tokio::time::Instant::now() + self.timeouts.write);
            let sent = self.socket.send(piece);
            #[cfg(any(test, feature = "testing"))]
            let sent = {
                crate::testing::WRITES_DUE.record(due);
                crate::testing::STALLED_WRITES.watch(sent)
            };
            tokio::select! {
                biased;
                _ = self.close.changed() => {
                    return Err(self
                        .close
                        .borrow_and_update()
                        .map_or(RoomSocketEnd::Disconnected, RoomSocketEnd::Closed));
                }
                outcome = tokio::time::timeout_at(due, sent) => {
                    if outcome.is_err() || outcome.is_ok_and(|res| res.is_err()) {
                        return Err(self
                            .close
                            .borrow()
                            .map_or(RoomSocketEnd::Disconnected, RoomSocketEnd::Closed));
                    }
                }
            }
        }
        Ok(())
    }
}

/// How a room `WebSocket` session ended, deciding the closing `WebSocket`
/// frame written by the server shell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoomSocketEnd {
    /// Closed by the server shell (handoff, shutdown or caller ban).
    Closed(ServerClose),
    /// Authenticated caller is not permitted in this room.
    Unauthorized,
    /// Requested room does not exist or has already ended.
    NotFound,
    /// Client sent a malformed room frame.
    Malformed,
    /// Client sent a frame exceeding [`crate::ws::SocketConfig::max_message`].
    TooBig,
    /// Client initiated a clean close handshake.
    ClientClosed,
    /// Client dropped the stream or timed out on a write.
    Disconnected,
}

impl RoomSocketEnd {
    pub(crate) fn ending(self) -> Ending {
        match self {
            Self::Closed(close) => Ending::Close(close.code(), ""),
            Self::Unauthorized => Ending::Close(Close::Unauthorized, "not a participant"),
            Self::NotFound => Ending::Close(Close::Policy, "unknown room"),
            Self::Malformed => Ending::Close(Close::Policy, "malformed request"),
            Self::TooBig => Ending::Close(Close::TooBig, "message too big"),
            Self::ClientClosed => Ending::Answer,
            Self::Disconnected => Ending::Drop,
        }
    }
}

/// Routes authenticated `WebSocket` upgrades for room paths to in-process room
/// handlers.
pub trait RoomSockets: fmt::Debug + Send + Sync + 'static {
    /// Whether `path` belongs to a room socket endpoint rather than the main
    /// service connection.
    fn handles(&self, path: &str) -> bool;

    /// Serves an authenticated room `WebSocket` until it ends.
    ///
    /// The server shell completes the `WebSocket` close handshake according to
    /// the returned [`RoomSocketEnd`].
    fn serve<'a>(&'a self, upgrade: RoomUpgrade<'a>) -> RoomFuture<'a>;
}

/// Lifecycle and message hooks driving in-process rooms for a
/// [`Service`](crate::Service).
///
/// Rooms communicate with the main application exclusively through committed
/// [`LogEntry`] messages ([`Self::on_committed`]) and submitted settlement
/// commands ([`CommandSink`]), without reading application state.
pub trait ServiceRooms<Cmd, Ans>: RoomSockets {
    /// Starts or resumes room execution when this process becomes the active
    /// writer for `epoch`.
    ///
    /// `handover` carries the predecessor's paused rooms on a planned handoff,
    /// and is `None` on cold start or when a predecessor resumes after an
    /// aborted handoff.
    fn start(&self, epoch: Epoch, handover: Option<RoomHandover>, sink: CommandSink<Cmd, Ans>);

    /// Delivers newly committed live log entries after they have been appended
    /// to the command log.
    ///
    /// Never called during snapshot restore or log-following catch-up.
    fn on_committed(&self, entries: &[LogEntry]);

    /// Pauses active rooms when the simulation stops draining, returning an
    /// opaque handover payload if any open rooms should cross to a successor.
    ///
    /// Paused rooms remain in memory until [`Self::start`] unpauses them on a
    /// resume or [`Self::close`] drops them on exit.
    fn pause(&self) -> Option<RoomHandover>;

    /// Drops any paused or running rooms when the process exits.
    fn close(&self);
}

/// Default no-op [`RoomSockets`] and [`ServiceRooms`] for services without
/// in-process rooms.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct NoRooms;

impl RoomSockets for NoRooms {
    fn handles(&self, _path: &str) -> bool {
        false
    }

    fn serve<'a>(&'a self, _upgrade: RoomUpgrade<'a>) -> RoomFuture<'a> {
        unreachable!("NoRooms claims no upgrade paths")
    }
}

impl<Cmd, Ans> ServiceRooms<Cmd, Ans> for NoRooms {
    fn start(&self, _epoch: Epoch, _handover: Option<RoomHandover>, _sink: CommandSink<Cmd, Ans>) {}

    fn on_committed(&self, _entries: &[LogEntry]) {}

    fn pause(&self) -> Option<RoomHandover> {
        None
    }

    fn close(&self) {}
}

#[cfg(test)]
mod tests;
