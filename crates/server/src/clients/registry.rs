//! Registered `WebSocket` connection table, per-caller rate buckets, `HTTP`
//! slot integration and the shared [`Clients`] handle.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::marker::PhantomData;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use pepa_frames::{Encoded, ErrorCode, IN_FLIGHT, Notice, ReopenIn, Reply};
use pepa_lifecycle::{CloseReason, Intake};
use pepa_primitives::{Bytes, CallerId, ChangeSeq, Freeze, Limit};
use pepa_store::FactNumber;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{Notify, mpsc, watch};
use tokio::time::Instant;
#[cfg(any(test, feature = "testing"))]
use tungstenite::Utf8Bytes;

use super::ClientFrames;
use super::http::UnreadBodies;
use super::reasons::{HandshakeOutcome, HttpEnd, ServerClose, SocketEnd, Unregistered};
use crate::conf::{
    CLOSE_TIMEOUT, FIRST_REQUEST, HTTP_GRACE, HTTP_IDLE, HTTP_PER_CALLER,
    HTTP_UNREAD_BYTES_PER_CALLER, NOTICES, PER_CALLER, PER_CALLER_CLOSING, REOPEN_EVERY, REOPENS,
    STALLED_AFTER, TLS_TIMEOUT, WHOLE_MESSAGE_TIMEOUT, WRITE_TIMEOUT,
};
use crate::flags::IntakeFlags;
use crate::http_slots::{
    HttpSlot, HttpSlotLimits, HttpSlots, HttpSlotsObserver, NoSlot, SlotCount,
};
use crate::inbox::{ConnectionId, InboxClients};
use crate::inbox_slot::{InboxReceiver, InboxSlot};
#[cfg(any(test, feature = "testing"))]
use crate::pushes::Stamped;
use crate::pushes::{
    OutboxSeq, Projected, ProjectionPartKey, PushChannels, PushedKind, Pushes, ServiceOnlyPush,
    SharedPush, SharedPushKey, ToEveryone,
};
use crate::standing::{CallerStanding, Standing};
#[cfg(any(test, feature = "testing"))]
use crate::time::held::HeldWall;
use crate::time::{ServiceClock, WallClock};
use crate::ws::WireMessage;

/// Count of distinct callers currently holding at least one `WebSocket` slot.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CallerCount(usize);

impl CallerCount {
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

/// Whether an unregistered socket had already entered its closing state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WasClosing {
    Yes,
    No,
}

/// Outgoing `WebSocket` message category reported to
/// [`ClientsObserver::on_message_sent`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SentKind<S> {
    Welcome,
    Reply,
    Notice,
    Shared(S),
    Projection,
    Heartbeat,
}

/// Timings of an admitted `WebSocket` handshake reported to
/// [`ClientsObserver::on_handshake_timings`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HandshakeTimings {
    pub total: Duration,
    pub tls: Duration,
    pub request: Duration,
    pub join: Option<Duration>,
}

/// Observer hooks for connection, handshake, `HTTP` slot and outgoing frame
/// metrics so each binary records under its own metric namespace.
pub trait ClientsObserver<S: SharedPushKey>: std::fmt::Debug + Send + Sync + 'static {
    fn on_accept_init(&self) {}
    fn on_accept_start_failure(&self) {}
    fn on_accepting_started(&self) {}
    fn on_accepting_stopped(&self) {}
    fn on_handshake_slot_taken(&self) {}
    fn on_handshake_slot_released(&self) {}
    fn on_handshake_outcome(&self, _outcome: HandshakeOutcome) {}
    fn on_handshake_timings(&self, _timings: HandshakeTimings) {}
    fn on_http_connection_ended(&self, _outcome: HttpEnd) {}
    fn on_http_slot_acquired(&self, _caller: CallerId) {}
    fn on_http_slot_released(&self, _caller: CallerId) {}
    fn on_ws_registered(&self, _callers: CallerCount) {}
    fn on_ws_closing(&self) {}
    fn on_ws_unregistered(&self, _was_closing: WasClosing, _callers: CallerCount) {}
    fn on_ws_closed(&self, _end: SocketEnd) {}
    fn on_write_waiting_started(&self) {}
    fn on_write_waiting_finished(&self) {}
    fn on_message_sent(&self, _kind: SentKind<S>, _bytes: Bytes) {}
    fn on_pushed_bytes(&self, _kind_label: &'static str, _bytes: Bytes) {}
    fn on_change_seq(&self, _applied: ChangeSeq) {}
    fn on_command_queued(&self) {}
    fn on_command_send_failed(&self) {}
    fn on_command_rejected_at_intake(&self, _code: ErrorCode) {}
}

impl<S: SharedPushKey> ClientsObserver<S> for () {}

/// Why a caller's `HTTP` connection gets no slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NoHttpSlot {
    Full,
    Banned,
    Closing,
}

impl From<NoSlot> for NoHttpSlot {
    fn from(reason: NoSlot) -> Self {
        match reason {
            NoSlot::Full => Self::Full,
            NoSlot::Closing => Self::Closing,
        }
    }
}

#[derive(Debug)]
pub(crate) struct ClientHttpObserver<S: SharedPushKey, O: ClientsObserver<S>> {
    observer: Arc<O>,
    left: Arc<Notify>,
    _shared: PhantomData<fn() -> S>,
}

impl<S: SharedPushKey, O: ClientsObserver<S>> HttpSlotsObserver for ClientHttpObserver<S, O> {
    fn on_acquired(&self, caller: CallerId) {
        self.observer.on_http_slot_acquired(caller);
    }

    fn on_released(&self, caller: CallerId) {
        self.observer.on_http_slot_released(caller);
        self.left.notify_waiters();
    }
}

#[derive(Debug)]
struct Connection<M, U> {
    caller: CallerId,
    notices: mpsc::Sender<WireMessage>,
    inbox: Arc<InboxSlot<M, U>>,
    close: watch::Sender<Option<ServerClose>>,
    stage: Stage,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    Serving,
    Ending,
}

impl<M, U> Connection<M, U> {
    fn close<S: SharedPushKey, O: ClientsObserver<S>>(&self, close: ServerClose, observer: &O) {
        let was_closing = self.is_closing();
        self.close.send_if_modified(|current| {
            let first = current.is_none();
            current.get_or_insert(close);
            first
        });
        if !was_closing {
            observer.on_ws_closing();
        }
    }

    fn is_closing(&self) -> bool {
        self.stage == Stage::Ending || self.close.borrow().is_some()
    }
}

#[derive(Debug)]
struct RoomConnection {
    caller: CallerId,
    close: watch::Sender<Option<ServerClose>>,
}

impl RoomConnection {
    fn close(&self, close: ServerClose) {
        self.close.send_if_modified(|current| {
            let first = current.is_none();
            current.get_or_insert(close);
            first
        });
    }
}

#[derive(Debug)]
struct Table<M, U> {
    next: ConnectionId,
    next_room: ConnectionId,
    connections: BTreeMap<ConnectionId, Connection<M, U>>,
    rooms: BTreeMap<ConnectionId, RoomConnection>,
    callers: BTreeMap<CallerId, usize>,
    reopens: RateBucket,
    room_reopens: RateBucket,
    closing: Option<CloseReason>,
}

/// Whether the connection unregistered was its caller's last active socket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LastOfCaller {
    Yes,
    No,
}

/// Handle returned to a newly registered `WebSocket` connection task.
pub struct Registered<S, P, F, O = ()>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    clients: Option<Arc<Clients<S, P, F, O>>>,
    pub id: ConnectionId,
    pub replies: mpsc::Sender<Encoded<Reply<F::Reply>>>,
    pub written: mpsc::Receiver<Encoded<Reply<F::Reply>>>,
    pub notices: mpsc::Receiver<WireMessage>,
    pub inbox: InboxReceiver<F::Mark, F::MarkSummary>,
    pub close: watch::Receiver<Option<ServerClose>>,
    pub pushes: Pushes<S, P>,
}

impl<S, P, F, O> fmt::Debug for Registered<S, P, F, O>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Registered")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl<S, P, F, O> Registered<S, P, F, O>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    pub fn ending(&self) {
        if let Some(clients) = &self.clients {
            clients.ending(self.id);
        }
    }

    #[must_use]
    pub fn unregister(mut self) -> LastOfCaller {
        self.clients
            .take()
            .map_or(LastOfCaller::No, |clients| clients.unregister(self.id))
    }
}

impl<S, P, F, O> Drop for Registered<S, P, F, O>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    fn drop(&mut self) {
        if let Some(clients) = self.clients.take() {
            let _ = clients.unregister(self.id);
        }
    }
}

/// Handle tracking an admitted room `WebSocket` inside [`Clients`] so drains,
/// handoffs and caller bans close it and wait for it to finish.
pub struct RegisteredRoom<S, P, F, O = ()>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    clients: Option<Arc<Clients<S, P, F, O>>>,
    pub id: ConnectionId,
    pub close: watch::Receiver<Option<ServerClose>>,
}

impl<S, P, F, O> fmt::Debug for RegisteredRoom<S, P, F, O>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegisteredRoom")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl<S, P, F, O> Drop for RegisteredRoom<S, P, F, O>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    fn drop(&mut self) {
        if let Some(clients) = self.clients.take() {
            clients.unregister_room(self.id);
        }
    }
}

/// Connection, handshake, write and idle timeouts for accepted sockets.
#[derive(Debug, Clone, Copy)]
pub struct ConnectionTimeouts {
    pub tls: Duration,
    pub first_request: Duration,
    pub stalled_after: Duration,
    pub write: Duration,
    pub whole_message: Duration,
    pub close: Duration,
    pub http_idle: Duration,
    pub http_grace: Duration,
    pub heartbeat: Duration,
}

impl Default for ConnectionTimeouts {
    fn default() -> Self {
        Self {
            tls: TLS_TIMEOUT,
            first_request: FIRST_REQUEST,
            stalled_after: STALLED_AFTER,
            write: WRITE_TIMEOUT,
            whole_message: WHOLE_MESSAGE_TIMEOUT,
            close: CLOSE_TIMEOUT,
            http_idle: HTTP_IDLE,
            http_grace: HTTP_GRACE,
            heartbeat: pepa_frames::HEARTBEAT,
        }
    }
}

impl ConnectionTimeouts {
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub const fn all(after: Duration) -> Self {
        Self {
            tls: after,
            first_request: after,
            stalled_after: after,
            write: after,
            whole_message: after,
            close: after,
            http_idle: after,
            http_grace: after,
            heartbeat: after,
        }
    }
}

/// Shared client connection state held by the simulation thread, lifecycle
/// ports, outside-change pollers and socket tasks.
pub struct Clients<S, P, F, O = ()>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    table: Mutex<Table<F::Mark, F::MarkSummary>>,
    http_slots: Arc<HttpSlots<ClientHttpObserver<S, O>>>,
    unread_bodies: Arc<UnreadBodies>,
    standing: Standing,
    flags: IntakeFlags,
    pushes: PushChannels<S, P>,
    left: Arc<Notify>,
    pub(crate) time: ServiceClock,
    pub timeouts: ConnectionTimeouts,
    pub(crate) observer: Arc<O>,
}

impl<S, P, F, O> fmt::Debug for Clients<S, P, F, O>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Clients")
            .field("flags", &self.flags)
            .field("timeouts", &self.timeouts)
            .finish_non_exhaustive()
    }
}

impl<P, F> Clients<ServiceOnlyPush, P, F, ()>
where
    P: ProjectionPartKey,
    F: ClientFrames,
{
    #[must_use]
    pub fn simple() -> Self {
        Self::new()
    }
}

impl<S, P, F, O> Clients<S, P, F, O>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S> + Default,
{
    #[must_use]
    pub fn new() -> Self {
        Self::with_observer(O::default())
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn on_held_wall(wall: Arc<HeldWall>) -> Self {
        Self::reading(WallClock::Held(wall), O::default())
    }
}

impl<S, P, F, O> Default for Clients<S, P, F, O>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S> + Default,
{
    fn default() -> Self {
        Self::with_observer(O::default())
    }
}

impl<S, P, F, O> Clients<S, P, F, O>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    #[must_use]
    pub fn with_observer(observer: O) -> Self {
        Self::reading(WallClock::System, observer)
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn on_held_wall_with_observer(wall: Arc<HeldWall>, observer: O) -> Self {
        Self::reading(WallClock::Held(wall), observer)
    }

    fn reading(wall: WallClock, observer: O) -> Self {
        let observer = Arc::new(observer);
        let left = Arc::new(Notify::new());
        let http_slots = HttpSlots::with_observer(
            HttpSlotLimits::per_caller(HTTP_PER_CALLER),
            ClientHttpObserver {
                observer: Arc::clone(&observer),
                left: Arc::clone(&left),
                _shared: PhantomData,
            },
        );
        Self {
            table: Mutex::new(Table {
                next: ConnectionId::ZERO,
                next_room: ConnectionId::ZERO,
                connections: BTreeMap::new(),
                rooms: BTreeMap::new(),
                callers: BTreeMap::new(),
                reopens: RateBucket::default(),
                room_reopens: RateBucket::default(),
                closing: None,
            }),
            http_slots,
            unread_bodies: Arc::new(UnreadBodies::new(HTTP_UNREAD_BYTES_PER_CALLER)),
            standing: Standing::new(),
            flags: IntakeFlags::new(),
            pushes: PushChannels::new(),
            left,
            time: ServiceClock::new(wall),
            timeouts: ConnectionTimeouts::default(),
            observer,
        }
    }

    #[must_use]
    pub fn observer(&self) -> &O {
        &self.observer
    }

    #[must_use]
    pub fn time(&self) -> &ServiceClock {
        &self.time
    }

    #[must_use]
    pub fn unread_bodies(&self) -> &Arc<UnreadBodies> {
        &self.unread_bodies
    }

    #[cfg(test)]
    pub(crate) fn set_unread_limit(&mut self, limit: Bytes) {
        self.unread_bodies = Arc::new(UnreadBodies::new(limit));
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn unread_bytes(&self, caller: CallerId) -> Bytes {
        self.unread_bodies.held(caller)
    }

    fn lock_table(&self) -> std::sync::MutexGuard<'_, Table<F::Mark, F::MarkSummary>> {
        self.table.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn set_intake(&self, intake: Intake) {
        self.flags.set_intake(intake);
    }

    #[must_use]
    pub fn intake(&self) -> Intake {
        self.flags.intake()
    }

    #[must_use]
    pub fn freeze(&self) -> Freeze {
        self.flags.freeze()
    }

    pub fn set_freeze(&self, freeze: Freeze) {
        self.flags.set_freeze(freeze);
    }

    /// Broadcasts `notice` to every open connection, closing any whose notice
    /// buffer is full as [`ServerClose::Slow`].
    pub fn broadcast(&self, notice: Encoded<Notice>) {
        let message = WireMessage::from(notice.into_string());
        let table = self.lock_table();
        for connection in table.connections.values() {
            if !connection.is_closing()
                && let Err(TrySendError::Full(_)) = connection.notices.try_send(message.clone())
            {
                connection.close(ServerClose::Slow, &*self.observer);
            }
        }
    }

    pub fn record_pushed(&self, kind: PushedKind<S>, bytes: Bytes) {
        self.pushes.record_pushed(kind, bytes, |label, size| {
            self.observer.on_pushed_bytes(label, size);
        });
    }

    pub fn push_shared_kind(&self, kind: S, message: WireMessage) {
        self.pushes.push_shared_kind(kind, message);
    }

    pub fn push_shared<T: SharedPush<S>>(&self, push: ToEveryone<T>) {
        self.pushes.push_shared(push);
    }

    #[must_use]
    pub fn online(&self) -> BTreeSet<CallerId> {
        self.lock_table().callers.keys().copied().collect()
    }

    #[must_use]
    pub fn online_connections(&self) -> Vec<(ConnectionId, CallerId)> {
        self.lock_table()
            .connections
            .iter()
            .filter(|(_, connection)| !connection.is_closing())
            .map(|(&id, connection)| (id, connection.caller))
            .collect()
    }

    /// Sends an inbox snapshot to one open connection.
    pub fn push_inbox_to(
        &self,
        connection_id: ConnectionId,
        through: FactNumber,
        snapshot: WireMessage,
        summary: F::MarkSummary,
    ) {
        let table = self.lock_table();
        if let Some(connection) = table.connections.get(&connection_id)
            && !connection.is_closing()
        {
            connection.inbox.push_snapshot(through, snapshot, summary);
        }
    }

    /// Sends an inbox snapshot to every open connection of `caller`.
    pub fn push_inbox(
        &self,
        caller: CallerId,
        through: FactNumber,
        snapshot: &WireMessage,
        summary: &F::MarkSummary,
    ) {
        let table = self.lock_table();
        for connection in table.connections.values() {
            if connection.caller == caller && !connection.is_closing() {
                connection
                    .inbox
                    .push_snapshot(through, snapshot.clone(), summary.clone());
            }
        }
    }

    /// Sends a compact inbox mark update to every open connection of `caller`,
    /// closing any connection whose pending mark buffer overflows.
    pub fn push_inbox_mark(&self, caller: CallerId, mark: &F::Mark, summary: &F::MarkSummary) {
        let table = self.lock_table();
        for connection in table.connections.values() {
            if connection.caller == caller
                && !connection.is_closing()
                && connection
                    .inbox
                    .push_mark(mark.clone(), summary.clone())
                    .is_err()
            {
                connection.close(ServerClose::Slow, &*self.observer);
            }
        }
    }

    #[must_use]
    pub fn online_outboxes(&self) -> BTreeMap<CallerId, OutboxSeq> {
        self.pushes.online_outboxes()
    }

    pub fn push_for_online(
        &self,
        online: &BTreeMap<CallerId, OutboxSeq>,
        projections: impl IntoIterator<Item = Projected<P>>,
        primed: impl IntoIterator<Item = CallerId>,
    ) {
        self.pushes.push_for_online(online, projections, primed);
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn push_projections(&self, projections: impl IntoIterator<Item = Projected<P>>) {
        self.pushes.push_projections(projections);
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn prime_waiting(&self, caller: CallerId) {
        self.pushes.prime_waiting(caller);
    }

    #[must_use]
    pub fn applied_change(&self) -> ChangeSeq {
        self.standing.applied()
    }

    /// Updates freeze and standing from a restored state, closing open sockets
    /// of banned callers.
    pub fn restored(
        &self,
        applied: ChangeSeq,
        freeze: Freeze,
        callers: impl IntoIterator<Item = (CallerId, CallerStanding)>,
    ) {
        self.flags.set_freeze(freeze);
        let now_applied = self.standing.restored(applied, callers, |standing| {
            self.close_banned(standing);
        });
        self.observer.on_change_seq(now_applied);
    }

    /// Applies outside-change standing updates up to `applied`, closing open
    /// sockets of newly banned callers.
    pub fn changed(&self, applied: ChangeSeq, callers: &BTreeMap<CallerId, CallerStanding>) {
        let now_applied = self.standing.changed(applied, callers, |standing| {
            self.close_banned(standing);
        });
        self.observer.on_change_seq(now_applied);
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn shared_pushed(&self, kind: S) -> Option<Utf8Bytes> {
        self.pushes.shared_pushed(kind)
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn shared_watched(&self, kind: S) -> watch::Receiver<Option<Stamped>> {
        self.pushes.shared_watched(kind)
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn projection_pushed(&self, caller: CallerId, part: P) -> Option<Utf8Bytes> {
        self.pushes.projection_pushed(caller, part)
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn connection_count(&self) -> SlotCount {
        SlotCount::new(self.lock_table().connections.len())
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn room_connection_count(&self) -> SlotCount {
        SlotCount::new(self.lock_table().rooms.len())
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn waiting_for_change(&self) -> SlotCount {
        self.standing.waiting_count()
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn reopening_count(&self) -> CallerCount {
        CallerCount::new(self.lock_table().reopens.len().get())
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn http_connection_count(&self) -> SlotCount {
        self.http_slots.count()
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn caller_count(&self) -> CallerCount {
        CallerCount::new(self.lock_table().callers.len())
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn outbox_count(&self) -> SlotCount {
        self.pushes.outbox_count()
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn is_banned(&self, caller: CallerId) -> bool {
        self.standing.is_banned(caller)
    }

    #[must_use]
    pub fn is_allowed(&self, caller: CallerId) -> bool {
        self.standing.is_allowed(caller)
    }

    #[must_use]
    pub fn banned_since(&self, caller: CallerId, changes: Option<ChangeSeq>) -> bool {
        self.standing.banned_since(caller, changes)
    }

    /// Acquires one `HTTP` connection slot for `caller`.
    ///
    /// # Errors
    ///
    /// Returns [`NoHttpSlot`] when draining, when `caller` is banned at or
    /// since `changes`, or when `caller` holds every allowed `HTTP` slot.
    pub(crate) fn hold_http(
        &self,
        caller: CallerId,
        changes: Option<ChangeSeq>,
    ) -> Result<HttpSlot<ClientHttpObserver<S, O>>, NoHttpSlot> {
        if self.http_slots.is_closing() {
            return Err(NoHttpSlot::Closing);
        }
        self.standing
            .if_not_banned_since(caller, changes, NoHttpSlot::Banned, || {
                self.http_slots.acquire(caller).map_err(NoHttpSlot::from)
            })
    }

    #[must_use]
    pub(crate) fn stopping(&self) -> pepa_listener::Drain {
        self.http_slots.stopping()
    }

    #[must_use]
    pub(crate) fn banned_http(&self) -> &Notify {
        self.standing.banned_http()
    }

    fn close_banned(&self, standing: &BTreeMap<CallerId, CallerStanding>) {
        let table = self.lock_table();
        for connection in table.connections.values() {
            if standing.get(&connection.caller) == Some(&CallerStanding::Banned) {
                connection.close(ServerClose::Banned, &*self.observer);
            }
        }
        for room in table.rooms.values() {
            if standing.get(&room.caller) == Some(&CallerStanding::Banned) {
                room.close(ServerClose::Banned);
            }
        }
    }

    pub async fn reached(&self, target: ChangeSeq, wait: Duration) -> bool {
        self.standing.reached(target, wait).await
    }

    /// Closes every open `WebSocket` and `HTTP` connection and refuses new ones.
    pub fn close_all(&self, reason: CloseReason) {
        let mut table = self.lock_table();
        table.closing = Some(reason);
        for connection in table.connections.values() {
            connection.close(ServerClose::Lifecycle(reason), &*self.observer);
        }
        for room in table.rooms.values() {
            room.close(ServerClose::Lifecycle(reason));
        }
        drop(table);
        self.http_slots.close();
    }

    /// Resolves once every `WebSocket` and authenticated `HTTP` connection has
    /// closed.
    pub async fn closed(&self) {
        loop {
            let mut left = std::pin::pin!(self.left.notified());
            left.as_mut().enable();
            let empty = {
                let table = self.lock_table();
                table.connections.is_empty() && table.rooms.is_empty() && self.http_slots.is_empty()
            };
            if empty {
                return;
            }
            left.await;
        }
    }

    /// Registers a newly admitted `WebSocket` connection for `caller`,
    /// replacing `caller`'s oldest open connection when `PER_CALLER` is full.
    ///
    /// # Errors
    ///
    /// Returns [`Unregistered`] when closing, banned, full or rate-limited.
    pub fn register(
        self: &Arc<Self>,
        caller: CallerId,
        max_connections: Limit,
    ) -> Result<Registered<S, P, F, O>, Unregistered> {
        if let Some(reason) = self.lock_table().closing {
            return Err(Unregistered::Closing(reason));
        }
        self.standing
            .if_not_banned(caller, Unregistered::Banned, || {
                let mut guard = self.lock_table();
                let table = &mut *guard;
                if let Some(reason) = table.closing {
                    return Err(Unregistered::Closing(reason));
                }
                let theirs: Vec<&Connection<F::Mark, F::MarkSummary>> = table
                    .connections
                    .values()
                    .filter(|connection| connection.caller == caller)
                    .collect();
                if table.connections.len().saturating_add(table.rooms.len())
                    >= max_connections.get()
                {
                    return Err(Unregistered::Full);
                }
                if theirs.len() >= PER_CALLER_CLOSING.get() {
                    return Err(Unregistered::CallerFull);
                }
                if let Err(wait) = table.reopens.take(caller, REOPENS, REOPEN_EVERY) {
                    return Err(Unregistered::TooOften(ReopenIn(wait)));
                }
                let mut open = theirs.iter().filter(|connection| !connection.is_closing());
                if let Some(oldest) = open.next()
                    && open.count() + 1 >= PER_CALLER.get()
                {
                    oldest.close(ServerClose::Replaced, &*self.observer);
                }
                let (replies, written) = mpsc::channel(IN_FLIGHT.get());
                let (notices, notices_received) = mpsc::channel(NOTICES.get());
                let inbox_slot = InboxSlot::new();
                let inbox = InboxReceiver::new(Arc::clone(&inbox_slot));
                let (close, close_received) = watch::channel(None);
                let pushes = self.pushes.subscribe(caller);
                let id = table.next;
                table.next = id.next();
                table.connections.insert(
                    id,
                    Connection {
                        caller,
                        notices,
                        inbox: inbox_slot,
                        close,
                        stage: Stage::Serving,
                    },
                );
                *table.callers.entry(caller).or_default() += 1;
                self.observer
                    .on_ws_registered(CallerCount::new(table.callers.len()));
                #[cfg(any(test, feature = "testing"))]
                pepa_test_signals::wake_waiting_tests();
                Ok(Registered {
                    clients: Some(Arc::clone(self)),
                    id,
                    replies,
                    written,
                    notices: notices_received,
                    inbox,
                    close: close_received,
                    pushes,
                })
            })
    }

    /// Registers a newly admitted room `WebSocket` connection for `caller`
    /// without displacing `caller`'s main service connections.
    ///
    /// # Errors
    ///
    /// Returns [`Unregistered`] when closing, draining, banned or full.
    pub fn register_room(
        self: &Arc<Self>,
        caller: CallerId,
        max_connections: Limit,
    ) -> Result<RegisteredRoom<S, P, F, O>, Unregistered> {
        if let Some(reason) = self.lock_table().closing {
            return Err(Unregistered::Closing(reason));
        }
        if self.intake() == Intake::RejectRetry {
            return Err(Unregistered::Closing(CloseReason::Handoff));
        }
        self.standing
            .if_not_banned(caller, Unregistered::Banned, || {
                let mut table = self.lock_table();
                if let Some(reason) = table.closing {
                    return Err(Unregistered::Closing(reason));
                }
                if self.intake() == Intake::RejectRetry {
                    return Err(Unregistered::Closing(CloseReason::Handoff));
                }
                if table.connections.len().saturating_add(table.rooms.len())
                    >= max_connections.get()
                {
                    return Err(Unregistered::Full);
                }
                let theirs = table
                    .rooms
                    .values()
                    .filter(|room| room.caller == caller)
                    .count();
                if theirs >= PER_CALLER_CLOSING.get() {
                    return Err(Unregistered::CallerFull);
                }
                if let Err(wait) = table.room_reopens.take(caller, REOPENS, REOPEN_EVERY) {
                    return Err(Unregistered::TooOften(ReopenIn(wait)));
                }
                let (close, close_received) = watch::channel(None);
                let id = table.next_room;
                table.next_room = id.next();
                table.rooms.insert(id, RoomConnection { caller, close });
                #[cfg(any(test, feature = "testing"))]
                pepa_test_signals::wake_waiting_tests();
                Ok(RegisteredRoom {
                    clients: Some(Arc::clone(self)),
                    id,
                    close: close_received,
                })
            })
    }

    fn unregister_room(&self, id: ConnectionId) {
        self.lock_table().rooms.remove(&id);
        self.left.notify_waiters();
        #[cfg(any(test, feature = "testing"))]
        pepa_test_signals::wake_waiting_tests();
    }

    fn ending(&self, id: ConnectionId) {
        let mut table = self.lock_table();
        if let Some(connection) = table.connections.get_mut(&id) {
            if !connection.is_closing() {
                self.observer.on_ws_closing();
            }
            connection.stage = Stage::Ending;
        }
    }

    fn unregister(&self, id: ConnectionId) -> LastOfCaller {
        let mut table = self.lock_table();
        let mut last = LastOfCaller::No;
        if let Some(connection) = table.connections.remove(&id) {
            release(&mut table.callers, connection.caller);
            if !table.callers.contains_key(&connection.caller) {
                self.pushes.remove_caller(connection.caller);
                last = LastOfCaller::Yes;
            }
            let was_closing = if connection.is_closing() {
                WasClosing::Yes
            } else {
                WasClosing::No
            };
            self.observer
                .on_ws_unregistered(was_closing, CallerCount::new(table.callers.len()));
        }
        drop(table);
        self.left.notify_waiters();
        #[cfg(any(test, feature = "testing"))]
        pepa_test_signals::wake_waiting_tests();
        last
    }
}

impl<S, P, F, O> InboxClients for Clients<S, P, F, O>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    fn online(&self) -> BTreeSet<CallerId> {
        Clients::online(self)
    }

    fn online_connections(&self) -> Vec<(ConnectionId, CallerId)> {
        Clients::online_connections(self)
    }
}

/// A caller's connection held open in tests or benchmarks without a real socket.
#[cfg(any(test, feature = "testing"))]
pub struct HeldOpen<S, P, F, O = ()>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    registered: Registered<S, P, F, O>,
}

#[cfg(any(test, feature = "testing"))]
impl<S, P, F, O> fmt::Debug for HeldOpen<S, P, F, O>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HeldOpen")
            .field("registered", &self.registered)
            .finish()
    }
}

#[cfg(any(test, feature = "testing"))]
impl<S, P, F, O> Clients<S, P, F, O>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    /// Registers a synthetic open socket for `caller`.
    ///
    /// # Panics
    ///
    /// Panics if `self` is draining, `caller` is banned, or `caller` has
    /// reached the per-caller connection cap.
    #[must_use]
    pub fn hold_open(self: &Arc<Self>, caller: CallerId) -> HeldOpen<S, P, F, O> {
        HeldOpen {
            registered: self
                .register(caller, Limit::new(usize::MAX))
                .expect("registered"),
        }
    }
}

/// Per-caller token bucket: each caller gets a burst of `size` actions,
/// refilling one every `every`, dropping entries once full again.
#[derive(Debug, Default)]
pub struct RateBucket {
    all_back: BTreeMap<CallerId, Instant>,
    by_expiry: BTreeSet<(Instant, CallerId)>,
}

impl RateBucket {
    /// Takes one of `caller`'s `size` burst tokens, refilling one every
    /// `every`.
    ///
    /// # Errors
    ///
    /// Returns the remaining [`Duration`] until a token refills when exhausted.
    pub fn take(&mut self, caller: CallerId, size: Limit, every: Duration) -> Result<(), Duration> {
        let Some(extra_tokens) = size.get().checked_sub(1) else {
            return Err(every);
        };
        let now = Instant::now();
        while let Some(&(at, expired)) = self.by_expiry.first()
            && at <= now
        {
            self.by_expiry.pop_first();
            self.all_back.remove(&expired);
        }
        let prev = self.all_back.get(&caller).copied();
        let all_back = prev.map_or(now, |at| at.max(now));
        let burst = every * u32::try_from(extra_tokens).unwrap_or(u32::MAX);
        if all_back > now + burst {
            return Err(all_back - (now + burst));
        }
        if let Some(old_at) = prev {
            self.by_expiry.remove(&(old_at, caller));
        }
        let next_at = all_back + every;
        self.all_back.insert(caller, next_at);
        self.by_expiry.insert((next_at, caller));
        Ok(())
    }

    #[must_use]
    pub fn len(&self) -> SlotCount {
        SlotCount::new(self.all_back.len())
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.all_back.is_empty()
    }
}

fn release<K: Ord>(counts: &mut BTreeMap<K, usize>, key: K) {
    if let Entry::Occupied(mut theirs) = counts.entry(key) {
        *theirs.get_mut() -= 1;
        if *theirs.get() == 0 {
            theirs.remove();
        }
    }
}
