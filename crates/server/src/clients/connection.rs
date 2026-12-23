//! One client connection from TCP accept and `TLS` handshake through `WebSocket`
//! framing, push draining, rate limiting and close handshake.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::future::Future;
use std::marker::PhantomData;
use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::ops::ControlFlow;
use std::os::fd::OwnedFd;
use std::sync::mpsc::{SendError, Sender};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use pepa_frames::{
    Close, Encoded, ErrorCode, NoExtra, Outcome, ProtocolHash, Reply, ReqId, WelcomeArgs,
};
use pepa_lifecycle::Intake;
use pepa_listener::{Accept, Drain, Drainer, TlsFailure, WaitForConnections, accept_tls};
use pepa_primitives::{Bytes, CallerId, IdempotencyKey, Limit, Timestamp};
use pepa_runtime::Submission;
use pepa_store::FactNumber;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch};
use tokio::time::Instant;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tracing::Instrument;
use tracing::field::Empty;
use tungstenite::protocol::CloseFrame;
use tungstenite::protocol::frame::coding::CloseCode;

use super::http::{
    self, Admission, Ended, HttpRoutes, HttpSurface, ServeHttpArgs, UpgradeTarget, Upgraded,
};
use super::reasons::{Ending, HandshakeOutcome, Refused, ServerClose, SocketEnd};
use super::registry::{
    Clients, ClientsObserver, ConnectionTimeouts, HandshakeTimings, LastOfCaller, RateBucket,
    Registered, RegisteredRoom, SentKind,
};
use super::{Authenticator, ClientFrames, DecodedFrame};
use crate::conf::{
    ACCEPT_START_RETRY, COMMAND_BURST, COMMAND_EVERY, HANDSHAKES_PER_ADDRESS, READ_BUFFER,
    SLOWEST_READER, STILL_CONNECTED_EVERY,
};
use crate::events::ClientLimits;
#[cfg(test)]
use crate::http_slots::SlotCount;
use crate::inbox::{ConnectionId, InboxMark, ReplySlot};
use crate::inbox_slot::{ConnectionInbox, InboxFrame};
use crate::pushes::{ProjectionPartKey, Push, PushedKind, Pushes, SharedPushKey};
use crate::rooms::{RoomSockets, RoomUpgrade};
use crate::threads::{Pending, Work};
use crate::ws::{FirstCompressed, Incoming, Socket, WireMessage, WirePayload, WsError, pieces};

type UpgradedSocket = Socket<Upgraded>;

/// Cross-origin policy enforced on custom `HTTP` routes and `WebSocket` upgrades.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OriginPolicy {
    SameOrigin,
    /// Used in local development when pages load from another origin.
    AllowForeign,
}

/// Builds the initial welcome JSON message sent upon admitting a `WebSocket`.
pub trait WelcomeBuilder: std::fmt::Debug + Send + Sync + 'static {
    fn welcome(&self, now: Timestamp, caller: CallerId) -> String;
}

/// Default [`WelcomeBuilder`] emitting [`pepa_frames::welcome`] with [`NoExtra`].
#[derive(Debug, Default, Clone, Copy)]
pub struct DefaultWelcome;

impl WelcomeBuilder for DefaultWelcome {
    fn welcome(&self, now: Timestamp, caller: CallerId) -> String {
        pepa_frames::welcome(WelcomeArgs {
            now,
            caller,
            extra: NoExtra {},
        })
        .into_string()
    }
}

/// Admission configuration checked on every accepted connection.
#[derive(Debug)]
pub struct Gate<F: ClientFrames> {
    pub tls: Arc<ServerConfig>,
    pub protocol_hash: ProtocolHash,
    pub authenticator: Arc<dyn Authenticator>,
    pub welcome: Arc<dyn WelcomeBuilder>,
    pub frames: Arc<F>,
    pub routes: Arc<dyn HttpRoutes>,
    pub surface: Arc<dyn HttpSurface>,
    pub origin: OriginPolicy,
    pub join_wait: Option<Duration>,
}

/// Inputs to [`accept`].
pub struct AcceptArgs<S, P, F, I, Ch, O = ()>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    I: ConnectionInbox<F::Mark, F::Reply>,
    O: ClientsObserver<S>,
{
    pub listener: Arc<OwnedFd>,
    pub clients: Arc<Clients<S, P, F, O>>,
    pub simulation: Sender<Work<F::Command, F::Reply, Ch>>,
    pub inbox: I,
    pub rooms: Arc<dyn RoomSockets>,
    pub limits: ClientLimits,
    pub gate: Gate<F>,
}

impl<S, P, F, I, Ch, O> std::fmt::Debug for AcceptArgs<S, P, F, I, Ch, O>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    I: ConnectionInbox<F::Mark, F::Reply> + std::fmt::Debug,
    O: ClientsObserver<S>,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AcceptArgs")
            .field("limits", &self.limits)
            .field("gate", &self.gate)
            .field("inbox", &self.inbox)
            .finish_non_exhaustive()
    }
}

/// Stops the [`accept`] loop when dropped, leaving already-accepted connections
/// running until [`Clients::close_all`] drains them.
#[derive(Debug)]
pub struct AcceptingHandle(Drainer);

impl Drop for AcceptingHandle {
    fn drop(&mut self) {
        self.0.start();
    }
}

/// Accepts connections on a duplicate of `args.listener` until the returned
/// [`AcceptingHandle`] is dropped.
#[must_use]
pub fn accept<S, P, F, I, Ch, O>(args: AcceptArgs<S, P, F, I, Ch, O>) -> AcceptingHandle
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    I: ConnectionInbox<F::Mark, F::Reply>,
    Ch: Send + 'static,
    O: ClientsObserver<S>,
{
    let AcceptArgs {
        listener,
        clients,
        simulation,
        inbox,
        rooms,
        limits,
        gate,
    } = args;
    let gate = Arc::new(gate);
    let handshakes = Arc::new(Handshakes::new(
        limits.max_handshakes,
        clients.timeouts.stalled_after,
    ));
    let command_intake = Arc::new(CommandIntake::new());
    let (drainer, drain) = Drain::new();
    tokio::spawn(async move {
        clients.observer.on_accept_init();
        let mut failed = false;
        let listener = loop {
            match duplicate(&listener) {
                Ok(listener) => break listener,
                Err(e) => {
                    if failed {
                        tracing::debug!(%e, "starting to accept connections");
                    } else {
                        tracing::error!(%e, "starting to accept connections, trying again");
                    }
                    failed = true;
                    clients.observer.on_accept_start_failure();
                    tokio::select! {
                        biased;
                        () = drain.started() => return,
                        () = tokio::time::sleep(ACCEPT_START_RETRY) => {}
                    }
                }
            }
        };
        if failed {
            tracing::info!("accepting connections after all");
        }
        let _accepting = Accepting::on(Arc::clone(&clients.observer));
        let acceptor = ServiceAccept {
            handshakes,
            clients,
            command_intake,
            simulation,
            inbox,
            rooms,
            max_connections: limits.max_connections,
            gate,
        };
        pepa_listener::accept(listener, drain, WaitForConnections::Detached, acceptor).await;
    });
    AcceptingHandle(drainer)
}

struct ServiceAccept<S, P, F, I, Ch, O>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    I: ConnectionInbox<F::Mark, F::Reply>,
    O: ClientsObserver<S>,
{
    handshakes: Arc<Handshakes>,
    clients: Arc<Clients<S, P, F, O>>,
    command_intake: Arc<CommandIntake>,
    simulation: Sender<Work<F::Command, F::Reply, Ch>>,
    inbox: I,
    rooms: Arc<dyn RoomSockets>,
    max_connections: Limit,
    gate: Arc<Gate<F>>,
}

struct AdmittedConnection<S, P, F, I, Ch, O>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    I: ConnectionInbox<F::Mark, F::Reply>,
    O: ClientsObserver<S>,
{
    stream: TcpStream,
    pools: Pools<S, O>,
    gate: Arc<Gate<F>>,
    rooms: Arc<dyn RoomSockets>,
    clients: Arc<Clients<S, P, F, O>>,
    command_intake: Arc<CommandIntake>,
    simulation: Sender<Work<F::Command, F::Reply, Ch>>,
    inbox: I,
}

impl<S, P, F, I, Ch, O> Accept for ServiceAccept<S, P, F, I, Ch, O>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    I: ConnectionInbox<F::Mark, F::Reply>,
    Ch: Send + 'static,
    O: ClientsObserver<S>,
{
    type Before = ();
    type Admitted = AdmittedConnection<S, P, F, I, Ch, O>;

    fn before_accept(&self) -> impl Future<Output = ()> {
        std::future::ready(())
    }

    async fn admit(
        &self,
        (): (),
        stream: TcpStream,
        peer: SocketAddr,
    ) -> ControlFlow<(), Option<Self::Admitted>> {
        let address = Address::new(peer.ip());
        if self.handshakes.holds_all(address) {
            refuse(&stream, &*self.clients.observer);
            return ControlFlow::Continue(None);
        }
        let Some(permit) = self.handshakes.free_slot().await else {
            return ControlFlow::Break(());
        };
        let taken = self
            .handshakes
            .take(permit, address, Arc::clone(&self.clients.observer));
        let Ok((handshake, closed_for_newcomer)) = taken else {
            refuse(&stream, &*self.clients.observer);
            return ControlFlow::Continue(None);
        };
        ControlFlow::Continue(Some(AdmittedConnection {
            stream,
            pools: Pools {
                handshake,
                closed_for_newcomer,
                max_connections: self.max_connections,
            },
            gate: Arc::clone(&self.gate),
            rooms: Arc::clone(&self.rooms),
            clients: Arc::clone(&self.clients),
            command_intake: Arc::clone(&self.command_intake),
            simulation: self.simulation.clone(),
            inbox: self.inbox.clone(),
        }))
    }

    async fn serve(admitted: Self::Admitted) {
        serve(admitted).await;
    }
}

fn duplicate(listener: &OwnedFd) -> std::io::Result<TcpListener> {
    let listener = std::net::TcpListener::from(listener.try_clone()?);
    listener.set_nonblocking(true)?;
    TcpListener::from_std(listener)
}

struct Accepting<S: SharedPushKey, O: ClientsObserver<S>> {
    observer: Arc<O>,
    _shared: PhantomData<fn() -> S>,
}

impl<S: SharedPushKey, O: ClientsObserver<S>> Accepting<S, O> {
    fn on(observer: Arc<O>) -> Self {
        observer.on_accepting_started();
        Self {
            observer,
            _shared: PhantomData,
        }
    }
}

impl<S: SharedPushKey, O: ClientsObserver<S>> Drop for Accepting<S, O> {
    fn drop(&mut self) {
        self.observer.on_accepting_stopped();
    }
}

fn refuse<S: SharedPushKey, O: ClientsObserver<S>>(stream: &TcpStream, observer: &O) {
    if let Err(e) = rustix::net::sockopt::set_socket_linger(stream, Some(Duration::ZERO)) {
        tracing::warn!(%e, "setting SO_LINGER");
    }
    observer.on_handshake_outcome(HandshakeOutcome::AddressFull);
}

struct CommandIntake {
    rate: Mutex<RateBucket>,
}

impl CommandIntake {
    fn new() -> Self {
        Self {
            rate: Mutex::new(RateBucket::default()),
        }
    }

    fn takes(&self, caller: CallerId) -> bool {
        self.rate
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take(caller, COMMAND_BURST, COMMAND_EVERY)
            .is_ok()
    }
}

struct Admitted<'a, S, P, F, I, Ch, O>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    I: ConnectionInbox<F::Mark, F::Reply>,
    O: ClientsObserver<S>,
{
    registered: &'a mut Registered<S, P, F, O>,
    caller: CallerId,
    clients: &'a Clients<S, P, F, O>,
    command_intake: &'a CommandIntake,
    simulation: &'a Sender<Work<F::Command, F::Reply, Ch>>,
    inbox: &'a I,
    welcome: &'a dyn WelcomeBuilder,
    frames: &'a F,
}

struct Pools<S: SharedPushKey, O: ClientsObserver<S>> {
    handshake: HandshakeSlot<S, O>,
    closed_for_newcomer: ClosedForNewcomer,
    max_connections: Limit,
}

/// Client network bucket: an `IPv4` address, or the `/48` prefix of an `IPv6`
/// address.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Address(IpAddr);

impl Address {
    #[must_use]
    pub fn new(ip: IpAddr) -> Self {
        match ip.to_canonical() {
            IpAddr::V4(ip) => Self(IpAddr::V4(ip)),
            IpAddr::V6(ip) => {
                let network = ip.to_bits() & !((1 << 80) - 1);
                Self(IpAddr::V6(Ipv6Addr::from_bits(network)))
            }
        }
    }
}

/// Handshake slot pool with per-address caps and stalled-slot eviction.
#[derive(Debug)]
pub(crate) struct Handshakes {
    slots: Arc<Semaphore>,
    held: Mutex<Held>,
    stalled_after: Duration,
}

#[derive(Debug, Default)]
struct Held {
    by_address: BTreeMap<Address, usize>,
    unasked: BTreeMap<Arrival, Unasked>,
    next: Arrival,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
struct Arrival(u64);

#[derive(Debug)]
struct Unasked {
    arrived: Instant,
    close: oneshot::Sender<()>,
}

enum Oldest {
    SlotFree(OwnedSemaphorePermit),
    Nobody,
    Closed,
    StallsAt(Instant),
}

impl Handshakes {
    #[must_use]
    pub(crate) fn new(slots: Limit, stalled_after: Duration) -> Self {
        Self {
            slots: Arc::new(Semaphore::new(slots.get())),
            held: Mutex::new(Held::default()),
            stalled_after,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[must_use]
    pub(crate) fn holds_all(&self, address: Address) -> bool {
        self.lock()
            .by_address
            .get(&address)
            .is_some_and(|theirs| *theirs >= HANDSHAKES_PER_ADDRESS.get())
    }

    pub(crate) async fn free_slot(&self) -> Option<OwnedSemaphorePermit> {
        loop {
            let stalls_at = match self.close_oldest(Instant::now()) {
                Oldest::SlotFree(permit) => return Some(permit),
                Oldest::Closed => return self.acquire().await,
                Oldest::Nobody => {
                    waiting();
                    return self.acquire().await;
                }
                Oldest::StallsAt(at) => at,
            };
            waiting();
            tokio::select! {
                permit = self.acquire() => return permit,
                () = tokio::time::sleep_until(stalls_at) => {}
            }
        }
    }

    async fn acquire(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.slots).acquire_owned().await.ok()
    }

    fn close_oldest(&self, now: Instant) -> Oldest {
        let mut held = self.lock();
        if let Ok(permit) = Arc::clone(&self.slots).try_acquire_owned() {
            return Oldest::SlotFree(permit);
        }
        let Some(oldest) = held.unasked.first_entry() else {
            return Oldest::Nobody;
        };
        let stalls_at = oldest.get().arrived + self.stalled_after;
        if now < stalls_at {
            return Oldest::StallsAt(stalls_at);
        }
        let _ = oldest.remove().close.send(());
        Oldest::Closed
    }

    /// Claims a handshake slot for `address`.
    ///
    /// # Errors
    ///
    /// Returns the `permit` back if `address` already holds
    /// [`HANDSHAKES_PER_ADDRESS`] slots.
    pub(crate) fn take<S: SharedPushKey, O: ClientsObserver<S>>(
        self: &Arc<Self>,
        permit: OwnedSemaphorePermit,
        address: Address,
        observer: Arc<O>,
    ) -> Result<(HandshakeSlot<S, O>, ClosedForNewcomer), OwnedSemaphorePermit> {
        let mut held = self.lock();
        let theirs = held.by_address.entry(address).or_default();
        if *theirs >= HANDSHAKES_PER_ADDRESS.get() {
            return Err(permit);
        }
        *theirs += 1;
        let arrival = held.next;
        held.next = Arrival(arrival.0 + 1);
        let (close, closed) = oneshot::channel();
        let arrived = Instant::now();
        held.unasked.insert(arrival, Unasked { arrived, close });
        observer.on_handshake_slot_taken();
        let slot = HandshakeSlot {
            permit: Some(permit),
            address,
            arrival,
            stage: SlotStage::Unasked,
            handshakes: Arc::clone(self),
            observer,
            _shared: PhantomData,
        };
        Ok((slot, ClosedForNewcomer(Some(closed))))
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn address_count(&self) -> SlotCount {
        SlotCount::new(self.lock().by_address.len())
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn slots(&self) -> &Arc<Semaphore> {
        &self.slots
    }
}

fn waiting() {
    #[cfg(any(test, feature = "testing"))]
    crate::testing::SLOT_WAITS.record();
}

/// RAII handshake slot held by an unauthenticated connection.
#[derive(Debug)]
pub(crate) struct HandshakeSlot<S: SharedPushKey, O: ClientsObserver<S> = ()> {
    permit: Option<OwnedSemaphorePermit>,
    address: Address,
    arrival: Arrival,
    stage: SlotStage,
    handshakes: Arc<Handshakes>,
    observer: Arc<O>,
    _shared: PhantomData<fn() -> S>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SlotStage {
    Unasked,
    Asked,
}

#[derive(Debug)]
pub(crate) struct ClosedAlready;

impl<S: SharedPushKey, O: ClientsObserver<S>> HandshakeSlot<S, O> {
    pub(crate) fn asked(&mut self) -> Result<(), ClosedAlready> {
        if self.stage == SlotStage::Asked {
            return Ok(());
        }
        let mut held = self.handshakes.lock();
        if held.unasked.remove(&self.arrival).is_none() {
            return Err(ClosedAlready);
        }
        self.stage = SlotStage::Asked;
        Ok(())
    }
}

impl<S: SharedPushKey, O: ClientsObserver<S>> Drop for HandshakeSlot<S, O> {
    fn drop(&mut self) {
        let mut held = self.handshakes.lock();
        release_address(&mut held.by_address, self.address);
        held.unasked.remove(&self.arrival);
        drop(self.permit.take());
        drop(held);
        self.observer.on_handshake_slot_released();
    }
}

fn release_address(counts: &mut BTreeMap<Address, usize>, key: Address) {
    if let std::collections::btree_map::Entry::Occupied(mut theirs) = counts.entry(key) {
        *theirs.get_mut() -= 1;
        if *theirs.get() == 0 {
            theirs.remove();
        }
    }
}

/// Cancellation signal triggered when a newcomer evicts an unasked handshake.
#[derive(Debug)]
pub(crate) struct ClosedForNewcomer(Option<oneshot::Receiver<()>>);

impl ClosedForNewcomer {
    pub(crate) async fn wait(&mut self) {
        if let Some(closed) = &mut self.0 {
            let closed = closed.await;
            self.0 = None;
            if closed.is_ok() {
                return;
            }
        }
        std::future::pending::<()>().await;
    }
}

struct WriteWaiting<'a, S: SharedPushKey, O: ClientsObserver<S>>(&'a O, PhantomData<fn() -> S>);

impl<'a, S: SharedPushKey, O: ClientsObserver<S>> WriteWaiting<'a, S, O> {
    fn on(observer: &'a O) -> Self {
        observer.on_write_waiting_started();
        Self(observer, PhantomData)
    }
}

impl<S: SharedPushKey, O: ClientsObserver<S>> Drop for WriteWaiting<'_, S, O> {
    fn drop(&mut self) {
        self.0.on_write_waiting_finished();
    }
}

enum AdmittedTarget<S, P, F, O>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    Main(Registered<S, P, F, O>),
    Room {
        path: String,
        registered: RegisteredRoom<S, P, F, O>,
    },
}

async fn serve<S, P, F, I, Ch, O>(admitted_conn: AdmittedConnection<S, P, F, I, Ch, O>)
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    I: ConnectionInbox<F::Mark, F::Reply>,
    O: ClientsObserver<S>,
{
    let AdmittedConnection {
        stream,
        pools,
        gate,
        rooms,
        clients,
        command_intake,
        simulation,
        inbox,
    } = admitted_conn;
    let started = Instant::now();
    let span = tracing::debug_span!("ws_handshake", outcome = Empty, caller = Empty);
    let admitted = admit(stream, pools, &gate, &rooms, &clients)
        .instrument(span.clone())
        .await;
    match &admitted {
        Ok(_) => {
            span.record("outcome", HandshakeOutcome::Ok.label());
            drop(span);
            clients.observer.on_handshake_outcome(HandshakeOutcome::Ok);
        }
        Err(Refused::Http(http)) => {
            span.record("outcome", http.label());
            drop(span);
            clients.observer.on_http_connection_ended(*http);
        }
        Err(refused) => {
            let outcome = refused
                .handshake_outcome()
                .expect("non-HTTP refusal maps to HandshakeOutcome");
            span.record("outcome", outcome.label());
            drop(span);
            clients.observer.on_handshake_outcome(outcome);
        }
    }
    let Ok((mut socket, caller, target, steps)) = admitted else {
        return;
    };
    clients.observer.on_handshake_timings(HandshakeTimings {
        total: started.elapsed(),
        tls: steps.tls,
        request: steps.request,
        join: steps.join,
    });
    match target {
        AdmittedTarget::Main(mut registered) => {
            let admitted_session = Admitted {
                registered: &mut registered,
                caller,
                clients: &clients,
                command_intake: &command_intake,
                simulation: &simulation,
                inbox: &inbox,
                welcome: gate.welcome.as_ref(),
                frames: gate.frames.as_ref(),
            };
            let Err(end) = run(&mut socket, admitted_session).await;
            registered.ending();
            clients.observer.on_ws_closed(end);
            finish_close(&mut socket, end.ending(), clients.timeouts.close).await;
            if registered.unregister() == LastOfCaller::Yes {
                let _ = simulation.send(Work::Left(caller));
                inbox.left(caller);
            }
        }
        AdmittedTarget::Room { path, registered } => {
            let end = rooms
                .serve(RoomUpgrade {
                    path,
                    caller,
                    socket: &mut socket,
                    close: registered.close.clone(),
                    timeouts: clients.timeouts,
                })
                .await;
            finish_close(&mut socket, end.ending(), clients.timeouts.close).await;
            drop(registered);
        }
    }
}

async fn finish_close(socket: &mut UpgradedSocket, ending: Ending, timeout: Duration) {
    match ending {
        Ending::Close(code, reason) => close(socket, Some((code, reason)), timeout).await,
        Ending::Answer => close(socket, None, timeout).await,
        Ending::Drop => {}
    }
}

struct HandshakeSteps {
    tls: Duration,
    request: Duration,
    join: Option<Duration>,
}

async fn reject_upgrade(socket: &mut UpgradedSocket, code: Close, reason: &str, timeout: Duration) {
    close(socket, Some((code, reason)), timeout).await;
}

async fn admit<S, P, F, O>(
    stream: TcpStream,
    Pools {
        handshake,
        mut closed_for_newcomer,
        max_connections,
    }: Pools<S, O>,
    gate: &Arc<Gate<F>>,
    rooms: &Arc<dyn RoomSockets>,
    clients: &Arc<Clients<S, P, F, O>>,
) -> Result<
    (
        UpgradedSocket,
        CallerId,
        AdmittedTarget<S, P, F, O>,
        HandshakeSteps,
    ),
    Refused,
>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    let accepted = Instant::now();
    let silence = u32::try_from(pepa_frames::SILENCE.as_millis()).unwrap_or(u32::MAX);
    if let Err(e) = rustix::net::sockopt::set_tcp_user_timeout(&stream, silence) {
        tracing::warn!(%e, "setting the TCP user timeout");
    }
    let acceptor = TlsAcceptor::from(Arc::clone(&gate.tls));
    let (stream, protocol) = match accept_tls(
        stream,
        &acceptor,
        clients.timeouts.tls,
        closed_for_newcomer.wait(),
    )
    .await
    {
        Ok(accepted) => accepted,
        Err(TlsFailure::Cancelled) => return Err(Refused::ClosedForNewcomer),
        Err(TlsFailure::Handshake) => return Err(Refused::TlsFailed),
        Err(TlsFailure::Timeout) => return Err(Refused::TlsTimeout),
    };
    let secured = Instant::now();
    let (ended, handshake) = http::serve(
        stream,
        protocol,
        ServeHttpArgs {
            handshake,
            closed_for_newcomer,
            gate,
            rooms,
            clients,
        },
    )
    .await;
    let Ended::Upgraded {
        stream,
        target,
        admission,
        compression,
        requested,
    } = ended
    else {
        let Ended::Http(http) = ended else {
            unreachable!()
        };
        return Err(Refused::Http(http));
    };
    let mut socket = Socket::new(stream, compression);
    let close_timeout = clients.timeouts.close;
    let (caller, waited_for_join, handshake) =
        admit_or_reject_upgrade(admission, handshake, &mut socket, close_timeout).await?;
    tracing::Span::current().record("caller", tracing::field::display(caller));
    let registered = register_target(clients, caller, target, max_connections);
    drop(handshake);
    match registered {
        Ok(target) => Ok((
            socket,
            caller,
            target,
            HandshakeSteps {
                tls: secured.duration_since(accepted),
                request: requested.duration_since(secured),
                join: waited_for_join,
            },
        )),
        Err(unregistered) => {
            reject_upgrade(
                &mut socket,
                unregistered.close().code(),
                &unregistered.reason(),
                close_timeout,
            )
            .await;
            Err(Refused::Unregistered(unregistered))
        }
    }
}

async fn admit_or_reject_upgrade<S: SharedPushKey, O: ClientsObserver<S>>(
    admission: Admission,
    handshake: Option<HandshakeSlot<S, O>>,
    socket: &mut UpgradedSocket,
    close_timeout: Duration,
) -> Result<(CallerId, Option<Duration>, Option<HandshakeSlot<S, O>>), Refused> {
    match admission {
        Admission::Admit {
            caller,
            waited_for_join,
        } => Ok((caller, waited_for_join, handshake)),
        Admission::Outdated => {
            drop(handshake);
            reject_upgrade(socket, Close::Outdated, "", close_timeout).await;
            Err(Refused::Outdated)
        }
        Admission::Foreign => {
            drop(handshake);
            let reason = pepa_frames::Unauthorized::Foreign.reason();
            reject_upgrade(socket, Close::Unauthorized, reason, close_timeout).await;
            Err(Refused::Foreign)
        }
        Admission::Auth(err) => {
            drop(handshake);
            let reason = err.unauthorized.reason();
            reject_upgrade(socket, Close::Unauthorized, reason, close_timeout).await;
            Err(Refused::Auth(err))
        }
        Admission::Behind => {
            drop(handshake);
            reject_upgrade(socket, Close::Behind, "", close_timeout).await;
            Err(Refused::Behind)
        }
    }
}

fn register_target<S, P, F, O>(
    clients: &Arc<Clients<S, P, F, O>>,
    caller: CallerId,
    target: UpgradeTarget,
    max_connections: Limit,
) -> Result<AdmittedTarget<S, P, F, O>, super::reasons::Unregistered>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    match target {
        UpgradeTarget::Main => clients
            .register(caller, max_connections)
            .map(AdmittedTarget::Main),
        UpgradeTarget::Room(path) => clients
            .register_room(caller, max_connections)
            .map(|registered| AdmittedTarget::Room { path, registered }),
    }
}

struct WaitingMark<M, R> {
    req_id: ReqId,
    mark: M,
    slot: ReplySlot<R>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServiceSent {
    No,
    Yes,
}

struct InboxState<'a, F: ClientFrames, I: ConnectionInbox<F::Mark, F::Reply>> {
    caller: CallerId,
    inbox: &'a I,
    frames: &'a F,
    service_sent: ServiceSent,
    shown: Option<FactNumber>,
    waiting: Vec<WaitingMark<F::Mark, F::Reply>>,
}

async fn write_inbox_frames<S, P, F, I, O>(
    socket: &mut UpgradedSocket,
    frames: Vec<InboxFrame<F::Mark, F::MarkSummary>>,
    clients: &Clients<S, P, F, O>,
    close: &mut watch::Receiver<Option<ServerClose>>,
    state: &mut InboxState<'_, F, I>,
) -> Result<(), SocketEnd>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    I: ConnectionInbox<F::Mark, F::Reply>,
    O: ClientsObserver<S>,
{
    for frame in frames {
        match frame {
            InboxFrame::Snapshot { through, message } => {
                let outbound = Outbound::push(
                    message,
                    SentKind::Projection,
                    PushedKind::Part(F::INBOX_PUSH_LABEL),
                );
                write(socket, outbound, clients, close).await?;
                state.shown = Some(through);
                for waiting in state.waiting.drain(..) {
                    state.inbox.mark_connection(
                        InboxMark {
                            caller: state.caller,
                            shown: through,
                            mark: waiting.mark,
                        },
                        waiting.req_id,
                        waiting.slot,
                    );
                }
            }
            InboxFrame::Marks(marks) => {
                if state.shown.is_none() {
                    continue;
                }
                let encoded = state.frames.encode_inbox_marks(marks);
                let outbound = Outbound::frame(encoded.into(), SentKind::Projection);
                write(socket, outbound, clients, close).await?;
            }
        }
    }
    Ok(())
}

fn reset_heartbeat<S, P, F, O>(
    idle: &mut std::pin::Pin<&mut tokio::time::Sleep>,
    clients: &Clients<S, P, F, O>,
) where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    let heartbeat_due = Instant::now() + clients.timeouts.heartbeat;
    idle.as_mut().reset(heartbeat_due);
    #[cfg(any(test, feature = "testing"))]
    crate::testing::HEARTBEATS_DUE.record(heartbeat_due);
}

struct FrameTargets<'a, S, P, F, I, Ch, O>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    I: ConnectionInbox<F::Mark, F::Reply>,
    O: ClientsObserver<S>,
{
    caller: CallerId,
    clients: &'a Clients<S, P, F, O>,
    command_intake: &'a CommandIntake,
    simulation: &'a Sender<Work<F::Command, F::Reply, Ch>>,
    inbox: &'a I,
    frames: &'a F,
}

fn receive_client_frame<S, P, F, I, Ch, O>(
    message: Option<Result<Incoming, WsError>>,
    slot: ReplySlot<F::Reply>,
    targets: &FrameTargets<'_, S, P, F, I, Ch, O>,
    inbox_state: &mut InboxState<'_, F, I>,
) -> Result<(), SocketEnd>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    I: ConnectionInbox<F::Mark, F::Reply>,
    O: ClientsObserver<S>,
{
    let text = match message {
        Some(Ok(Incoming::Text(text))) => text,
        Some(Ok(Incoming::Binary(_))) => return Err(SocketEnd::Malformed),
        Some(Ok(Incoming::Close)) => return Err(SocketEnd::ClientClosed),
        Some(Err(WsError::TooBig)) => return Err(SocketEnd::TooBig),
        Some(Err(WsError::Protocol | WsError::Io)) | None => return Err(SocketEnd::ClientGone),
    };
    match targets.frames.decode(&text) {
        Ok(DecodedFrame::Command {
            req_id,
            idempotency_key,
            command,
        }) => {
            submit(req_id, idempotency_key, command, slot, targets);
        }
        Ok(DecodedFrame::InboxMark { req_id, mark }) => {
            submit_mark(req_id, mark, slot, targets, inbox_state);
        }
        Err(_) => return Err(SocketEnd::Malformed),
    }
    Ok(())
}

struct FlushForReplyArgs<'a, 'b, S, P, F, I, O>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    I: ConnectionInbox<F::Mark, F::Reply>,
    O: ClientsObserver<S>,
{
    socket: &'b mut UpgradedSocket,
    reply: Encoded<Reply<F::Reply>>,
    pushes: &'b mut Pushes<S, P>,
    inbox: &'b crate::inbox_slot::InboxReceiver<F::Mark, F::MarkSummary>,
    clients: &'a Clients<S, P, F, O>,
    close: &'b mut watch::Receiver<Option<ServerClose>>,
    inbox_state: &'b mut InboxState<'a, F, I>,
}

/// Writes the pushes already waiting for the caller, and returns the reply to
/// write after them.
///
/// The inbox pushes a mark before answering it, so a mark's own push precedes
/// its reply. A command's own inbox push may follow its reply, because the
/// simulation answers without waiting for the inbox.
async fn flush_for_reply<S, P, F, I, O>(
    args: FlushForReplyArgs<'_, '_, S, P, F, I, O>,
) -> Result<Outbound<S>, SocketEnd>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    I: ConnectionInbox<F::Mark, F::Reply>,
    O: ClientsObserver<S>,
{
    let FlushForReplyArgs {
        socket,
        reply,
        pushes,
        inbox,
        clients,
        close,
        inbox_state,
    } = args;
    for push in pushes.drain_ready()? {
        if matches!(&push, Push::Shared(kind, _) if *kind == S::SERVICE) {
            inbox_state.service_sent = ServiceSent::Yes;
        }
        write(socket, push_frame::<S, P>(push), clients, close).await?;
    }
    if inbox_state.service_sent == ServiceSent::Yes {
        let ready = inbox.drain_ready();
        if !ready.is_empty() {
            write_inbox_frames(socket, ready, clients, close, inbox_state).await?;
        }
    }
    if let Some(close) = *close.borrow() {
        return Err(SocketEnd::Closed(close));
    }
    Ok(Outbound::frame(reply.into_string().into(), SentKind::Reply))
}

async fn send_welcome<S, P, F, I, Ch, O>(
    socket: &mut UpgradedSocket,
    connection_id: ConnectionId,
    targets: &FrameTargets<'_, S, P, F, I, Ch, O>,
    welcome: &dyn WelcomeBuilder,
    close: &mut watch::Receiver<Option<ServerClose>>,
) -> Result<(), SocketEnd>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    I: ConnectionInbox<F::Mark, F::Reply>,
    O: ClientsObserver<S>,
{
    let message = WireMessage::from(welcome.welcome(targets.clients.time().now(), targets.caller));
    write(
        socket,
        Outbound::frame(message, SentKind::Welcome),
        targets.clients,
        close,
    )
    .await?;
    let _ = targets.simulation.send(Work::Connected(targets.caller));
    targets.inbox.connected(connection_id, targets.caller);
    Ok(())
}

fn still_connected_interval() -> tokio::time::Interval {
    let mut still = tokio::time::interval_at(
        Instant::now() + STILL_CONNECTED_EVERY,
        STILL_CONNECTED_EVERY,
    );
    still.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    still
}

fn try_reserve_reply<R>(
    slot: &mut Option<ReplySlot<R>>,
    replies: &tokio::sync::mpsc::Sender<Encoded<Reply<R>>>,
) -> Result<(), SocketEnd> {
    if slot.is_none() {
        match replies.clone().try_reserve_owned() {
            Ok(reserved) => *slot = Some(reserved),
            Err(TrySendError::Full(_)) => {}
            Err(TrySendError::Closed(_)) => return Err(SocketEnd::ServerGone),
        }
    }
    Ok(())
}

async fn run<S, P, F, I, Ch, O>(
    socket: &mut UpgradedSocket,
    admitted: Admitted<'_, S, P, F, I, Ch, O>,
) -> Result<Infallible, SocketEnd>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    I: ConnectionInbox<F::Mark, F::Reply>,
    O: ClientsObserver<S>,
{
    let targets = FrameTargets {
        caller: admitted.caller,
        clients: admitted.clients,
        command_intake: admitted.command_intake,
        simulation: admitted.simulation,
        inbox: admitted.inbox,
        frames: admitted.frames,
    };
    let Registered {
        id: connection_id,
        replies,
        written,
        notices,
        inbox,
        close,
        pushes,
        ..
    } = admitted.registered;
    send_welcome(socket, *connection_id, &targets, admitted.welcome, close).await?;
    let mut still = still_connected_interval();
    let idle = tokio::time::sleep(targets.clients.timeouts.heartbeat);
    tokio::pin!(idle);
    let mut slot = None;
    let mut inbox_state = InboxState {
        caller: targets.caller,
        inbox: targets.inbox,
        frames: targets.frames,
        service_sent: ServiceSent::No,
        shown: None,
        waiting: Vec::new(),
    };
    loop {
        if let Some(close) = *close.borrow() {
            return Err(SocketEnd::Closed(close));
        }
        try_reserve_reply(&mut slot, replies)?;
        let outbound = tokio::select! {
            changed = close.changed() => {
                changed.map_err(|_| SocketEnd::ServerGone)?;
                continue;
            }
            reply = written.recv() => {
                let reply = reply.ok_or(SocketEnd::ServerGone)?;
                flush_for_reply(FlushForReplyArgs {
                    socket,
                    reply,
                    pushes,
                    inbox,
                    clients: targets.clients,
                    close,
                    inbox_state: &mut inbox_state,
                })
                .await?
            }
            notice = notices.recv() => match notice {
                Some(notice) => Outbound::frame(notice, SentKind::Notice),
                None => return Err(close.borrow().map_or(SocketEnd::ServerGone, SocketEnd::Closed)),
            },
            push = pushes.next() => {
                let push = push?;
                if matches!(&push, Push::Shared(kind, _) if *kind == S::SERVICE) {
                    inbox_state.service_sent = ServiceSent::Yes;
                }
                push_frame::<S, P>(push)
            }
            frames = inbox.next(), if inbox_state.service_sent == ServiceSent::Yes => {
                write_inbox_frames(socket, frames, targets.clients, close, &mut inbox_state)
                    .await?;
                reset_heartbeat(&mut idle, targets.clients);
                continue;
            }
            () = &mut idle => Outbound::frame(pepa_frames::heartbeat().into_string().into(), SentKind::Heartbeat),
            _ = still.tick() => {
                let _ = targets.simulation.send(Work::Connected(targets.caller));
                continue;
            }
            reserved = replies.clone().reserve_owned(), if slot.is_none() => {
                slot = Some(reserved.map_err(|_| SocketEnd::ServerGone)?);
                continue;
            }
            message = socket.next(), if slot.is_some() => {
                let slot = slot.take().expect("read only while a reply slot is held");
                receive_client_frame(message, slot, &targets, &mut inbox_state)?;
                continue;
            }
        };
        write(socket, outbound, targets.clients, close).await?;
        reset_heartbeat(&mut idle, targets.clients);
    }
}

struct Outbound<S> {
    message: WireMessage,
    sent: SentKind<S>,
    pushed: Option<PushedKind<S>>,
}

impl<S> Outbound<S> {
    fn frame(message: WireMessage, sent: SentKind<S>) -> Self {
        Self {
            message,
            sent,
            pushed: None,
        }
    }

    fn push(message: WireMessage, sent: SentKind<S>, pushed: PushedKind<S>) -> Self {
        Self {
            message,
            sent,
            pushed: Some(pushed),
        }
    }
}

fn push_frame<S: SharedPushKey, P: ProjectionPartKey>(push: Push<S, P::Kind>) -> Outbound<S> {
    match push {
        Push::Shared(kind, stamped) => Outbound::push(
            stamped.message,
            SentKind::Shared(kind),
            PushedKind::Shared(kind, stamped.seq),
        ),
        Push::Projection(kind, message) => Outbound::push(
            message,
            SentKind::Projection,
            PushedKind::Part(P::label(kind)),
        ),
    }
}

async fn write<S, P, F, O>(
    socket: &mut UpgradedSocket,
    outbound: Outbound<S>,
    clients: &Clients<S, P, F, O>,
    close: &mut watch::Receiver<Option<ServerClose>>,
) -> Result<(), SocketEnd>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    let WirePayload {
        bytes: payload,
        encoding,
        first_compressed,
    } = outbound.message.payload(socket.compression());
    let bytes = Bytes::new(payload.len() as u64);
    if first_compressed == FirstCompressed::Yes
        && let Some(pushed) = outbound.pushed
    {
        clients.record_pushed(pushed, bytes);
    }
    let _waiting = WriteWaiting::<S, O>::on(&*clients.observer);
    let timeouts = &clients.timeouts;
    let whole = Instant::now() + whole_due(bytes, timeouts);
    for piece in pieces(payload, encoding) {
        if let Some(close) = *close.borrow_and_update() {
            return Err(SocketEnd::Closed(close));
        }
        let due = whole.min(Instant::now() + timeouts.write);
        let sent = socket.send(piece);
        #[cfg(any(test, feature = "testing"))]
        let sent = {
            crate::testing::WRITES_DUE.record(due);
            crate::testing::STALLED_WRITES.watch(sent)
        };
        tokio::select! {
            biased;
            _ = close.changed() => {
                return Err(close
                    .borrow_and_update()
                    .map_or(SocketEnd::ServerGone, SocketEnd::Closed));
            }
            outcome = tokio::time::timeout_at(due, sent) => {
                outcome
                    .map_err(|_| SocketEnd::WriteTimeout)?
                    .map_err(|_| SocketEnd::WriteFailed)?;
            }
        }
    }
    clients.observer.on_message_sent(outbound.sent, bytes);
    Ok(())
}

pub(crate) fn whole_due(bytes: Bytes, timeouts: &ConnectionTimeouts) -> Duration {
    let reading = SLOWEST_READER.time_for(bytes);
    (timeouts.write + reading).min(timeouts.whole_message)
}

fn submit<S, P, F, I, Ch, O>(
    req_id: ReqId,
    idempotency_key: uuid::Uuid,
    command: F::Command,
    slot: ReplySlot<F::Reply>,
    targets: &FrameTargets<'_, S, P, F, I, Ch, O>,
) where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    I: ConnectionInbox<F::Mark, F::Reply>,
    O: ClientsObserver<S>,
{
    let span = tracing::debug_span!(
        "ws_command",
        req_id = req_id.0.get(),
        caller = %targets.caller,
        outcome = Empty,
    );
    let error = |slot: ReplySlot<F::Reply>, code: ErrorCode| {
        targets.clients.observer.on_command_rejected_at_intake(code);
        span.record("outcome", tracing::field::debug(code));
        slot.send(pepa_frames::reply(req_id, Outcome::Error(code)));
    };
    let Ok(key) = IdempotencyKey::try_from(idempotency_key.into_bytes()) else {
        return error(slot, ErrorCode::InvalidKey);
    };
    match targets.clients.intake() {
        Intake::RejectRetry => return error(slot, ErrorCode::Retry),
        Intake::Accept | Intake::RejectFrozen => {}
    }
    if !targets.command_intake.takes(targets.caller) {
        return error(slot, ErrorCode::TooFast);
    }
    let pending = Pending {
        submission: Submission {
            caller: targets.caller,
            key,
            command,
        },
        req_id,
        slot,
        received: std::time::Instant::now(),
        span: span.clone(),
    };
    targets.clients.observer.on_command_queued();
    if let Err(SendError(Work::Command(pending))) = targets.simulation.send(Work::Command(pending))
    {
        targets.clients.observer.on_command_send_failed();
        error(pending.slot, ErrorCode::Retry);
    }
}

fn submit_mark<S, P, F, I, Ch, O>(
    req_id: ReqId,
    mark: F::Mark,
    slot: ReplySlot<F::Reply>,
    targets: &FrameTargets<'_, S, P, F, I, Ch, O>,
    inbox_state: &mut InboxState<'_, F, I>,
) where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    I: ConnectionInbox<F::Mark, F::Reply>,
    O: ClientsObserver<S>,
{
    let reply_error = |slot: ReplySlot<F::Reply>, code: ErrorCode| {
        targets.clients.observer.on_command_rejected_at_intake(code);
        slot.send(pepa_frames::reply(req_id, Outcome::Error(code)));
    };
    match targets.clients.intake() {
        Intake::RejectRetry => return reply_error(slot, ErrorCode::Retry),
        Intake::Accept | Intake::RejectFrozen => {}
    }
    if !targets.command_intake.takes(targets.caller) {
        return reply_error(slot, ErrorCode::TooFast);
    }
    if !targets.inbox.is_available() {
        return reply_error(slot, ErrorCode::Retry);
    }
    let Some(shown) = inbox_state.shown else {
        inbox_state.waiting.push(WaitingMark { req_id, mark, slot });
        return;
    };
    targets.inbox.mark_connection(
        InboxMark {
            caller: targets.caller,
            shown,
            mark,
        },
        req_id,
        slot,
    );
}

async fn close(socket: &mut UpgradedSocket, ours: Option<(Close, &str)>, within: Duration) {
    let _ = tokio::time::timeout(within, async {
        if let Some((code, reason)) = ours {
            let frame = CloseFrame {
                code: CloseCode::from(code.code()),
                reason: reason.into(),
            };
            socket.close(Some(frame)).await?;
        }
        while let Some(Ok(_)) = socket.next().await {}
        let stream = socket.get_mut();
        stream.shutdown().await.map_err(|_| WsError::Io)?;
        let mut rest = vec![0; READ_BUFFER.as_usize()];
        while stream.read(&mut rest).await.map_err(|_| WsError::Io)? > 0 {}
        Ok::<_, WsError>(())
    })
    .await;
}
