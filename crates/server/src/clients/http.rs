//! `HTTP/1.1` and `HTTP/2` request admission, per-connection credential caching,
//! `WebSocket` upgrades, custom [`HttpRoutes`], [`HttpSurface`] hooks and
//! per-caller [`UnreadBodies`] flow-control accounting.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use hyper::body::{Body as HttpBody, Frame, Incoming, SizeHint};
use hyper::header::{
    ACCEPT, CACHE_CONTROL, CONNECTION, CONTENT_LENGTH, HOST, HeaderMap, HeaderValue, LOCATION,
    ORIGIN, SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_EXTENSIONS, SEC_WEBSOCKET_KEY,
    SEC_WEBSOCKET_VERSION, UPGRADE,
};
use hyper::server::conn::{http1, http2};
use hyper::service::service_fn;
use hyper::upgrade::OnUpgrade;
use hyper::{Method, Request, Response, StatusCode, Version};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use pepa_listener::{
    AfterFirstRequest, DriveHttpArgs, FirstRequest, HttpConnection, HttpOutcome, Protocol,
    drive_http,
};
use pepa_primitives::{CallerId, ChangeSeq, Timestamp, Token};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{Notify, oneshot};
use tokio::time::Instant;
use tokio_rustls::server::TlsStream;
use tungstenite::handshake::derive_accept_key;

use super::connection::{ClosedAlready, ClosedForNewcomer, Gate, HandshakeSlot, OriginPolicy};
use super::reasons::{AuthError, AuthFailureKind, HttpEnd};
use super::registry::{ClientHttpObserver, Clients, ClientsObserver, NoHttpSlot};
use super::{Authenticator, ClientFrames};
use crate::conf::{H2_RESETS, H2_STREAMS, HSTS, HTTP_BODY_CHUNK, HTTP_MAX_BUFFER};
use crate::http_slots::HttpSlot;
use crate::pushes::{ProjectionPartKey, SharedPushKey};
use crate::rooms::RoomSockets;
use crate::ws::{self, Compression};

pub type Upgraded = TokioIo<hyper::upgrade::Upgraded>;

/// Boxed response future returned by [`HttpRoutes::answer`] and [`HttpSurface`].
pub type RouteFuture<'a> = Pin<Box<dyn Future<Output = Response<ResponseBody>> + Send + 'a>>;

/// Verified caller identity and token metadata returned by [`Authenticator`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Authenticated {
    pub caller: CallerId,
    /// Optional token expiration timestamp checked when reusing a cached token
    /// on an open `HTTP` connection.
    pub expires: Option<Timestamp>,
    /// Optional outside-change sequence the caller's credentials require before
    /// an upgrade admits an unknown or formerly banned caller.
    pub changes: Option<ChangeSeq>,
    /// Whether these credentials are old enough that `WebSocket` upgrades
    /// refuse them (`Unauthorized::Old`) and browser page navigations may
    /// redirect to renew them.
    pub renewal: CredentialRenewal,
}

/// Whether verified credentials are fresh or due for renewal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialRenewal {
    Current,
    /// Valid until `after`, then due for renewal (`now > after`).
    After {
        after: Timestamp,
        metric_label: &'static str,
    },
    /// Already due for renewal.
    Renew {
        /// Handshake refusal metric label recorded when a `WebSocket` upgrade
        /// presents renewal-due credentials.
        metric_label: &'static str,
    },
}

impl CredentialRenewal {
    #[must_use]
    pub fn due_label(self, now: Timestamp) -> Option<&'static str> {
        match self {
            Self::Current => None,
            Self::After {
                after,
                metric_label,
            } => (now > after).then_some(metric_label),
            Self::Renew { metric_label } => Some(metric_label),
        }
    }
}

/// Authenticated custom `HTTP` routes served after credential, ban, slot and
/// origin checks.
///
/// Header size is bounded by [`crate::conf::HTTP_MAX_BUFFER`]; handlers reading
/// a request body must bound how many bytes they collect from `request`.
pub trait HttpRoutes: std::fmt::Debug + Send + Sync + 'static {
    fn handles(&self, request: &Request<Incoming>) -> bool;
    fn answer(&self, request: Request<Incoming>, caller: CallerId) -> RouteFuture<'_>;
}

/// [`HttpRoutes`] implementation that claims no requests.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoRoutes;

impl HttpRoutes for NoRoutes {
    fn handles(&self, _request: &Request<Incoming>) -> bool {
        false
    }

    fn answer(&self, _request: Request<Incoming>, _caller: CallerId) -> RouteFuture<'_> {
        unreachable!("NoRoutes handles no requests")
    }
}

/// Whether an `HTTP` request is a browser page navigation or a subresource /
/// API request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpAsked {
    Page,
    Asset,
}

/// Optional browser / static-file hooks around [`HttpRoutes`].
///
/// `()` implements [`HttpSurface`] with neutral API defaults (`401`, `403`,
/// `421`, `503`, `404`).
pub trait HttpSurface: std::fmt::Debug + Send + Sync + 'static {
    /// Optional unauthenticated `GET`/`HEAD` asset (such as `/favicon.ico`)
    /// served before credential checks.
    fn unauthenticated_get(&self, _path: &str) -> Option<Response<ResponseBody>> {
        None
    }

    /// Optional response for an unauthenticated, banned or renewal-due browser
    /// [`HttpAsked::Page`] navigation (such as a `303` redirect to a sign-in URL).
    fn redirect_page(&self, _request: &Request<Incoming>) -> Option<Response<ResponseBody>> {
        None
    }

    fn untrusted_fault_text(&self) -> &'static str {
        "Credentials cannot be verified."
    }

    fn banned_text(&self) -> &'static str {
        "You are banned from this service."
    }

    fn not_theirs_text(&self) -> &'static str {
        "This connection belongs to another caller."
    }

    fn foreign_route_text(&self) -> &'static str {
        "Cross-origin request refused."
    }

    /// Optional authenticated handler taking precedence over [`HttpRoutes`].
    fn before_routes(&self, _request: &Request<Incoming>) -> bool {
        false
    }

    fn answer_before_routes<'a>(
        &'a self,
        _request: Request<Incoming>,
        _caller: CallerId,
        _unread: &'a Arc<UnreadBodies>,
    ) -> RouteFuture<'a> {
        Box::pin(async { plain(StatusCode::NOT_FOUND, "Not found.") })
    }

    /// Fallback for authenticated requests not handled by [`HttpRoutes`].
    fn fallback<'a>(
        &'a self,
        _request: &'a Request<Incoming>,
        _asked: HttpAsked,
        _caller: CallerId,
        _unread: &'a Arc<UnreadBodies>,
    ) -> RouteFuture<'a> {
        Box::pin(async { plain(StatusCode::NOT_FOUND, "Not found.") })
    }
}

impl HttpSurface for () {}

/// Which endpoint an upgraded `WebSocket` targets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum UpgradeTarget {
    Main,
    Room(String),
}

#[derive(Debug)]
pub(crate) enum Ended {
    Upgraded {
        stream: Upgraded,
        target: UpgradeTarget,
        admission: Admission,
        compression: Compression,
        requested: Instant,
    },
    Http(HttpEnd),
}

#[derive(Debug)]
pub(crate) enum Admission {
    Admit {
        caller: CallerId,
        waited_for_join: Option<Duration>,
    },
    Outdated,
    Foreign,
    Auth(AuthError),
    Behind,
}

#[derive(Debug)]
pub(crate) struct ServeHttpArgs<'a, S, P, F, O>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    pub handshake: HandshakeSlot<S, O>,
    pub closed_for_newcomer: ClosedForNewcomer,
    pub gate: &'a Arc<Gate<F>>,
    pub rooms: &'a Arc<dyn RoomSockets>,
    pub clients: &'a Arc<Clients<S, P, F, O>>,
}

pub(crate) async fn serve<Stream, S, P, F, O>(
    stream: TlsStream<Stream>,
    protocol: Protocol,
    args: ServeHttpArgs<'_, S, P, F, O>,
) -> (Ended, Option<HandshakeSlot<S, O>>)
where
    Stream: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    let ServeHttpArgs {
        handshake,
        mut closed_for_newcomer,
        gate,
        rooms,
        clients,
    } = args;
    let (upgrade, upgraded) = oneshot::channel();
    let now = Instant::now();
    let wait = gate.join_wait.unwrap_or_default();
    let timeouts = clients.timeouts;
    let shared = Arc::new(Shared {
        state: Mutex::new(ConnectionState {
            handshake: Some(handshake),
            first: First::Pending,
            cached_auth: None,
            in_flight: 0,
            last: now,
            progress: now,
            upgrade: Some(upgrade),
        }),
        first_request: FirstRequest::new(),
        answered: Notify::new(),
        refused_another: Notify::new(),
        rooms: Arc::clone(rooms),
        idle_after: timeouts.http_idle,
        close_grace: timeouts.close,
        http_grace: timeouts.http_grace,
        upgrade_timeout: timeouts.first_request + wait,
    });
    let service = {
        let shared = Arc::clone(&shared);
        let gate = Arc::clone(gate);
        let clients = Arc::clone(clients);
        service_fn(move |request| {
            let shared = Arc::clone(&shared);
            let gate = Arc::clone(&gate);
            let clients = Arc::clone(&clients);
            async move {
                let response = answer(request, &shared, &gate, &clients).await;
                #[cfg(any(test, feature = "testing"))]
                lock(&crate::testing::STATUSES_ANSWERED).push(response.status());
                Ok::<_, Infallible>(response)
            }
        })
    };
    let io = TokioIo::new(stream);
    let http = match protocol {
        Protocol::Http2 => {
            let connection = http2::Builder::new(TokioExecutor::new())
                .timer(TokioTimer::new())
                .max_concurrent_streams(u32::try_from(H2_STREAMS.get()).unwrap_or(u32::MAX))
                .max_header_list_size(u32::try_from(HTTP_MAX_BUFFER.get()).unwrap_or(u32::MAX))
                .max_pending_accept_reset_streams(H2_RESETS.get())
                .max_local_error_reset_streams(H2_RESETS.get())
                .serve_connection(io, service);
            drive(connection, &shared, clients, &mut closed_for_newcomer).await
        }
        Protocol::Http1 => {
            let connection = http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(timeouts.http_idle)
                .max_buf_size(HTTP_MAX_BUFFER.as_usize())
                .serve_connection(io, service)
                .with_upgrades();
            drive(connection, &shared, clients, &mut closed_for_newcomer).await
        }
    };
    let (upgrade, handshake) = {
        let mut state = lock(&shared.state);
        if matches!(state.first, First::Pending) {
            state.first = match http {
                HttpEnd::ClosedForNewcomer => First::ClosedForNewcomer,
                HttpEnd::Idle | HttpEnd::Closed | HttpEnd::Refused | HttpEnd::Served => {
                    First::Refused { caller: None }
                }
            };
        }
        (state.upgrade.take(), state.handshake.take())
    };
    drop(upgrade);
    let ended = match upgraded.await {
        Ok((on, target, admission, compression, requested)) => match on.await {
            Ok(upgraded) => Ended::Upgraded {
                stream: TokioIo::new(upgraded),
                target,
                admission,
                compression,
                requested,
            },
            Err(_) => Ended::Http(HttpEnd::Closed),
        },
        Err(_) => Ended::Http(http),
    };
    (ended, handshake)
}

struct Shared<S: SharedPushKey, O: ClientsObserver<S>> {
    state: Mutex<ConnectionState<S, O>>,
    first_request: FirstRequest,
    answered: Notify,
    refused_another: Notify,
    rooms: Arc<dyn RoomSockets>,
    idle_after: Duration,
    close_grace: Duration,
    http_grace: Duration,
    upgrade_timeout: Duration,
}

type PendingUpgrade = (OnUpgrade, UpgradeTarget, Admission, Compression, Instant);

struct ConnectionState<S: SharedPushKey, O: ClientsObserver<S>> {
    handshake: Option<HandshakeSlot<S, O>>,
    first: First<S, O>,
    cached_auth: Option<(Token, Authenticated)>,
    in_flight: usize,
    last: Instant,
    progress: Instant,
    upgrade: Option<oneshot::Sender<PendingUpgrade>>,
}

#[derive(Debug)]
enum First<S: SharedPushKey, O: ClientsObserver<S>> {
    Pending,
    Caller {
        slot: HttpSlot<ClientHttpObserver<S, O>>,
    },
    /// Admitted without holding a slot after `Clients::close_all` began so
    /// in-flight streams of `caller` finish within `close_grace`.
    Closing {
        caller: CallerId,
    },
    Refused {
        caller: Option<CallerId>,
    },
    ClosedForNewcomer,
    Upgrading,
}

impl<S: SharedPushKey, O: ClientsObserver<S>> First<S, O> {
    fn owner_caller(&self) -> Option<CallerId> {
        match self {
            Self::Caller { slot } => Some(slot.caller()),
            Self::Closing { caller } => Some(*caller),
            Self::Pending | Self::Refused { .. } | Self::ClosedForNewcomer | Self::Upgrading => {
                None
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum Refusal {
    Banned,
    Full,
    NotTheirs,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl<S: SharedPushKey, O: ClientsObserver<S>> Shared<S, O> {
    fn asked(&self) -> Result<(), ClosedAlready> {
        let mut state = lock(&self.state);
        if matches!(state.first, First::ClosedForNewcomer) {
            return Err(ClosedAlready);
        }
        state
            .handshake
            .as_mut()
            .map_or(Ok(()), HandshakeSlot::asked)
    }

    fn after_for(&self, first: &First<S, O>) -> AfterFirstRequest {
        match first {
            First::Caller { .. } => AfterFirstRequest::Serve {
                grace: self.http_grace,
            },
            First::Upgrading => AfterFirstRequest::Upgrade {
                timeout: self.upgrade_timeout,
            },
            First::ClosedForNewcomer => AfterFirstRequest::Abort,
            First::Pending | First::Closing { .. } | First::Refused { .. } => {
                AfterFirstRequest::Close {
                    grace: self.close_grace,
                }
            }
        }
    }

    fn decide(&self, first: First<S, O>) {
        let after = {
            let mut state = lock(&self.state);
            if !matches!(state.first, First::Pending) {
                return;
            }
            let after = self.after_for(&first);
            state.first = first;
            after
        };
        self.first_request.decide(after);
    }

    fn hold<P: ProjectionPartKey, F: ClientFrames>(
        &self,
        clients: &Arc<Clients<S, P, F, O>>,
        auth: &Authenticated,
    ) -> Result<(), Refusal> {
        let mut handshake = None;
        let (held, after) = {
            let mut state = lock(&self.state);
            if !matches!(state.first, First::Pending) {
                if clients.banned_since(auth.caller, auth.changes) {
                    return Err(Refusal::Banned);
                }
                return match &state.first {
                    First::Caller { slot } if slot.caller() == auth.caller => Ok(()),
                    First::Closing { caller } if *caller == auth.caller => Ok(()),
                    First::Refused {
                        caller: Some(caller),
                    } if *caller == auth.caller => Err(Refusal::Full),
                    _ => Err(Refusal::NotTheirs),
                };
            }
            let refused = First::Refused {
                caller: Some(auth.caller),
            };
            let (next, held) = match clients.hold_http(auth.caller, auth.changes) {
                Ok(slot) => {
                    handshake = state.handshake.take();
                    (First::Caller { slot }, Ok(()))
                }
                Err(NoHttpSlot::Closing) => (
                    First::Closing {
                        caller: auth.caller,
                    },
                    Ok(()),
                ),
                Err(NoHttpSlot::Banned) => (refused, Err(Refusal::Banned)),
                Err(NoHttpSlot::Full) => (refused, Err(Refusal::Full)),
            };
            let after = self.after_for(&next);
            state.first = next;
            (held, after)
        };
        drop(handshake);
        self.first_request.decide(after);
        held
    }

    fn banned<P: ProjectionPartKey, F: ClientFrames>(&self, clients: &Clients<S, P, F, O>) -> bool {
        let state = lock(&self.state);
        let First::Caller { slot } = &state.first else {
            return false;
        };
        let changes = state
            .cached_auth
            .as_ref()
            .filter(|(_, auth)| auth.caller == slot.caller())
            .and_then(|(_, auth)| auth.changes);
        clients.banned_since(slot.caller(), changes)
    }

    fn authenticate(
        &self,
        headers: &HeaderMap,
        authenticator: &dyn Authenticator,
        now: Timestamp,
    ) -> Result<Authenticated, AuthError> {
        first_valid(
            authenticator.tokens(headers).into_iter(),
            authenticator.missing_credentials(),
            |token| {
                let cached = {
                    let state = lock(&self.state);
                    state
                        .cached_auth
                        .as_ref()
                        .filter(|(known, _)| *known == token)
                        .map(|(_, auth)| auth.clone())
                };
                if let Some(cached) = cached {
                    return authenticator.check_cached(&cached, now);
                }
                let verified = authenticator.verify(&token, now)?;
                let mut state = lock(&self.state);
                if matches!(state.first, First::Pending)
                    || state.first.owner_caller() == Some(verified.caller)
                {
                    state.cached_auth = Some((token, verified.clone()));
                }
                Ok(verified)
            },
        )
    }

    fn answering(self: &Arc<Self>) -> Answering {
        #[cfg(any(test, feature = "testing"))]
        crate::testing::ANSWERS_STARTED.record();
        {
            let mut state = lock(&self.state);
            state.in_flight += 1;
            state.progress = Instant::now();
        }
        Answering {
            tracker: Arc::clone(self) as Arc<dyn AnsweringTracker>,
            activity: Activity::Counts,
        }
    }

    async fn idle(&self) {
        loop {
            #[cfg(any(test, feature = "testing"))]
            crate::testing::IDLE_CHECKS.record();
            let answered = self.answered.notified();
            let mut answered = std::pin::pin!(answered);
            answered.as_mut().enable();
            let idles_at = {
                let state = lock(&self.state);
                let since = if state.in_flight == 0 {
                    state.last
                } else {
                    state.progress
                };
                since + self.idle_after
            };
            if Instant::now() >= idles_at {
                return;
            }
            tokio::select! {
                () = tokio::time::sleep_until(idles_at) => {}
                () = answered => {}
            }
        }
    }
}

trait AnsweringTracker: Send + Sync {
    fn record_progress(&self);
    fn finish(&self, activity: Activity);
}

impl<S: SharedPushKey, O: ClientsObserver<S>> AnsweringTracker for Shared<S, O> {
    fn record_progress(&self) {
        lock(&self.state).progress = Instant::now();
    }

    fn finish(&self, activity: Activity) {
        {
            let mut state = lock(&self.state);
            if activity == Activity::Counts {
                let now = Instant::now();
                state.last = now;
                state.progress = now;
            }
            state.in_flight -= 1;
        }
        self.answered.notify_waiters();
        #[cfg(any(test, feature = "testing"))]
        crate::testing::ANSWERS_FINISHED.record();
    }
}

struct Answering {
    tracker: Arc<dyn AnsweringTracker>,
    activity: Activity,
}

impl std::fmt::Debug for Answering {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Answering")
            .field("activity", &self.activity)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Activity {
    Counts,
    Ignored,
}

impl Answering {
    fn progress(&self) {
        if self.activity == Activity::Counts {
            self.tracker.record_progress();
        }
    }
}

impl Drop for Answering {
    fn drop(&mut self) {
        self.tracker.finish(self.activity);
    }
}

/// Bounds `HTTP` response body bytes held unread per caller across all open
/// connections and streams.
#[derive(Debug)]
pub struct UnreadBodies {
    limit: pepa_primitives::Bytes,
    by_caller: Mutex<BTreeMap<CallerId, pepa_primitives::Bytes>>,
}

impl UnreadBodies {
    #[must_use]
    pub fn new(limit: pepa_primitives::Bytes) -> Self {
        Self {
            limit,
            by_caller: Mutex::new(BTreeMap::new()),
        }
    }

    /// Reserves `bytes` against `caller`'s unread response budget.
    ///
    /// # Errors
    ///
    /// Returns [`TooManyUnread`] when `caller` would exceed the configured cap.
    pub fn try_reserve(
        self: &Arc<Self>,
        caller: CallerId,
        bytes: pepa_primitives::Bytes,
    ) -> Result<Option<UnreadGuard>, TooManyUnread> {
        if bytes == pepa_primitives::Bytes::ZERO {
            return Ok(None);
        }
        let mut by_caller = lock(&self.by_caller);
        let held = by_caller
            .get(&caller)
            .copied()
            .unwrap_or(pepa_primitives::Bytes::ZERO);
        let next = held.saturating_add(bytes);
        if next > self.limit {
            return Err(TooManyUnread);
        }
        by_caller.insert(caller, next);
        Ok(Some(UnreadGuard {
            unread: Arc::clone(self),
            caller,
            bytes,
        }))
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub(crate) fn held(&self, caller: CallerId) -> pepa_primitives::Bytes {
        lock(&self.by_caller)
            .get(&caller)
            .copied()
            .unwrap_or(pepa_primitives::Bytes::ZERO)
    }
}

/// Returned by [`UnreadBodies::try_reserve`] when a caller exceeds their
/// unread-body byte budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TooManyUnread;

/// RAII guard releasing reserved unread `HTTP` response bytes on drop.
#[derive(Debug)]
pub struct UnreadGuard {
    unread: Arc<UnreadBodies>,
    caller: CallerId,
    bytes: pepa_primitives::Bytes,
}

impl Drop for UnreadGuard {
    fn drop(&mut self) {
        let mut by_caller = lock(&self.unread.by_caller);
        if let Some(held) = by_caller.get_mut(&self.caller) {
            *held = held.saturating_sub(self.bytes);
            if *held == pepa_primitives::Bytes::ZERO {
                by_caller.remove(&self.caller);
            }
        }
        drop(by_caller);
        #[cfg(any(test, feature = "testing"))]
        pepa_test_signals::wake_waiting_tests();
    }
}

/// `HTTP` response body streamed in [`HTTP_BODY_CHUNK`] slices while holding
/// any per-caller [`UnreadGuard`] and connection [`Answering`] guard until
/// drained or dropped.
#[derive(Debug)]
pub struct ResponseBody {
    remaining: Bytes,
    unread: Option<UnreadGuard>,
    answering: Option<Answering>,
}

impl ResponseBody {
    #[must_use]
    pub fn empty() -> Self {
        Self {
            remaining: Bytes::new(),
            unread: None,
            answering: None,
        }
    }

    #[must_use]
    pub fn from_bytes(bytes: Bytes) -> Self {
        Self {
            remaining: bytes,
            unread: None,
            answering: None,
        }
    }

    #[must_use]
    pub fn from_file(bytes: Bytes, unread: Option<UnreadGuard>) -> Self {
        Self {
            remaining: bytes,
            unread,
            answering: None,
        }
    }

    fn byte_len(&self) -> pepa_primitives::Bytes {
        pepa_primitives::Bytes::new(u64::try_from(self.remaining.len()).unwrap_or(u64::MAX))
    }

    fn with_unread(mut self, unread: Option<UnreadGuard>) -> Self {
        self.unread = unread;
        self
    }

    fn with_answering(mut self, answering: Answering) -> Self {
        self.answering = Some(answering);
        self
    }

    fn clear_payload(&mut self) {
        self.remaining = Bytes::new();
        self.unread = None;
    }
}

impl HttpBody for ResponseBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if self.remaining.is_empty() {
            return Poll::Ready(None);
        }
        let chunk_size = self.remaining.len().min(HTTP_BODY_CHUNK.as_usize());
        let chunk = self.remaining.split_to(chunk_size);
        if let Some(answering) = &self.answering {
            answering.progress();
        }
        Poll::Ready(Some(Ok(Frame::data(chunk))))
    }

    fn is_end_stream(&self) -> bool {
        self.remaining.is_empty()
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(u64::try_from(self.remaining.len()).unwrap_or(u64::MAX))
    }
}

async fn drive<S, P, F, O>(
    connection: impl HttpConnection,
    shared: &Shared<S, O>,
    clients: &Clients<S, P, F, O>,
    closed_for_newcomer: &mut ClosedForNewcomer,
) -> HttpEnd
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    let stopping = clients.stopping();
    let stop = async {
        loop {
            let mut banned = std::pin::pin!(clients.banned_http().notified());
            banned.as_mut().enable();
            if shared.banned(clients) {
                return;
            }
            #[cfg(any(test, feature = "testing"))]
            crate::testing::BANS_CHECKED.record();
            tokio::select! {
                () = shared.idle() => {
                    #[cfg(any(test, feature = "testing"))]
                    crate::testing::IDLE_BREAKS.record();
                    return;
                }
                () = banned => {}
                () = shared.refused_another.notified() => return,
            }
        }
    };
    match drive_http(DriveHttpArgs {
        connection,
        first: &shared.first_request,
        first_request_timeout: clients.timeouts.first_request,
        cancel: closed_for_newcomer.wait(),
        drain: &stopping,
        stop,
    })
    .await
    {
        HttpOutcome::CancelledBeforeFirstRequest => HttpEnd::ClosedForNewcomer,
        HttpOutcome::FirstRequestTimeout => HttpEnd::Idle,
        HttpOutcome::ClosedBeforeFirstRequest | HttpOutcome::Upgraded => HttpEnd::Closed,
        HttpOutcome::Refused => HttpEnd::Refused,
        HttpOutcome::Closed | HttpOutcome::Drained | HttpOutcome::Stopped(()) => HttpEnd::Served,
    }
}

async fn answer<S, P, F, O>(
    request: Request<Incoming>,
    shared: &Arc<Shared<S, O>>,
    gate: &Gate<F>,
    clients: &Arc<Clients<S, P, F, O>>,
) -> Response<ResponseBody>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    let is_head = request.method() == Method::HEAD;
    let mut response = answer_request(request, shared, gate, clients).await;
    if response.status() != StatusCode::SWITCHING_PROTOCOLS {
        always(response.headers_mut());
    }
    if is_head {
        without_body(response)
    } else {
        response
    }
}

fn without_body(mut response: Response<ResponseBody>) -> Response<ResponseBody> {
    let status = response.status();
    let len = HttpBody::size_hint(response.body()).exact().unwrap_or(0);
    if len > 0
        && !status.is_informational()
        && !matches!(status, StatusCode::NO_CONTENT | StatusCode::NOT_MODIFIED)
        && !response.headers().contains_key(CONTENT_LENGTH)
    {
        response
            .headers_mut()
            .insert(CONTENT_LENGTH, HeaderValue::from(len));
    }
    response.body_mut().clear_payload();
    response
}

async fn answer_request<S, P, F, O>(
    request: Request<Incoming>,
    shared: &Arc<Shared<S, O>>,
    gate: &Gate<F>,
    clients: &Arc<Clients<S, P, F, O>>,
) -> Response<ResponseBody>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    let mut answering = shared.answering();
    let response = answer_inner(request, shared, gate, clients, &mut answering).await;
    response.map(|body| body.with_answering(answering))
}

async fn answer_inner<S, P, F, O>(
    request: Request<Incoming>,
    shared: &Shared<S, O>,
    gate: &Gate<F>,
    clients: &Arc<Clients<S, P, F, O>>,
    answering: &mut Answering,
) -> Response<ResponseBody>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    if shared.asked().is_err() {
        shared.decide(First::ClosedForNewcomer);
        return plain(StatusCode::SERVICE_UNAVAILABLE, "Too many connections.");
    }
    if is_upgrade(&request) {
        return upgrade(request, shared, gate, clients).await;
    }
    let now = clients.time().wall_now();
    let auth = shared.authenticate(request.headers(), gate.authenticator.as_ref(), now);
    if matches!(*request.method(), Method::GET | Method::HEAD)
        && let Some(unauth_asset) = gate.surface.unauthenticated_get(request.uri().path())
    {
        match &auth {
            Ok(auth) => {
                let _ = shared.hold(clients, auth);
            }
            Err(_) => shared.decide(First::Refused { caller: None }),
        }
        return unauth_asset;
    }
    let asked = classify_request(&request);
    let auth = match auth {
        Ok(auth) => auth,
        Err(err) => {
            answering.activity = Activity::Ignored;
            shared.decide(First::Refused { caller: None });
            if err.kind == AuthFailureKind::Fault {
                return plain(
                    StatusCode::SERVICE_UNAVAILABLE,
                    gate.surface.untrusted_fault_text(),
                );
            }
            if asked == HttpAsked::Page
                && let Some(redirect) = gate.surface.redirect_page(&request)
            {
                return redirect;
            }
            return plain(StatusCode::UNAUTHORIZED, err.unauthorized.reason());
        }
    };
    match shared.hold(clients, &auth) {
        Err(Refusal::Banned) => {
            answering.activity = Activity::Ignored;
            if asked == HttpAsked::Page
                && let Some(redirect) = gate.surface.redirect_page(&request)
            {
                return redirect;
            }
            return plain(StatusCode::FORBIDDEN, gate.surface.banned_text());
        }
        Err(Refusal::Full) => {
            answering.activity = Activity::Ignored;
            return plain(StatusCode::SERVICE_UNAVAILABLE, "Too many connections.");
        }
        Err(Refusal::NotTheirs) => {
            answering.activity = Activity::Ignored;
            return not_theirs(shared, &request, asked, gate.surface.not_theirs_text());
        }
        Ok(()) => {}
    }
    if asked == HttpAsked::Page
        && auth.renewal.due_label(now).is_some()
        && let Some(redirect) = gate.surface.redirect_page(&request)
    {
        return redirect;
    }
    answer_authenticated(request, gate, clients, asked, auth.caller).await
}

async fn answer_authenticated<S, P, F, O>(
    request: Request<Incoming>,
    gate: &Gate<F>,
    clients: &Clients<S, P, F, O>,
    asked: HttpAsked,
    caller: CallerId,
) -> Response<ResponseBody>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    if gate.surface.before_routes(&request) {
        return gate
            .surface
            .answer_before_routes(request, caller, clients.unread_bodies())
            .await;
    }
    if gate.routes.handles(&request) {
        if gate.origin == OriginPolicy::SameOrigin && foreign_origin(&request) {
            return plain(StatusCode::FORBIDDEN, gate.surface.foreign_route_text());
        }
        let is_head = request.method() == Method::HEAD;
        let mut response = gate.routes.answer(request, caller).await;
        if !is_head {
            let bytes = response.body().byte_len();
            let Ok(unread) = clients.unread_bodies().try_reserve(caller, bytes) else {
                return plain(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "Too many unread responses.",
                );
            };
            response = response.map(|body| body.with_unread(unread));
        }
        response
            .headers_mut()
            .entry(CACHE_CONTROL)
            .or_insert(HeaderValue::from_static("no-store"));
        always(response.headers_mut());
        return response;
    }
    gate.surface
        .fallback(&request, asked, caller, clients.unread_bodies())
        .await
}

fn not_theirs<S: SharedPushKey, O: ClientsObserver<S>>(
    shared: &Shared<S, O>,
    request: &Request<Incoming>,
    asked: HttpAsked,
    text: &'static str,
) -> Response<ResponseBody> {
    shared.refused_another.notify_one();
    let mut response = match asked {
        HttpAsked::Page => to_itself(request),
        HttpAsked::Asset => plain(StatusCode::MISDIRECTED_REQUEST, text),
    };
    if request.version() < Version::HTTP_2 {
        response
            .headers_mut()
            .insert(CONNECTION, HeaderValue::from_static("close"));
    }
    response
}

fn is_origin_path(path: &str) -> bool {
    path.starts_with('/') && !path.starts_with("//") && !path.starts_with("/\\")
}

fn to_itself(request: &Request<Incoming>) -> Response<ResponseBody> {
    let path = request
        .uri()
        .path_and_query()
        .map_or("/", |path| path.as_str());
    if !is_origin_path(path) {
        return plain(StatusCode::BAD_REQUEST, "Bad path.");
    }
    // By its bytes: a hand-written client may send a path unescaped.
    let Ok(location) = HeaderValue::from_bytes(path.as_bytes()) else {
        return plain(StatusCode::BAD_REQUEST, "Bad path.");
    };
    let mut response = plain(StatusCode::SEE_OTHER, "");
    response.headers_mut().insert(LOCATION, location);
    response
}

fn first_valid(
    tokens: impl Iterator<Item = Token>,
    missing: AuthError,
    mut check: impl FnMut(Token) -> Result<Authenticated, AuthError>,
) -> Result<Authenticated, AuthError> {
    let mut refused: Option<AuthError> = None;
    for token in tokens {
        match check(token) {
            Ok(auth) => return Ok(auth),
            Err(err) => {
                if refused.is_none_or(|prev| prev.kind == AuthFailureKind::Fault) {
                    refused = Some(err);
                }
            }
        }
    }
    Err(refused.unwrap_or(missing))
}

fn strip_default_https_port(authority: &str) -> &str {
    authority.strip_suffix(":443").unwrap_or(authority)
}

/// Whether `request` carries an `Origin` header from another host.
#[must_use]
pub fn foreign_origin<B>(request: &Request<B>) -> bool {
    let mut origins = request.headers().get_all(ORIGIN).iter();
    let Some(origin) = origins.next() else {
        return false;
    };
    if origins.next().is_some() {
        return true;
    }
    let Ok(origin) = origin.to_str() else {
        return true;
    };
    let Some(origin_authority) = origin.strip_prefix("https://") else {
        return true;
    };
    if origin_authority.is_empty() || origin_authority.contains(['/', '?', '#']) {
        return true;
    }
    let Some(host) = request
        .uri()
        .authority()
        .map(hyper::http::uri::Authority::as_str)
        .or_else(|| request.headers().get(HOST)?.to_str().ok())
    else {
        return true;
    };
    !strip_default_https_port(origin_authority)
        .eq_ignore_ascii_case(strip_default_https_port(host.trim()))
}

fn classify_request(request: &Request<Incoming>) -> HttpAsked {
    if !matches!(*request.method(), Method::GET | Method::HEAD) {
        return HttpAsked::Asset;
    }
    let page = match request.headers().get("sec-fetch-mode") {
        Some(mode) => mode == "navigate",
        None => request.headers().get_all(ACCEPT).iter().any(|value| {
            value
                .to_str()
                .is_ok_and(|value| value.contains("text/html"))
        }),
    };
    if page {
        HttpAsked::Page
    } else {
        HttpAsked::Asset
    }
}

fn is_upgrade(request: &Request<Incoming>) -> bool {
    let has = |name, token: &str| {
        request.headers().get_all(name).iter().any(|value| {
            value.to_str().is_ok_and(|value| {
                value
                    .split(',')
                    .any(|part| part.trim().eq_ignore_ascii_case(token))
            })
        })
    };
    request.method() == Method::GET && has(UPGRADE, "websocket") && has(CONNECTION, "upgrade")
}

async fn upgrade<S, P, F, O>(
    mut request: Request<Incoming>,
    shared: &Shared<S, O>,
    gate: &Gate<F>,
    clients: &Clients<S, P, F, O>,
) -> Response<ResponseBody>
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    let requested = Instant::now();
    if request.version() != Version::HTTP_11 {
        shared.decide(First::Refused { caller: None });
        return plain(StatusCode::BAD_REQUEST, "Not a WebSocket handshake.");
    }
    let headers = request.headers();
    let version = headers.get(SEC_WEBSOCKET_VERSION);
    let (Some(key), Some(b"13")) = (
        headers.get(SEC_WEBSOCKET_KEY),
        version.map(HeaderValue::as_bytes),
    ) else {
        shared.decide(First::Refused { caller: None });
        return plain(StatusCode::BAD_REQUEST, "Not a WebSocket handshake.");
    };
    let accept = derive_accept_key(key.as_bytes());
    let compression = ws::negotiate_compression(headers);
    let (upgrade, prior_owner, already_refused) = {
        let mut state = lock(&shared.state);
        let refused = matches!(
            state.first,
            First::Refused { .. } | First::ClosedForNewcomer
        );
        let upgrade = (!refused).then(|| state.upgrade.take()).flatten();
        (upgrade, state.first.owner_caller(), refused)
    };
    if already_refused {
        return plain(StatusCode::BAD_REQUEST, "Connection refused.");
    }
    let Some(upgrade) = upgrade else {
        shared.decide(First::Refused { caller: None });
        return plain(StatusCode::BAD_REQUEST, "Already upgraded.");
    };
    shared.decide(First::Upgrading);
    let admission = admission(&request, gate, clients).await;
    if let (Some(owner), Admission::Admit { caller, .. }) = (prior_owner, &admission)
        && owner != *caller
    {
        return not_theirs(
            shared,
            &request,
            HttpAsked::Asset,
            gate.surface.not_theirs_text(),
        );
    }
    let path = request.uri().path();
    let target = if shared.rooms.handles(path) {
        UpgradeTarget::Room(path.to_owned())
    } else {
        UpgradeTarget::Main
    };
    let _ = upgrade.send((
        hyper::upgrade::on(&mut request),
        target,
        admission,
        compression,
        requested,
    ));
    let mut response = Response::new(ResponseBody::empty());
    *response.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
    let headers = response.headers_mut();
    headers.insert(UPGRADE, HeaderValue::from_static("websocket"));
    headers.insert(CONNECTION, HeaderValue::from_static("Upgrade"));
    if let Ok(accept) = HeaderValue::from_str(&accept) {
        headers.insert(SEC_WEBSOCKET_ACCEPT, accept);
    }
    if compression == Compression::Deflate {
        headers.insert(SEC_WEBSOCKET_EXTENSIONS, ws::EXTENSION_HEADER);
    }
    response
}

async fn admission<S, P, F, O>(
    request: &Request<Incoming>,
    gate: &Gate<F>,
    clients: &Clients<S, P, F, O>,
) -> Admission
where
    S: SharedPushKey,
    P: ProjectionPartKey,
    F: ClientFrames,
    O: ClientsObserver<S>,
{
    let query = request.uri().query().unwrap_or_default();
    if parameter(query, pepa_frames::PROTOCOL_PARAM) != Some(gate.protocol_hash.as_str()) {
        return Admission::Outdated;
    }
    if gate.origin == OriginPolicy::SameOrigin && foreign_origin(request) {
        return Admission::Foreign;
    }
    let debug_token = cfg!(debug_assertions)
        .then(|| parameter(query, pepa_frames::TOKEN_PARAM))
        .flatten()
        .map(|token| Token::new(token.to_owned()));
    let now = clients.time().wall_now();
    let verified = first_valid(
        debug_token
            .into_iter()
            .chain(gate.authenticator.tokens(request.headers())),
        gate.authenticator.missing_credentials(),
        |token| gate.authenticator.verify(&token, now),
    );
    let auth = match verified {
        Ok(auth) => auth,
        Err(err) => return Admission::Auth(err),
    };
    if let Some(metric_label) = auth.renewal.due_label(now) {
        return Admission::Auth(AuthError {
            unauthorized: pepa_frames::Unauthorized::Old,
            metric_label,
            kind: AuthFailureKind::Recoverable,
        });
    }
    let mut waited_for_join = None;
    if let (Some(wait), Some(changes)) = (gate.join_wait, auth.changes)
        && !clients.is_allowed(auth.caller)
    {
        let waiting = Instant::now();
        let reached = clients.reached(changes, wait).await;
        waited_for_join = Some(waiting.elapsed());
        if !reached {
            return Admission::Behind;
        }
    }
    Admission::Admit {
        caller: auth.caller,
        waited_for_join,
    }
}

/// Extracts a raw query parameter value by exact key.
#[must_use]
pub fn parameter<'a>(query: &'a str, name: &str) -> Option<&'a str> {
    query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .find(|(key, _)| *key == name)
        .map(|(_, value)| value)
}

/// Builds a `text/plain; charset=utf-8` `no-store` response carrying [`always`]
/// security headers.
#[must_use]
pub fn plain(status: StatusCode, text: &'static str) -> Response<ResponseBody> {
    let mut response = Response::new(ResponseBody::from_bytes(Bytes::from_static(
        text.as_bytes(),
    )));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(
        hyper::header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    always(headers);
    response
}

/// Inserts standard security headers (`X-Content-Type-Options: nosniff` and
/// [`HSTS`]) onto `headers`.
pub fn always(headers: &mut HeaderMap) {
    headers.insert(
        hyper::header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(hyper::header::STRICT_TRANSPORT_SECURITY, HSTS);
}
