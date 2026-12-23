use std::fmt::Write as _;
use std::net::{Ipv4Addr, SocketAddr};
use std::os::fd::OwnedFd;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::mpsc::channel;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use hyper::header::{AUTHORIZATION, HeaderMap, ORIGIN};
use pepa_example_counter::{CounterAnswer, CounterCommand, CounterValue};
use pepa_frames::{ServiceMark, ServiceView, Unauthorized};
use pepa_lifecycle::Intake;
use pepa_primitives::{CallerId, ChangeSeq, IdempotencyKey, Limit, Timestamp, Token};
use pepa_test_signals::{HeldClock, Times, until};
use serde_json::{Value, json};
use tokio::net::{TcpSocket, TcpStream};
use tokio::task::JoinHandle;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;
use tokio_rustls::rustls::pki_types::{PrivateKeyDer, ServerName};
use tokio_rustls::rustls::{ClientConfig, RootCertStore, ServerConfig};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::{self, Message};
use uuid::Uuid;

use super::super::*;
use super::observer::{Recorded, RecordingObserver};
use crate::conf::HTTP_UNREAD_BYTES_PER_CALLER;
use crate::events::ClientLimits;
use crate::inbox_slot::{ConnectionInbox, NoInbox};
use crate::pushes::ToEveryone;
use crate::pushes::tests::{TestPart, TestShared};
use crate::rooms::{NoRooms, RoomSockets};
use crate::standing::CallerStanding;
use crate::testing::SLOT_WAITS;
use crate::threads::work_reader::WorkReader;
use crate::threads::{Pending, Work};

pub(super) const PROTOCOL: &str = "test-v1";

/// Every client names its server so, whatever address it connected to.
pub(super) const HOST: &str = "service.test";

/// The caller whose command shows that the commands before it arrived.
const FENCE_CALLER: u32 = 99;

/// How long an upgrade waits for the change its token names, on a held clock
/// no test moves that far but to run it out.
pub(super) const JOIN_WAIT: Duration = Duration::from_secs(10);

pub(super) type TestFrames = RequestOnlyFrames<CounterCommand, CounterAnswer>;
pub(super) type ClientsOf<F> = Clients<TestShared, TestPart, F, RecordingObserver>;
pub(super) type TestClients = ClientsOf<TestFrames>;
pub(super) type TestSocket = WebSocketStream<TlsStream<TcpStream>>;

/// A certificate for 127.0.0.1, and a client that trusts it, offering no
/// ALPN, and one offering only h2.
pub(super) struct TestTls {
    pub(super) server: Arc<ServerConfig>,
    pub(super) client: TlsConnector,
    pub(super) h2_client: TlsConnector,
}

pub(super) static TEST_TLS: LazyLock<TestTls> = LazyLock::new(|| {
    let provider = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider());
    let certified =
        rcgen::generate_simple_self_signed(["127.0.0.1".to_owned()]).expect("certificate");
    let key = PrivateKeyDer::Pkcs8(certified.signing_key.serialize_der().into());
    let mut server = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_no_client_auth()
        .with_single_cert(vec![certified.cert.der().clone()], key)
        .expect("server config");
    server.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    let mut roots = RootCertStore::empty();
    roots.add(certified.cert.der().clone()).expect("root cert");
    let client = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    let mut h2_client = client.clone();
    h2_client.alpn_protocols = vec![b"h2".to_vec()];
    TestTls {
        server: Arc::new(server),
        client: TlsConnector::from(Arc::new(client)),
        h2_client: TlsConnector::from(Arc::new(h2_client)),
    }
});

/// The name [`TEST_TLS`]'s certificate is for.
pub(super) fn server_name() -> ServerName<'static> {
    ServerName::IpAddress(Ipv4Addr::LOCALHOST.into())
}

/// What a token says of itself beyond its caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TokenIs {
    Expired,
    /// Its authenticator says so.
    DueForRenewal,
    /// The time it names to renew it after has passed.
    PastRenewal,
    /// Signed with a key the service doesn't trust.
    Untrusted,
    ForOtherService,
}

impl TokenIs {
    const ALL: [Self; 5] = [
        Self::Expired,
        Self::DueForRenewal,
        Self::PastRenewal,
        Self::Untrusted,
        Self::ForOtherService,
    ];

    fn tag(self) -> &'static str {
        match self {
            Self::Expired => "expired",
            Self::DueForRenewal => "due",
            Self::PastRenewal => "past",
            Self::Untrusted => "untrusted",
            Self::ForOtherService => "elsewhere",
        }
    }
}

pub(super) fn token(caller: u32) -> Token {
    Token::new(format!("caller-{caller}"))
}

pub(super) fn token_that(is: TokenIs, caller: u32) -> Token {
    Token::new(format!("caller-{caller}.{}", is.tag()))
}

/// A token issued once the outside service had `changes` for this one.
pub(super) fn token_after(caller: CallerId, changes: ChangeSeq) -> Token {
    Token::new(format!("caller-{}.after-{}", caller.get(), changes.get()))
}

/// Reads the tokens above from `Authorization: Bearer`, one from each such
/// header.
#[derive(Debug)]
struct TestAuth;

fn auth_error(unauthorized: Unauthorized, metric_label: &'static str) -> AuthError {
    AuthError {
        unauthorized,
        metric_label,
        kind: AuthFailureKind::Recoverable,
    }
}

impl Authenticator for TestAuth {
    fn tokens(&self, headers: &HeaderMap) -> Vec<Token> {
        headers
            .get_all(AUTHORIZATION)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .filter_map(|v| v.strip_prefix("Bearer "))
            .map(|raw| Token::new(raw.to_owned()))
            .collect()
    }

    fn missing_credentials(&self) -> AuthError {
        auth_error(Unauthorized::NoCredentials, "missing")
    }

    fn expired_credentials(&self) -> AuthError {
        auth_error(Unauthorized::Expired, "expired")
    }

    fn verify(&self, token: &Token, _now: Timestamp) -> Result<Authenticated, AuthError> {
        let malformed = || auth_error(Unauthorized::Malformed, "malformed");
        let mut parts = token.as_str().split('.');
        let caller: u32 = parts
            .next()
            .and_then(|part| part.strip_prefix("caller-"))
            .and_then(|n| n.parse().ok())
            .ok_or_else(malformed)?;
        let mut changes = None;
        let mut renewal = CredentialRenewal::Current;
        for part in parts {
            if let Some(after) = part.strip_prefix("after-") {
                changes = after.parse().ok().and_then(ChangeSeq::new);
                continue;
            }
            let is = TokenIs::ALL
                .into_iter()
                .find(|is| is.tag() == part)
                .ok_or_else(malformed)?;
            match is {
                TokenIs::Expired => return Err(self.expired_credentials()),
                TokenIs::DueForRenewal => {
                    renewal = CredentialRenewal::Renew {
                        metric_label: "old",
                    };
                }
                TokenIs::PastRenewal => {
                    renewal = CredentialRenewal::After {
                        after: Timestamp::MIN,
                        metric_label: "old",
                    };
                }
                TokenIs::Untrusted => {
                    return Err(AuthError {
                        kind: AuthFailureKind::Fault,
                        ..auth_error(Unauthorized::UnknownKey, "untrusted_key")
                    });
                }
                TokenIs::ForOtherService => {
                    return Err(auth_error(Unauthorized::WrongService, "elsewhere"));
                }
            }
        }
        Ok(Authenticated {
            caller: CallerId::from(caller),
            expires: None,
            changes,
            renewal,
        })
    }
}

/// What the server is handed to accept on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Listener {
    Socket,
    /// A file, which the server never manages to accept on.
    File,
}

/// Who takes the commands the connections send on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SimulationSide {
    /// The test, through [`TestServer::commands`] and [`TestServer::told`].
    Read,
    Stopped,
}

/// How a test server is set up: `Setup { join_wait: …, ..Setup::default() }`,
/// or over [`Setup::with`] for frames or an inbox of the test's own.
pub(super) struct Setup<F: ClientFrames = TestFrames, I = NoInbox> {
    pub(super) frames: Arc<F>,
    pub(super) inbox: I,
    pub(super) max_connections: Limit,
    pub(super) max_handshakes: Limit,
    pub(super) timeouts: ConnectionTimeouts,
    pub(super) join_wait: Option<Duration>,
    pub(super) origin: OriginPolicy,
    pub(super) welcome: Arc<dyn WelcomeBuilder>,
    pub(super) routes: Arc<dyn HttpRoutes>,
    pub(super) surface: Arc<dyn HttpSurface>,
    pub(super) rooms: Arc<dyn RoomSockets>,
    pub(super) simulation: SimulationSide,
    /// Of each accepted socket, so a client that doesn't read fills it soon.
    pub(super) send_buffer: Option<pepa_primitives::Bytes>,
    /// How many bytes of answers a caller may leave unread.
    pub(super) unread_limit: pepa_primitives::Bytes,
    pub(super) listener: Listener,
}

impl Default for Setup {
    fn default() -> Self {
        Self::with(TestFrames::new(), NoInbox)
    }
}

impl Setup {
    /// For a test on several threads, on real time.
    pub(super) fn on_several_threads() -> Self {
        Self {
            timeouts: ConnectionTimeouts::all(Duration::from_hours(1)),
            ..Self::default()
        }
    }
}

impl<F: ClientFrames, I: ConnectionInbox<F::Mark, F::Reply>> Setup<F, I> {
    pub(super) fn with(frames: F, inbox: I) -> Self {
        let ClientLimits {
            max_connections,
            max_handshakes,
        } = ClientLimits::default();
        Self {
            frames: Arc::new(frames),
            inbox,
            max_connections,
            max_handshakes,
            timeouts: ConnectionTimeouts::default(),
            join_wait: None,
            origin: OriginPolicy::AllowForeign,
            welcome: Arc::new(DefaultWelcome),
            routes: Arc::new(NoRoutes),
            surface: Arc::new(()),
            rooms: Arc::new(NoRooms),
            simulation: SimulationSide::Read,
            send_buffer: None,
            unread_limit: HTTP_UNREAD_BYTES_PER_CALLER,
            listener: Listener::Socket,
        }
    }

    /// What the server admits connections by.
    pub(super) fn gate(&self) -> Gate<F> {
        Gate {
            tls: Arc::clone(&TEST_TLS.server),
            protocol_hash: pepa_frames::ProtocolHash::new(PROTOCOL),
            authenticator: Arc::new(TestAuth),
            welcome: Arc::clone(&self.welcome),
            frames: Arc::clone(&self.frames),
            routes: Arc::clone(&self.routes),
            surface: Arc::clone(&self.surface),
            origin: self.origin,
            join_wait: self.join_wait,
        }
    }

    /// Holds tokio's clock, which a test on paused time then moves itself.
    pub(super) fn start(self) -> TestServer<F> {
        let clock = HeldClock::hold();
        let (read, simulation) = WorkReader::new();
        let work = match self.simulation {
            SimulationSide::Read => read,
            SimulationSide::Stopped => channel().0,
        };
        let listener =
            std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind ephemeral port");
        if let Some(size) = self.send_buffer {
            rustix::net::sockopt::set_socket_send_buffer_size(&listener, size.as_usize())
                .expect("send buffer size");
        }
        let address = listener.local_addr().expect("local addr");
        let listener = match self.listener {
            Listener::Socket => OwnedFd::from(listener),
            Listener::File => std::fs::File::open("/dev/null").expect("a file").into(),
        };
        let mut clients = ClientsOf::<F>::new();
        clients.timeouts = self.timeouts;
        clients.set_unread_limit(self.unread_limit);
        let clients = Arc::new(clients);
        clients.set_intake(Intake::Accept);
        let gate = self.gate();
        let accepting = accept(AcceptArgs {
            listener: Arc::new(listener),
            clients: Arc::clone(&clients),
            simulation: work,
            gate,
            inbox: self.inbox,
            rooms: self.rooms,
            limits: ClientLimits {
                max_connections: self.max_connections,
                max_handshakes: self.max_handshakes,
            },
        });
        TestServer {
            address,
            clients,
            simulation: tokio::sync::Mutex::new(simulation),
            _accepting: accepting,
            _clock: clock,
        }
    }
}

/// What a connection told the simulation of its caller.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Told {
    Connected(CallerId),
    Left(CallerId),
}

/// A TLS listener serving `clients`, on a port of its own.
pub(super) struct TestServer<F: ClientFrames = TestFrames> {
    pub(super) address: SocketAddr,
    pub(super) clients: Arc<ClientsOf<F>>,
    simulation: tokio::sync::Mutex<WorkReader<F::Command, F::Reply, ()>>,
    _accepting: AcceptingHandle,
    _clock: HeldClock,
}

impl TestServer {
    pub(super) fn start() -> Self {
        Setup::default().start()
    }
}

impl<F: ClientFrames> TestServer<F> {
    pub(super) fn recorded(&self) -> Recorded {
        self.clients.observer.recorded()
    }

    pub(super) async fn records(&self, what: &str, done: impl Fn(&Recorded) -> bool) {
        until(what, || done(&self.recorded())).await;
    }

    pub(super) fn push_service(&self, mark: u64) {
        self.clients.push_shared(marked_service(mark));
    }

    /// Applies outside change `change`, which leaves the callers so.
    pub(super) fn apply_change(&self, change: ChangeSeq, callers: &[(CallerId, CallerStanding)]) {
        self.clients
            .changed(change, &callers.iter().copied().collect());
    }

    /// Returns once the server has registered the connection, which it shows
    /// by welcoming the client and sending the service push.
    ///
    /// # Panics
    ///
    /// Panics if the upgrade waits for a handshake slot or an outside change.
    pub(super) async fn connect(&self, caller: u32) -> TestSocket {
        self.connect_with(&token(caller)).await
    }

    pub(super) async fn connect_with(&self, token: &Token) -> TestSocket {
        self.push_service(0);
        let slot_waits = SLOT_WAITS.mark();
        let waiting = self.clients.waiting_for_change();
        let socket = tokio::select! {
            biased;
            socket = self.open(token) => socket,
            () = until("the upgrade waits", || {
                slot_waits.since() > Times(0) || self.clients.waiting_for_change() > waiting
            }) => panic!("the upgrade waits for a handshake slot or an outside change"),
        };
        self.let_in(socket).await
    }

    /// Reads the welcome and the service push marked 0, which the server must
    /// have pushed last.
    pub(super) async fn let_in(&self, mut socket: TestSocket) -> TestSocket {
        let caller = welcomed(&mut socket).await;
        self.clients.prime_waiting(caller);
        assert_eq!(service_mark(&json_message(&mut socket).await), 0);
        socket
    }

    /// Upgraded, whether the server then lets it in or closes it.
    pub(super) async fn open(&self, token: &Token) -> TestSocket {
        self.open_asking(Asked::with_token(token)).await
    }

    pub(super) async fn open_asking(&self, asked: Asked<'_>) -> TestSocket {
        upgrade_over(tcp(self.address).await, asked)
            .await
            .expect("upgraded")
    }

    /// Starts upgrading, which the server answers once it lets the caller in
    /// or gives up.
    pub(super) fn opening(&self, token: Token) -> JoinHandle<TestSocket> {
        let address = self.address;
        tokio::spawn(async move {
            upgrade_over(tcp(address).await, Asked::with_token(&token))
                .await
                .expect("upgraded")
        })
    }

    /// Waits until the upgrade just started waits for an outside change, as
    /// the only one.
    pub(super) async fn one_waits_for_a_change(&self) {
        let ended = self.recorded().handshakes.len();
        until("an upgrade waits for a change", || {
            self.clients.waiting_for_change().get() == 1 || self.recorded().handshakes.len() > ended
        })
        .await;
        assert_eq!(
            self.clients.waiting_for_change().get(),
            1,
            "didn't wait: {:?}",
            self.recorded().handshakes
        );
    }

    /// Waits until `n` handshakes ended, and says how each did.
    pub(super) async fn handshakes_ended(&self, n: usize) -> Vec<HandshakeOutcome> {
        self.records(&format!("{n} handshakes ended"), |r| {
            r.handshakes.len() >= n
        })
        .await;
        self.recorded().handshakes
    }

    /// Waits until `n` sockets ended, and says how each did.
    pub(super) async fn sockets_ended(&self, n: usize) -> Vec<SocketEnd> {
        self.records(&format!("{n} sockets ended"), |r| r.socket_ends.len() >= n)
            .await;
        self.recorded().socket_ends
    }

    /// Waits until `n` connections that never upgraded ended, and says how
    /// each did.
    pub(super) async fn http_ended(&self, n: usize) -> Vec<HttpEnd> {
        self.records(&format!("{n} HTTP connections ended"), |r| {
            r.http_ends.len() >= n
        })
        .await;
        self.recorded().http_ends
    }

    pub(super) async fn connections_become(&self, n: usize) {
        until(&format!("{n} connections"), || {
            self.clients.connection_count().get() == n
        })
        .await;
    }

    pub(super) async fn http_connections_become(&self, n: usize) {
        until(&format!("{n} HTTP connections"), || {
            self.clients.http_connection_count().get() == n
        })
        .await;
    }

    /// What the server answers a request itself, which must not reach the
    /// simulation.
    pub(super) async fn answered_at_once(&self, socket: &mut TestSocket) -> Value {
        tokio::select! {
            biased;
            answer = json_message(socket) => answer,
            _ = self.command() => panic!("the request reached the simulation"),
        }
    }

    /// The next command to reach the simulation.
    pub(super) async fn command(&self) -> Pending<F::Command, F::Reply> {
        let mut simulation = self.simulation.lock().await;
        loop {
            match simulation.next().await {
                Work::Command(pending) => return pending,
                Work::Connected(_) | Work::Left(_) => {}
                _ => panic!("connections send nothing else"),
            }
        }
    }

    pub(super) async fn commands(&self, times: Times) -> Vec<Pending<F::Command, F::Reply>> {
        let mut commands = Vec::new();
        while commands.len() < times.0 {
            commands.push(self.command().await);
        }
        commands
    }

    /// The sockets welcomed and callers' last sockets closed since it was last
    /// asked, in order.
    pub(super) async fn told(&self) -> Vec<Told> {
        let received = self.simulation.lock().await.received().await;
        received.iter().map(told).collect()
    }
}

fn told<Cmd, Ans, Ch>(work: &Work<Cmd, Ans, Ch>) -> Told {
    match *work {
        Work::Connected(caller) => Told::Connected(caller),
        Work::Left(caller) => Told::Left(caller),
        _ => panic!("a connection sent something else"),
    }
}

impl<F: ClientFrames<Command = CounterCommand, Reply = CounterAnswer>> TestServer<F> {
    /// Checks that no command but those taken reached the simulation, by a
    /// command from a socket opened now. On the tests' one-thread runtime its
    /// handshake takes many turns, so it reaches the simulation after any sent
    /// before. It pushes nothing, so the other sockets hear nothing, and needs
    /// the last service push to be marked 0.
    pub(super) async fn no_more_commands(&self) {
        let mut fence = self.let_in(self.open(&token(FENCE_CALLER)).await).await;
        say(&mut fence, &request(0)).await;
        assert_eq!(
            self.command().await.submission.caller,
            CallerId::from(FENCE_CALLER),
            "another command arrived"
        );
    }
}

/// What a client asks of the server as it upgrades.
#[derive(Debug, Clone, Copy)]
pub(super) struct Asked<'a> {
    pub(super) path: &'a str,
    pub(super) protocol: &'a str,
    pub(super) token: Option<&'a Token>,
    pub(super) query_token: Option<&'a Token>,
    pub(super) origin: Option<&'a str>,
}

impl<'a> Asked<'a> {
    pub(super) fn with_token(token: &'a Token) -> Self {
        Self {
            token: Some(token),
            ..Self::default()
        }
    }
}

impl Default for Asked<'_> {
    fn default() -> Self {
        Self {
            path: "/",
            protocol: PROTOCOL,
            token: None,
            query_token: None,
            origin: None,
        }
    }
}

pub(super) async fn tcp(address: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect(address).await.expect("tcp connect");
    no_delay(stream)
}

/// Else a second small frame waits some 40 ms for the first one's ACK.
fn no_delay(stream: TcpStream) -> TcpStream {
    stream.set_nodelay(true).expect("nodelay");
    stream
}

/// From another address of the loopback, which answers all of 127.0.0.0/8, as
/// another peer.
pub(super) async fn tcp_from(address: SocketAddr, from: Ipv4Addr) -> TcpStream {
    let socket = TcpSocket::new_v4().expect("a socket");
    socket.bind(SocketAddr::from((from, 0))).expect("bind");
    no_delay(socket.connect(address).await.expect("tcp connect"))
}

/// With a small receive buffer, so the server fills it soon when the client
/// doesn't read.
pub(super) async fn small_tcp(address: SocketAddr) -> TcpStream {
    let socket = TcpSocket::new_v4().expect("a socket");
    socket
        .set_recv_buffer_size(4096)
        .expect("receive buffer size");
    no_delay(socket.connect(address).await.expect("tcp connect"))
}

/// Past the TLS handshake, on a connection of its own.
pub(super) async fn tls(address: SocketAddr) -> TlsStream<TcpStream> {
    tls_over(tcp(address).await).await.expect("tls connect")
}

pub(super) async fn tls_over(stream: TcpStream) -> std::io::Result<TlsStream<TcpStream>> {
    TEST_TLS.client.connect(server_name(), stream).await
}

pub(super) async fn upgrade_over(
    stream: TcpStream,
    asked: Asked<'_>,
) -> Result<TestSocket, tungstenite::Error> {
    upgrade_over_tls(tls_over(stream).await?, asked).await
}

pub(super) async fn upgrade_over_tls(
    stream: TlsStream<TcpStream>,
    asked: Asked<'_>,
) -> Result<TestSocket, tungstenite::Error> {
    let mut url = format!(
        "wss://{HOST}{}?{}={}",
        asked.path,
        pepa_frames::PROTOCOL_PARAM,
        asked.protocol
    );
    if let Some(token) = asked.query_token {
        let _ = write!(url, "&{}={}", pepa_frames::TOKEN_PARAM, token.as_str());
    }
    let mut request = url.into_client_request().expect("ws request");
    let headers = request.headers_mut();
    if let Some(token) = asked.token {
        headers.insert(AUTHORIZATION, bearer(token).parse().expect("auth header"));
    }
    if let Some(origin) = asked.origin {
        headers.insert(ORIGIN, origin.parse().expect("origin header"));
    }
    let (socket, _) = tokio_tungstenite::client_async(request, stream).await?;
    Ok(socket)
}

pub(super) fn bearer(token: &Token) -> String {
    format!("Bearer {}", token.as_str())
}

pub(super) fn seq(change: u64) -> ChangeSeq {
    ChangeSeq::new(change).expect("small")
}

pub(super) fn code(close: pepa_frames::Close) -> CloseCode {
    CloseCode::from(close.code())
}

/// A service push told from another by its `mark`.
pub(super) fn marked_service(mark: u64) -> ToEveryone<ServiceView> {
    pepa_frames::service_marked(ServiceMark::new(mark)).into()
}

pub(super) fn service_mark(push: &Value) -> u64 {
    push["service"]["mark"]
        .as_u64()
        .unwrap_or_else(|| panic!("not a marked service push: {push}"))
}

/// A command as a client sends it, with a key of its own.
pub(super) fn request(req_id: usize) -> Value {
    static KEYS: AtomicU8 = AtomicU8::new(0);
    let tag = [KEYS.fetch_add(1, Ordering::Relaxed); 10];
    let key = IdempotencyKey::v7(Timestamp::since_unix_epoch(Duration::from_secs(1)), tag);
    request_keyed(req_id, Uuid::from_bytes(key.into()))
}

pub(super) fn request_keyed(req_id: usize, idempotency_key: Uuid) -> Value {
    json!({
        "request": {
            "req_id": req_id,
            "idempotency_key": idempotency_key,
            "command": CounterCommand::Read,
        }
    })
}

/// What the tests answer a [`request`] with, for [`answered`].
pub(super) fn answer() -> CounterAnswer {
    CounterAnswer::Value(CounterValue::new(7))
}

pub(super) fn answered(req_id: usize) -> Value {
    json!({"reply": {"req_id": req_id, "ok": {"Value": 7}}})
}

pub(super) fn refused_with(req_id: usize, code: &str) -> Value {
    json!({"reply": {"req_id": req_id, "error": code}})
}

/// A request the server answers itself, for the test to tell that it still
/// reads.
pub(super) fn request_without_a_key() -> Value {
    request_keyed(0, Uuid::nil())
}

pub(super) async fn say(socket: &mut TestSocket, frame: &Value) {
    socket
        .send(Message::text(frame.to_string()))
        .await
        .expect("sent");
}

async fn next(socket: &mut TestSocket) -> Message {
    socket
        .next()
        .await
        .expect("an open socket")
        .expect("a message")
}

async fn text(socket: &mut TestSocket) -> String {
    match next(socket).await {
        Message::Text(text) => text.to_string(),
        other => panic!("{other:?}"),
    }
}

pub(super) async fn json_message(socket: &mut TestSocket) -> Value {
    serde_json::from_str(&text(socket).await).expect("json")
}

pub(super) async fn welcomed(socket: &mut TestSocket) -> CallerId {
    let welcome = json_message(socket).await;
    assert!(welcome["welcome"]["now"].is_u64(), "{welcome}");
    let caller: u32 = welcome["welcome"]["caller"]
        .as_str()
        .and_then(|caller| caller.parse().ok())
        .unwrap_or_else(|| panic!("no caller in {welcome}"));
    CallerId::from(caller)
}

/// The close frame an upgraded client got in place of a welcome.
pub(super) async fn refused(socket: &mut TestSocket) -> CloseFrame {
    match next(socket).await {
        Message::Close(Some(frame)) => frame,
        other => panic!("not refused: {other:?}"),
    }
}

/// The close frame, skipping the pushes before it.
///
/// # Panics
///
/// Panics on a reply, which shows that the server still reads requests.
pub(super) async fn closed_with(socket: &mut TestSocket) -> CloseFrame {
    loop {
        match next(socket).await {
            Message::Close(Some(frame)) => return frame,
            Message::Close(None) => panic!("closed without a code"),
            Message::Text(text) => assert!(!text.starts_with("{\"reply\""), "answered: {text}"),
            _ => {}
        }
    }
}

/// Reads on after the close frame, which writes any answer due, until the
/// server's `close_notify` ends the socket: an end without one, or a reset, is
/// an error. Then closes the client's end, which the server waits for.
pub(super) async fn ended_cleanly(mut socket: TestSocket) {
    let end = socket.next().await;
    assert!(end.is_none(), "{end:?}");
}

/// Closes the socket from the client's end, as a page does, and reads on until
/// the server ends it, which then waits for nothing.
pub(super) async fn close_from_client(mut socket: TestSocket) {
    socket.close(None).await.expect("closing");
    while let Some(message) = socket.next().await {
        message.expect("read until the server ends the socket");
    }
}
