use std::convert::Infallible;
use std::future::{Future, Pending, Ready, pending, ready};
use std::net::SocketAddr;
use std::ops::ControlFlow;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{Empty, Full};
use hyper::body::Incoming;
use hyper::client::conn::{http1 as client1, http2 as client2};
use hyper::header::{CONNECTION, HeaderValue, UPGRADE};
use hyper::server::conn::{http1, http2};
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use pepa_test_signals::{
    HeldClock, PassCount, StalledFutureCount, Times, WaitingFutures, advance_to, until,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout};
use tokio_rustls::rustls::pki_types::{PrivateKeyDer, ServerName};
use tokio_rustls::rustls::{ClientConfig, RootCertStore, ServerConfig};
use tokio_rustls::{TlsAcceptor, TlsConnector};

use super::*;
use crate::testing::{FIRST_REQUESTS_DUE, TLS_DUE};

const HANDSHAKE: Duration = Duration::from_secs(5);
const GRACE: Duration = Duration::from_secs(10);

static TEST_TLS: LazyLock<(Arc<ServerConfig>, RootCertStore)> = LazyLock::new(|| {
    let provider = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider());
    let certified =
        rcgen::generate_simple_self_signed(["127.0.0.1".to_owned()]).expect("certificate");
    let key = PrivateKeyDer::Pkcs8(certified.signing_key.serialize_der().into());
    let mut server = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_no_client_auth()
        .with_single_cert(vec![certified.cert.der().clone()], key)
        .expect("server config");
    server.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    let mut roots = RootCertStore::empty();
    roots.add(certified.cert.der().clone()).expect("root");
    (Arc::new(server), roots)
});

fn client_connector(alpn: Option<&[u8]>) -> TlsConnector {
    let provider = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider());
    let mut client = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_root_certificates(TEST_TLS.1.clone())
        .with_no_client_auth();
    if let Some(proto) = alpn {
        client.alpn_protocols = vec![proto.to_vec()];
    }
    TlsConnector::from(Arc::new(client))
}

#[tokio::test]
async fn drain_wakes_waiters_once_started() {
    static WAITING_ON_DRAIN: StalledFutureCount = StalledFutureCount::new();

    let (drainer, drain) = Drain::new();
    assert!(!drain.is_started());
    let waiter = tokio::spawn({
        let drain = drain.clone();
        async move {
            WAITING_ON_DRAIN.watch(drain.started()).await;
        }
    });
    until("waiter parked on drain", || {
        WAITING_ON_DRAIN.waiting_now() == WaitingFutures(1)
    })
    .await;

    drainer.start();
    assert!(drain.is_started());
    drop(drainer);
    waiter.await.expect("waiter woke");
    drain.started().await;
}

#[test]
fn dropping_an_unstarted_drainer_leaves_drain_pending() {
    let (unstarted, orphan) = Drain::new();
    let mut cx = Context::from_waker(Waker::noop());
    let mut before_drop = std::pin::pin!(orphan.started());
    assert!(before_drop.as_mut().poll(&mut cx).is_pending());

    drop(unstarted);
    assert!(!orphan.is_started());
    assert!(before_drop.as_mut().poll(&mut cx).is_pending());

    let after_drop = std::pin::pin!(orphan.started());
    assert!(after_drop.poll(&mut cx).is_pending());
}

/// A loopback connection's client and server ends.
async fn connected() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("addr");
    let client = TcpStream::connect(address).await.expect("connect");
    let (server, _) = listener.accept().await.expect("accept");
    (client, server)
}

fn tls_acceptor() -> TlsAcceptor {
    TlsAcceptor::from(Arc::clone(&TEST_TLS.0))
}

#[tokio::test(start_paused = true)]
async fn accept_tls_reports_the_protocol_chosen_by_alpn() {
    let _clock = HeldClock::hold();
    for (offered, expected) in [
        (Some(&b"h2"[..]), Protocol::Http2),
        (Some(&b"http/1.1"[..]), Protocol::Http1),
        (None, Protocol::Http1),
    ] {
        let (client, server) = connected().await;
        let client = tokio::spawn(async move {
            let server_name = ServerName::try_from("127.0.0.1").expect("server name");
            client_connector(offered)
                .connect(server_name, client)
                .await
                .expect("client tls")
        });
        let (_, protocol) = accept_tls(server, &tls_acceptor(), HANDSHAKE, pending())
            .await
            .expect("server tls");
        assert_eq!(protocol, expected);
        let _ = client.await.expect("client done");
    }
}

#[tokio::test(start_paused = true)]
async fn accept_tls_times_out_when_handshake_stalls() {
    let _clock = HeldClock::hold();
    let mut due_mark = TLS_DUE.mark();
    let (_silent, server) = connected().await;
    let checking =
        tokio::spawn(
            async move { accept_tls(server, &tls_acceptor(), HANDSHAKE, pending()).await },
        );
    advance_to(due_mark.next("tls deadline").await).await;
    assert_eq!(
        checking.await.expect("task").expect_err("timed out"),
        TlsFailure::Timeout
    );
}

#[tokio::test(start_paused = true)]
async fn accept_tls_stops_when_cancelled_during_handshake() {
    let _clock = HeldClock::hold();
    let mut due_mark = TLS_DUE.mark();
    let (_silent, server) = connected().await;
    let (cancel_tx, cancel_rx) = oneshot::channel::<()>();
    let checking = tokio::spawn(async move {
        let cancel = async {
            let _ = cancel_rx.await;
        };
        accept_tls(server, &tls_acceptor(), HANDSHAKE, cancel).await
    });
    let _ = due_mark.next("tls handshake started").await;
    let _ = cancel_tx.send(());
    assert_eq!(
        checking.await.expect("task").expect_err("cancelled"),
        TlsFailure::Cancelled
    );
}

#[tokio::test(start_paused = true)]
async fn accept_tls_reports_handshake_failure_on_invalid_bytes() {
    let _clock = HeldClock::hold();
    let (mut bad, server) = connected().await;
    bad.write_all(b"not-tls\r\n").await.expect("write");
    drop(bad);
    assert_eq!(
        accept_tls(server, &tls_acceptor(), HANDSHAKE, pending())
            .await
            .expect_err("bad handshake"),
        TlsFailure::Handshake
    );
}

#[derive(Debug, Clone, Copy)]
enum AdmissionMode {
    Admit,
    Refuse,
    Stop,
}

struct TestAcceptor {
    mode: Arc<Mutex<AdmissionMode>>,
    served: Arc<PassCount>,
    /// Each notification lets one connection finish, the oldest first.
    hold: Option<Arc<Notify>>,
    park: Option<Park>,
    before_calls: Arc<AtomicUsize>,
}

/// Leaves [`accept`] waiting for good before connection number `before`.
struct Park {
    before: usize,
    waiting: &'static StalledFutureCount,
    polls: Arc<PassCount>,
}

struct CountingPending {
    polls: Arc<PassCount>,
}

impl Future for CountingPending {
    type Output = ();

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        self.polls.record();
        Poll::Pending
    }
}

impl TestAcceptor {
    fn new(mode: AdmissionMode) -> Self {
        Self {
            mode: Arc::new(Mutex::new(mode)),
            served: Arc::new(PassCount::new()),
            hold: None,
            park: None,
            before_calls: Arc::new(AtomicUsize::new(0)),
        }
    }
}

impl Accept for TestAcceptor {
    type Before = ();
    type Admitted = (TcpStream, Arc<PassCount>, Option<Arc<Notify>>);

    async fn before_accept(&self) {
        let call = self.before_calls.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some(park) = &self.park
            && call >= park.before
        {
            let polls = Arc::clone(&park.polls);
            park.waiting.watch(CountingPending { polls }).await;
        }
    }

    fn admit(
        &self,
        (): (),
        stream: TcpStream,
        _peer: SocketAddr,
    ) -> impl Future<Output = ControlFlow<(), Option<Self::Admitted>>> {
        let mode = *self.mode.lock().unwrap_or_else(PoisonError::into_inner);
        std::future::ready(match mode {
            AdmissionMode::Admit => {
                ControlFlow::Continue(Some((stream, Arc::clone(&self.served), self.hold.clone())))
            }
            AdmissionMode::Refuse => ControlFlow::Continue(None),
            AdmissionMode::Stop => ControlFlow::Break(()),
        })
    }

    async fn serve((mut stream, served, hold): Self::Admitted) {
        served.record();
        if let Some(hold) = hold {
            hold.notified().await;
        }
        let _ = stream.write_all(b"ok").await;
    }
}

/// Runs [`accept`] on a loopback listener until the drainer starts.
async fn accepting(
    wait: WaitForConnections,
    acceptor: TestAcceptor,
) -> (SocketAddr, Drainer, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("addr");
    let (drainer, drain) = Drain::new();
    let accepting = tokio::spawn(accept(listener, drain, wait, acceptor));
    (address, drainer, accepting)
}

/// Everything `client` is sent until the connection closes.
async fn read_whole(mut client: impl AsyncRead + Unpin) -> Vec<u8> {
    let mut answer = Vec::new();
    client.read_to_end(&mut answer).await.expect("read");
    answer
}

#[tokio::test(start_paused = true)]
async fn accept_drops_refused_connections_and_keeps_listening() {
    let _clock = HeldClock::hold();
    let acceptor = TestAcceptor::new(AdmissionMode::Refuse);
    let mode = Arc::clone(&acceptor.mode);
    let (address, drainer, accepting) = accepting(WaitForConnections::UntilClosed, acceptor).await;

    let refused = TcpStream::connect(address).await.expect("connect");
    assert_eq!(read_whole(refused).await, b"");

    *mode.lock().unwrap_or_else(PoisonError::into_inner) = AdmissionMode::Admit;
    let admitted = TcpStream::connect(address).await.expect("connect");
    assert_eq!(read_whole(admitted).await, b"ok");

    drainer.start();
    accepting.await.expect("accept finished");
}

#[tokio::test(start_paused = true)]
async fn accept_until_closed_waits_for_spawned_connections_on_drain() {
    static PARKED: StalledFutureCount = StalledFutureCount::new();

    let _clock = HeldClock::hold();
    let hold = Arc::new(Notify::new());
    let acceptor = TestAcceptor {
        hold: Some(Arc::clone(&hold)),
        park: Some(Park {
            before: 2,
            waiting: &PARKED,
            polls: Arc::default(),
        }),
        ..TestAcceptor::new(AdmissionMode::Admit)
    };
    let served = Arc::clone(&acceptor.served);
    let served_mark = served.mark();
    let (address, drainer, accepting) = accepting(WaitForConnections::UntilClosed, acceptor).await;

    let active = TcpStream::connect(address).await.expect("connect");
    served_mark
        .passed(Times(1), "active connection serving")
        .await;
    until("accept parked before next connection", || {
        PARKED.waiting_now() == WaitingFutures(1)
    })
    .await;

    drainer.start();
    until("accept left intake loop on drain", || {
        PARKED.waiting_now() == WaitingFutures(0)
    })
    .await;
    assert!(!accepting.is_finished(), "waiting for active connection");
    assert!(
        TcpStream::connect(address).await.is_err(),
        "listener dropped before active connections finish"
    );

    hold.notify_one();
    assert_eq!(read_whole(active).await, b"ok");
    accepting.await.expect("accept finished");
}

#[tokio::test(start_paused = true)]
async fn accept_detached_returns_while_spawned_connections_continue() {
    let _clock = HeldClock::hold();
    let hold = Arc::new(Notify::new());
    let acceptor = TestAcceptor {
        hold: Some(Arc::clone(&hold)),
        ..TestAcceptor::new(AdmissionMode::Admit)
    };
    let mode = Arc::clone(&acceptor.mode);
    let served = Arc::clone(&acceptor.served);
    let served_mark = served.mark();
    let (address, _drainer, accepting) = accepting(WaitForConnections::Detached, acceptor).await;

    let detached = TcpStream::connect(address).await.expect("connect");
    served_mark
        .passed(Times(1), "detached connection serving")
        .await;

    *mode.lock().unwrap_or_else(PoisonError::into_inner) = AdmissionMode::Stop;
    let _breaker = TcpStream::connect(address).await.expect("break");
    accepting.await.expect("detached loop returned");

    hold.notify_one();
    assert_eq!(read_whole(detached).await, b"ok");
}

#[tokio::test(start_paused = true)]
async fn accept_until_closed_reaps_finished_connections_while_idle() {
    static PARKED: StalledFutureCount = StalledFutureCount::new();

    let _clock = HeldClock::hold();
    let hold = Arc::new(Notify::new());
    let parked_polls = Arc::new(PassCount::new());
    let acceptor = TestAcceptor {
        hold: Some(Arc::clone(&hold)),
        park: Some(Park {
            before: 3,
            waiting: &PARKED,
            polls: Arc::clone(&parked_polls),
        }),
        ..TestAcceptor::new(AdmissionMode::Admit)
    };
    let before_calls = Arc::clone(&acceptor.before_calls);
    let served = Arc::clone(&acceptor.served);
    let served_mark = served.mark();
    let parked_mark = parked_polls.mark();
    let (address, drainer, accepting) = accepting(WaitForConnections::UntilClosed, acceptor).await;

    let first = TcpStream::connect(address).await.expect("connect first");
    served_mark.passed(Times(1), "first admitted").await;
    let second = TcpStream::connect(address).await.expect("connect second");
    served_mark.passed(Times(2), "second admitted").await;
    parked_mark
        .passed(Times(1), "accept parked before the third")
        .await;

    // The accept loop polls its parked `before_accept` again only after
    // `join_next` hands it a finished connection.
    for (client, polls) in [(first, Times(2)), (second, Times(3))] {
        hold.notify_one();
        assert_eq!(read_whole(client).await, b"ok");
        parked_mark
            .passed(polls, "finished task reaped while idle")
            .await;
        assert_eq!(
            before_calls.load(Ordering::SeqCst),
            3,
            "reaping did not restart before_accept"
        );
    }

    drainer.start();
    accepting.await.expect("accept finished");
}

#[tokio::test(start_paused = true)]
async fn accept_retries_after_a_transient_listener_error() {
    let _clock = HeldClock::hold();
    let raw = rustix::net::socket_with(
        rustix::net::AddressFamily::INET,
        rustix::net::SocketType::STREAM,
        rustix::net::SocketFlags::CLOEXEC | rustix::net::SocketFlags::NONBLOCK,
        None,
    )
    .expect("socket");
    let unlistened = TcpListener::from_std(std::net::TcpListener::from(raw)).expect("listener");
    let (drainer, drain) = Drain::new();
    let failures = crate::serve::ACCEPT_FAILURES.mark();

    let retrying = tokio::spawn(accept(
        unlistened,
        drain,
        WaitForConnections::UntilClosed,
        TestAcceptor::new(AdmissionMode::Admit),
    ));

    failures.passed(Times(1), "initial accept error").await;
    tokio::time::advance(crate::conf::ACCEPT_RETRY).await;
    failures
        .passed(Times(2), "retried accept after backoff")
        .await;
    drainer.start();
    retrying.await.expect("stopped after retry");
}

/// What may end a connection [`drive`] drives, beside its client.
struct Endings<Cancel, Stop> {
    drain: Drain,
    cancel: Cancel,
    stop: Stop,
}

fn no_endings() -> Endings<Pending<()>, Pending<()>> {
    Endings {
        drain: Drain::new().1,
        cancel: pending(),
        stop: pending(),
    }
}

fn drive<C, Cancel, Stop>(
    connection: C,
    first: Arc<FirstRequest>,
    endings: Endings<Cancel, Stop>,
) -> JoinHandle<HttpOutcome<Stop::Output>>
where
    C: HttpConnection + Send + 'static,
    Cancel: Future<Output = ()> + Send + 'static,
    Stop: Future<Output: Send> + Send + 'static,
{
    tokio::spawn(async move {
        drive_http(DriveHttpArgs {
            connection,
            first: &first,
            first_request_timeout: HANDSHAKE,
            cancel: endings.cancel,
            drain: &endings.drain,
            stop: endings.stop,
        })
        .await
    })
}

/// Drives a connection whose requests `handler` answers, and returns its
/// client's end.
fn drive_answering<Answer, Cancel, Stop>(
    protocol: Protocol,
    handler: impl Fn(&FirstRequest) -> Answer + Send + 'static,
    endings: Endings<Cancel, Stop>,
) -> (DuplexStream, JoinHandle<HttpOutcome<Stop::Output>>)
where
    Answer: Future<Output = Response<Full<Bytes>>> + Send + 'static,
    Cancel: Future<Output = ()> + Send + 'static,
    Stop: Future<Output: Send> + Send + 'static,
{
    let (client_io, server_io) = tokio::io::duplex(16 * 1024);
    let io = TokioIo::new(server_io);
    let first = Arc::new(FirstRequest::new());
    let service = service_fn({
        let first = Arc::clone(&first);
        move |_request: Request<Incoming>| {
            let answer = handler(&first);
            async move { Ok::<_, Infallible>(answer.await) }
        }
    });
    let driving = match protocol {
        Protocol::Http1 => {
            let connection = http1::Builder::new()
                .timer(TokioTimer::new())
                .serve_connection(io, service);
            drive(connection, first, endings)
        }
        Protocol::Http2 => {
            let connection = http2::Builder::new(TokioExecutor::new())
                .timer(TokioTimer::new())
                .serve_connection(io, service);
            drive(connection, first, endings)
        }
    };
    (client_io, driving)
}

/// Decides `after` on the first request, and answers every one at once.
fn deciding(after: AfterFirstRequest) -> impl Fn(&FirstRequest) -> Ready<Response<Full<Bytes>>> {
    move |first| {
        first.decide(after);
        ready(Response::new(Full::new(Bytes::from_static(b"ok"))))
    }
}

const SERVE: AfterFirstRequest = AfterFirstRequest::Serve { grace: GRACE };

async fn http1_client(io: DuplexStream) -> client1::SendRequest<Empty<Bytes>> {
    let (sender, connection) = client1::handshake(TokioIo::new(io)).await.expect("h1");
    tokio::spawn(connection.with_upgrades());
    sender
}

async fn http2_client(io: DuplexStream) -> client2::SendRequest<Empty<Bytes>> {
    let (sender, connection) = client2::handshake(TokioExecutor::new(), TokioIo::new(io))
        .await
        .expect("h2");
    tokio::spawn(connection);
    sender
}

fn get() -> Request<Empty<Bytes>> {
    Request::get("http://localhost/")
        .body(Empty::new())
        .expect("request")
}

#[tokio::test(start_paused = true)]
async fn drive_http_times_out_an_idle_http2_preface_before_first_request() {
    let _clock = HeldClock::hold();
    let mut due_mark = FIRST_REQUESTS_DUE.mark();
    let (client_io, driving) = drive_answering(Protocol::Http2, deciding(SERVE), no_endings());
    let _idle = http2_client(client_io).await;
    advance_to(due_mark.next("first request due").await).await;
    assert_eq!(
        driving.await.expect("task"),
        HttpOutcome::FirstRequestTimeout
    );
}

#[tokio::test(start_paused = true)]
async fn drive_http_cancels_before_the_first_request_arrives() {
    let _clock = HeldClock::hold();
    let mut due_mark = FIRST_REQUESTS_DUE.mark();
    let (cancel_tx, cancel_rx) = oneshot::channel::<()>();
    let endings = Endings {
        drain: Drain::new().1,
        cancel: async {
            let _ = cancel_rx.await;
        },
        stop: pending::<()>(),
    };
    let (_client_io, driving) = drive_answering(Protocol::Http1, deciding(SERVE), endings);
    let _ = due_mark.next("waiting for first request").await;
    let _ = cancel_tx.send(());
    assert_eq!(
        driving.await.expect("task"),
        HttpOutcome::CancelledBeforeFirstRequest
    );
}

#[tokio::test(start_paused = true)]
async fn drive_http_reports_a_close_before_the_first_request_clean_or_on_invalid_bytes() {
    let _clock = HeldClock::hold();
    for sent in [&b""[..], b"NOT HTTP\r\n\r\n"] {
        let (mut client_io, driving) =
            drive_answering(Protocol::Http1, deciding(SERVE), no_endings());
        client_io.write_all(sent).await.expect("write");
        drop(client_io);
        assert_eq!(
            driving.await.expect("task"),
            HttpOutcome::ClosedBeforeFirstRequest,
            "{sent:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn drive_http_classifies_connections_that_finish_with_first_request() {
    let _clock = HeldClock::hold();
    for (decision, expected) in [
        (
            AfterFirstRequest::Abort,
            HttpOutcome::CancelledBeforeFirstRequest,
        ),
        (
            AfterFirstRequest::Close { grace: GRACE },
            HttpOutcome::Refused,
        ),
        (
            AfterFirstRequest::Upgrade { timeout: GRACE },
            HttpOutcome::Upgraded,
        ),
        (SERVE, HttpOutcome::Closed),
    ] {
        let (mut client_io, driving) =
            drive_answering(Protocol::Http1, deciding(decision), no_endings());
        client_io
            .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .expect("write one-shot request");
        assert_eq!(driving.await.expect("task"), expected);
        let response = read_whole(client_io).await;
        assert!(
            response.starts_with(b"HTTP/1.1 200 OK\r\n"),
            "{}",
            String::from_utf8_lossy(&response)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn drive_http_reports_closed_when_a_served_client_sends_invalid_bytes_or_disconnects() {
    let _clock = HeldClock::hold();
    for follow_up in [Some(&b"NOT HTTP\r\n\r\n"[..]), None] {
        let (mut client_io, driving) =
            drive_answering(Protocol::Http1, deciding(SERVE), no_endings());
        client_io
            .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .expect("first request");
        let mut buf = [0_u8; 256];
        let n = client_io.read(&mut buf).await.expect("first response");
        assert!(
            buf[..n].starts_with(b"HTTP/1.1 200 OK\r\n"),
            "{follow_up:?}"
        );

        let _still_open = if let Some(malformed) = follow_up {
            client_io.write_all(malformed).await.expect("follow-up");
            Some(client_io)
        } else {
            drop(client_io);
            None
        };
        assert_eq!(
            driving.await.expect("task"),
            HttpOutcome::Closed,
            "{follow_up:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn drive_http_finishes_refusal_response_and_closes_within_grace() {
    let _clock = HeldClock::hold();
    let refuse = |first: &FirstRequest| {
        first.decide(AfterFirstRequest::Close { grace: GRACE });
        // A second decision on the same FirstRequest is ignored.
        first.decide(SERVE);
        ready(
            Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .body(Full::new(Bytes::from_static(b"refused")))
                .expect("response"),
        )
    };
    let (client_io, driving) = drive_answering(Protocol::Http1, refuse, no_endings());
    let mut client = http1_client(client_io).await;
    let response = client
        .send_request(get())
        .await
        .expect("refusal response delivered");
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(driving.await.expect("task"), HttpOutcome::Refused);
}

#[tokio::test(start_paused = true)]
async fn drive_http_aborts_immediately_when_first_request_decides_abort() {
    let _clock = HeldClock::hold();
    let never_answering = |first: &FirstRequest| {
        first.decide(AfterFirstRequest::Abort);
        pending()
    };
    let (client_io, driving) = drive_answering(Protocol::Http1, never_answering, no_endings());
    let mut client = http1_client(client_io).await;
    assert!(
        client.send_request(get()).await.is_err(),
        "aborted connection drops without reply"
    );
    assert_eq!(
        driving.await.expect("task"),
        HttpOutcome::CancelledBeforeFirstRequest
    );
}

/// Counts `graceful_shutdown` calls, as hyper answers a 101 alike after one.
struct CountingShutdowns<C> {
    connection: Pin<Box<C>>,
    graceful_shutdowns: Arc<AtomicUsize>,
}

impl<C: HttpConnection> Future for CountingShutdowns<C> {
    type Output = hyper::Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.connection.as_mut().poll(cx)
    }
}

impl<C: HttpConnection> HttpConnection for CountingShutdowns<C> {
    fn graceful_shutdown(mut self: Pin<&mut Self>) {
        self.graceful_shutdowns.fetch_add(1, Ordering::SeqCst);
        self.connection.as_mut().graceful_shutdown();
    }
}

#[tokio::test(start_paused = true)]
async fn drive_http_drives_an_upgraded_connection_without_graceful_close() {
    let _clock = HeldClock::hold();
    let (client_io, server_io) = tokio::io::duplex(8192);
    let first = Arc::new(FirstRequest::new());
    let first_svc = Arc::clone(&first);
    let hold_response = Arc::new(Notify::new());
    let hold_svc = Arc::clone(&hold_response);
    let entered = Arc::new(PassCount::new());
    let entered_svc = Arc::clone(&entered);
    let entered_mark = entered.mark();

    let connection = http1::Builder::new()
        .timer(TokioTimer::new())
        .serve_connection(
            TokioIo::new(server_io),
            service_fn(move |req: Request<Incoming>| {
                first_svc.decide(AfterFirstRequest::Upgrade { timeout: GRACE });
                entered_svc.record();
                let hold_svc = Arc::clone(&hold_svc);
                async move {
                    hold_svc.notified().await;
                    tokio::spawn(async move {
                        let upgraded = hyper::upgrade::on(req).await.expect("server upgrade");
                        let mut stream = TokioIo::new(upgraded);
                        let mut asked = [0; 4];
                        stream.read_exact(&mut asked).await.expect("server read");
                        assert_eq!(&asked, b"ping");
                        stream.write_all(b"pong").await.expect("server write");
                    });
                    let response = Response::builder()
                        .status(StatusCode::SWITCHING_PROTOCOLS)
                        .header(CONNECTION, "upgrade")
                        .header(UPGRADE, "echo")
                        .body(Empty::<Bytes>::new())
                        .expect("response");
                    Ok::<_, Infallible>(response)
                }
            }),
        )
        .with_upgrades();
    let graceful_shutdowns = Arc::new(AtomicUsize::new(0));
    let connection = CountingShutdowns {
        connection: Box::pin(connection),
        graceful_shutdowns: Arc::clone(&graceful_shutdowns),
    };
    let driving = drive(connection, first, no_endings());
    let mut client = http1_client(client_io).await;
    let upgrading = tokio::spawn(async move {
        let mut request = get();
        request
            .headers_mut()
            .insert(CONNECTION, HeaderValue::from_static("upgrade"));
        request
            .headers_mut()
            .insert(UPGRADE, HeaderValue::from_static("echo"));
        client
            .send_request(request)
            .await
            .expect("upgrade response")
    });
    entered_mark
        .passed(Times(1), "upgrade handler entered")
        .await;
    hold_response.notify_waiters();
    let response = upgrading.await.expect("client");
    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
    let upgraded = hyper::upgrade::on(response).await.expect("client upgrade");
    let mut stream = TokioIo::new(upgraded);
    stream.write_all(b"ping").await.expect("client write");
    let mut answer = [0; 4];
    stream.read_exact(&mut answer).await.expect("client read");
    assert_eq!(&answer, b"pong");
    assert_eq!(driving.await.expect("task"), HttpOutcome::Upgraded);
    assert_eq!(graceful_shutdowns.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn drive_http_answers_a_first_request_when_drain_already_started() {
    let _clock = HeldClock::hold();
    let (drainer, drain) = Drain::new();
    drainer.start();
    let endings = Endings {
        drain,
        ..no_endings()
    };
    let (client_io, driving) = drive_answering(Protocol::Http1, deciding(SERVE), endings);
    let mut client = http1_client(client_io).await;
    let response = client
        .send_request(get())
        .await
        .expect("answered despite pre-started drain");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(driving.await.expect("task"), HttpOutcome::Drained);
}

/// A connection the drain finds before its first request, as one that came as
/// it started, still has that request answered.
#[tokio::test(start_paused = true)]
async fn drive_http_answers_the_first_request_of_a_connection_waiting_as_a_drain_starts() {
    let _clock = HeldClock::hold();
    let (drainer, drain) = Drain::new();
    let endings = || Endings {
        drain: drain.clone(),
        ..no_endings()
    };
    let mut set = FIRST_REQUESTS_DUE.mark();
    let (h1_io, h1_driving) = drive_answering(Protocol::Http1, deciding(SERVE), endings());
    let (h2_io, h2_driving) = drive_answering(Protocol::Http2, deciding(SERVE), endings());
    for _ in 0..2 {
        set.next("the connection waits for its first request").await;
    }
    let (mut h1, mut h2) = tokio::join!(http1_client(h1_io), http2_client(h2_io));
    drainer.start();
    // The drivers the drain woke run before the requests go.
    tokio::task::yield_now().await;
    let (h1, h2) = tokio::join!(h1.send_request(get()), h2.send_request(get()));
    for answer in [h1, h2] {
        assert_eq!(answer.expect("a response").status(), StatusCode::OK);
    }
    for driving in [h1_driving, h2_driving] {
        assert_eq!(driving.await.expect("task"), HttpOutcome::Drained);
    }
}

#[tokio::test(start_paused = true)]
async fn drive_http_drains_an_in_flight_first_request_within_grace() {
    static WAITING_IN_SERVE: StalledFutureCount = StalledFutureCount::new();

    let _clock = HeldClock::hold();
    let (drainer, drain) = Drain::new();
    let release = Arc::new(Notify::new());
    let held = {
        let release = Arc::clone(&release);
        move |first: &FirstRequest| {
            let answer = deciding(SERVE)(first);
            let release = Arc::clone(&release);
            async move {
                release.notified().await;
                answer.await
            }
        }
    };
    let endings = Endings {
        drain,
        cancel: pending(),
        stop: WAITING_IN_SERVE.watch(pending::<()>()),
    };
    let (client_io, driving) = drive_answering(Protocol::Http1, held, endings);
    let mut client = http1_client(client_io).await;
    let request = tokio::spawn(async move {
        client
            .send_request(get())
            .await
            .expect("in-flight request completed during drain")
    });

    until("first request suspended in Serve", || {
        WAITING_IN_SERVE.waiting_now() == WaitingFutures(1)
    })
    .await;

    drainer.start();
    until("drain entered graceful_close", || {
        WAITING_IN_SERVE.waiting_now() == WaitingFutures(0)
    })
    .await;
    assert!(!driving.is_finished(), "waiting for suspended handler");

    release.notify_waiters();
    let response = request.await.expect("client task");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(driving.await.expect("task"), HttpOutcome::Drained);
}

/// Sends a connection its first request, which the handler decides `after` on
/// and never answers, and waits until the handler is stuck.
async fn stuck_in_its_handler(
    after: AfterFirstRequest,
    handlers: &'static StalledFutureCount,
    drain: Drain,
) -> (
    JoinHandle<hyper::Result<Response<Incoming>>>,
    JoinHandle<HttpOutcome<()>>,
) {
    let never_answering = move |first: &FirstRequest| {
        first.decide(after);
        handlers.watch(pending())
    };
    let endings = Endings {
        drain,
        ..no_endings()
    };
    let (client_io, driving) = drive_answering(Protocol::Http1, never_answering, endings);
    let mut client = http1_client(client_io).await;
    let request = tokio::spawn(async move { client.send_request(get()).await });
    until("the handler is stuck", || {
        handlers.waiting_now() == WaitingFutures(1)
    })
    .await;
    (request, driving)
}

// The clock isn't held in the two tests below: with no real socket, tokio moves
// it to the next deadline exactly when every task is stuck.

#[tokio::test(start_paused = true)]
async fn drive_http_cuts_off_a_stuck_handler_once_the_drain_grace_ends() {
    static HANDLERS: StalledFutureCount = StalledFutureCount::new();

    let (drainer, drain) = Drain::new();
    let (request, driving) = stuck_in_its_handler(SERVE, &HANDLERS, drain).await;
    let drain_started = Instant::now();
    drainer.start();
    let outcome = timeout(GRACE * 2, driving).await.expect("cut off");
    assert_eq!(outcome.expect("task"), HttpOutcome::Drained);
    assert_eq!(drain_started.elapsed(), GRACE);
    assert_eq!(HANDLERS.waiting_now(), WaitingFutures(0));
    assert!(request.await.expect("client").is_err(), "never answered");
}

// The timeout covers the wait for the handler's answer, not the upgraded
// connection, which hyper hands over once answered.
#[tokio::test(start_paused = true)]
async fn drive_http_cuts_off_an_upgrade_never_answered_once_its_timeout_ends() {
    static HANDLERS: StalledFutureCount = StalledFutureCount::new();

    let upgrade = AfterFirstRequest::Upgrade { timeout: GRACE };
    let (request, driving) = stuck_in_its_handler(upgrade, &HANDLERS, Drain::new().1).await;
    let upgrade_started = Instant::now();
    let outcome = timeout(GRACE * 2, driving).await.expect("cut off");
    assert_eq!(outcome.expect("task"), HttpOutcome::Upgraded);
    assert_eq!(upgrade_started.elapsed(), GRACE);
    assert_eq!(HANDLERS.waiting_now(), WaitingFutures(0));
    assert!(request.await.expect("client").is_err(), "never answered");
}

#[tokio::test(start_paused = true)]
async fn drive_http_stops_an_active_connection_with_the_stop_reason() {
    let _clock = HeldClock::hold();
    let (stop_tx, stop_rx) = oneshot::channel::<&'static str>();
    let (client_io, server_io) = tokio::io::duplex(8192);
    let first = Arc::new(FirstRequest::new());
    let answer = deciding(SERVE);
    // Upgradeable, whose graceful shutdown is an implementation of its own.
    let connection = http1::Builder::new()
        .timer(TokioTimer::new())
        .serve_connection(
            TokioIo::new(server_io),
            service_fn({
                let first = Arc::clone(&first);
                move |_request: Request<Incoming>| {
                    let answer = answer(&first);
                    async move { Ok::<_, Infallible>(answer.await) }
                }
            }),
        )
        .with_upgrades();
    let endings = Endings {
        drain: Drain::new().1,
        cancel: pending(),
        stop: async { stop_rx.await.expect("a reason") },
    };
    let driving = drive(connection, first, endings);
    let mut client = http1_client(client_io).await;
    let _ = client.send_request(get()).await.expect("response");
    let _ = stop_tx.send("lifetime");
    assert_eq!(
        driving.await.expect("task"),
        HttpOutcome::Stopped("lifetime")
    );
}

#[tokio::test(start_paused = true)]
async fn drive_http_drains_an_active_http2_connection() {
    let _clock = HeldClock::hold();
    let (drainer, drain) = Drain::new();
    let endings = Endings {
        drain,
        ..no_endings()
    };
    let (client_io, driving) = drive_answering(Protocol::Http2, deciding(SERVE), endings);
    let mut client = http2_client(client_io).await;
    let _ = client.send_request(get()).await.expect("response");
    drainer.start();
    assert_eq!(driving.await.expect("task"), HttpOutcome::Drained);
}
