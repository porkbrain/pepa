//! Many connections at once on several threads, each ending its own way,
//! with the server closing every connection at some point among them. Not a
//! model checker: loom and shuttle can't model tokio's timers, hyper or
//! rustls, where the races are. What must hold is that every slot comes
//! back and nothing panics.
//!
//! The tests on several threads run on real time, as [`super`] says.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, PoisonError};
use std::time::Duration;

use futures_util::StreamExt;
use hyper::{Request, StatusCode};
use pepa_lifecycle::CloseReason;
use pepa_primitives::Limit;
use pepa_test_signals::{PassCount, Times};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::harness::{
    Asked, HOST, Setup, TestServer, TokenIs, bearer, tcp, tcp_from, tls, tls_over, token,
    token_that, upgrade_over,
};
use super::http_client::{BOTH, Http, Sender, as_caller, navigation, read_answer, with_token};
use super::pages_and_routes::{PAGE, TestPages, Uploads};
use crate::conf::{HTTP_IDLE, HTTP_PER_CALLER};
use crate::testing::{ANSWERS_STARTED, IDLE_CHECKS, STATUSES_ANSWERED};

static PANICS: AtomicUsize = AtomicUsize::new(0);

/// Counts panics in any task, which tokio would otherwise only log. Each
/// test runs in a process of its own.
fn count_panics() {
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        PANICS.fetch_add(1, Ordering::SeqCst);
        previous(info);
    }));
}

/// Clients done, whichever way they went.
static CLIENTS_DONE: PassCount = PassCount::new();

/// One of the ways a client goes, by its number.
async fn client(server: SocketAddr, n: usize) {
    go(server, n).await;
    CLIENTS_DONE.record();
}

async fn go(server: SocketAddr, n: usize) {
    let caller = u32::try_from(n % 7).unwrap_or(0) + 1;
    match n % 9 {
        0 => {
            let mut http = Http::h1(tcp(server).await).await;
            let _ = http.try_send(as_caller(navigation("/"), caller)).await;
        }
        1 => {
            let mut http = Http::h2(tcp(server).await).await;
            for path in ["/", "/app.js", "/favicon.ico"] {
                let _ = http.try_send(as_caller(Request::get(path), caller)).await;
            }
        }
        2 => {
            let mut http = Http::h2(tcp(server).await).await;
            let _ = http.try_send(navigation("/")).await;
        }
        3 => {
            let mut http = Http::h1(tcp(server).await).await;
            let expired = token_that(TokenIs::Expired, 1);
            let _ = http.try_send(with_token(Request::get("/"), &expired)).await;
        }
        4 => {
            let mut http = Http::h2(tcp(server).await).await;
            let elsewhere = token_that(TokenIs::ForOtherService, 1);
            let _ = http
                .try_send(with_token(Request::get("/"), &elsewhere))
                .await;
        }
        5 => {
            // Gone after the TLS handshake.
            drop(Http::h1(tcp(server).await).await);
        }
        6 => {
            // Gone halfway through its first request's head.
            if let Ok(mut stream) = tls_over(tcp(server).await).await {
                let _ = stream.write_all(b"GET / HTTP/1.1\r\nHost: ser").await;
            }
        }
        7 => {
            // Gone after its first message.
            let token = token(caller);
            let asked = Asked::with_token(&token);
            if let Ok(mut socket) = upgrade_over(tcp(server).await, asked).await {
                let _ = socket.next().await;
            }
        }
        _ => {
            if let Ok(mut socket) = upgrade_over(tcp(server).await, Asked::default()).await {
                let _ = socket.next().await;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_slot_comes_back_however_connections_end() {
    count_panics();
    for round in 0..3 {
        let server = Setup {
            max_handshakes: Limit::new(8),
            max_connections: Limit::new(64),
            surface: Arc::new(TestPages),
            ..Setup::on_several_threads()
        }
        .start();
        server.push_service(0);
        let done = CLIENTS_DONE.mark();
        let clients: Vec<_> = (0..150)
            .map(|n| tokio::spawn(client(server.address, n + round)))
            .collect();
        // Among the clients, as a handoff would, later each round.
        done.passed(Times(20 * round), "so many clients done").await;
        server.clients.close_all(CloseReason::Handoff);
        for client in clients {
            client.await.expect("a client that didn't panic");
        }
        server.clients.closed().await;
        assert_eq!(
            server.clients.http_connection_count().get(),
            0,
            "round {round}"
        );
        assert_eq!(server.clients.connection_count().get(), 0, "round {round}");
        // Every handshake slot is back: as many TLS handshakes at once as
        // there are slots all finish.
        let handshakes = (0..8).map(|_| async { Http::h1(tcp(server.address).await).await });
        futures_util::future::join_all(handshakes).await;
    }
    assert_eq!(PANICS.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_gets_exactly_their_share_of_http_connections_at_once() {
    let server = Setup {
        max_handshakes: Limit::new(3 * HTTP_PER_CALLER.get()),
        surface: Arc::new(TestPages),
        ..Setup::on_several_threads()
    }
    .start();
    let mut connections = Vec::new();
    for n in 0..3 * HTTP_PER_CALLER.get() {
        // From three addresses, as each holds only so many handshake slots.
        let from = Ipv4Addr::new(127, 0, 0, u8::try_from(1 + n % 3).expect("small"));
        let stream = tcp_from(server.address, from).await;
        connections.push(Http::over(BOTH[n % 2], stream).await);
    }
    // Every first request at once.
    let barrier = Arc::new(Barrier::new(connections.len()));
    let asked: Vec<_> = connections
        .into_iter()
        .map(|mut http| {
            let barrier = Arc::clone(&barrier);
            tokio::spawn(async move {
                tokio::task::spawn_blocking(move || barrier.wait())
                    .await
                    .expect("the barrier");
                let (answer, _) = http.send(as_caller(Request::get("/"), 1)).await;
                (answer.status, http)
            })
        })
        .collect();
    let mut kept = Vec::new();
    let mut statuses = Vec::new();
    for asked in asked {
        let (status, http) = asked.await.expect("a client");
        statuses.push(status);
        kept.push(http);
    }
    let counted = |status| statuses.iter().filter(|&&s| s == status).count();
    assert_eq!(
        (
            counted(StatusCode::OK),
            counted(StatusCode::SERVICE_UNAVAILABLE)
        ),
        (HTTP_PER_CALLER.get(), 2 * HTTP_PER_CALLER.get())
    );
    assert_eq!(
        server.clients.http_connection_count().get(),
        HTTP_PER_CALLER.get()
    );
    drop(kept);
    server.http_connections_become(0).await;
    // Their share is theirs again.
    let mut again = Http::h2(tcp(server.address).await).await;
    let (answer, _) = again.send(as_caller(Request::get("/"), 1)).await;
    assert_eq!(answer.status, StatusCode::OK);
}

/// What the server answered HTTP requests with so far.
fn said_so_far() -> Vec<StatusCode> {
    STATUSES_ANSWERED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_streams_decide_once_whose_a_connection_is() {
    count_panics();
    let server = Setup {
        surface: Arc::new(TestPages),
        ..Setup::on_several_threads()
    }
    .start();
    for round in 0..50 {
        let said_before = said_so_far().len();
        let mut connection = Http::h2(tcp(server.address).await).await;
        let Sender::H2(sender) = &connection.sender else {
            unreachable!("h2 gives HTTP/2");
        };
        let streams: Vec<_> = (0..32)
            .map(|n| {
                let mut sender = sender.clone();
                let get = |path: &str| Request::get(format!("https://{HOST}{path}"));
                let request = match (n + round) % 4 {
                    0 => as_caller(get("/"), 1),
                    1 => as_caller(get("/"), 2),
                    2 => get("/app.js"),
                    _ => get("/favicon.ico"),
                };
                let request = request.body(String::new()).expect("a request");
                tokio::spawn(async move {
                    sender
                        .send_request(request)
                        .await
                        .ok()
                        .map(|response| response.status())
                })
            })
            .collect();
        let heard = connection.statuses(streams).await;
        // The server answers the stream that decides the connection, and a
        // stream may be refused once a refused connection closes. The
        // caller it wasn't decided for is misdirected, which only that
        // refusal answers.
        let said = said_so_far()[said_before..].to_vec();
        assert!(!said.is_empty(), "round {round} answered nothing");
        for status in &said {
            assert!(
                [
                    StatusCode::OK,
                    StatusCode::UNAUTHORIZED,
                    StatusCode::MISDIRECTED_REQUEST
                ]
                .contains(status),
                "{status}"
            );
        }
        let page_for = |caller: usize| {
            let theirs = heard.iter().enumerate();
            theirs
                .filter(|(n, _)| (n + round) % 4 == caller - 1)
                .any(|(_, status)| *status == Some(StatusCode::OK))
        };
        assert!(
            !(page_for(1) && page_for(2)),
            "round {round} answered two callers their pages"
        );
        for status in heard.iter().flatten() {
            let heard_times = heard.iter().flatten().filter(|&h| h == status).count();
            let said_times = said.iter().filter(|&s| s == status).count();
            assert!(
                heard_times <= said_times,
                "round {round} heard {status} more often than the server said it"
            );
        }
        assert!(
            server.clients.http_connection_count().get() <= 1,
            "round {round}"
        );
        drop(connection);
        server.http_connections_become(0).await;
    }
    assert_eq!(PANICS.load(Ordering::SeqCst), 0);
}

/// A request a caller keeps open past the idle deadline holds the
/// connection, and the server waits for it rather than checking again and
/// again.
#[tokio::test(start_paused = true)]
async fn a_request_in_flight_keeps_a_connection_without_a_spin() {
    let server = Setup {
        surface: Arc::new(TestPages),
        routes: Arc::new(Uploads),
        ..Setup::default()
    }
    .start();
    let mut stream = tls(server.address).await;
    let head = |request: &str| {
        format!(
            "{request} HTTP/1.1\r\nHost: {HOST}\r\nAuthorization: {}\r\n",
            bearer(&token(1))
        )
    };
    let page = format!("{}\r\n", head("GET /"));
    stream.write_all(page.as_bytes()).await.expect("sent");
    server.http_connections_become(1).await;
    // Answered, so the idle deadline counts from now.
    let answer = read_answer(&mut stream, PAGE).await;
    assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
    // The upload starts just before the idle deadline and runs past it.
    tokio::time::advance(HTTP_IDLE.saturating_sub(Duration::from_secs(2))).await;
    let upload = format!("{}Content-Length: 2\r\n\r\n[", head("POST /upload"));
    let answers = ANSWERS_STARTED.mark();
    stream.write_all(upload.as_bytes()).await.expect("sent");
    // Before time moves on.
    answers.passed(Times(1), "the upload's head read").await;
    let checks = IDLE_CHECKS.mark();
    // Past the idle deadline armed before the upload: the check wakes once,
    // finds the upload in flight and waits for its answer.
    tokio::time::advance(Duration::from_secs(9)).await;
    checks.passed(Times(1), "the idle deadline checked").await;
    stream.write_all(b"]").await.expect("sent");
    let answer = read_answer(&mut stream, "uploaded").await;
    assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
    assert!(!answer.contains("connection: close"), "{answer}");
    // The answer starts another idle wait, which nothing holds up.
    checks.passed(Times(2), "idle again").await;
    tokio::time::advance(HTTP_IDLE).await;
    server.http_connections_become(0).await;
    // The connection's task polls its idle check before it reads the rest of
    // the upload, so a spin would have checked more often by then.
    assert_eq!(checks.since(), Times(3), "the idle check spun");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_asked_for_as_the_server_closes_is_still_answered() {
    for round in 0..100 {
        let server = Setup {
            surface: Arc::new(TestPages),
            ..Setup::on_several_threads()
        }
        .start();
        let mut http = Http::h1(tcp(server.address).await).await;
        let clients = Arc::clone(&server.clients);
        let closing = tokio::spawn(async move {
            for _ in 0..round % 5 {
                tokio::task::yield_now().await;
            }
            clients.close_all(CloseReason::Handoff);
        });
        let (page, body) = http.send(as_caller(navigation("/"), 1)).await;
        assert_eq!(page.status, StatusCode::OK, "round {round}");
        assert_eq!(body, PAGE);
        closing.await.expect("closed");
        http.closed().await;
        server.clients.closed().await;
        assert_eq!(server.clients.http_connection_count().get(), 0);
    }
}

/// On a held clock, so a slot freed only once a timeout ran out would still
/// be taken.
#[tokio::test(start_paused = true)]
async fn an_upgrade_without_its_key_frees_the_slot_at_once() {
    let server = TestServer::start();
    let mut stream = tls(server.address).await;
    let head = format!(
        "GET / HTTP/1.1\r\nHost: {HOST}\r\nUpgrade: websocket\r\nConnection: upgrade\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await.expect("sent");
    let answer = read_answer(&mut stream, "Not a WebSocket handshake.").await;
    assert!(answer.starts_with("HTTP/1.1 400 "), "{answer}");
    // Its handshake takes many turns, in which the server closes the first.
    let _other = server.connect(1).await;
    assert_eq!(server.recorded().handshake_slots_in_use, 0);
    // The server closes the connection, with or without TLS's close.
    let read = stream.read(&mut [0; 1]).await;
    assert!(!matches!(read, Ok(n) if n > 0), "{read:?}");
}
