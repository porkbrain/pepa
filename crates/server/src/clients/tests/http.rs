//! Requests that aren't upgrades: whose a connection is, which tokens it
//! takes, where a page load goes that can't be served, and when it ends.

use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt;
use http_body_util::BodyExt;
use hyper::client::conn::http1;
use hyper::header::{ACCEPT, AUTHORIZATION, LOCATION};
use hyper::http::request;
use hyper::{Request, StatusCode};
use hyper_util::rt::TokioIo;
use pepa_frames::Unauthorized;
use pepa_lifecycle::CloseReason;
use pepa_listener::Protocol;
use pepa_listener::testing::{FIRST_REQUESTS_DUE, TLS_DUE};
use pepa_primitives::{CallerId, Limit, Token};
use pepa_test_signals::{Times, advance_to};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::super::*;
use super::harness::{
    Asked, HOST, Setup, TestServer, TokenIs, bearer, seq, tcp, tls, token, token_after, token_that,
    upgrade_over_tls,
};
use super::http_client::{
    BOTH, Http, Sender, as_caller, connection, connection_of, every_connection_of, header,
    length_of, navigation, read, read_answer, with_token,
};
use super::pages_and_routes::{PAGE, SCRIPT, SIGN_IN, TestPages};
use crate::conf::{HTTP_IDLE, HTTP_PER_CALLER};
use crate::standing::CallerStanding::Banned;
use crate::testing::{BANS_CHECKED, IDLE_BREAKS};

/// What an asset is refused with on a connection another caller holds.
const NOT_THEIRS: &str = "This connection belongs to another caller.";

fn with_pages() -> TestServer {
    Setup {
        surface: Arc::new(TestPages),
        ..Setup::default()
    }
    .start()
}

/// A request for the page as a client writes it over HTTP/1.1, with the
/// caller's token.
fn page_request(path: &str, caller: u32) -> String {
    format!(
        "GET {path} HTTP/1.1\r\nHost: {HOST}\r\nAuthorization: {}\r\n",
        bearer(&token(caller))
    )
}

fn script() -> request::Builder {
    Request::get("/app.js")
}

#[tokio::test(start_paused = true)]
async fn a_request_without_a_token_to_a_service_without_pages_is_refused() {
    let server = TestServer::start();
    let mut stream = tls(server.address).await;
    let request = format!("GET / HTTP/1.1\r\nHost: {HOST}\r\n\r\n");
    stream.write_all(request.as_bytes()).await.expect("sent");
    let mut answer = String::new();
    stream
        .read_to_string(&mut answer)
        .await
        .expect("closed after its answer");
    assert!(answer.starts_with("HTTP/1.1 401 "), "{answer}");
    assert_eq!(server.http_ended(1).await, [HttpEnd::Refused]);
}

/// Whether or not the server has closed it by then: it answers a request it
/// still reads as not this connection's.
#[tokio::test(start_paused = true)]
async fn a_connection_refused_at_its_first_request_serves_no_later_one() {
    let server = with_pages();
    for protocol in BOTH {
        let mut http = connection(&server, protocol).await;
        let (answer, _) = http.send(script()).await;
        assert_eq!(answer.status, StatusCode::UNAUTHORIZED, "{protocol:?}");
        let later = http.try_send(as_caller(script(), 1)).await;
        let got_it = later.is_some_and(|(answer, _)| answer.status == StatusCode::OK);
        assert!(!got_it, "{protocol:?}");
        http.closed().await;
    }
}

/// Over HTTP/1.1 alone: hyper's HTTP/2 client may never end a connection
/// whose senders are gone, which is why [`Http`] shuts its socket down
/// instead.
#[tokio::test(start_paused = true)]
async fn a_client_that_ends_its_connection_gracefully_gives_its_slot_back() {
    let server = with_pages();
    let mut stream = tls(server.address).await;
    let page = format!("{}\r\n", page_request("/", 1));
    stream.write_all(page.as_bytes()).await.expect("sent");
    read_answer(&mut stream, PAGE).await;
    assert_eq!(server.clients.http_connection_count().get(), 1);
    stream.shutdown().await.expect("a close_notify");
    server.http_connections_become(0).await;
    assert_eq!(server.http_ended(1).await, [HttpEnd::Served]);
}

/// On a held clock, so a page's connection that kept the only slot until it
/// idled out would leave the caller's socket waiting for it.
#[tokio::test(start_paused = true)]
async fn a_callers_connection_leaves_the_handshake_slots_at_its_first_request() {
    let server = Setup {
        max_handshakes: Limit::new(1),
        surface: Arc::new(TestPages),
        ..Setup::default()
    }
    .start();
    let mut http = connection_of(&server, Protocol::Http1, 1).await;
    assert_eq!(server.recorded().handshake_slots_in_use, 0);
    let _socket = server.connect(1).await;
    let (answer, body) = http.send(as_caller(script(), 1)).await;
    assert_eq!(
        (answer.status, &body[..]),
        (StatusCode::OK, SCRIPT.as_bytes())
    );
}

#[tokio::test(start_paused = true)]
async fn a_connection_that_loaded_a_page_can_still_upgrade() {
    let server = with_pages();
    server.push_service(0);
    let (mut sender, connection) = http1::handshake(TokioIo::new(tls(server.address).await))
        .await
        .expect("an HTTP handshake");
    let connection = tokio::spawn(connection.without_shutdown());
    let request = as_caller(Request::get("/"), 1)
        .header("host", HOST)
        .body(String::new())
        .expect("a request");
    let page = sender.send_request(request).await.expect("an answer");
    let page = page.into_body().collect().await.expect("a body");
    assert_eq!(page.to_bytes(), PAGE);
    drop(sender);
    let parts = connection.await.expect("no panic").expect("a connection");
    assert!(parts.read_buf.is_empty());
    let socket = upgrade_over_tls(parts.io.into_inner(), Asked::with_token(&token(1)))
        .await
        .expect("upgraded");
    let _socket = server.let_in(socket).await;
    // The connection is a socket now, counted once.
    assert_eq!(server.clients.http_connection_count().get(), 0);
    assert_eq!(server.clients.connection_count().get(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_page_load_without_a_token_is_redirected_and_its_connection_closed() {
    let server = with_pages();
    for protocol in BOTH {
        let mut http = connection(&server, protocol).await;
        let (answer, _) = http.send(navigation("/map?at=3,4")).await;
        assert_eq!(answer.status, StatusCode::SEE_OTHER, "{protocol:?}");
        assert_eq!(
            header(&answer, "location"),
            format!("{SIGN_IN}?return=/map?at=3,4")
        );
        assert_eq!(header(&answer, "cache-control"), "no-store");
        http.closed().await;
    }
    assert_eq!(server.http_ended(2).await, [HttpEnd::Refused; 2]);
    assert_eq!(server.clients.http_connection_count().get(), 0);
}

/// A browser that doesn't say how it fetches still says what it takes.
#[tokio::test(start_paused = true)]
async fn a_get_is_a_page_load_by_its_fetch_mode_or_without_one_by_taking_html() {
    let server = with_pages();
    let html = |request: request::Builder| request.header(ACCEPT, "text/html,*/*;q=0.8");
    for (request, status) in [
        (html(Request::get("/")), StatusCode::SEE_OTHER),
        (Request::get("/"), StatusCode::UNAUTHORIZED),
        (
            html(Request::get("/")).header("sec-fetch-mode", "cors"),
            StatusCode::UNAUTHORIZED,
        ),
        (
            html(Request::post("/")).header("sec-fetch-mode", "navigate"),
            StatusCode::UNAUTHORIZED,
        ),
    ] {
        let mut http = connection(&server, Protocol::Http1).await;
        let (answer, _) = http.send(request).await;
        assert_eq!(answer.status, status);
    }
}

#[tokio::test(start_paused = true)]
async fn anything_but_a_page_asked_for_without_a_token_the_service_takes_is_refused_saying_why() {
    let server = with_pages();
    let refusals = [
        (None, Unauthorized::NoCredentials),
        (Some(token_that(TokenIs::Expired, 1)), Unauthorized::Expired),
        (
            Some(token_that(TokenIs::ForOtherService, 1)),
            Unauthorized::WrongService,
        ),
        (
            Some(Token::new("gibberish".to_owned())),
            Unauthorized::Malformed,
        ),
    ];
    let mut refused = 0;
    for protocol in BOTH {
        for (token, why) in &refusals {
            let mut http = connection(&server, protocol).await;
            let request = match token {
                Some(token) => with_token(script(), token),
                None => script(),
            };
            let (answer, body) = http.send(request).await;
            assert_eq!(answer.status, StatusCode::UNAUTHORIZED, "{why:?}");
            assert_eq!(body, why.reason(), "{protocol:?}");
            http.closed().await;
            refused += 1;
        }
    }
    let ended = server.http_ended(refused).await;
    assert_eq!(ended, vec![HttpEnd::Refused; refused]);
    assert_eq!(server.clients.http_connection_count().get(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_token_due_for_renewal_is_redirected_only_when_it_loads_a_page() {
    let server = with_pages();
    for is in [TokenIs::DueForRenewal, TokenIs::PastRenewal] {
        let due = token_that(is, 1);
        let mut http = connection(&server, Protocol::Http1).await;
        let (answer, _) = http.send(with_token(navigation("/"), &due)).await;
        assert_eq!(answer.status, StatusCode::SEE_OTHER, "{is:?}");
        assert!(header(&answer, "location").starts_with(SIGN_IN));
        // The connection is its caller's all the same.
        let (answer, body) = http.send(with_token(script(), &due)).await;
        assert_eq!(answer.status, StatusCode::OK, "{is:?}");
        assert_eq!(body, SCRIPT);
    }
}

#[tokio::test(start_paused = true)]
async fn a_ban_closes_its_callers_open_http_connections() {
    let server = with_pages();
    let mut theirs = Vec::new();
    for protocol in BOTH {
        theirs.push(connection_of(&server, protocol, 2).await);
        // A token that names a change is weighed against the ones after it.
        let mut http = connection(&server, protocol).await;
        let issued_before = token_after(CallerId::from(2), seq(1));
        let (answer, _) = http.send(with_token(script(), &issued_before)).await;
        assert_eq!(answer.status, StatusCode::OK, "{protocol:?}");
        theirs.push(http);
    }
    // Counts a connection that weighs a ban and stays open, as none here may.
    let kept = BANS_CHECKED.mark();
    server.apply_change(seq(2), &[(CallerId::from(2), Banned)]);
    for http in &mut theirs {
        tokio::select! {
            () = http.closed() => {}
            () = kept.passed(Times(1), "a connection kept") => {
                panic!("a connection weighed its caller's ban and stayed open")
            }
        }
    }
    server.http_connections_become(0).await;
}

#[tokio::test(start_paused = true)]
async fn a_banned_caller_is_redirected_from_a_page_forbidden_the_rest_and_holds_no_connection() {
    let server = with_pages();
    server.apply_change(seq(1), &[(CallerId::from(2), Banned)]);
    for protocol in BOTH {
        let mut http = connection(&server, protocol).await;
        let (answer, _) = http.send(as_caller(navigation("/"), 2)).await;
        assert_eq!(answer.status, StatusCode::SEE_OTHER, "{protocol:?}");
        assert!(header(&answer, "location").starts_with(SIGN_IN));
        http.closed().await;

        for request in [script(), Request::post("/first"), Request::get("/none")] {
            let mut http = connection(&server, protocol).await;
            let (answer, body) = http.send(as_caller(request, 2)).await;
            assert_eq!(answer.status, StatusCode::FORBIDDEN, "{protocol:?}");
            assert_eq!(body, "You are banned from this service.");
            http.closed().await;
        }
    }
    assert_eq!(server.http_ended(8).await, [HttpEnd::Refused; 8]);
    assert_eq!(server.clients.http_connection_count().get(), 0);
}

/// A connection is refused another caller's token as not theirs and closed,
/// but a banned one's is refused as banned, and the connection stays.
#[tokio::test(start_paused = true)]
async fn a_banned_callers_token_on_anothers_connection_is_forbidden_and_leaves_it_open() {
    let server = with_pages();
    server.apply_change(seq(1), &[(CallerId::from(2), Banned)]);
    let mut http = connection_of(&server, Protocol::Http2, 1).await;
    let banned = token_after(CallerId::from(2), seq(1));
    let (answer, _) = http.send(with_token(script(), &banned)).await;
    assert_eq!(answer.status, StatusCode::FORBIDDEN);
    // Nor is the token it refused weighed as the connection's own later.
    let weighed = BANS_CHECKED.mark();
    server.apply_change(seq(2), &[(CallerId::from(3), Banned)]);
    tokio::select! {
        () = weighed.passed(Times(1), "the ban weighed") => {}
        () = http.closed() => panic!("closed for the token it refused"),
    }
    let (answer, _) = http.send(as_caller(script(), 1)).await;
    assert_eq!(answer.status, StatusCode::OK);
    assert_eq!(server.clients.http_connection_count().get(), 1);
}

#[tokio::test(start_paused = true)]
async fn another_callers_ban_leaves_a_callers_http_connection_open() {
    let server = with_pages();
    let mut http = connection_of(&server, Protocol::Http2, 1).await;
    // Taken once the page was answered, by when the connection weighed the
    // bans it started with: on one thread it does both in one turn.
    let weighed = BANS_CHECKED.mark();
    server.apply_change(seq(1), &[(CallerId::from(3), Banned)]);
    tokio::select! {
        () = weighed.passed(Times(1), "the ban weighed") => {}
        () = http.closed() => panic!("closed for another caller's ban"),
    }
    let (answer, _) = http.send(as_caller(script(), 1)).await;
    assert_eq!(answer.status, StatusCode::OK);
    assert_eq!(server.clients.http_connection_count().get(), 1);
}

/// The outside service lifted the ban before it issued the token, and the
/// service here hasn't heard yet.
#[tokio::test(start_paused = true)]
async fn a_token_issued_after_a_change_the_service_hasnt_applied_is_served_despite_a_ban() {
    let server = with_pages();
    let banned = CallerId::from(2);
    server.apply_change(seq(4), &[(banned, Banned)]);

    let mut refused = connection(&server, Protocol::Http2).await;
    let applied = with_token(script(), &token_after(banned, seq(4)));
    let (answer, _) = refused.send(applied).await;
    assert_eq!(answer.status, StatusCode::FORBIDDEN);

    let ahead = token_after(banned, seq(5));
    let mut http = connection(&server, Protocol::Http2).await;
    let (answer, body) = http.send(with_token(navigation("/"), &ahead)).await;
    assert_eq!(
        (answer.status, &body[..]),
        (StatusCode::OK, PAGE.as_bytes())
    );
    let (answer, _) = http.send(with_token(script(), &ahead)).await;
    assert_eq!(answer.status, StatusCode::OK);
    assert_eq!(server.clients.http_connection_count().get(), 1);
}

/// So a client can't spend one caller's connection on another's requests, nor
/// keep it open with refusals.
#[tokio::test(start_paused = true)]
async fn another_callers_request_on_a_callers_connection_is_misdirected_and_closes_it() {
    let server = with_pages();
    let mut bans = 0;
    for protocol in BOTH {
        for request in [script(), Request::post("/first")] {
            let mut http = connection_of(&server, protocol, 1).await;
            let (answer, body) = http.send(as_caller(request, 2)).await;
            assert_eq!(answer.status, StatusCode::MISDIRECTED_REQUEST);
            assert_eq!(body, NOT_THEIRS, "{protocol:?}");
            // A task that was woken runs before the runtime waits on a socket,
            // as each handshake below does: the misdirected connection has
            // stopped by the first one's end, and one still open would have
            // weighed the ban by the second's.
            let bystander = connection_of(&server, protocol, 4).await;
            let weighed = BANS_CHECKED.mark();
            bans += 1;
            server.apply_change(seq(bans), &[(CallerId::from(9), Banned)]);
            weighed.passed(Times(1), "the bystander weighs it").await;
            let newcomer = connection_of(&server, protocol, 5).await;
            // The bystander, and the newcomer as it starts.
            assert_eq!(weighed.since(), Times(2), "still open to weigh a ban");
            drop((bystander, newcomer));
            http.closed().await;
            server.http_connections_become(0).await;
        }
        // On a connection of their own they are served.
        let mut own = connection(&server, protocol).await;
        let (answer, _) = own.send(as_caller(script(), 2)).await;
        assert_eq!(answer.status, StatusCode::OK, "{protocol:?}");
    }
}

/// As after signing in as another caller, with the browser's connection still
/// open: the page load comes back over a connection of its own.
#[tokio::test(start_paused = true)]
async fn another_callers_page_load_on_a_callers_connection_is_sent_back_to_itself() {
    let server = with_pages();
    for protocol in BOTH {
        let mut http = connection_of(&server, protocol, 1).await;
        let (answer, _) = http.send(as_caller(navigation("/?at=3,4"), 2)).await;
        assert_eq!(answer.status, StatusCode::SEE_OTHER, "{protocol:?}");
        assert_eq!(header(&answer, "location"), "/?at=3,4");
        http.closed().await;
        let mut own = connection(&server, protocol).await;
        let (answer, _) = own.send(as_caller(navigation("/?at=3,4"), 2)).await;
        assert_eq!(answer.status, StatusCode::OK, "{protocol:?}");
    }
}

/// A browser escapes its paths; a client that doesn't is still sent back.
#[tokio::test(start_paused = true)]
async fn a_page_load_with_an_unescaped_path_is_sent_back_to_that_path() {
    let server = with_pages();

    let mut stream = tls(server.address).await;
    let page = format!("{}\r\n", page_request("/", 1));
    stream.write_all(page.as_bytes()).await.expect("sent");
    let answer = read_answer(&mut stream, PAGE).await;
    assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
    let unescaped = format!("{}Sec-Fetch-Mode: navigate\r\n\r\n", page_request("/ž", 2));
    stream.write_all(unescaped.as_bytes()).await.expect("sent");
    let mut answer = String::new();
    stream
        .read_to_string(&mut answer)
        .await
        .expect("closed after its answer");
    assert!(answer.starts_with("HTTP/1.1 303 "), "{answer}");
    assert!(
        answer.to_ascii_lowercase().contains("\r\nlocation: /ž\r\n"),
        "{answer}"
    );
}

/// A path that starts with two slashes names another host to a browser.
#[tokio::test(start_paused = true)]
async fn a_page_load_sent_back_to_itself_never_names_another_host() {
    let server = with_pages();

    let mut stream = tls(server.address).await;
    let page = format!("{}\r\n", page_request("/", 1));
    stream.write_all(page.as_bytes()).await.expect("sent");
    let answer = read_answer(&mut stream, PAGE).await;
    assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
    let elsewhere = format!(
        "{}Sec-Fetch-Mode: navigate\r\n\r\n",
        page_request("//evil.example/steal", 2)
    );
    stream.write_all(elsewhere.as_bytes()).await.expect("sent");
    let mut answer = String::new();
    stream
        .read_to_string(&mut answer)
        .await
        .expect("closed after its answer");
    assert!(answer.starts_with("HTTP/1.1 400 "), "{answer}");
    assert!(
        !answer.to_ascii_lowercase().contains("\r\nlocation:"),
        "{answer}"
    );

    let mut http = connection_of(&server, Protocol::Http2, 1).await;
    let (answer, _) = http
        .send(as_caller(navigation("//evil.example/steal"), 2))
        .await;
    assert_eq!(answer.status, StatusCode::BAD_REQUEST);
    assert_eq!(answer.headers.get(LOCATION), None);
    http.closed().await;
}

/// A refused connection answers the streams already open as it closes, each
/// by whose token it carries.
#[tokio::test(start_paused = true)]
async fn a_refused_http2_connection_refuses_another_callers_streams_as_it_closes() {
    let server = with_pages();
    let _theirs = every_connection_of(&server, Protocol::Http1, 1).await;
    let mut one_more = connection(&server, Protocol::Http2).await;
    let Sender::H2(sender) = &mut one_more.sender else {
        unreachable!("h2 gives HTTP/2");
    };
    let request = |caller| {
        as_caller(Request::get(format!("https://{HOST}/app.js")), caller)
            .body(String::new())
            .expect("a request")
    };
    // Sent together, so the server reads both before the first decides.
    let full = sender.send_request(request(1));
    let other = sender.send_request(request(2));
    let (full, body) = read(full.await.expect("an answer")).await.expect("a body");
    assert_eq!(full.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body, "Too many connections.");
    let (other, body) = read(other.await.expect("an answer")).await.expect("a body");
    assert_eq!(other.status, StatusCode::MISDIRECTED_REQUEST);
    assert_eq!(body, NOT_THEIRS);
    one_more.closed().await;
    assert_eq!(
        server.clients.http_connection_count().get(),
        HTTP_PER_CALLER.get()
    );
}

#[tokio::test(start_paused = true)]
async fn a_refused_http2_connection_at_capacity_refuses_concurrent_streams_of_the_same_caller() {
    let server = with_pages();
    let _theirs = every_connection_of(&server, Protocol::Http1, 1).await;
    let mut one_more = connection(&server, Protocol::Http2).await;
    let Sender::H2(sender) = &mut one_more.sender else {
        unreachable!("h2 gives HTTP/2");
    };
    let request = || {
        as_caller(Request::get(format!("https://{HOST}/app.js")), 1)
            .body(String::new())
            .expect("a request")
    };
    let first = sender.send_request(request());
    let second = sender.send_request(request());
    for stream in [first, second] {
        let (answer, body) = read(stream.await.expect("an answer"))
            .await
            .expect("a body");
        assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body, "Too many connections.");
    }
    one_more.closed().await;
    assert_eq!(
        server.clients.http_connection_count().get(),
        HTTP_PER_CALLER.get()
    );
}

#[test]
fn foreign_origin_normalizes_case_and_default_port_and_rejects_duplicates() {
    let req = |host: &str, origins: &[&str]| {
        let mut builder = Request::post("/app/echo").header("host", host);
        for origin in origins {
            builder = builder.header("origin", *origin);
        }
        builder.body(()).expect("request")
    };
    assert!(!foreign_origin(&req("service.test", &[])));
    assert!(!foreign_origin(&req(
        "SERVICE.TEST",
        &["https://service.test:443"]
    )));
    assert!(!foreign_origin(&req(
        "service.test:443",
        &["https://SERVICE.TEST"]
    )));
    assert!(foreign_origin(&req(
        "service.test",
        &["https://service.test", "https://service.test"]
    )));
    assert!(foreign_origin(&req(
        "service.test",
        &["http://service.test"]
    )));
    assert!(foreign_origin(&req("service.test", &["https://evil.test"])));
    assert!(foreign_origin(&req(
        "service.test",
        &["https://service.test/path"]
    )));

    let mut headers = hyper::HeaderMap::new();
    always(&mut headers);
    assert_eq!(
        headers
            .get("x-content-type-options")
            .and_then(|v| v.to_str().ok()),
        Some("nosniff")
    );
    assert!(headers.contains_key("strict-transport-security"));
}

#[tokio::test(start_paused = true)]
async fn a_caller_holds_only_so_many_http_connections() {
    let server = with_pages();
    let _theirs = every_connection_of(&server, Protocol::Http1, 1).await;
    let mut one_more = connection(&server, Protocol::Http1).await;
    let (answer, body) = one_more.send(as_caller(navigation("/"), 1)).await;
    assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body, "Too many connections.");
    one_more.closed().await;
    let _others = connection_of(&server, Protocol::Http1, 2).await;
}

#[tokio::test(start_paused = true)]
async fn a_callers_http_connection_closes_once_idle_since_its_last_request() {
    let server = with_pages();
    for protocol in BOTH {
        let mut http = connection_of(&server, protocol, 1).await;
        tokio::time::advance(HTTP_IDLE.saturating_sub(Duration::from_secs(1))).await;
        let (answer, _) = http.send(as_caller(script(), 1)).await;
        assert_eq!(answer.status, StatusCode::OK, "{protocol:?}");
        // Past the first request's idle wait. The connection looks for its
        // idle wait's end before it reads a request, so one that counted
        // from the first request would have broken off by the answer.
        let breaks = IDLE_BREAKS.mark();
        tokio::time::advance(Duration::from_secs(2)).await;
        let (answer, _) = http.send(as_caller(script(), 1)).await;
        assert_eq!(answer.status, StatusCode::OK, "{protocol:?}");
        assert_eq!(breaks.since(), Times(0), "{protocol:?}");
        assert_eq!(server.clients.http_connection_count().get(), 1);

        tokio::time::advance(HTTP_IDLE).await;
        // A task that was woken runs before the runtime waits on a socket,
        // as this handshake does, so the idle connection has broken off by
        // its end. Over HTTP/1.1, hyper's header timeout, as long as the
        // idle wait, may close the connection first.
        drop(connection_of(&server, protocol, 2).await);
        if protocol == Protocol::Http2 {
            assert_eq!(breaks.since(), Times(1), "still open past its idle wait");
        }
        http.closed().await;
        server.http_connections_become(0).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_connection_late_through_tls_still_has_its_whole_wait_for_a_first_request() {
    let server = with_pages();
    let mut tls_due = TLS_DUE.mark();
    let mut first_request_due = FIRST_REQUESTS_DUE.mark();
    let stream = tcp(server.address).await;
    let tls_ends = tls_due.next("the connection's TLS started").await;
    advance_to(tls_ends - Duration::from_secs(1)).await;
    let mut late = Http::h1(stream).await;
    let gives_up = first_request_due.next("the connection's TLS done").await;
    advance_to(gives_up - Duration::from_secs(1)).await;
    let (answer, _) = late.send(as_caller(script(), 1)).await;
    assert_eq!(answer.status, StatusCode::OK, "gave up early");
}

#[tokio::test(start_paused = true)]
async fn a_connection_that_asks_nothing_gives_up_its_slot() {
    let server = Setup {
        max_handshakes: Limit::new(1),
        surface: Arc::new(TestPages),
        ..Setup::default()
    }
    .start();
    let mut due = FIRST_REQUESTS_DUE.mark();
    let _silent = connection(&server, Protocol::Http1).await;
    advance_to(due.next("the silent connection's TLS done").await).await;
    assert_eq!(server.http_ended(1).await, [HttpEnd::Idle]);
    let _socket = server.connect(1).await;
}

#[tokio::test(start_paused = true)]
async fn closing_every_connection_closes_callers_http_connections_too() {
    let server = with_pages();
    let mut open = Vec::new();
    for protocol in BOTH {
        open.push(connection_of(&server, protocol, 1).await);
    }
    let mut closed = std::pin::pin!(server.clients.closed());
    assert!(
        closed.as_mut().now_or_never().is_none(),
        "closed while a caller's connection was open"
    );
    server.clients.close_all(CloseReason::Handoff);
    for http in &mut open {
        http.closed().await;
    }
    closed.await;
}

/// The server gives out no slot once it closes them, so a connection it
/// still accepts can't outlive the close.
#[tokio::test(start_paused = true)]
async fn a_caller_who_asks_after_every_connection_was_closed_is_answered_and_holds_no_connection() {
    let server = with_pages();
    server.clients.close_all(CloseReason::Handoff);
    let mut http = connection(&server, Protocol::Http1).await;
    let (answer, body) = http.send(as_caller(navigation("/"), 1)).await;
    assert_eq!(
        (answer.status, &body[..]),
        (StatusCode::OK, PAGE.as_bytes())
    );
    assert_eq!(server.clients.http_connection_count().get(), 0);
    http.closed().await;
}

/// As a cookie a stranger planted beside the caller's own.
#[tokio::test(start_paused = true)]
async fn a_token_the_service_cant_read_doesnt_shadow_a_good_one_sent_with_it() {
    let server = with_pages();
    let mut http = connection(&server, Protocol::Http1).await;
    let request = navigation("/").header(AUTHORIZATION, "Bearer planted");
    let (answer, body) = http.send(as_caller(request, 1)).await;
    assert_eq!(
        (answer.status, &body[..]),
        (StatusCode::OK, PAGE.as_bytes())
    );
}

/// Signing in again would issue a token the service can't verify either, and
/// send the page back, again and again.
#[tokio::test(start_paused = true)]
async fn a_page_load_with_a_token_of_an_untrusted_key_is_refused_and_not_redirected() {
    let server = with_pages();
    let mut http = connection(&server, Protocol::Http1).await;
    let untrusted = token_that(TokenIs::Untrusted, 1);
    let (answer, body) = http.send(with_token(navigation("/"), &untrusted)).await;
    assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body, "Credentials cannot be verified.");
    http.closed().await;
    assert_eq!(server.http_ended(1).await, [HttpEnd::Refused]);
}

/// Signing in again cures the expired token, whatever is sent beside it.
#[tokio::test(start_paused = true)]
async fn a_token_of_an_untrusted_key_doesnt_hide_an_expired_one_sent_with_it() {
    let server = with_pages();
    let expired = token_that(TokenIs::Expired, 1);
    let untrusted = token_that(TokenIs::Untrusted, 1);
    for tokens in [[&expired, &untrusted], [&untrusted, &expired]] {
        let mut http = connection(&server, Protocol::Http1).await;
        let request = tokens.into_iter().fold(navigation("/"), with_token);
        let (answer, _) = http.send(request).await;
        assert_eq!(answer.status, StatusCode::SEE_OTHER);
        assert!(header(&answer, "location").starts_with(SIGN_IN));
    }
}

#[tokio::test(start_paused = true)]
async fn head_without_a_token_or_from_a_banned_caller_is_refused_as_get_is_and_without_a_body() {
    let server = with_pages();
    server.apply_change(seq(1), &[(CallerId::from(2), Banned)]);
    for protocol in BOTH {
        let mut http = connection(&server, protocol).await;
        let answer = http.send(Request::head("/app.js")).await;
        assert_eq!(answer.0.status, StatusCode::UNAUTHORIZED, "{protocol:?}");
        let why = Unauthorized::NoCredentials.reason();
        assert_eq!(length_of(&answer), why.len(), "{protocol:?}");
        http.closed().await;

        let mut http = connection(&server, protocol).await;
        let page = Request::head("/").header("sec-fetch-mode", "navigate");
        let (answer, body) = http.send(page).await;
        assert_eq!(answer.status, StatusCode::SEE_OTHER, "{protocol:?}");
        assert!(header(&answer, "location").starts_with(SIGN_IN));
        assert!(body.is_empty(), "{protocol:?}");
        http.closed().await;

        let mut http = connection(&server, protocol).await;
        let answer = http.send(as_caller(Request::head("/app.js"), 2)).await;
        assert_eq!(answer.0.status, StatusCode::FORBIDDEN, "{protocol:?}");
        let banned = "You are banned from this service.";
        assert_eq!(length_of(&answer), banned.len(), "{protocol:?}");
        http.closed().await;
    }
}

#[tokio::test(start_paused = true)]
async fn head_on_anothers_connection_or_one_too_many_is_refused_as_get_is_and_without_a_body() {
    let server = with_pages();
    for protocol in BOTH {
        let mut http = connection_of(&server, protocol, 1).await;
        let answer = http.send(as_caller(Request::head("/app.js"), 3)).await;
        assert_eq!(answer.0.status, StatusCode::MISDIRECTED_REQUEST);
        assert_eq!(length_of(&answer), NOT_THEIRS.len(), "{protocol:?}");
        http.closed().await;
        server.http_connections_become(0).await;

        let held = every_connection_of(&server, protocol, 1).await;
        let mut one_more = connection(&server, protocol).await;
        let answer = one_more.send(as_caller(Request::head("/app.js"), 1)).await;
        assert_eq!(answer.0.status, StatusCode::SERVICE_UNAVAILABLE);
        let full = "Too many connections.";
        assert_eq!(length_of(&answer), full.len(), "{protocol:?}");
        one_more.closed().await;
        drop(held);
        server.http_connections_become(0).await;
    }
}
