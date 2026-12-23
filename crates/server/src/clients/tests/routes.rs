//! A service's own routes behind the server's checks, and the answers a
//! caller leaves unread.

use std::sync::Arc;
use std::time::Duration;

use http_body_util::BodyExt;
use hyper::header::ORIGIN;
use hyper::http::request;
use hyper::{Method, Request, StatusCode};
use pepa_listener::Protocol;
use pepa_primitives::{Bytes, CallerId};
use pepa_test_signals::Times;

use super::super::*;
use super::harness::{HOST, Setup, TestServer, TokenIs, seq, tcp, token, token_that, welcomed};
use super::http_client::{
    BOTH, Http, as_caller, connection, connection_of, every_connection_of, header, length_of,
    navigation, read, with_token,
};
use super::pages_and_routes::{
    BIG, Claims, SCRIPT, SIGN_IN, SURFACES_OWN, TestPages, TestRoutes, echoed,
};
use crate::conf::{HSTS, HTTP_GRACE, HTTP_IDLE};
use crate::standing::CallerStanding::Banned;
use crate::testing::{ANSWERS_FINISHED, IDLE_BREAKS};

/// A server with the routes, and pages around them.
fn with_routes(claims: Claims) -> (TestServer, Arc<TestRoutes>) {
    let routes = TestRoutes::new(claims);
    let server = Setup {
        surface: Arc::new(TestPages),
        routes: Arc::clone(&routes) as Arc<dyn HttpRoutes>,
        ..Setup::default()
    }
    .start();
    (server, routes)
}

/// A server with the routes and nothing else to answer.
fn with_routes_alone(origin: OriginPolicy) -> (TestServer, Arc<TestRoutes>) {
    let routes = TestRoutes::new(Claims::Own);
    let server = Setup {
        routes: Arc::clone(&routes) as Arc<dyn HttpRoutes>,
        origin,
        ..Setup::default()
    }
    .start();
    (server, routes)
}

fn echo() -> request::Builder {
    Request::get("/app/echo")
}

#[tokio::test(start_paused = true)]
async fn an_app_route_is_told_its_caller_and_gets_the_request_whole() {
    let (server, routes) = with_routes(Claims::Own);
    let caller = CallerId::from(2);
    let mut http = connection(&server, Protocol::Http1).await;
    let asked = as_caller(Request::get("/app/echo?cursor=9"), 2);
    let (answer, body) = http.send(asked).await;
    assert_eq!(answer.status, StatusCode::OK);
    assert_eq!(body, echoed(caller, &Method::GET, "cursor=9", ""));
    let posted = as_caller(Request::post("/app/echo"), 2);
    let (answer, body) = http.send_with_body(posted, "mark=7").await;
    assert_eq!(answer.status, StatusCode::OK);
    assert_eq!(body, echoed(caller, &Method::POST, "", "mark=7"));
    assert_eq!(routes.asked(), Times(2));
}

#[tokio::test(start_paused = true)]
async fn an_app_routes_answer_gets_the_servers_headers_and_keeps_its_own_caching() {
    let (server, _routes) = with_routes(Claims::Own);
    let mut http = connection(&server, Protocol::Http1).await;
    for (path, caching) in [
        ("/app/echo", "no-store"),
        ("/app/cached", "public, max-age=60"),
    ] {
        let (answer, _) = http.send(as_caller(Request::get(path), 1)).await;
        assert_eq!(answer.status, StatusCode::OK, "{path}");
        assert_eq!(header(&answer, "cache-control"), caching, "{path}");
        assert_eq!(header(&answer, "x-content-type-options"), "nosniff");
        assert_eq!(
            header(&answer, "strict-transport-security"),
            HSTS.to_str().expect("a header")
        );
    }
}

#[tokio::test(start_paused = true)]
async fn the_server_and_its_surface_answer_ahead_of_a_route_that_claims_their_paths() {
    let (server, routes) = with_routes(Claims::TheSurfacesToo);
    let mut socket = server.open(&token(1)).await;
    assert_eq!(welcomed(&mut socket).await, CallerId::from(1));

    let mut http = connection(&server, Protocol::Http1).await;
    let (answer, body) = http.send(as_caller(Request::get("/favicon.ico"), 1)).await;
    assert_eq!(
        (answer.status, &body[..]),
        (StatusCode::OK, &b"the icon"[..])
    );
    let (answer, body) = http.send(as_caller(Request::post("/first"), 1)).await;
    assert_eq!(answer.status, StatusCode::OK);
    assert_eq!(body, SURFACES_OWN);
    assert_eq!(routes.asked(), Times(0));
}

#[tokio::test(start_paused = true)]
async fn a_route_answers_ahead_of_the_surfaces_pages_and_leaves_them_the_paths_it_doesnt_claim() {
    let (server, routes) = with_routes(Claims::TheSurfacesToo);
    let mut http = connection(&server, Protocol::Http1).await;
    let (answer, body) = http.send(as_caller(Request::get("/"), 1)).await;
    assert_eq!(answer.status, StatusCode::OK);
    assert_eq!(body, echoed(CallerId::from(1), &Method::GET, "", ""));
    assert_eq!(routes.asked(), Times(1));
    let (answer, body) = http.send(as_caller(Request::get("/app.js"), 1)).await;
    assert_eq!(answer.status, StatusCode::OK);
    assert_eq!(body, SCRIPT);
    assert_eq!(routes.asked(), Times(1));
}

#[tokio::test(start_paused = true)]
async fn a_request_the_server_refuses_never_reaches_an_app_route() {
    let (server, routes) = with_routes(Claims::Own);
    server.apply_change(seq(1), &[(CallerId::from(3), Banned)]);
    let untrusted = token_that(TokenIs::Untrusted, 1);
    for (request, status) in [
        (echo(), StatusCode::UNAUTHORIZED),
        (navigation("/app/echo"), StatusCode::SEE_OTHER),
        (
            with_token(echo(), &untrusted),
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (as_caller(echo(), 3), StatusCode::FORBIDDEN),
    ] {
        let mut http = connection(&server, Protocol::Http1).await;
        let (answer, _) = http.send(request).await;
        assert_eq!(answer.status, status);
        http.closed().await;
    }

    // Another caller's on a connection that is caller 1's.
    let mut http = connection_of(&server, Protocol::Http1, 1).await;
    let (answer, _) = http.send(as_caller(echo(), 2)).await;
    assert_eq!(answer.status, StatusCode::MISDIRECTED_REQUEST);
    http.closed().await;
    server.http_connections_become(0).await;

    // One connection more than caller 1 may hold.
    let _held = every_connection_of(&server, Protocol::Http1, 1).await;
    let mut one_more = connection(&server, Protocol::Http1).await;
    let (answer, _) = one_more.send(as_caller(echo(), 1)).await;
    assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
    one_more.closed().await;

    assert_eq!(routes.asked(), Times(0));
}

#[tokio::test(start_paused = true)]
async fn a_token_due_for_renewal_reaches_an_app_route_unless_it_loads_a_page() {
    let (server, routes) = with_routes(Claims::Own);
    let due = token_that(TokenIs::DueForRenewal, 1);
    let mut http = connection(&server, Protocol::Http1).await;
    let (answer, _) = http.send(with_token(navigation("/app/echo"), &due)).await;
    assert_eq!(answer.status, StatusCode::SEE_OTHER);
    assert!(header(&answer, "location").starts_with(SIGN_IN));
    assert_eq!(routes.asked(), Times(0));
    let (answer, _) = http.send(with_token(echo(), &due)).await;
    assert_eq!(answer.status, StatusCode::OK);
    assert_eq!(routes.asked(), Times(1));
}

/// A page under the token's domain could ask in the caller's name.
#[tokio::test(start_paused = true)]
async fn an_app_route_refuses_another_origin_where_only_the_same_is_allowed() {
    let (server, routes) = with_routes_alone(OriginPolicy::SameOrigin);
    for protocol in BOTH {
        let before = routes.asked();
        let mut http = connection(&server, protocol).await;
        for request in [
            Request::post("/app/echo").header(ORIGIN, "https://evil.test"),
            echo().header(ORIGIN, "https://evil.test"),
            echo().header(ORIGIN, "null"),
        ] {
            let (answer, body) = http.send(as_caller(request, 1)).await;
            assert_eq!(answer.status, StatusCode::FORBIDDEN, "{protocol:?}");
            assert_eq!(body, "Cross-origin request refused.");
        }
        assert_eq!(routes.asked(), before, "{protocol:?}");
        let own = Request::post("/app/echo").header(ORIGIN, format!("https://{HOST}"));
        let (answer, _) = http.send(as_caller(own, 1)).await;
        assert_eq!(answer.status, StatusCode::OK, "{protocol:?}");
        assert_eq!(routes.asked(), Times(before.0 + 1), "{protocol:?}");

        let upper_port = Request::post("/app/echo")
            .header(ORIGIN, format!("https://{}:443", HOST.to_ascii_uppercase()));
        let (answer, _) = http.send(as_caller(upper_port, 1)).await;
        assert_eq!(answer.status, StatusCode::OK, "{protocol:?}");
        assert_eq!(routes.asked(), Times(before.0 + 2), "{protocol:?}");

        let duplicate_origin = Request::post("/app/echo")
            .header(ORIGIN, format!("https://{HOST}"))
            .header(ORIGIN, "https://evil.test");
        let (answer, _) = http.send(as_caller(duplicate_origin, 1)).await;
        assert_eq!(answer.status, StatusCode::FORBIDDEN, "{protocol:?}");
        assert_eq!(routes.asked(), Times(before.0 + 2), "{protocol:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn an_app_route_takes_another_origin_where_foreign_ones_are_allowed() {
    let (server, routes) = with_routes_alone(OriginPolicy::AllowForeign);
    let mut http = connection(&server, Protocol::Http2).await;
    let foreign = echo().header(ORIGIN, "https://localhost:5173");
    let (answer, _) = http.send(as_caller(foreign, 1)).await;
    assert_eq!(answer.status, StatusCode::OK);
    assert_eq!(routes.asked(), Times(1));
}

#[tokio::test(start_paused = true)]
async fn a_page_load_is_refused_like_any_request_where_no_surface_redirects_it() {
    let (server, routes) = with_routes_alone(OriginPolicy::AllowForeign);
    server.apply_change(seq(1), &[(CallerId::from(3), Banned)]);
    for (request, status) in [
        (navigation("/app/echo"), StatusCode::UNAUTHORIZED),
        (as_caller(navigation("/app/echo"), 3), StatusCode::FORBIDDEN),
    ] {
        let mut http = connection(&server, Protocol::Http1).await;
        let (answer, _) = http.send(request).await;
        assert_eq!(answer.status, status);
        assert_eq!(answer.headers.get("location"), None);
        http.closed().await;
    }
    assert_eq!(routes.asked(), Times(0));
}

#[tokio::test(start_paused = true)]
async fn a_path_nothing_claims_is_not_found_and_the_connection_stays_its_callers() {
    let (server, routes) = with_routes_alone(OriginPolicy::AllowForeign);
    let mut http = connection(&server, Protocol::Http2).await;
    let (answer, body) = http.send(as_caller(Request::get("/unknown"), 1)).await;
    assert_eq!(answer.status, StatusCode::NOT_FOUND);
    assert_eq!(body, "Not found.");
    let (answer, _) = http.send(as_caller(echo(), 1)).await;
    assert_eq!(answer.status, StatusCode::OK);
    assert_eq!(routes.asked(), Times(1));
    assert_eq!(server.clients.http_connection_count().get(), 1);
}

#[tokio::test(start_paused = true)]
async fn head_on_an_app_route_is_answered_without_the_body_and_with_its_length() {
    let (server, _routes) = with_routes_alone(OriginPolicy::AllowForeign);
    for protocol in BOTH {
        let mut http = connection(&server, protocol).await;
        let head = http.send(as_caller(Request::head("/app/echo"), 1)).await;
        let whole = echoed(CallerId::from(1), &Method::HEAD, "", "");
        assert_eq!(length_of(&head), whole.len(), "{protocol:?}");
        let (answer, _) = head;
        assert_eq!(answer.status, StatusCode::OK, "{protocol:?}");
        assert_eq!(header(&answer, "cache-control"), "no-store");
        assert_eq!(header(&answer, "x-content-type-options"), "nosniff");
    }
}

#[tokio::test(start_paused = true)]
async fn head_on_a_path_nothing_claims_is_not_found_without_a_body() {
    let (server, _routes) = with_routes_alone(OriginPolicy::AllowForeign);
    for protocol in BOTH {
        let mut http = connection(&server, protocol).await;
        let answer = http.send(as_caller(Request::head("/unknown"), 1)).await;
        assert_eq!(answer.0.status, StatusCode::NOT_FOUND, "{protocol:?}");
        assert_eq!(length_of(&answer), "Not found.".len(), "{protocol:?}");
    }
}

/// The big answer of a route, which the server counts against its caller,
/// and of the surface, which counts its own.
const BIG_ANSWERS: [&str; 2] = ["/app/big", "/big.bin"];

/// A server whose callers may each leave one big answer unread and no
/// second.
fn with_room_for_one_big_answer() -> TestServer {
    Setup {
        surface: Arc::new(TestPages),
        routes: TestRoutes::new(Claims::Own),
        unread_limit: BIG.saturating_add(Bytes::new(32 * 1024)),
        ..Setup::default()
    }
    .start()
}

async fn reading_slowly(server: &TestServer) -> Http {
    Http::h2_reading_slowly(tcp(server.address).await).await
}

fn unread_of(server: &TestServer, caller: u32) -> Bytes {
    server.clients.unread_bytes(CallerId::from(caller))
}

#[tokio::test(start_paused = true)]
async fn a_callers_unread_answers_are_capped_and_count_until_they_are_read() {
    for path in BIG_ANSWERS {
        let server = with_room_for_one_big_answer();
        let mut http = reading_slowly(&server).await;
        let finished = ANSWERS_FINISHED.mark();
        let big = || as_caller(Request::get(path), 1);

        // The client takes a quarter of it, and the server holds the rest.
        let first = http.send_unread(big()).await;
        assert_eq!(first.status(), StatusCode::OK, "{path}");
        assert_eq!(unread_of(&server, 1), BIG, "{path}");

        // Its head alone, as a second answer let through couldn't be read
        // whole past the first.
        let second = http.send_unread(big()).await;
        assert_eq!(second.status(), StatusCode::SERVICE_UNAVAILABLE, "{path}");
        read(second).await.expect("the refusal");
        // The refusal was answered whole, and the first one is still in
        // flight.
        finished.passed(Times(1), "the refusal answered").await;
        assert_eq!(finished.since(), Times(1), "{path}");
        assert_eq!(unread_of(&server, 1), BIG, "{path}");

        let (_, body) = read(first).await.expect("a body");
        assert_eq!(body.len(), BIG.as_usize(), "{path}");
        // An answer gives its bytes back before it counts as finished.
        finished.passed(Times(2), "the first answered").await;
        assert_eq!(unread_of(&server, 1), Bytes::ZERO, "{path}");

        let (again, body) = http.send(big()).await;
        assert_eq!(again.status, StatusCode::OK, "{path}");
        assert_eq!(body.len(), BIG.as_usize(), "{path}");
    }
}

#[tokio::test(start_paused = true)]
async fn one_callers_unread_answers_dont_count_against_another() {
    let server = with_room_for_one_big_answer();
    let mut http = reading_slowly(&server).await;
    let unread = http
        .send_unread(as_caller(Request::get("/app/big"), 1))
        .await;
    assert_eq!(unread.status(), StatusCode::OK);
    assert_eq!(unread_of(&server, 1), BIG);

    let finished = ANSWERS_FINISHED.mark();
    let mut other = connection(&server, Protocol::Http2).await;
    let (answer, body) = other.send(as_caller(Request::get("/app/big"), 2)).await;
    assert_eq!(answer.status, StatusCode::OK);
    assert_eq!(body.len(), BIG.as_usize());
    finished.passed(Times(1), "the other's answered").await;
    assert_eq!(unread_of(&server, 2), Bytes::ZERO);
    assert_eq!(unread_of(&server, 1), BIG);
}

#[tokio::test(start_paused = true)]
async fn head_on_an_app_route_counts_no_unread_bytes() {
    let server = with_room_for_one_big_answer();
    let mut http = reading_slowly(&server).await;
    let unread = http
        .send_unread(as_caller(Request::get("/app/big"), 1))
        .await;
    assert_eq!(unread.status(), StatusCode::OK);
    let finished = ANSWERS_FINISHED.mark();
    let head = http.send(as_caller(Request::head("/app/big"), 1)).await;
    assert_eq!(head.0.status, StatusCode::OK);
    assert_eq!(length_of(&head), BIG.as_usize());
    finished.passed(Times(1), "the head answered").await;
    assert_eq!(unread_of(&server, 1), BIG);
}

#[tokio::test(start_paused = true)]
async fn an_answer_nobody_reads_idles_out_and_gives_back_its_connection_and_bytes() {
    for path in BIG_ANSWERS {
        let server = with_room_for_one_big_answer();
        let mut http = reading_slowly(&server).await;
        let breaks = IDLE_BREAKS.mark();
        let _unread = http.send_unread(as_caller(Request::get(path), 1)).await;
        assert_eq!(unread_of(&server, 1), BIG, "{path}");

        tokio::time::advance(HTTP_IDLE.saturating_sub(Duration::from_secs(1))).await;
        // A task that was woken runs before the runtime waits on a socket,
        // as this handshake does, so a connection that idled out early has
        // broken off by its end.
        drop(connection_of(&server, Protocol::Http1, 2).await);
        assert_eq!(breaks.since(), Times(0), "{path}: idled out early");
        let finished = ANSWERS_FINISHED.mark();
        tokio::time::advance(Duration::from_secs(1)).await;
        breaks.passed(Times(1), "the connection idled out").await;
        // It waits for the answer to be read as it closes, on a clock that
        // nothing moved.
        assert_eq!(server.clients.http_connection_count().get(), 1, "{path}");
        assert_eq!(finished.since(), Times(0), "{path}");

        tokio::time::advance(HTTP_GRACE).await;
        finished.passed(Times(1), "the answer dropped").await;
        assert_eq!(unread_of(&server, 1), Bytes::ZERO, "{path}");
        server.http_connections_become(0).await;
    }
}

#[tokio::test(start_paused = true)]
async fn an_answer_its_caller_reads_slowly_keeps_the_connection_past_the_idle_wait() {
    let server = with_room_for_one_big_answer();
    let mut http = reading_slowly(&server).await;
    let breaks = IDLE_BREAKS.mark();
    let big = as_caller(Request::get("/app/big"), 1);
    let mut answer = http.send_unread(big).await;

    tokio::time::advance(HTTP_IDLE.saturating_sub(Duration::from_secs(1))).await;
    // Twice what the client had taken before it read, so the server wrote
    // more of the answer now.
    let mut read = 0;
    while read <= BIG.as_usize() / 2 {
        let frame = answer.body_mut().frame().await.expect("more of it");
        read += frame
            .expect("an open connection")
            .data_ref()
            .map_or(0, bytes::Bytes::len);
    }
    tokio::time::advance(Duration::from_secs(2)).await;
    // A task that was woken runs before the runtime waits on a socket, as
    // this handshake does, so a connection that idled out has broken off by
    // its end.
    drop(connection_of(&server, Protocol::Http1, 2).await);
    assert_eq!(breaks.since(), Times(0));
}
