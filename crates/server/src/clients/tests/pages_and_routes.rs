//! What a test server answers over HTTP: a surface with pages, and routes.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::header::{CACHE_CONTROL, HeaderValue, LOCATION};
use hyper::{Method, Request, Response, StatusCode};
use pepa_primitives::CallerId;
use pepa_test_signals::Times;

use super::super::*;

/// The page at `/`.
pub(super) const PAGE: &str = "the page";

/// The script at `/app.js`.
pub(super) const SCRIPT: &str = "the script";

/// What [`TestPages`] answers `/first` with, ahead of any route.
pub(super) const SURFACES_OWN: &str = "the surface's own";

/// Where [`TestPages`] sends a page load it can't serve its caller.
pub(super) const SIGN_IN: &str = "https://account.test/sign-in";

/// How long the answers of `/big.bin` and `/app/big` are: four times the
/// window of a client that reads slowly.
pub(super) const BIG: pepa_primitives::Bytes = pepa_primitives::Bytes::new(128 * 1024);

fn big() -> Bytes {
    Bytes::from(vec![b'x'; BIG.as_usize()])
}

/// A page for its caller, a script and a big file beside it, an icon for
/// anyone, and a path it answers ahead of the routes. A page load it can't
/// serve goes to [`SIGN_IN`].
#[derive(Debug)]
pub(super) struct TestPages;

fn ok(text: &'static str) -> Response<ResponseBody> {
    plain(StatusCode::OK, text)
}

impl HttpSurface for TestPages {
    fn unauthenticated_get(&self, path: &str) -> Option<Response<ResponseBody>> {
        (path == "/favicon.ico").then(|| ok("the icon"))
    }

    fn redirect_page(&self, request: &Request<Incoming>) -> Option<Response<ResponseBody>> {
        let back = request
            .uri()
            .path_and_query()
            .map_or("/", |path| path.as_str());
        let mut response = plain(StatusCode::SEE_OTHER, "");
        let location = format!("{SIGN_IN}?return={back}")
            .parse()
            .expect("a header");
        response.headers_mut().insert(LOCATION, location);
        Some(response)
    }

    fn before_routes(&self, request: &Request<Incoming>) -> bool {
        request.uri().path() == "/first"
    }

    fn answer_before_routes<'a>(
        &'a self,
        _request: Request<Incoming>,
        _caller: CallerId,
        _unread: &'a Arc<UnreadBodies>,
    ) -> RouteFuture<'a> {
        Box::pin(std::future::ready(ok(SURFACES_OWN)))
    }

    fn fallback<'a>(
        &'a self,
        request: &'a Request<Incoming>,
        _asked: HttpAsked,
        caller: CallerId,
        unread: &'a Arc<UnreadBodies>,
    ) -> RouteFuture<'a> {
        let response = match request.uri().path() {
            "/" => ok(PAGE),
            "/app.js" => ok(SCRIPT),
            "/big.bin" => match unread.try_reserve(caller, BIG) {
                Ok(held) => Response::new(ResponseBody::from_file(big(), held)),
                Err(TooManyUnread) => plain(StatusCode::SERVICE_UNAVAILABLE, "Too many unread."),
            },
            _ => plain(StatusCode::NOT_FOUND, "Not found."),
        };
        Box::pin(std::future::ready(response))
    }
}

/// Which paths [`TestRoutes`] claims.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Claims {
    /// Those under `/app/`.
    Own,
    /// Also `/`, which the surface has a page at, and `/favicon.ico` and
    /// `/first`, which are answered before any route.
    TheSurfacesToo,
}

/// Routes that count how often they were asked: `/app/cached` sets its own
/// caching, `/app/big` answers [`BIG`] bytes, and every other path says who
/// asked what.
#[derive(Debug)]
pub(super) struct TestRoutes {
    asked: AtomicUsize,
    claims: Claims,
}

impl TestRoutes {
    pub(super) fn new(claims: Claims) -> Arc<Self> {
        Arc::new(Self {
            asked: AtomicUsize::new(0),
            claims,
        })
    }

    pub(super) fn asked(&self) -> Times {
        Times(self.asked.load(Ordering::SeqCst))
    }
}

/// What a route says of who asked what.
pub(super) fn echoed(caller: CallerId, method: &Method, query: &str, body: &str) -> String {
    format!("caller={caller} method={method} query={query} body={body}")
}

impl HttpRoutes for TestRoutes {
    fn handles(&self, request: &Request<Incoming>) -> bool {
        let path = request.uri().path();
        path.starts_with("/app/")
            || self.claims == Claims::TheSurfacesToo
                && matches!(path, "/" | "/favicon.ico" | "/first")
    }

    fn answer(&self, request: Request<Incoming>, caller: CallerId) -> RouteFuture<'_> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            match request.uri().path() {
                "/app/big" => return Response::new(ResponseBody::from_bytes(big())),
                "/app/cached" => {
                    let mut response = Response::new(ResponseBody::from_bytes("cached".into()));
                    let caching = HeaderValue::from_static("public, max-age=60");
                    response.headers_mut().insert(CACHE_CONTROL, caching);
                    return response;
                }
                _ => {}
            }
            let (head, body) = request.into_parts();
            let Ok(body) = body.collect().await else {
                return plain(StatusCode::BAD_REQUEST, "Cut short.");
            };
            let echo = echoed(
                caller,
                &head.method,
                head.uri.query().unwrap_or_default(),
                &String::from_utf8_lossy(&body.to_bytes()),
            );
            // Without the headers every answer gets, which the server adds.
            Response::new(ResponseBody::from_bytes(echo.into()))
        })
    }
}

/// Answers `POST /upload` once its whole body arrived.
#[derive(Debug)]
pub(super) struct Uploads;

impl HttpRoutes for Uploads {
    fn handles(&self, request: &Request<Incoming>) -> bool {
        request.method() == Method::POST && request.uri().path() == "/upload"
    }

    fn answer(&self, request: Request<Incoming>, _caller: CallerId) -> RouteFuture<'_> {
        Box::pin(async {
            match request.into_body().collect().await {
                Ok(_) => ok("uploaded"),
                Err(_) => plain(StatusCode::BAD_REQUEST, "Cut short."),
            }
        })
    }
}
