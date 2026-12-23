//! An HTTP client over one connection.

use bytes::Bytes;
use futures_util::FutureExt;
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::client::conn::{http1, http2};
use hyper::header::{AUTHORIZATION, CONTENT_LENGTH, HOST as HOST_HEADER};
use hyper::http::{request, response};
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo};
use pepa_listener::Protocol;
use pepa_primitives::Token;
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;
use tokio::task::JoinHandle;

use super::harness::{HOST, TEST_TLS, TestServer, bearer, server_name, tcp, tls_over, token};
use super::pages_and_routes::PAGE;
use crate::conf::HTTP_PER_CALLER;

pub(super) const BOTH: [Protocol; 2] = [Protocol::Http1, Protocol::Http2];

/// One connection, as a browser keeps it alive between files. Dropped, it
/// closes its socket: hyper's HTTP/2 client may otherwise keep a connection
/// open whose every sender is gone, as its connection task can miss the wake
/// that the last one went.
///
/// That and the requests [`Self::statuses`] gives up on are races in the
/// client: trace `h2` frames on both ends before blaming the server.
pub(super) struct Http {
    pub(super) sender: Sender,
    /// Ends once the connection closes.
    connection: JoinHandle<()>,
    /// The connection's socket, shut down as this is dropped.
    socket: std::net::TcpStream,
}

impl Drop for Http {
    fn drop(&mut self) {
        let _ = self.socket.shutdown(std::net::Shutdown::Both);
    }
}

/// A handle on `stream`'s socket of its own, to shut it down by.
fn socket_of(stream: &TcpStream) -> std::net::TcpStream {
    use std::os::fd::AsFd;
    let socket = stream
        .as_fd()
        .try_clone_to_owned()
        .expect("a socket's handle");
    std::net::TcpStream::from(socket)
}

pub(super) enum Sender {
    H1(http1::SendRequest<String>),
    H2(http2::SendRequest<String>),
}

pub(super) type Answer = (response::Parts, Bytes);

impl Http {
    pub(super) async fn over(protocol: Protocol, stream: TcpStream) -> Self {
        match protocol {
            Protocol::Http1 => Self::h1(stream).await,
            Protocol::Http2 => Self::h2(stream).await,
        }
    }

    /// Over HTTP/1.1.
    pub(super) async fn h1(stream: TcpStream) -> Self {
        let socket = socket_of(&stream);
        let stream = tls_over(stream).await.expect("tls connect");
        let (sender, connection) = http1::handshake(TokioIo::new(stream))
            .await
            .expect("an HTTP handshake");
        Self {
            sender: Sender::H1(sender),
            connection: tokio::spawn(async move {
                let _ = connection.await;
            }),
            socket,
        }
    }

    /// Over HTTP/2, which the client picked by ALPN.
    pub(super) async fn h2(stream: TcpStream) -> Self {
        Self::h2_built(stream, &http2::Builder::new(TokioExecutor::new())).await
    }

    /// Over HTTP/2, taking only 32 KiB of answers it hasn't read, so the
    /// server can't finish a longer one until the client reads it.
    pub(super) async fn h2_reading_slowly(stream: TcpStream) -> Self {
        const WINDOW: u32 = 32 * 1024;
        let mut builder = http2::Builder::new(TokioExecutor::new());
        builder
            .initial_stream_window_size(WINDOW)
            .initial_connection_window_size(WINDOW);
        Self::h2_built(stream, &builder).await
    }

    async fn h2_built(stream: TcpStream, builder: &http2::Builder<TokioExecutor>) -> Self {
        let socket = socket_of(&stream);
        let stream = TEST_TLS
            .h2_client
            .connect(server_name(), stream)
            .await
            .expect("tls connect");
        assert_eq!(stream.get_ref().1.alpn_protocol(), Some(&b"h2"[..]));
        let (sender, connection) = builder
            .handshake(TokioIo::new(stream))
            .await
            .expect("an HTTP/2 handshake");
        Self {
            sender: Sender::H2(sender),
            connection: tokio::spawn(async move {
                let _ = connection.await;
            }),
            socket,
        }
    }

    pub(super) async fn send(&mut self, request: request::Builder) -> Answer {
        self.try_send(request).await.expect("an answer")
    }

    pub(super) async fn send_with_body(&mut self, request: request::Builder, body: &str) -> Answer {
        let response = self.start(request, body).await.expect("an answer");
        read(response).await.expect("a body")
    }

    /// `None` when the connection failed.
    pub(super) async fn try_send(&mut self, request: request::Builder) -> Option<Answer> {
        read(self.start(request, "").await?).await
    }

    /// The answer's head, its body left for the test to read or not.
    pub(super) async fn send_unread(&mut self, request: request::Builder) -> Response<Incoming> {
        self.start(request, "").await.expect("an answer")
    }

    async fn start(&mut self, request: request::Builder, body: &str) -> Option<Response<Incoming>> {
        let request = match self.sender {
            Sender::H1(_) => request.header(HOST_HEADER, HOST),
            Sender::H2(_) => {
                let path = request.uri_ref().map_or_default(ToString::to_string);
                request.uri(format!("https://{HOST}{path}"))
            }
        };
        let request = request.body(body.to_owned()).expect("a request");
        match &mut self.sender {
            Sender::H1(sender) => sender.send_request(request).await.ok(),
            Sender::H2(sender) => sender.send_request(request).await.ok(),
        }
    }

    /// Once the server closed the connection.
    pub(super) async fn closed(&mut self) {
        (&mut self.connection).await.expect("no panic");
    }

    /// The statuses `streams` were answered with, each none for one refused, or
    /// still waiting once the connection ended: hyper's HTTP/2 client may then
    /// leave a request waiting for good.
    pub(super) async fn statuses(
        &mut self,
        streams: Vec<JoinHandle<Option<StatusCode>>>,
    ) -> Vec<Option<StatusCode>> {
        let mut statuses = Vec::new();
        let mut ended = false;
        for mut stream in streams {
            if !ended {
                tokio::select! {
                    biased;
                    status = &mut stream => {
                        statuses.push(status.expect("a stream"));
                        continue;
                    }
                    () = self.closed() => ended = true,
                }
            }
            let status = (&mut stream).now_or_never();
            if status.is_none() {
                stream.abort();
            }
            statuses.push(status.and_then(|status| status.expect("a stream")));
        }
        statuses
    }
}

/// Reads one answer off a stream that speaks HTTP/1.1 by hand, up to `body`,
/// which ends it.
pub(super) async fn read_answer(stream: &mut (impl AsyncReadExt + Unpin), body: &str) -> String {
    let mut answer = Vec::new();
    while !answer.ends_with(body.as_bytes()) {
        let read = stream.read_buf(&mut answer).await.expect("reading");
        assert!(
            read > 0,
            "ended before {body:?}: {}",
            String::from_utf8_lossy(&answer)
        );
    }
    String::from_utf8(answer).expect("UTF-8")
}

/// Reads the answer's body to its end, `None` when the connection failed.
pub(super) async fn read(response: Response<Incoming>) -> Option<Answer> {
    let (parts, body) = response.into_parts();
    let body = body.collect().await.ok()?.to_bytes();
    Some((parts, body))
}

/// The header's value, empty when the answer has none.
pub(super) fn header<'a>(answer: &'a response::Parts, name: &str) -> &'a str {
    answer
        .headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
}

pub(super) fn with_token(request: request::Builder, token: &Token) -> request::Builder {
    request.header(AUTHORIZATION, bearer(token))
}

pub(super) fn as_caller(request: request::Builder, caller: u32) -> request::Builder {
    with_token(request, &token(caller))
}

/// A browser's page load.
pub(super) fn navigation(path: &str) -> request::Builder {
    Request::get(path).header("sec-fetch-mode", "navigate")
}

pub(super) async fn connection(server: &TestServer, protocol: Protocol) -> Http {
    Http::over(protocol, tcp(server.address).await).await
}

/// A connection that is `caller`'s, having loaded the page over it.
pub(super) async fn connection_of(server: &TestServer, protocol: Protocol, caller: u32) -> Http {
    let mut http = connection(server, protocol).await;
    let (page, body) = http.send(as_caller(navigation("/"), caller)).await;
    assert_eq!((page.status, &body[..]), (StatusCode::OK, PAGE.as_bytes()));
    http
}

/// As many connections of `caller` as one may hold.
pub(super) async fn every_connection_of(
    server: &TestServer,
    protocol: Protocol,
    caller: u32,
) -> Vec<Http> {
    let mut held = Vec::new();
    for _ in 0..HTTP_PER_CALLER.get() {
        held.push(connection_of(server, protocol, caller).await);
    }
    held
}

/// The length of the body a `HEAD` was answered without.
pub(super) fn length_of((answer, body): &Answer) -> usize {
    assert!(body.is_empty(), "a body: {body:?}");
    let length = header(answer, CONTENT_LENGTH.as_str());
    length.parse().unwrap_or_else(|_| panic!("{length:?}"))
}
