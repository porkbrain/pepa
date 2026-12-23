//! Accepting TCP connections, bounding TLS and first-request waits, and
//! draining HTTP/1.1 and HTTP/2 connections cleanly.

use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::ops::ControlFlow;
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use hyper::body::Incoming;
use hyper::server::conn::{http1, http2};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::server::TlsStream;

use crate::Drain;
use crate::conf::ACCEPT_RETRY;

/// What [`accept`] does with spawned connection tasks once its [`Drain`]
/// starts and the listening socket is dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitForConnections {
    /// Leave spawned connection tasks running for a later close phase (such as
    /// a service stopping intake before flushing batches and closing sockets).
    Detached,
    /// Wait until every spawned connection task has finished.
    UntilClosed,
}

/// Service-specific admission around the shared [`accept`] loop.
pub trait Accept: Send + 'static {
    /// State acquired before `listener.accept()`, `()` when admission inspects
    /// the peer address after accepting.
    type Before: Send + 'static;
    /// State handed to [`Self::serve`] for each accepted connection.
    type Admitted: Send + 'static;

    /// Waits until the service is ready to call `listener.accept()`.
    fn before_accept(&self) -> impl Future<Output = Self::Before> + Send;

    /// Admits or refuses an accepted connection, or breaks out of the accept
    /// loop when the service's slot pool closes.
    fn admit(
        &self,
        before: Self::Before,
        stream: TcpStream,
        peer: SocketAddr,
    ) -> impl Future<Output = ControlFlow<(), Option<Self::Admitted>>> + Send;

    /// Serves one admitted connection on its own task.
    fn serve(admitted: Self::Admitted) -> impl Future<Output = ()> + Send;
}

/// Accepts TCP connections from `listener` until `drain` starts or `acceptor`
/// stops, retrying transient accept errors after `ACCEPT_RETRY`.
pub async fn accept<A: Accept>(
    listener: TcpListener,
    drain: Drain,
    wait: WaitForConnections,
    acceptor: A,
) {
    let mut connections = JoinSet::new();
    loop {
        let next = async {
            let before = acceptor.before_accept().await;
            let (stream, peer) = accept_stream(&listener).await;
            acceptor.admit(before, stream, peer).await
        };
        let mut next = std::pin::pin!(next);
        // Check the drain first so nothing new is accepted once it starts.
        let outcome = loop {
            tokio::select! {
                biased;
                () = drain.started() => break None,
                Some(_) = connections.join_next(), if !connections.is_empty() => {}
                outcome = &mut next => break Some(outcome),
            }
        };
        let Some(outcome) = outcome else {
            break;
        };
        match outcome {
            ControlFlow::Continue(Some(admitted)) => match wait {
                WaitForConnections::Detached => {
                    tokio::spawn(A::serve(admitted));
                }
                WaitForConnections::UntilClosed => {
                    connections.spawn(A::serve(admitted));
                }
            },
            ControlFlow::Continue(None) => {}
            ControlFlow::Break(()) => break,
        }
    }
    // Drop the listener before waiting so a socket systemd passed queues
    // incoming connections for the next process while existing ones drain.
    drop(listener);
    while connections.join_next().await.is_some() {}
}

#[cfg(test)]
pub(crate) static ACCEPT_FAILURES: pepa_test_signals::PassCount =
    pepa_test_signals::PassCount::new();

async fn accept_stream(listener: &TcpListener) -> (TcpStream, SocketAddr) {
    loop {
        match listener.accept().await {
            Ok(accepted) => return accepted,
            Err(e) => {
                tracing::warn!(%e, "accepting a connection");
                #[cfg(test)]
                ACCEPT_FAILURES.record();
                tokio::time::sleep(ACCEPT_RETRY).await;
            }
        }
    }
}

/// HTTP protocol chosen by TLS ALPN.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Protocol {
    Http1,
    Http2,
}

/// Why [`accept_tls`] ended without a TLS stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsFailure {
    Cancelled,
    Timeout,
    Handshake,
}

/// Disables Nagle's algorithm on `stream` and runs the TLS handshake within
/// `timeout`, aborting early if `cancel` resolves first.
///
/// # Errors
///
/// Returns [`TlsFailure`] when cancelled, timed out, or rejected by TLS.
pub async fn accept_tls<C: Future<Output = ()>>(
    stream: TcpStream,
    acceptor: &TlsAcceptor,
    timeout: Duration,
    cancel: C,
) -> Result<(TlsStream<TcpStream>, Protocol), TlsFailure> {
    // Without TCP_NODELAY, Nagle's algorithm holds back TLS session tickets,
    // the first HTTP/2 answer or the welcome until the client's delayed ACK.
    if let Err(e) = stream.set_nodelay(true) {
        tracing::debug!(%e, "setting TCP_NODELAY");
    }
    let tls_due = Instant::now() + timeout;
    #[cfg(any(test, feature = "testing"))]
    crate::testing::TLS_DUE.record(tls_due);
    let handshake = acceptor.accept(stream);
    let stream = tokio::select! {
        biased;
        () = cancel => return Err(TlsFailure::Cancelled),
        finished = tokio::time::timeout_at(tls_due, handshake) => match finished {
            Ok(Ok(stream)) => stream,
            Ok(Err(_)) => return Err(TlsFailure::Handshake),
            Err(_) => return Err(TlsFailure::Timeout),
        },
    };
    let protocol = if stream.get_ref().1.alpn_protocol() == Some(b"h2") {
        Protocol::Http2
    } else {
        Protocol::Http1
    };
    Ok((stream, protocol))
}

/// What [`drive_http`] does once a connection's first request arrives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AfterFirstRequest {
    /// Keep serving requests until the service drains or `stop` resolves, then
    /// finish in-flight requests within `grace`.
    Serve { grace: Duration },
    /// Finish answering the first request within `grace` and close.
    Close { grace: Duration },
    /// Drop the connection at once without waiting for graceful shutdown.
    Abort,
    /// Drive the connection within `timeout` without `graceful_shutdown`, as
    /// while an HTTP/1.1 WebSocket upgrade finishes.
    Upgrade { timeout: Duration },
}

const UNDECIDED: u8 = 0;
const DECIDED: u8 = 1;

/// Records when a connection's first HTTP request arrives and what
/// [`drive_http`] should do next.
#[derive(Debug)]
pub struct FirstRequest {
    state: AtomicU8,
    decided: Mutex<Option<AfterFirstRequest>>,
    ready: Notify,
}

impl Default for FirstRequest {
    fn default() -> Self {
        Self::new()
    }
}

impl FirstRequest {
    #[must_use]
    pub fn new() -> Self {
        Self {
            state: AtomicU8::new(UNDECIDED),
            decided: Mutex::new(None),
            ready: Notify::new(),
        }
    }

    /// Sets the connection's post-first-request behavior if none was set yet.
    pub fn decide(&self, after: AfterFirstRequest) {
        if self.state.load(Ordering::Acquire) == DECIDED {
            return;
        }
        let mut guard = self.decided.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.is_none() {
            *guard = Some(after);
            self.state.store(DECIDED, Ordering::Release);
            drop(guard);
            self.ready.notify_one();
        }
    }

    fn get(&self) -> Option<AfterFirstRequest> {
        *self.decided.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn wait(&self) -> AfterFirstRequest {
        loop {
            let notified = self.ready.notified();
            let mut notified = std::pin::pin!(notified);
            notified.as_mut().enable();
            if let Some(after) = self.get() {
                return after;
            }
            notified.await;
        }
    }
}

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Hyper's HTTP/1.1 (plain or upgradeable) and HTTP/2 server connections.
pub trait HttpConnection: Future<Output = hyper::Result<()>> {
    fn graceful_shutdown(self: Pin<&mut Self>);
}

impl<I, B, S> HttpConnection for http1::Connection<I, S>
where
    I: hyper::rt::Read + hyper::rt::Write + Unpin + 'static,
    S: hyper::service::HttpService<Incoming, ResBody = B>,
    S::Error: Into<BoxError>,
    B: hyper::body::Body + 'static,
    B::Error: Into<BoxError>,
{
    fn graceful_shutdown(self: Pin<&mut Self>) {
        Self::graceful_shutdown(self);
    }
}

impl<I, B, S> HttpConnection for http1::UpgradeableConnection<I, S>
where
    I: hyper::rt::Read + hyper::rt::Write + Unpin + Send + 'static,
    S: hyper::service::HttpService<Incoming, ResBody = B>,
    S::Error: Into<BoxError>,
    B: hyper::body::Body + 'static,
    B::Error: Into<BoxError>,
{
    fn graceful_shutdown(self: Pin<&mut Self>) {
        Self::graceful_shutdown(self);
    }
}

impl<I, B, S, E> HttpConnection for http2::Connection<I, S, E>
where
    I: hyper::rt::Read + hyper::rt::Write + Unpin,
    S: hyper::service::HttpService<Incoming, ResBody = B>,
    S::Error: Into<BoxError>,
    B: hyper::body::Body + 'static,
    B::Error: Into<BoxError>,
    E: hyper::rt::bounds::Http2ServerConnExec<S::Future, B>,
{
    fn graceful_shutdown(self: Pin<&mut Self>) {
        Self::graceful_shutdown(self);
    }
}

/// Inputs to [`drive_http`].
pub struct DriveHttpArgs<'a, C, Cancel, Stop> {
    pub connection: C,
    pub first: &'a FirstRequest,
    pub first_request_timeout: Duration,
    /// Cancels the connection before its first request arrives (for example,
    /// when evicted for a newcomer).
    pub cancel: Cancel,
    pub drain: &'a Drain,
    /// Ends an active [`AfterFirstRequest::Serve`] connection (for example, at
    /// a lifetime cap, idle timeout or caller ban) and triggers graceful
    /// shutdown.
    pub stop: Stop,
}

impl<C, Cancel, Stop> fmt::Debug for DriveHttpArgs<'_, C, Cancel, Stop> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DriveHttpArgs")
            .field("first_request_timeout", &self.first_request_timeout)
            .field("drain_started", &self.drain.is_started())
            .finish_non_exhaustive()
    }
}

/// How [`drive_http`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpOutcome<S> {
    CancelledBeforeFirstRequest,
    FirstRequestTimeout,
    ClosedBeforeFirstRequest,
    Refused,
    Upgraded,
    Closed,
    Drained,
    Stopped(S),
}

/// Drives an HTTP/1.1 or HTTP/2 connection through its first-request deadline
/// (which `hyper`'s HTTP/2 preface read does not bound on its own) and then
/// through serving, draining or upgrading.
///
/// A [`Drain`] that starts before a just-accepted connection's first request
/// arrives still lets that first request arrive within `first_request_timeout`
/// and finishes answering it during graceful shutdown.
pub async fn drive_http<C, Cancel, Stop, S>(
    DriveHttpArgs {
        connection,
        first,
        first_request_timeout,
        cancel,
        drain,
        stop,
    }: DriveHttpArgs<'_, C, Cancel, Stop>,
) -> HttpOutcome<S>
where
    C: HttpConnection,
    Cancel: Future<Output = ()>,
    Stop: Future<Output = S>,
{
    let mut connection = std::pin::pin!(connection);
    let first_request_due = Instant::now() + first_request_timeout;
    #[cfg(any(test, feature = "testing"))]
    crate::testing::FIRST_REQUESTS_DUE.record(first_request_due);

    let after = tokio::select! {
        biased;
        () = cancel => return HttpOutcome::CancelledBeforeFirstRequest,
        ended = connection.as_mut() => {
            if let Err(e) = ended {
                tracing::debug!(%e, "http connection");
            }
            return match first.get() {
                Some(AfterFirstRequest::Abort) => HttpOutcome::CancelledBeforeFirstRequest,
                Some(AfterFirstRequest::Close { .. }) => HttpOutcome::Refused,
                Some(AfterFirstRequest::Upgrade { .. }) => HttpOutcome::Upgraded,
                Some(AfterFirstRequest::Serve { .. }) => HttpOutcome::Closed,
                None => HttpOutcome::ClosedBeforeFirstRequest,
            };
        }
        after = first.wait() => after,
        () = tokio::time::sleep_until(first_request_due) => {
            return HttpOutcome::FirstRequestTimeout;
        }
    };

    match after {
        AfterFirstRequest::Abort => HttpOutcome::CancelledBeforeFirstRequest,
        AfterFirstRequest::Close { grace } => {
            graceful_close(connection, grace).await;
            HttpOutcome::Refused
        }
        AfterFirstRequest::Upgrade { timeout } => {
            if let Ok(Err(e)) = tokio::time::timeout(timeout, connection).await {
                tracing::debug!(%e, "http upgrade");
            }
            HttpOutcome::Upgraded
        }
        AfterFirstRequest::Serve { grace } => {
            let outcome = if drain.is_started() {
                HttpOutcome::Drained
            } else {
                tokio::select! {
                    biased;
                    () = drain.started() => HttpOutcome::Drained,
                    reason = stop => HttpOutcome::Stopped(reason),
                    ended = connection.as_mut() => {
                        if let Err(e) = ended {
                            tracing::debug!(%e, "http connection");
                        }
                        return HttpOutcome::Closed;
                    }
                }
            };
            graceful_close(connection, grace).await;
            outcome
        }
    }
}

async fn graceful_close<C: HttpConnection>(mut connection: Pin<&mut C>, grace: Duration) {
    connection.as_mut().graceful_shutdown();
    if let Ok(Err(e)) = tokio::time::timeout(grace, connection).await {
        tracing::debug!(%e, "http graceful shutdown");
    }
}
