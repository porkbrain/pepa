//! Why connections close or are refused during admission, mapped to `WebSocket`
//! close frames and neutral metric labels.

use pepa_frames::{Close, ReopenIn, Unauthorized};
use pepa_lifecycle::CloseReason;

/// Why credentials on an `HTTP` request or `WebSocket` upgrade were refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuthError {
    pub unauthorized: Unauthorized,
    /// Label for the service's handshake metric when a `WebSocket` upgrade
    /// fails with this error.
    pub metric_label: &'static str,
    pub kind: AuthFailureKind,
}

/// Whether re-authenticating can cure an [`AuthError`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthFailureKind {
    /// Missing, expired, malformed or wrong-service credentials.
    Recoverable,
    /// Untrusted key or bad signature (`503 Service Unavailable` over `HTTP`).
    Fault,
}

/// Server-initiated close reasons pushed to an open `WebSocket` connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerClose {
    Lifecycle(CloseReason),
    Full,
    TooOften,
    Slow,
    Replaced,
    Banned,
}

impl ServerClose {
    #[must_use]
    pub fn code(self) -> Close {
        match self {
            Self::Lifecycle(reason) => reason.into(),
            Self::Full => Close::Full,
            Self::TooOften => Close::TooOften,
            Self::Slow => Close::Slow,
            Self::Replaced => Close::Replaced,
            Self::Banned => Close::Banned,
        }
    }

    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Lifecycle(CloseReason::Handoff) => "handoff",
            Self::Lifecycle(CloseReason::Shutdown) => "shutdown",
            Self::Full => "full",
            Self::TooOften => "too_often",
            Self::Slow => "slow_notices",
            Self::Replaced => "replaced",
            Self::Banned => "banned",
        }
    }
}

/// Why an admitted `WebSocket` connection ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SocketEnd {
    Closed(ServerClose),
    TooBig,
    Malformed,
    WriteTimeout,
    WriteFailed,
    /// Client sent a close frame.
    ClientClosed,
    /// Client disconnected without a close frame or broke framing.
    ClientGone,
    /// Server dropped its connection channels.
    ServerGone,
}

impl From<crate::pushes::ServerGone> for SocketEnd {
    fn from(_: crate::pushes::ServerGone) -> Self {
        Self::ServerGone
    }
}

impl SocketEnd {
    pub(crate) fn ending(self) -> Ending {
        match self {
            Self::Closed(close) => Ending::Close(close.code(), ""),
            Self::TooBig => Ending::Close(Close::TooBig, "message too big"),
            Self::Malformed => Ending::Close(Close::Policy, "malformed request"),
            Self::ClientClosed => Ending::Answer,
            Self::WriteTimeout | Self::WriteFailed | Self::ClientGone | Self::ServerGone => {
                Ending::Drop
            }
        }
    }

    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Closed(close) => close.label(),
            Self::TooBig => "too_big",
            Self::Malformed => "policy",
            Self::WriteTimeout => "write_timeout",
            Self::WriteFailed => "write_error",
            Self::ClientClosed => "client_closed",
            Self::ClientGone => "client_gone",
            Self::ServerGone => "server_gone",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ending {
    Close(Close, &'static str),
    Answer,
    Drop,
}

const CLOSED_FOR_NEWCOMER: &str = "closed_for_newcomer";

/// How a connection past `TLS` that never became an upgraded `WebSocket` ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpEnd {
    Served,
    Refused,
    Idle,
    ClosedForNewcomer,
    Closed,
}

impl HttpEnd {
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Served => "served",
            Self::Refused => "refused",
            Self::Idle => "idle",
            Self::ClosedForNewcomer => CLOSED_FOR_NEWCOMER,
            Self::Closed => "closed",
        }
    }
}

/// Why an authenticated `WebSocket` upgrade received no connection slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unregistered {
    Closing(CloseReason),
    Banned,
    Full,
    /// Caller holds all allowed connections, closing ones included.
    CallerFull,
    /// Caller opened too many sockets in a row.
    TooOften(ReopenIn),
}

impl Unregistered {
    #[must_use]
    pub const fn close(self) -> ServerClose {
        match self {
            Self::Closing(reason) => ServerClose::Lifecycle(reason),
            Self::Banned => ServerClose::Banned,
            Self::Full => ServerClose::Full,
            Self::CallerFull | Self::TooOften(_) => ServerClose::TooOften,
        }
    }

    #[must_use]
    pub fn reason(self) -> String {
        match self {
            Self::TooOften(reopen_in) => reopen_in.reason(),
            Self::Closing(_) | Self::Banned | Self::Full | Self::CallerFull => String::new(),
        }
    }

    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Closing(_) => "closing",
            Self::Banned => "banned",
            Self::Full => "full",
            Self::CallerFull => "caller_full",
            Self::TooOften(_) => "too_often",
        }
    }
}

/// Outcome of a non-`HTTP` connection admission attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandshakeOutcome {
    Ok,
    AddressFull,
    TlsTimeout,
    TlsFailed,
    ClosedForNewcomer,
    Outdated,
    Foreign,
    AuthRefused(&'static str),
    Behind,
    Unregistered(Unregistered),
}

impl HandshakeOutcome {
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::AddressFull => "address_full",
            Self::TlsTimeout => "tls_timeout",
            Self::TlsFailed => "tls_failed",
            Self::ClosedForNewcomer => CLOSED_FOR_NEWCOMER,
            Self::Outdated => "outdated",
            Self::Foreign => "foreign",
            Self::AuthRefused(label) => label,
            Self::Behind => "behind",
            Self::Unregistered(unregistered) => unregistered.label(),
        }
    }
}

/// Why a connection never became a registered `WebSocket`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refused {
    TlsTimeout,
    TlsFailed,
    ClosedForNewcomer,
    Http(HttpEnd),
    Outdated,
    Foreign,
    Auth(AuthError),
    Behind,
    Unregistered(Unregistered),
}

impl Refused {
    pub(crate) const fn handshake_outcome(self) -> Option<HandshakeOutcome> {
        match self {
            Self::Http(_) => None,
            Self::TlsTimeout => Some(HandshakeOutcome::TlsTimeout),
            Self::TlsFailed => Some(HandshakeOutcome::TlsFailed),
            Self::ClosedForNewcomer => Some(HandshakeOutcome::ClosedForNewcomer),
            Self::Outdated => Some(HandshakeOutcome::Outdated),
            Self::Foreign => Some(HandshakeOutcome::Foreign),
            Self::Auth(err) => Some(HandshakeOutcome::AuthRefused(err.metric_label)),
            Self::Behind => Some(HandshakeOutcome::Behind),
            Self::Unregistered(u) => Some(HandshakeOutcome::Unregistered(u)),
        }
    }
}

#[cfg(test)]
mod tests;
