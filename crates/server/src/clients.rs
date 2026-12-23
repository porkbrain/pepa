//! Client connection acceptance, authentication, `HTTP/1.1` & `HTTP/2` request
//! handling, `WebSocket` upgrades, push draining and rate limiting.

pub mod connection;
pub mod http;
pub mod reasons;
pub mod registry;

use std::convert::Infallible;
use std::fmt;
use std::marker::PhantomData;

use hyper::header::HeaderMap;
use pepa_frames::{ReqId, Request};
use pepa_primitives::{Timestamp, Token};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::inbox_slot::PendingMarks;

#[cfg(test)]
use connection::Handshakes;
pub use connection::{
    AcceptArgs, AcceptingHandle, Address, DefaultWelcome, Gate, OriginPolicy, WelcomeBuilder,
    accept,
};
pub use http::{
    Authenticated, CredentialRenewal, HttpAsked, HttpRoutes, HttpSurface, NoRoutes, ResponseBody,
    RouteFuture, TooManyUnread, UnreadBodies, UnreadGuard, Upgraded, always, foreign_origin,
    parameter, plain,
};
pub use reasons::{
    AuthError, AuthFailureKind, HandshakeOutcome, HttpEnd, ServerClose, SocketEnd, Unregistered,
};
#[cfg(any(test, feature = "testing"))]
pub use registry::HeldOpen;
#[cfg(test)]
use registry::NoHttpSlot;
pub use registry::{
    CallerCount, Clients, ClientsObserver, ConnectionTimeouts, HandshakeTimings, LastOfCaller,
    RateBucket, Registered, RegisteredRoom, SentKind, WasClosing,
};

/// Extracts and verifies caller tokens on `HTTP` requests and `WebSocket`
/// upgrades at [`ServiceClock::wall_now`](crate::ServiceClock::wall_now).
pub trait Authenticator: fmt::Debug + Send + Sync + 'static {
    /// Candidate tokens carried by `headers` (for example from `Cookie` or
    /// `Authorization`), in verification order.
    fn tokens(&self, headers: &HeaderMap) -> Vec<Token>;

    /// Error returned when a request carries no candidate token.
    fn missing_credentials(&self) -> AuthError;

    /// Error returned when a cached token on an open `HTTP` connection has
    /// expired at `now`.
    fn expired_credentials(&self) -> AuthError;

    /// Verifies one candidate `token` at `now`.
    ///
    /// # Errors
    ///
    /// Returns [`AuthError`] when `token` is malformed, untrusted, expired or
    /// for another service.
    fn verify(&self, token: &Token, now: Timestamp) -> Result<Authenticated, AuthError>;

    /// Revalidates `cached` credentials on subsequent streams of an open `HTTP`
    /// connection at `now` without re-verifying cryptographic signatures.
    ///
    /// # Errors
    ///
    /// Returns [`Self::expired_credentials`] once `cached.expires` has passed.
    fn check_cached(
        &self,
        cached: &Authenticated,
        now: Timestamp,
    ) -> Result<Authenticated, AuthError> {
        if cached.expires.is_some_and(|expires| expires < now) {
            return Err(self.expired_credentials());
        }
        Ok(cached.clone())
    }
}

/// Returned by [`ClientFrames::decode`] when an incoming `WebSocket` text frame
/// is malformed, closing the socket with [`pepa_frames::Close::Policy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameDecodeError;

/// Decoded incoming `WebSocket` client frame.
#[derive(Debug)]
pub enum DecodedFrame<Cmd, Mark> {
    Command {
        req_id: ReqId,
        idempotency_key: Uuid,
        command: Cmd,
    },
    InboxMark {
        req_id: ReqId,
        mark: Mark,
    },
}

/// Decodes incoming client `WebSocket` frames into logged commands or inbox
/// marks, and encodes outgoing coalesced inbox mark pushes.
pub trait ClientFrames: fmt::Debug + Send + Sync + 'static {
    type Command: Send + 'static;
    type Reply: Serialize + Send + 'static;
    type Mark: Clone + Send + 'static;
    type MarkSummary: Clone + Send + Sync + 'static;

    /// Metric label used when recording compressed wire sizes of inbox snapshots.
    const INBOX_PUSH_LABEL: &'static str = "inbox";

    /// Decodes one incoming `UTF-8` `WebSocket` text message.
    ///
    /// # Errors
    ///
    /// Returns [`FrameDecodeError`] on invalid JSON or unknown frame variants.
    fn decode(
        &self,
        text: &str,
    ) -> Result<DecodedFrame<Self::Command, Self::Mark>, FrameDecodeError>;

    /// Encodes coalesced inbox mark updates into a `WebSocket` JSON text frame.
    fn encode_inbox_marks(&self, marks: PendingMarks<Self::Mark, Self::MarkSummary>) -> String;
}

/// Ready-made [`ClientFrames`] for services without an inbox: decodes
/// `{"request": pepa_frames::Request<Cmd>}`.
pub struct RequestOnlyFrames<Cmd, Ans>(PhantomData<fn() -> (Cmd, Ans)>);

impl<Cmd, Ans> RequestOnlyFrames<Cmd, Ans> {
    #[must_use]
    pub const fn new() -> Self {
        Self(PhantomData)
    }
}

impl<Cmd, Ans> Default for RequestOnlyFrames<Cmd, Ans> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Cmd, Ans> Clone for RequestOnlyFrames<Cmd, Ans> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<Cmd, Ans> Copy for RequestOnlyFrames<Cmd, Ans> {}

impl<Cmd, Ans> fmt::Debug for RequestOnlyFrames<Cmd, Ans> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RequestOnlyFrames").finish()
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum RequestOnlyEnvelope<Cmd> {
    Request(Request<Cmd>),
}

impl<Cmd, Ans> ClientFrames for RequestOnlyFrames<Cmd, Ans>
where
    Cmd: DeserializeOwned + Send + 'static,
    Ans: Serialize + Send + 'static,
{
    type Command = Cmd;
    type Reply = Ans;
    type Mark = Infallible;
    type MarkSummary = ();

    fn decode(
        &self,
        text: &str,
    ) -> Result<DecodedFrame<Self::Command, Self::Mark>, FrameDecodeError> {
        let RequestOnlyEnvelope::Request(req) =
            serde_json::from_str(text).map_err(|_| FrameDecodeError)?;
        Ok(DecodedFrame::Command {
            req_id: req.req_id,
            idempotency_key: req.idempotency_key,
            command: req.command,
        })
    }

    fn encode_inbox_marks(&self, marks: PendingMarks<Self::Mark, Self::MarkSummary>) -> String {
        match marks.marks.first() {
            Some(&never) => match never {},
            None => unreachable!("RequestOnlyFrames never queues inbox marks"),
        }
    }
}

#[cfg(test)]
mod tests;
