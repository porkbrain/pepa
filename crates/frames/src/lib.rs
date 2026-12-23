#![doc = include_str!("../README.md")]

use std::fmt;
use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::time::Duration;

use pepa_lifecycle::{ClientNotice, CloseReason};
use pepa_primitives::{Freeze, Rejection, Timestamp, U53};
use schemars::generate::{Contract, SchemaGenerator, SchemaSettings};
use schemars::transform::transform_subschemas;
use schemars::{JsonSchema, Schema};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

mod conf;

pub use conf::{
    HEARTBEAT, IN_FLIGHT, KEY_AHEAD, KEY_EXPIRY, MAX_MESSAGE, PROTOCOL_PARAM, SILENCE, TOKEN_PARAM,
};

/// Maximum or counted requests on a single connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Requests(NonZeroUsize);

impl Requests {
    /// # Panics
    ///
    /// Panics if `requests` is zero.
    #[must_use]
    pub const fn new(requests: usize) -> Self {
        match NonZeroUsize::new(requests) {
            Some(requests) => Self(requests),
            None => panic!("zero requests"),
        }
    }

    #[must_use]
    pub const fn get(self) -> usize {
        self.0.get()
    }
}

/// Identifies a version of the wire protocol and any app data hashed beside
/// it. A client presenting a different hash is closed with [`Close::Outdated`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProtocolHash(String);

impl ProtocolHash {
    #[must_use]
    pub fn new(hash: impl Into<String>) -> Self {
        Self(hash.into())
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ProtocolHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Pairs a reply with its request. The client picks it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ReqId(pub U53);

/// A logged command request from a client, keyed for idempotency.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[schemars(rename = "Request")]
pub struct Request<C> {
    pub req_id: ReqId,
    /// Parsed as any `Uuid` so a non-v7 key still yields `req_id` and is
    /// answered with [`ErrorCode::InvalidKey`] rather than closing the socket.
    pub idempotency_key: Uuid,
    pub command: C,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    Frozen,
    /// Send it again after reconnecting.
    Retry,
    /// The idempotency key is too old, or too far in the future.
    Expired,
    /// The idempotency key is not a version 7 UUID.
    InvalidKey,
    /// Too many requests arrived from this caller at once.
    TooFast,
}

impl From<Rejection> for ErrorCode {
    fn from(rejection: Rejection) -> Self {
        match rejection {
            Rejection::Frozen => Self::Frozen,
            Rejection::Retry => Self::Retry,
            Rejection::Expired => Self::Expired,
            Rejection::TooFast => Self::TooFast,
        }
    }
}

#[derive(Debug, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[schemars(rename = "Outcome")]
pub enum Outcome<R> {
    Ok(R),
    Error(ErrorCode),
}

#[derive(Debug, Serialize, JsonSchema)]
#[schemars(rename = "Reply")]
pub struct Reply<R> {
    req_id: ReqId,
    #[serde(flatten)]
    outcome: Outcome<R>,
}

/// Milliseconds since the Unix epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct UnixMillis(U53);

impl From<Timestamp> for UnixMillis {
    fn from(at: Timestamp) -> Self {
        Self(U53::saturating(u64::from(at)))
    }
}

impl From<UnixMillis> for Timestamp {
    fn from(at: UnixMillis) -> Self {
        Self::since_unix_epoch(Duration::from_millis(at.0.get()))
    }
}

/// A caller's id, in decimal: a browser's numbers don't hold every `u64`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
struct CallerId(String);

impl From<pepa_primitives::CallerId> for CallerId {
    fn from(caller: pepa_primitives::CallerId) -> Self {
        Self(caller.to_string())
    }
}

/// Empty payload for [`Welcome`] when an app adds no welcome fields of its own.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
pub struct NoExtra {}

/// The server's first message on a connection it let in.
/// `E` is flattened into the JSON object and must serialize as a struct or map
/// (use [`NoExtra`] when an app adds no fields).
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(rename = "Welcome")]
pub struct Welcome<E = NoExtra> {
    /// Server timestamp for clocking client idempotency keys.
    now: UnixMillis,
    /// Authenticated caller ID so a reconnecting client replays only commands
    /// queued for this caller.
    caller: CallerId,
    #[serde(flatten)]
    extra: E,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ServiceView {
    freeze: Freeze,
}

/// Sent when the service would otherwise have been silent for a while, so
/// the client knows the connection is alive.
#[derive(Debug, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Heartbeat {}

#[derive(Debug, Clone, Copy, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Notice {
    /// A handoff started; commands are answered with `retry` until it ends.
    Draining,
    /// The handoff failed and this service runs on.
    Resumed,
}

impl From<ClientNotice> for Notice {
    fn from(notice: ClientNotice) -> Self {
        match notice {
            ClientNotice::Draining => Self::Draining,
            ClientNotice::Resumed => Self::Resumed,
        }
    }
}

/// A framework frame the server sends on a connection.
#[derive(Debug, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[schemars(rename = "Frame")]
pub enum Frame<R, W> {
    Welcome(Welcome<W>),
    Service(ServiceView),
    Notice(Notice),
    Heartbeat(Heartbeat),
    /// Command reply, sent only to the connection that submitted the request.
    Reply(Reply<R>),
}

/// Every message a server may push: a framework frame or an app push.
#[derive(Debug, Serialize, JsonSchema)]
#[serde(untagged)]
#[schemars(rename = "Push")]
pub enum Push<R, W, P> {
    Frame(Frame<R, W>),
    App(P),
}

pepa_primitives::kinds! {
    /// Why a service closes a connection. The client's reaction to each is part
    /// of the protocol.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Close {
        /// The service stopped.
        Away,
        /// A malformed request.
        Policy,
        /// The client sent more than [`MAX_MESSAGE`].
        TooBig,
        /// A successor took over.
        Restart,
        /// No connection slot is free.
        Full,
        /// The same caller opened too many connections, and this is the oldest.
        Replaced,
        /// The credentials were refused, or are missing. The reason says why,
        /// as an [`Unauthorized`].
        Unauthorized,
        /// The client's protocol hash differs from the service's.
        Outdated,
        /// The caller is banned from this service.
        Banned,
        /// The service hasn't applied the change that admitted or unbanned the
        /// caller yet.
        Behind,
        /// The client didn't read what the service sent it.
        Slow,
        /// The caller opened too many sockets in a row, or still holds all
        /// their connections, closing ones included. The reason says when
        /// to try again, as a [`ReopenIn`].
        TooOften,
    }
}

/// How long until the service lets a caller open another socket, which a
/// [`Close::TooOften`]'s reason carries in whole milliseconds, rounded up.
/// The reason is empty when the service can't tell, as while the caller's
/// connections are still closing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReopenIn(pub Duration);

impl ReopenIn {
    #[must_use]
    pub fn reason(self) -> String {
        let millis = u64::try_from(self.0.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX);
        millis.to_string()
    }

    #[must_use]
    pub fn from_reason(reason: &str) -> Option<Self> {
        let millis: u64 = reason.parse().ok()?;
        (millis.to_string() == reason).then(|| Self(Duration::from_millis(millis)))
    }
}

impl Close {
    /// The WebSocket close code.
    #[must_use]
    pub const fn code(self) -> u16 {
        match self {
            Self::Away => 1001,
            Self::Policy => 1008,
            Self::TooBig => 1009,
            Self::Restart => 1012,
            Self::Full => 1013,
            Self::Replaced => 4001,
            Self::Unauthorized => 4002,
            Self::Outdated => 4003,
            Self::Banned => 4004,
            Self::Behind => 4005,
            Self::Slow => 4006,
            Self::TooOften => 4007,
        }
    }
}

pepa_primitives::kinds! {
    /// Why a service closed a connection as [`Close::Unauthorized`], which the
    /// close frame's reason names.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Unauthorized {
        NoCredentials,
        /// The upgrade came from a page of another origin.
        Foreign,
        /// Too old to accept without renewal.
        Old,
        Malformed,
        /// Signed with a key the service doesn't trust, as while a key is
        /// rotated.
        UnknownKey,
        BadSignature,
        WrongService,
        Expired,
    }
}

impl Unauthorized {
    /// The close frame's reason.
    #[must_use]
    pub fn reason(self) -> &'static str {
        match self {
            Self::NoCredentials => "no credentials",
            Self::Foreign => "another origin",
            Self::Old => "old credentials",
            Self::Malformed => "malformed credentials",
            Self::UnknownKey => "unknown key",
            Self::BadSignature => "bad signature",
            Self::WrongService => "wrong service",
            Self::Expired => "expired",
        }
    }
}

/// 1012 tells the client a new process is about to accept it, 1001 that the
/// service is going away.
impl From<CloseReason> for Close {
    fn from(reason: CloseReason) -> Self {
        match reason {
            CloseReason::Handoff => Self::Restart,
            CloseReason::Shutdown => Self::Away,
        }
    }
}

/// A message the server sends, encoded. `T` says which, so one can't be
/// sent where another belongs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Encoded<T> {
    text: String,
    message: PhantomData<fn() -> T>,
}

impl<T> Encoded<T> {
    /// Encodes an untagged payload of type `T` (such as an app push).
    ///
    /// # Panics
    ///
    /// Panics if `value` fails to serialize to JSON in memory.
    #[must_use]
    pub fn encode(value: &T) -> Self
    where
        T: Serialize,
    {
        Self::encode_as(value)
    }

    /// Encodes an outer wire wrapper (such as an app's tagged push enum) while
    /// keeping `T` as the phantom tag so one push cannot be sent where another
    /// belongs.
    ///
    /// # Panics
    ///
    /// Panics if `value` fails to serialize to JSON in memory.
    #[must_use]
    pub fn encode_as(value: &impl Serialize) -> Self {
        Self {
            text: serde_json::to_string(value).expect("serializing to memory never fails"),
            message: PhantomData,
        }
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.text
    }

    #[must_use]
    pub fn into_string(self) -> String {
        self.text
    }
}

/// Inputs to [`welcome`].
#[derive(Debug, Clone, Copy)]
pub struct WelcomeArgs<E = NoExtra> {
    pub now: Timestamp,
    pub caller: pepa_primitives::CallerId,
    pub extra: E,
}

#[must_use]
pub fn welcome<E: Serialize>(args: WelcomeArgs<E>) -> Encoded<Welcome<E>> {
    Encoded::encode_as(&Frame::<(), E>::Welcome(Welcome {
        now: args.now.into(),
        caller: args.caller.into(),
        extra: args.extra,
    }))
}

#[must_use]
pub fn reply<R: Serialize>(req_id: ReqId, outcome: Outcome<R>) -> Encoded<Reply<R>> {
    Encoded::encode_as(&Frame::<R, NoExtra>::Reply(Reply { req_id, outcome }))
}

#[must_use]
pub fn service(freeze: Freeze) -> Encoded<ServiceView> {
    Encoded::encode_as(&Frame::<(), NoExtra>::Service(ServiceView { freeze }))
}

/// Tag distinguishing synthetic service frames in client tests.
#[cfg(feature = "testing")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServiceMark(u64);

#[cfg(feature = "testing")]
impl ServiceMark {
    #[must_use]
    pub const fn new(mark: u64) -> Self {
        Self(mark)
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Encodes a synthetic unfrozen `service` frame with an extra `mark` field for
/// client tests.
#[cfg(feature = "testing")]
#[must_use]
pub fn service_marked(mark: ServiceMark) -> Encoded<ServiceView> {
    Encoded::encode_as(&json!({"service": {"freeze": Freeze::Unfrozen, "mark": mark.get()}}))
}

#[must_use]
pub fn notice(notice: ClientNotice) -> Encoded<Notice> {
    Encoded::encode_as(&Frame::<(), NoExtra>::Notice(notice.into()))
}

#[must_use]
pub fn heartbeat() -> Encoded<Heartbeat> {
    Encoded::encode_as(&Frame::<(), NoExtra>::Heartbeat(Heartbeat {}))
}

/// Merges JSON Schema definitions for server-serialized (`sent`) and
/// server-deserialized (`read`) types.
///
/// # Panics
///
/// Panics when a type present in both contracts serializes differently than it
/// deserializes.
#[must_use]
pub fn sent_and_read(
    sent: impl FnOnce(&mut SchemaGenerator),
    read: impl FnOnce(&mut SchemaGenerator),
) -> Map<String, Value> {
    let mut sent_generator = generator(Contract::Serialize);
    sent(&mut sent_generator);
    let mut read_generator = generator(Contract::Deserialize);
    read(&mut read_generator);
    let mut schemas = sent_generator.take_definitions(true);
    for (name, schema) in read_generator.take_definitions(true) {
        if let Some(written) = schemas.get(&name) {
            assert_eq!(written, &schema, "{name} is read differently than written");
        }
        schemas.insert(name, schema);
    }
    schemas
}

fn generator(contract: Contract) -> SchemaGenerator {
    SchemaSettings::default()
        .with(|settings| settings.contract = contract)
        .into_generator()
}

/// Combines the framework's close codes, limits, query parameter and the
/// doc-stripped `schemas` with an app's own hash inputs.
///
/// # Panics
///
/// When an app key collides with a framework key.
#[must_use]
pub fn hash_input(schemas: &Map<String, Value>, app: Map<String, Value>) -> Value {
    let schemas: Map<String, Value> = schemas
        .iter()
        .map(|(name, schema)| (name.clone(), without_docs(schema.clone())))
        .collect();
    let close: Vec<(&str, u16)> = Close::ALL.iter().map(|c| (c.name(), c.code())).collect();
    let unauthorized: Vec<(&str, &str)> = Unauthorized::ALL
        .iter()
        .map(|u| (u.name(), u.reason()))
        .collect();
    let mut all = Map::new();
    all.insert("schemas".to_owned(), Value::Object(schemas));
    all.insert("close".to_owned(), json!(close));
    all.insert("unauthorized".to_owned(), json!(unauthorized));
    all.insert("max_message".to_owned(), json!(MAX_MESSAGE.get()));
    all.insert("in_flight".to_owned(), json!(IN_FLIGHT.get()));
    all.insert("heartbeat_ms".to_owned(), json!(HEARTBEAT.as_millis()));
    all.insert("silence_ms".to_owned(), json!(SILENCE.as_millis()));
    all.insert("key_expiry_ms".to_owned(), json!(KEY_EXPIRY.as_millis()));
    all.insert("key_ahead_ms".to_owned(), json!(KEY_AHEAD.as_millis()));
    all.insert("protocol_param".to_owned(), json!(PROTOCOL_PARAM));
    for (key, value) in app {
        assert!(
            !all.contains_key(&key),
            "app hash input key `{key}` collides with framework input"
        );
        all.insert(key, value);
    }
    Value::Object(all)
}

/// First 16 hex digits of the SHA-256 digest of canonicalized `all`.
#[must_use]
pub fn digest(all: &Value) -> ProtocolHash {
    let mut canonical = String::new();
    write_canonical_json(all, &mut canonical);
    let digest = Sha256::digest(canonical);
    let mut head = [0; 8];
    head.copy_from_slice(&digest[..8]);
    ProtocolHash::new(format!("{:016x}", u64::from_be_bytes(head)))
}

fn write_canonical_json(value: &Value, out: &mut String) {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {
            out.push_str(&value.to_string());
        }
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_canonical_json(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            let sorted: std::collections::BTreeMap<&str, &Value> =
                map.iter().map(|(k, v)| (k.as_str(), v)).collect();
            out.push('{');
            for (index, (key, val)) in sorted.into_iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(key).expect("string key serializes"));
                out.push(':');
                write_canonical_json(val, out);
            }
            out.push('}');
        }
    }
}

fn without_docs(schema: Value) -> Value {
    fn strip(schema: &mut Schema) {
        schema.remove("title");
        schema.remove("description");
        transform_subschemas(&mut strip, schema);
    }
    let mut schema = Schema::try_from(schema).expect("schemars writes schemas");
    strip(&mut schema);
    schema.to_value()
}

#[cfg(test)]
mod tests;
