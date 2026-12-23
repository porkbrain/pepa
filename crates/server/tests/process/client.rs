//! TLS WebSocket and HTTPS test clients driving `Counter` sessions and
//! continuous handoff load without `SystemTime::now` or OS randomness.

use std::fmt::Write as _;
use std::io::{Cursor, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use hyper::StatusCode;
use pepa_example_counter::{CounterAnswer, CounterCommand, CounterDelta, CounterValue, RoomId};
use pepa_frames::{Close, MAX_MESSAGE, PROTOCOL_PARAM, UnixMillis};
use pepa_primitives::{CallerId, Freeze, IdempotencyKey, Timestamp};
use pepa_process_harness::TestWake;
use pepa_server::ws::{
    Compression, EXTENSION_HEADER, PayloadEncoding, deflate_message, inflate_message,
};
use pepa_server::{CommandCount, ItemCount};
use pepa_store::FactNumber;
use serde_json::{Value, json};
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use tungstenite::client::IntoClientRequest;
use tungstenite::handshake::HandshakeError;
use tungstenite::protocol::frame::coding::{Control, Data, OpCode};
use tungstenite::protocol::frame::{Frame, FrameHeader};
use tungstenite::{Message, WebSocket};
use uuid::Uuid;

use crate::rooms::{
    RoomStepSeq, RoomStepWeight, RoomTickFrame, decode_tick_frame, encode_room_step,
};
use crate::service::{AUTH_COOKIE, AdditionsView, PROTOCOL_HASH, token_for};

const SESSION_TIMEOUT: Duration = Duration::from_secs(30);
const POLL: Duration = Duration::from_millis(5);
const ANSWER_TIMEOUT: Duration = Duration::from_millis(200);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_millis(500);

type TlsStream = StreamOwned<ClientConnection, TcpStream>;
type TlsSocket = WebSocket<TlsStream>;

/// The answer, or the refusal's code.
type Reply = Result<CounterAnswer, String>;

#[derive(Debug, Clone, Copy)]
struct SocketTimeouts {
    connect: Duration,
    read: Duration,
    write: Option<Duration>,
}

const SESSION_TIMEOUTS: SocketTimeouts = SocketTimeouts {
    connect: SESSION_TIMEOUT,
    read: SESSION_TIMEOUT,
    write: Some(SESSION_TIMEOUT),
};
const LOAD_TIMEOUTS: SocketTimeouts = SocketTimeouts {
    connect: ANSWER_TIMEOUT,
    read: POLL,
    write: None,
};

pub(crate) struct TlsFixture {
    pub(crate) certificate: String,
    pub(crate) key: String,
    client: Arc<ClientConfig>,
}

pub(crate) static TLS: LazyLock<TlsFixture> = LazyLock::new(|| {
    let certified =
        rcgen::generate_simple_self_signed(["127.0.0.1".to_owned()]).expect("self-signed cert");
    let mut roots = RootCertStore::empty();
    roots
        .add(certified.cert.der().clone())
        .expect("root certificate");
    let provider = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider());
    let client = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    TlsFixture {
        certificate: certified.cert.pem(),
        key: certified.signing_key.serialize_pem(),
        client: Arc::new(client),
    }
});

fn tls_connect(address: SocketAddr, timeouts: SocketTimeouts) -> Result<TlsStream, String> {
    let stream = TcpStream::connect_timeout(&address, timeouts.connect)
        .map_err(|e| format!("connecting to {address}: {e}"))?;
    stream
        .set_nodelay(true)
        .and_then(|()| stream.set_read_timeout(Some(timeouts.read)))
        .and_then(|()| stream.set_write_timeout(timeouts.write))
        .map_err(|e| format!("configuring the socket: {e}"))?;
    let name = ServerName::IpAddress(address.ip().into());
    let tls = ClientConnection::new(Arc::clone(&TLS.client), name)
        .map_err(|e| format!("TLS connection: {e}"))?;
    Ok(StreamOwned::new(tls, stream))
}

/// A condition that holds for `wait` from now.
fn within(wait: Duration) -> impl Fn() -> bool {
    let deadline = Instant::now() + wait;
    move || Instant::now() < deadline
}

/// Builds a deterministic version-7 UUID keyed by the server's clock reading
/// and `(caller, seq)` so no `SystemTime::now` or `Uuid::now_v7` is called.
fn deterministic_v7_key(at: Timestamp, caller: CallerId, seq: u64) -> Uuid {
    let caller_num = u16::try_from(u64::from(caller) & 0xffff).unwrap_or(0);
    let mut random = [0_u8; 10];
    random[..2].copy_from_slice(&caller_num.to_be_bytes());
    random[2..].copy_from_slice(&seq.to_be_bytes());
    let key = IdempotencyKey::v7(at, random);
    Uuid::from_bytes(key.into())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MarkedPush {
    pub(crate) marks: Vec<FactNumber>,
    pub(crate) unmarked: ItemCount,
}

#[derive(Debug)]
pub(crate) struct Session {
    caller: CallerId,
    socket: TlsSocket,
    welcome_time: Timestamp,
    welcomed_at: Instant,
    next_req: u64,
    next_key_seq: u64,
    last_freeze: Option<Freeze>,
    last_total: Option<CounterValue>,
    last_additions: Option<AdditionsView>,
    last_marked: Option<MarkedPush>,
}

impl Session {
    pub(crate) fn connect(address: SocketAddr, caller: CallerId) -> Result<Self, String> {
        let mut socket = open_websocket(address, caller, SESSION_TIMEOUTS, || true)?;
        let (welcome_time, welcomed_caller) = read_welcome(&mut socket, within(SESSION_TIMEOUT))?;
        if welcomed_caller != caller.to_string() {
            return Err(format!(
                "welcome caller {welcomed_caller:?} != expected {caller}"
            ));
        }
        Ok(Self::new(caller, socket, welcome_time))
    }

    fn new(caller: CallerId, socket: TlsSocket, welcome_time: Timestamp) -> Self {
        Self {
            caller,
            socket,
            welcome_time,
            welcomed_at: Instant::now(),
            next_req: 0,
            next_key_seq: 0,
            last_freeze: None,
            last_total: None,
            last_additions: None,
            last_marked: None,
        }
    }

    pub(crate) fn estimated_now(&self) -> Timestamp {
        self.welcome_time.saturating_add(self.welcomed_at.elapsed())
    }

    pub(crate) fn next_key(&mut self) -> Uuid {
        self.next_key_seq += 1;
        let now = self.estimated_now();
        deterministic_v7_key(now, self.caller, self.next_key_seq)
    }

    /// Sends `command` under a fresh key and returns the key, failing unless
    /// the answer is `expected`.
    pub(crate) fn expect_answer(
        &mut self,
        command: &CounterCommand,
        expected: CounterAnswer,
    ) -> Result<Uuid, String> {
        let key = self.next_key();
        let answer = self.send_command(key, command)?;
        let expected = Ok(expected);
        if answer != expected {
            return Err(format!(
                "caller {}: {command:?} answered {answer:?}, expected {expected:?}",
                self.caller
            ));
        }
        Ok(key)
    }

    pub(crate) fn send_command(
        &mut self,
        key: Uuid,
        command: &CounterCommand,
    ) -> Result<Reply, String> {
        self.try_command(key, command, within(SESSION_TIMEOUT))?
            .ok_or_else(|| format!("no reply to {command:?}"))
    }

    pub(crate) fn send_mark(&mut self, through_fact: FactNumber) -> Result<Reply, String> {
        self.try_mark(through_fact, within(SESSION_TIMEOUT))?
            .ok_or_else(|| format!("no reply to a mark through {through_fact:?}"))
    }

    fn try_command(
        &mut self,
        key: Uuid,
        command: &CounterCommand,
        keep_waiting: impl Fn() -> bool,
    ) -> Result<Option<Reply>, String> {
        self.next_req += 1;
        let req_id = self.next_req;
        let frame = json!({
            "request": {
                "req_id": req_id,
                "idempotency_key": key,
                "command": command,
            }
        });
        self.exchange_reply(req_id, &frame, keep_waiting)
    }

    fn try_mark(
        &mut self,
        through_fact: FactNumber,
        keep_waiting: impl Fn() -> bool,
    ) -> Result<Option<Reply>, String> {
        self.next_req += 1;
        let req_id = self.next_req;
        let frame = json!({
            "mark_additions": {
                "req_id": req_id,
                "through_fact": through_fact.get(),
            }
        });
        self.exchange_reply(req_id, &frame, keep_waiting)
    }

    /// `None` once `keep_waiting` no longer holds, asked after each read that
    /// didn't bring the reply.
    fn exchange_reply(
        &mut self,
        req_id: u64,
        frame: &Value,
        keep_waiting: impl Fn() -> bool,
    ) -> Result<Option<Reply>, String> {
        self.socket
            .send(Message::text(frame.to_string()))
            .map_err(|e| format!("sending request {req_id}: {e}"))?;
        loop {
            if let SocketRead::Json(value) = self.read_socket()? {
                if let Some(reply) = value.get("reply")
                    && reply["req_id"] == json!(req_id)
                {
                    if let Some(ok) = reply.get("ok") {
                        let answer: CounterAnswer = serde_json::from_value(ok.clone())
                            .map_err(|e| format!("decoding CounterAnswer: {e}"))?;
                        return Ok(Some(Ok(answer)));
                    }
                    let code = reply["error"].as_str().unwrap_or("?").to_owned();
                    return Ok(Some(Err(code)));
                }
                self.record_push(&value)?;
            }
            if !keep_waiting() {
                return Ok(None);
            }
        }
    }

    fn newest_addition(&self) -> Option<FactNumber> {
        let items = self.last_additions.as_ref()?.items();
        items.last().map(|&(fact, _)| fact)
    }

    pub(crate) fn wait_for_freeze(&mut self, expected: Freeze) -> Result<(), String> {
        while self.last_freeze != Some(expected) {
            let value = self.read_json_frame()?;
            self.record_push(&value)?;
        }
        Ok(())
    }

    pub(crate) fn wait_for_total(&mut self, expected: CounterValue) -> Result<(), String> {
        while self.last_total != Some(expected) {
            let value = self.read_json_frame()?;
            self.record_push(&value)?;
        }
        Ok(())
    }

    pub(crate) fn wait_for_additions(
        &mut self,
        predicate: impl Fn(&AdditionsView) -> bool,
    ) -> Result<AdditionsView, String> {
        loop {
            if let Some(view) = &self.last_additions
                && predicate(view)
            {
                return Ok(view.clone());
            }
            let value = self.read_json_frame()?;
            self.record_push(&value)?;
        }
    }

    pub(crate) fn wait_for_marked_push(
        &mut self,
        expected_unmarked: ItemCount,
    ) -> Result<MarkedPush, String> {
        loop {
            if let Some(marked) = &self.last_marked
                && marked.unmarked == expected_unmarked
            {
                return Ok(marked.clone());
            }
            let value = self.read_json_frame()?;
            self.record_push(&value)?;
        }
    }

    pub(crate) fn wait_for_close(mut self) -> Result<(), String> {
        loop {
            match self.socket.read() {
                Ok(Message::Close(_)) => {
                    let _ = self.socket.flush();
                    return Ok(());
                }
                Ok(Message::Ping(_)) => {
                    let _ = self.socket.flush();
                }
                Ok(_) => {}
                Err(e) => return Err(format!("waiting for close frame: {e}")),
            }
        }
    }

    fn record_push(&mut self, value: &Value) -> Result<(), String> {
        if let Some(service) = value.get("service") {
            let freeze: Freeze = serde_json::from_value(service["freeze"].clone())
                .map_err(|e| format!("decoding service.freeze: {e}"))?;
            self.last_freeze = Some(freeze);
        } else if let Some(total) = value.get("total") {
            self.last_total = total.as_i64().map(CounterValue::new);
        } else if let Some(additions) = value.get("additions") {
            let view: AdditionsView = serde_json::from_value(additions.clone())
                .map_err(|e| format!("decoding additions view: {e}"))?;
            self.last_additions = Some(view);
        } else if let Some(marked) = value.get("additions_marked") {
            let raw_marks: Vec<u64> = serde_json::from_value(marked["marks"].clone())
                .map_err(|e| format!("decoding marked.marks: {e}"))?;
            let marks = raw_marks.into_iter().map(FactNumber::new).collect();
            let unmarked = ItemCount::new(
                usize::try_from(
                    marked["unmarked"]
                        .as_u64()
                        .ok_or_else(|| "missing marked.unmarked".to_owned())?,
                )
                .map_err(|e| e.to_string())?,
            );
            self.last_marked = Some(MarkedPush { marks, unmarked });
        }
        Ok(())
    }

    fn read_json_frame(&mut self) -> Result<Value, String> {
        loop {
            match self.read_socket()? {
                SocketRead::Json(value) => return Ok(value),
                SocketRead::OtherFrame => {}
                SocketRead::TimedOut => {
                    return Err("timed out reading a socket frame".to_owned());
                }
            }
        }
    }

    fn read_socket(&mut self) -> Result<SocketRead, String> {
        match self.socket.read() {
            Ok(Message::Text(text)) => serde_json::from_str(text.as_str())
                .map(SocketRead::Json)
                .map_err(|e| format!("decoding JSON push: {e}")),
            Ok(Message::Ping(_)) => {
                let _ = self.socket.flush();
                Ok(SocketRead::OtherFrame)
            }
            Ok(Message::Close(frame)) => {
                let _ = self.socket.flush();
                Err(format!("socket closed unexpectedly: {frame:?}"))
            }
            Ok(_) => Ok(SocketRead::OtherFrame),
            Err(e) if timed_out(&e) => Ok(SocketRead::TimedOut),
            Err(e) => Err(format!("reading socket frame: {e}")),
        }
    }
}

/// What one read of a [`Session`]'s socket brought.
enum SocketRead {
    Json(Value),
    OtherFrame,
    TimedOut,
}

fn timed_out(err: &tungstenite::Error) -> bool {
    matches!(
        err,
        tungstenite::Error::Io(e)
            if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut)
    )
}

/// Retries a handshake whose reads time out while `keep_waiting` holds.
fn open_websocket(
    address: SocketAddr,
    caller: CallerId,
    timeouts: SocketTimeouts,
    keep_waiting: impl Fn() -> bool,
) -> Result<TlsSocket, String> {
    let stream = tls_connect(address, timeouts)?;
    let mut request = format!("wss://{address}/?{PROTOCOL_PARAM}={PROTOCOL_HASH}")
        .into_client_request()
        .map_err(|e| format!("building WebSocket request: {e}"))?;
    let cookie = format!("{AUTH_COOKIE}={}", token_for(caller).as_str());
    request.headers_mut().insert(
        "cookie",
        cookie.parse().map_err(|e| format!("cookie: {e}"))?,
    );
    request.headers_mut().insert(
        "origin",
        format!("https://{address}")
            .parse()
            .map_err(|e| format!("origin: {e}"))?,
    );
    let mut handshake = tungstenite::client(request, stream);
    loop {
        match handshake {
            Ok((socket, _)) => return Ok(socket),
            Err(HandshakeError::Interrupted(mid)) if keep_waiting() => {
                handshake = mid.handshake();
            }
            Err(e) => return Err(format!("WebSocket handshake to {address}: {e}")),
        }
    }
}

/// Reads until the welcome while `keep_waiting` holds, asked after each read
/// that didn't bring it.
fn read_welcome(
    socket: &mut TlsSocket,
    keep_waiting: impl Fn() -> bool,
) -> Result<(Timestamp, String), String> {
    loop {
        match socket.read() {
            Ok(Message::Text(text)) => {
                let message: Value = serde_json::from_str(text.as_str())
                    .map_err(|e| format!("decoding welcome JSON: {e}"))?;
                if let Some(welcome) = message.get("welcome") {
                    let millis: UnixMillis = serde_json::from_value(welcome["now"].clone())
                        .map_err(|e| format!("decoding welcome.now: {e}"))?;
                    let caller = welcome["caller"]
                        .as_str()
                        .ok_or_else(|| "missing welcome.caller".to_owned())?
                        .to_owned();
                    return Ok((Timestamp::from(millis), caller));
                }
            }
            Ok(Message::Ping(_)) => {
                let _ = socket.flush();
            }
            Ok(Message::Close(frame)) => {
                return Err(format!("closed before welcome: {frame:?}"));
            }
            Ok(_) => {}
            Err(e) if timed_out(&e) => {}
            Err(e) => return Err(format!("reading welcome: {e}")),
        }
        if !keep_waiting() {
            return Err("gave up waiting for the welcome".to_owned());
        }
    }
}

/// Performs an HTTPS `GET` against `address` and returns `(status_code, body)`.
pub(crate) fn https_get(
    address: SocketAddr,
    path: &str,
    caller: Option<CallerId>,
) -> Result<(StatusCode, String), String> {
    let mut tls_stream = tls_connect(address, SESSION_TIMEOUTS)?;
    let cookie_line = match caller {
        Some(id) => format!("Cookie: {AUTH_COOKIE}={}\r\n", token_for(id).as_str()),
        None => String::new(),
    };
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {address}\r\nOrigin: https://{address}\r\n\
         {cookie_line}Connection: close\r\n\r\n"
    );
    tls_stream
        .write_all(request.as_bytes())
        .map_err(|e| format!("HTTPS write: {e}"))?;
    let mut raw = String::new();
    tls_stream
        .read_to_string(&mut raw)
        .map_err(|e| format!("HTTPS read: {e}"))?;
    let (head, body) = raw
        .split_once("\r\n\r\n")
        .ok_or_else(|| format!("malformed HTTP response:\n{raw}"))?;
    let status_line = head.lines().next().unwrap_or_default();
    let raw_code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| format!("missing status code: {status_line}"))?
        .parse()
        .map_err(|e| format!("invalid status code: {e}"))?;
    let code = StatusCode::from_u16(raw_code).map_err(|e| format!("invalid status code: {e}"))?;
    Ok((code, body.to_owned()))
}

/// Summary returned when [`Load::stop`] joins all client threads.
#[derive(Debug, Default)]
pub(crate) struct LoadOutcome {
    pub(crate) acknowledged_commands: Vec<(CallerId, Uuid)>,
    pub(crate) acknowledged_marks: Vec<(CallerId, FactNumber)>,
}

impl LoadOutcome {
    pub(crate) fn extend(&mut self, later: Self) {
        self.acknowledged_commands
            .extend(later.acknowledged_commands);
        self.acknowledged_marks.extend(later.acknowledged_marks);
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct AcknowledgedMark {
    commands: usize,
    marks: usize,
}

/// Continuous retrying WebSocket load across `callers`, exercising commands and
/// optional inbox marks across `SIGHUP` handoffs.
pub(crate) struct Load {
    stop: Arc<AtomicBool>,
    threads: Vec<JoinHandle<()>>,
    outcome: Arc<Mutex<LoadOutcome>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MarkTraffic {
    WithMarks,
    CommandsOnly,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct PacedLoadArgs<'a> {
    pub(crate) address: SocketAddr,
    pub(crate) callers: &'a [CallerId],
    pub(crate) marks: MarkTraffic,
    pub(crate) wake: &'a TestWake,
    /// How long each caller waits after one command before its next.
    pub(crate) pause: Duration,
}

impl Load {
    pub(crate) fn start(
        address: SocketAddr,
        callers: &[CallerId],
        marks: MarkTraffic,
        wake: &TestWake,
    ) -> Self {
        Self::paced(PacedLoadArgs {
            address,
            callers,
            marks,
            wake,
            pause: POLL,
        })
    }

    pub(crate) fn paced(args: PacedLoadArgs<'_>) -> Self {
        let PacedLoadArgs {
            address,
            callers,
            marks,
            wake,
            pause,
        } = args;
        let stop = Arc::new(AtomicBool::new(false));
        let outcome = Arc::new(Mutex::new(LoadOutcome::default()));
        let threads = callers
            .iter()
            .map(|&caller| {
                let worker = LoadWorker {
                    address,
                    caller,
                    marks,
                    pause,
                    stop: Arc::clone(&stop),
                    outcome: Arc::clone(&outcome),
                    wake: wake.clone(),
                };
                std::thread::spawn(move || worker.run())
            })
            .collect();
        Self {
            stop,
            threads,
            outcome,
        }
    }

    pub(crate) fn mark(&self) -> AcknowledgedMark {
        let guard = self.outcome.lock().unwrap_or_else(PoisonError::into_inner);
        AcknowledgedMark {
            commands: guard.acknowledged_commands.len(),
            marks: guard.acknowledged_marks.len(),
        }
    }

    pub(crate) fn count_since(&self, mark: AcknowledgedMark) -> CommandCount {
        let count = self
            .outcome
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .acknowledged_commands
            .len()
            .saturating_sub(mark.commands);
        CommandCount::new(count as u64)
    }

    pub(crate) fn acknowledged_any_mark(&self) -> bool {
        !self
            .outcome
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .acknowledged_marks
            .is_empty()
    }

    pub(crate) fn commands_acknowledged_for_all_since(
        &self,
        mark: AcknowledgedMark,
        callers: &[CallerId],
    ) -> bool {
        let guard = self.outcome.lock().unwrap_or_else(PoisonError::into_inner);
        let since = &guard.acknowledged_commands[mark.commands..];
        callers
            .iter()
            .all(|caller| since.iter().any(|(sent_by, _)| sent_by == caller))
    }

    pub(crate) fn marks_acknowledged_for_all_since(
        &self,
        mark: AcknowledgedMark,
        callers: &[CallerId],
    ) -> bool {
        let guard = self.outcome.lock().unwrap_or_else(PoisonError::into_inner);
        let since = &guard.acknowledged_marks[mark.marks..];
        callers
            .iter()
            .all(|caller| since.iter().any(|(marked_by, _)| marked_by == caller))
    }

    pub(crate) fn stop(self) -> LoadOutcome {
        self.stop.store(true, Ordering::Relaxed);
        for thread in self.threads {
            let _ = thread.join();
        }
        let mut guard = self.outcome.lock().unwrap_or_else(PoisonError::into_inner);
        std::mem::take(&mut *guard)
    }
}

struct LoadWorker {
    address: SocketAddr,
    caller: CallerId,
    marks: MarkTraffic,
    pause: Duration,
    stop: Arc<AtomicBool>,
    outcome: Arc<Mutex<LoadOutcome>>,
    wake: TestWake,
}

impl LoadWorker {
    fn run(self) {
        let mut live: Option<Session> = None;
        let mut key_seq = 0_u64;
        let mut pending_key: Option<Uuid> = None;
        let mut last_marked = FactNumber::ZERO;

        while !self.stop.load(Ordering::Relaxed) {
            let Some(session) = live.as_mut() else {
                live = self.connect_retrying();
                if live.is_none() {
                    std::thread::sleep(POLL);
                }
                continue;
            };

            let key = *pending_key.get_or_insert_with(|| {
                key_seq += 1;
                deterministic_v7_key(session.estimated_now(), self.caller, 100_000 + key_seq)
            });
            let command = CounterCommand::Add(CounterDelta::new(1));
            match session.try_command(key, &command, within(ANSWER_TIMEOUT)) {
                Ok(Some(Ok(_))) => {
                    self.outcome()
                        .acknowledged_commands
                        .push((self.caller, key));
                    pending_key = None;
                    self.wake.ring();

                    // Periodically mark the latest seen addition fact when enabled.
                    if self.marks == MarkTraffic::WithMarks
                        && let Some(newest) = session.newest_addition()
                        && newest > last_marked
                    {
                        match session.try_mark(newest, within(ANSWER_TIMEOUT)) {
                            Ok(Some(Ok(_))) => {
                                last_marked = newest;
                                self.outcome()
                                    .acknowledged_marks
                                    .push((self.caller, newest));
                                self.wake.ring();
                            }
                            Ok(Some(Err(_)) | None) => {}
                            Err(_) => live = None,
                        }
                    }
                }
                Ok(Some(Err(code)))
                    if !matches!(code.as_str(), "retry" | "frozen" | "too_fast") =>
                {
                    pending_key = None;
                }
                Ok(Some(Err(_)) | None) => {}
                Err(_) => live = None,
            }
            std::thread::sleep(self.pause);
        }
    }

    fn outcome(&self) -> MutexGuard<'_, LoadOutcome> {
        self.outcome.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn connect_retrying(&self) -> Option<Session> {
        let running = || !self.stop.load(Ordering::Relaxed);
        let handshaking = within(HANDSHAKE_TIMEOUT);
        let mut socket = open_websocket(self.address, self.caller, LOAD_TIMEOUTS, || {
            handshaking() && running()
        })
        .ok()?;
        let welcoming = within(HANDSHAKE_TIMEOUT);
        let (welcome_time, _) = read_welcome(&mut socket, || welcoming() && running()).ok()?;
        Some(Session::new(self.caller, socket, welcome_time))
    }
}

/// Whether a received binary room frame was compressed with `permessage-deflate`
/// (`RSV1` set on the wire).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WireDeflated {
    Yes,
    No,
}

#[derive(Debug)]
enum RoomEvent {
    Tick {
        frame: RoomTickFrame,
        deflated: WireDeflated,
    },
    Closed {
        code: u16,
        reason: String,
    },
}

/// Synchronous raw TLS WebSocket client for `/rooms/<id>`, exercising both
/// plain and stateless `permessage-deflate` binary frames directly on the wire.
pub(crate) struct RoomClient {
    stream: TlsStream,
    buffer: BytesMut,
    compression: Compression,
}

impl RoomClient {
    pub(crate) fn connect(
        address: SocketAddr,
        room: RoomId,
        caller: CallerId,
        compression: Compression,
    ) -> Result<Self, String> {
        let mut stream = tls_connect(address, SESSION_TIMEOUTS)?;
        let mut req = format!(
            "GET /rooms/{room}?{PROTOCOL_PARAM}={PROTOCOL_HASH} HTTP/1.1\r\n\
             Host: {address}\r\n\
             Origin: https://{address}\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
             Sec-WebSocket-Version: 13\r\n\
             Cookie: {AUTH_COOKIE}={}\r\n",
            token_for(caller).as_str()
        );
        if compression == Compression::Deflate {
            let _ = writeln!(
                req,
                "Sec-WebSocket-Extensions: {}\r",
                EXTENSION_HEADER.to_str().expect("ASCII extension header")
            );
        }
        req.push_str("\r\n");
        stream
            .write_all(req.as_bytes())
            .and_then(|()| stream.flush())
            .map_err(|e| format!("writing room upgrade: {e}"))?;

        let (headers, buffer) = read_upgrade_headers(&mut stream)?;
        let lower = headers.to_ascii_lowercase();
        let negotiated = lower.contains("sec-websocket-extensions:")
            && lower.contains("permessage-deflate")
            && lower.contains("client_no_context_takeover")
            && lower.contains("server_no_context_takeover");
        match compression {
            Compression::Deflate if !negotiated => {
                return Err(format!(
                    "expected permessage-deflate negotiation:\n{headers}"
                ));
            }
            Compression::Plain if lower.contains("sec-websocket-extensions:") => {
                return Err(format!("unexpected extension on plain upgrade:\n{headers}"));
            }
            Compression::Deflate | Compression::Plain => {}
        }
        Ok(Self {
            stream,
            buffer,
            compression,
        })
    }

    pub(crate) fn send_step(
        &mut self,
        seq: RoomStepSeq,
        weight: RoomStepWeight,
    ) -> Result<(), String> {
        let raw = encode_room_step(seq, weight);
        let (payload, rsv1) = match self.compression {
            Compression::Deflate => {
                let deflated = deflate_message(&raw)
                    .ok_or_else(|| "expected compressible binary step frame".to_owned())?;
                (deflated, true)
            }
            Compression::Plain => (Bytes::from(raw), false),
        };
        let mut frame = Frame::message(payload, OpCode::Data(Data::Binary), true);
        frame.header_mut().rsv1 = rsv1;
        self.write_masked(frame)
    }

    pub(crate) fn wait_for_tick(
        &mut self,
        predicate: impl Fn(&RoomTickFrame, WireDeflated) -> bool,
    ) -> Result<(RoomTickFrame, WireDeflated), String> {
        loop {
            match self.next_event()? {
                RoomEvent::Tick { frame, deflated } if predicate(&frame, deflated) => {
                    return Ok((frame, deflated));
                }
                RoomEvent::Tick { .. } => {}
                RoomEvent::Closed { code, reason } => {
                    return Err(format!(
                        "room socket closed ({code}, {reason:?}) while waiting for tick"
                    ));
                }
            }
        }
    }

    pub(crate) fn wait_for_close_code(&mut self, expected: Close) -> Result<String, String> {
        loop {
            match self.next_event()? {
                RoomEvent::Tick { .. } => {}
                RoomEvent::Closed { code, reason } => {
                    if code != expected.code() {
                        return Err(format!(
                            "expected close code {}, got {code} ({reason:?})",
                            expected.code()
                        ));
                    }
                    return Ok(reason);
                }
            }
        }
    }

    fn next_event(&mut self) -> Result<RoomEvent, String> {
        loop {
            let frame = self.read_raw_frame()?;
            match frame.header().opcode {
                OpCode::Control(Control::Ping) => {
                    let pong = Frame::pong(Bytes::copy_from_slice(frame.payload()));
                    let _ = self.write_masked(pong);
                }
                OpCode::Control(Control::Pong) => {}
                OpCode::Control(Control::Close) => {
                    let payload = frame.payload();
                    let (code, reason) = if payload.len() >= 2 {
                        let code = u16::from_be_bytes([payload[0], payload[1]]);
                        let reason = String::from_utf8_lossy(&payload[2..]).into_owned();
                        (code, reason)
                    } else {
                        (1005, String::new())
                    };
                    let reply = Frame::close(None);
                    let _ = self.write_masked(reply);
                    return Ok(RoomEvent::Closed { code, reason });
                }
                OpCode::Data(Data::Binary) => return self.finish_binary_message(&frame),
                other => {
                    return Err(format!(
                        "unexpected opcode on binary room socket: {other:?}"
                    ));
                }
            }
        }
    }

    fn finish_binary_message(&mut self, first: &Frame) -> Result<RoomEvent, String> {
        let encoding = PayloadEncoding::of_header(first.header());
        if self.compression == Compression::Plain && encoding == PayloadEncoding::Deflated {
            return Err("server set RSV1 on plain room socket".to_owned());
        }
        let mut combined = BytesMut::from(first.payload());
        let mut done = first.header().is_final;
        while !done {
            let cont = self.read_raw_frame()?;
            match cont.header().opcode {
                OpCode::Control(Control::Ping) => {
                    let pong = Frame::pong(Bytes::copy_from_slice(cont.payload()));
                    let _ = self.write_masked(pong);
                }
                OpCode::Control(Control::Pong) => {}
                OpCode::Data(Data::Continue) => {
                    if cont.header().rsv1 {
                        return Err("RSV1 set on continuation frame".to_owned());
                    }
                    done = cont.header().is_final;
                    combined.extend_from_slice(cont.payload());
                }
                other => {
                    return Err(format!("unexpected frame mid-binary message: {other:?}"));
                }
            }
        }
        let (raw_bytes, deflated) = match encoding {
            PayloadEncoding::Deflated => {
                let inflated = inflate_message(&combined, MAX_MESSAGE)
                    .map_err(|e| format!("inflating binary tick frame: {e:?}"))?;
                (inflated, WireDeflated::Yes)
            }
            PayloadEncoding::Plain => (combined.to_vec(), WireDeflated::No),
        };
        let frame = decode_tick_frame(&raw_bytes)?;
        Ok(RoomEvent::Tick { frame, deflated })
    }

    fn read_raw_frame(&mut self) -> Result<Frame, String> {
        loop {
            let mut cursor = Cursor::new(&self.buffer[..]);
            let parsed = FrameHeader::parse(&mut cursor)
                .map_err(|e| format!("parsing server WebSocket header: {e}"))?;
            if let Some((header, len)) = parsed {
                let head_len = usize::try_from(cursor.position()).map_err(|e| e.to_string())?;
                let payload_len = usize::try_from(len).map_err(|e| e.to_string())?;
                if self.buffer.len() >= head_len + payload_len {
                    if header.mask.is_some() {
                        return Err("server sent a masked WebSocket frame".to_owned());
                    }
                    self.buffer.advance(head_len);
                    let payload = self.buffer.split_to(payload_len).freeze();
                    return Ok(Frame::from_payload(header, payload));
                }
            }
            let mut chunk = [0_u8; 4096];
            match self.stream.read(&mut chunk) {
                Ok(0) => return Err("EOF on room WebSocket".to_owned()),
                Ok(n) => self.buffer.extend_from_slice(&chunk[..n]),
                Err(e) => return Err(format!("reading room WebSocket: {e}")),
            }
        }
    }

    fn write_masked(&mut self, mut frame: Frame) -> Result<(), String> {
        frame.header_mut().mask = Some([0x5a, 0xa5, 0x3c, 0xc3]);
        let mut encoded = BytesMut::with_capacity(frame.len());
        frame
            .format(&mut (&mut encoded).writer())
            .map_err(|e| format!("formatting masked frame: {e}"))?;
        self.stream
            .write_all(&encoded)
            .and_then(|()| self.stream.flush())
            .map_err(|e| format!("writing masked frame: {e}"))
    }
}

fn read_upgrade_headers(stream: &mut TlsStream) -> Result<(String, BytesMut), String> {
    let mut buffer = BytesMut::new();
    loop {
        let mut chunk = [0_u8; 1024];
        let n = stream
            .read(&mut chunk)
            .map_err(|e| format!("reading 101 headers: {e}"))?;
        if n == 0 {
            return Err("EOF before 101 Switching Protocols".to_owned());
        }
        buffer.extend_from_slice(&chunk[..n]);
        if let Some(end) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = buffer.split_to(end + 4);
            let headers = String::from_utf8(head.to_vec())
                .map_err(|e| format!("non-ASCII 101 headers: {e}"))?;
            if !headers.starts_with("HTTP/1.1 101 ") {
                return Err(format!("expected 101 Switching Protocols, got:\n{headers}"));
            }
            return Ok((headers, buffer));
        }
    }
}
