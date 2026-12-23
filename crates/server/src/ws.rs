//! Server-side `WebSocket` framing and stateless RFC 7692 `permessage-deflate`
//! compression (`server_no_context_takeover; client_no_context_takeover`).

use std::cell::RefCell;
use std::io::Cursor;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, ready};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use flate2::{Compress, Decompress, FlushCompress, FlushDecompress, Status};
use hyper::header::{HeaderMap, HeaderValue, SEC_WEBSOCKET_EXTENSIONS};
use pepa_frames::MAX_MESSAGE;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tungstenite::protocol::frame::coding::{CloseCode, Control, Data, OpCode};
use tungstenite::protocol::frame::{CloseFrame, Frame, FrameHeader, Utf8Bytes};

use crate::conf::{MAX_WRITE_BUFFER, MIN_COMPRESS_BYTES, PIECE, READ_BUFFER};

/// Longest RFC 6455 frame header: 2 base bytes, 8 length bytes, 4 mask bytes.
const MAX_FRAME_HEADER: usize = 14;

/// Longest payload RFC 6455 allows on a control frame (`Close`, `Ping`, `Pong`).
const MAX_CONTROL_PAYLOAD: usize = 125;

/// Stack buffer per `poll_read` call, matching [`READ_BUFFER`].
const READ_SCRATCH: usize = 4 * 1024;
const _: () = assert!(READ_SCRATCH as u64 == READ_BUFFER.get());

/// Empty uncompressed stored-block tail stripped by RFC 7692 §7.2.1 and
/// restored before inflating by §7.2.2.
const SYNC_TRAILER: [u8; 4] = [0x00, 0x00, 0xff, 0xff];

/// Final empty stored block (`BFINAL = 1, BTYPE = 00`) proving a synced
/// RFC 7692 payload ended on a byte-aligned block boundary with no pending bits.
const FINAL_EMPTY_BLOCK: [u8; 5] = [0x01, 0x00, 0x00, 0xff, 0xff];

/// Fixed `Sec-WebSocket-Extensions` answer when `permessage-deflate` is
/// accepted: neither side carries an LZ77 sliding window across messages, so
/// idle sockets hold zero `zlib` window memory and shared pushes compress once.
pub const EXTENSION_HEADER: HeaderValue = HeaderValue::from_static(
    "permessage-deflate; server_no_context_takeover; client_no_context_takeover",
);

thread_local! {
    static DEFLATER: RefCell<Compress> =
        RefCell::new(Compress::new(flate2::Compression::fast(), false));
    static INFLATER: RefCell<Decompress> = RefCell::new(Decompress::new(false));
}

/// Whether a `WebSocket` negotiated `permessage-deflate`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    Plain,
    Deflate,
}

/// How a `WebSocket` data message's payload is encoded on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadEncoding {
    Plain,
    Deflated,
}

impl PayloadEncoding {
    #[must_use]
    pub fn of_header(header: &FrameHeader) -> Self {
        Self::from_rsv1(header.rsv1)
    }

    fn from_rsv1(rsv1: bool) -> Self {
        if rsv1 { Self::Deflated } else { Self::Plain }
    }
}

/// Whether a `WebSocket` data message carries UTF-8 text or opaque bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataKind {
    Text,
    Binary,
}

impl DataKind {
    #[must_use]
    pub const fn opcode(self) -> Data {
        match self {
            Self::Text => Data::Text,
            Self::Binary => Data::Binary,
        }
    }
}

/// Whether a compressed payload lookup was the first on this [`WireMessage`]
/// or [`BinaryMessage`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FirstCompressed {
    Yes,
    No,
}

/// Wire bytes to write for a [`WireMessage`] or [`BinaryMessage`], how they
/// are encoded, and whether this lookup was the first compressed read of that
/// message.
#[derive(Debug, PartialEq, Eq)]
pub struct WirePayload {
    pub bytes: Bytes,
    pub encoding: PayloadEncoding,
    pub first_compressed: FirstCompressed,
}

#[derive(Debug, Default)]
struct LazyDeflate(OnceLock<Option<Bytes>>);

impl LazyDeflate {
    #[cfg(any(test, feature = "testing"))]
    fn is_initialized(&self) -> bool {
        self.0.get().is_some()
    }

    fn payload(
        &self,
        raw: &[u8],
        to_bytes: impl FnOnce() -> Bytes,
        compression: Compression,
    ) -> WirePayload {
        if compression == Compression::Deflate {
            let mut first = FirstCompressed::No;
            let deflated = self.0.get_or_init(|| {
                first = FirstCompressed::Yes;
                deflate_message(raw)
            });
            if let Some(bytes) = deflated {
                return WirePayload {
                    bytes: bytes.clone(),
                    encoding: PayloadEncoding::Deflated,
                    first_compressed: first,
                };
            }
            return WirePayload {
                bytes: to_bytes(),
                encoding: PayloadEncoding::Plain,
                first_compressed: first,
            };
        }
        WirePayload {
            bytes: to_bytes(),
            encoding: PayloadEncoding::Plain,
            first_compressed: FirstCompressed::No,
        }
    }
}

#[derive(Debug)]
struct WireMessageInner {
    text: Utf8Bytes,
    deflated: LazyDeflate,
}

/// A UTF-8 `WebSocket` message whose RFC 7692 level-1 raw deflate payload is
/// computed lazily on the first compressed write and shared across every
/// recipient.
#[derive(Debug, Clone)]
pub struct WireMessage {
    inner: Arc<WireMessageInner>,
}

impl WireMessage {
    #[must_use]
    pub fn new(text: Utf8Bytes) -> Self {
        Self {
            inner: Arc::new(WireMessageInner {
                text,
                deflated: LazyDeflate::default(),
            }),
        }
    }

    #[must_use]
    pub fn shared_text(&self) -> Utf8Bytes {
        self.inner.text.clone()
    }

    #[must_use]
    pub fn text(&self) -> &Utf8Bytes {
        &self.inner.text
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn is_deflated(&self) -> bool {
        self.inner.deflated.is_initialized()
    }

    #[must_use]
    pub fn payload(&self, compression: Compression) -> WirePayload {
        self.inner.deflated.payload(
            self.inner.text.as_bytes(),
            || Bytes::from(self.inner.text.clone()),
            compression,
        )
    }

    #[must_use]
    pub fn frames(&self, compression: Compression) -> Vec<Frame> {
        let payload = self.payload(compression);
        pieces_of(DataKind::Text, payload.bytes, payload.encoding)
    }
}

impl From<Utf8Bytes> for WireMessage {
    fn from(text: Utf8Bytes) -> Self {
        Self::new(text)
    }
}

impl From<String> for WireMessage {
    fn from(text: String) -> Self {
        Self::new(Utf8Bytes::from(text))
    }
}

#[derive(Debug)]
struct BinaryMessageInner {
    bytes: Bytes,
    deflated: LazyDeflate,
}

/// A binary `WebSocket` message whose RFC 7692 level-1 raw deflate payload is
/// computed lazily on the first compressed write and shared across every
/// recipient.
#[derive(Debug, Clone)]
pub struct BinaryMessage {
    inner: Arc<BinaryMessageInner>,
}

impl BinaryMessage {
    #[must_use]
    pub fn new(bytes: Bytes) -> Self {
        Self {
            inner: Arc::new(BinaryMessageInner {
                bytes,
                deflated: LazyDeflate::default(),
            }),
        }
    }

    #[must_use]
    pub fn shared_bytes(&self) -> Bytes {
        self.inner.bytes.clone()
    }

    #[must_use]
    pub fn bytes(&self) -> &Bytes {
        &self.inner.bytes
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn is_deflated(&self) -> bool {
        self.inner.deflated.is_initialized()
    }

    #[must_use]
    pub fn payload(&self, compression: Compression) -> WirePayload {
        self.inner
            .deflated
            .payload(&self.inner.bytes, || self.inner.bytes.clone(), compression)
    }

    #[must_use]
    pub fn frames(&self, compression: Compression) -> Vec<Frame> {
        let payload = self.payload(compression);
        pieces_of(DataKind::Binary, payload.bytes, payload.encoding)
    }
}

impl From<Bytes> for BinaryMessage {
    fn from(bytes: Bytes) -> Self {
        Self::new(bytes)
    }
}

impl From<Vec<u8>> for BinaryMessage {
    fn from(bytes: Vec<u8>) -> Self {
        Self::new(Bytes::from(bytes))
    }
}

/// Negotiates stateless `permessage-deflate` from `Sec-WebSocket-Extensions`
/// per RFC 6455 §9.1 and RFC 7692 §7.1, picking the first compatible offer.
#[must_use]
pub fn negotiate_compression(headers: &HeaderMap) -> Compression {
    let mut offers = Vec::new();
    for header in headers.get_all(SEC_WEBSOCKET_EXTENSIONS) {
        let Ok(text) = header.to_str() else {
            return Compression::Plain;
        };
        let Some(parts) = split_unquoted(text, b',') else {
            return Compression::Plain;
        };
        for offer in parts {
            let offer = offer.trim();
            if offer.is_empty() {
                return Compression::Plain;
            }
            offers.push(offer);
        }
    }
    for offer in offers {
        if accepts_offer(offer) {
            return Compression::Deflate;
        }
    }
    Compression::Plain
}

fn accepts_offer(offer: &str) -> bool {
    let Some(mut parts) = split_unquoted(offer, b';').map(Vec::into_iter) else {
        return false;
    };
    let Some(name) = parts.next() else {
        return false;
    };
    if name.trim() != "permessage-deflate" {
        return false;
    }
    let mut server_no_context = false;
    let mut client_no_context = false;
    let mut client_window_bits = false;
    for raw_param in parts {
        let raw_param = raw_param.trim();
        if raw_param.is_empty() {
            return false;
        }
        let (param, value) = match raw_param.split_once('=') {
            Some((name, val)) => (name.trim(), Some(val.trim())),
            None => (raw_param, None),
        };
        match param {
            "server_no_context_takeover" => {
                if server_no_context || value.is_some() {
                    return false;
                }
                server_no_context = true;
            }
            "client_no_context_takeover" => {
                if client_no_context || value.is_some() {
                    return false;
                }
                client_no_context = true;
            }
            "client_max_window_bits" => {
                if client_window_bits {
                    return false;
                }
                if let Some(bits) = value
                    && !valid_window_bits(bits)
                {
                    return false;
                }
                client_window_bits = true;
            }
            // Shared pushes compress once with a 15-bit window, so offers
            // constraining `server_max_window_bits` or naming unknown
            // parameters are declined in favour of any fallback offer.
            _ => return false,
        }
    }
    true
}

fn valid_window_bits(raw: &str) -> bool {
    let unquoted = if raw.starts_with('"') || raw.ends_with('"') {
        let Some(inner) = raw.strip_prefix('"').and_then(|s| s.strip_suffix('"')) else {
            return false;
        };
        inner
    } else {
        raw
    };
    matches!(
        unquoted,
        "8" | "9" | "10" | "11" | "12" | "13" | "14" | "15"
    )
}

fn split_unquoted(input: &str, delimiter: u8) -> Option<Vec<&str>> {
    let bytes = input.as_bytes();
    let mut out = Vec::new();
    let mut start = 0;
    let mut in_quotes = false;
    let mut escaped = false;
    for (idx, &byte) in bytes.iter().enumerate() {
        if escaped {
            escaped = false;
            continue;
        }
        if in_quotes {
            match byte {
                b'\\' => escaped = true,
                b'"' => in_quotes = false,
                _ => {}
            }
        } else if byte == b'"' {
            in_quotes = true;
        } else if byte == delimiter {
            out.push(&input[start..idx]);
            start = idx + 1;
        }
    }
    if in_quotes || escaped {
        return None;
    }
    out.push(&input[start..]);
    Some(out)
}

/// Compresses `text` with level-1 raw DEFLATE and strips the trailing sync
/// marker per RFC 7692 §7.2.1, returning `None` when `text` is below
/// [`MIN_COMPRESS_BYTES`] or doesn't shrink.
#[must_use]
pub fn deflate_message(text: &[u8]) -> Option<Bytes> {
    if text.len() < MIN_COMPRESS_BYTES.as_usize() {
        return None;
    }
    DEFLATER.with_borrow_mut(|compress| {
        compress.reset();
        let mut out = deflate_synced(compress, text)?;
        out.truncate(out.len() - SYNC_TRAILER.len());
        (out.len() < text.len()).then(|| Bytes::from(out))
    })
}

/// Deflates all of `text` with a sync flush, returning the output with its
/// sync marker, or `None` when the compressor fails or stops progressing.
fn deflate_synced(compress: &mut Compress, text: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity((text.len() / 2).max(64));
    // Every call but the last fills the buffer, which starts at half the text
    // and grows by at least 4 KiB, so more calls than this mean a hang.
    let mut calls_left = text.len() / 4096 + 8;
    loop {
        calls_left = calls_left.checked_sub(1)?;
        let in_pos = usize::try_from(compress.total_in()).expect("total_in <= text.len()");
        if out.len() == out.capacity() {
            out.reserve(4096);
        }
        let before_in = compress.total_in();
        let before_out = compress.total_out();
        let status = compress
            .compress_vec(&text[in_pos..], &mut out, FlushCompress::Sync)
            .ok()?;
        let done_in =
            usize::try_from(compress.total_in()).expect("total_in <= text.len()") == text.len();
        if done_in && out.len() < out.capacity() && out.ends_with(&SYNC_TRAILER) {
            break;
        }
        let progressed = compress.total_in() > before_in || compress.total_out() > before_out;
        if done_in && matches!(status, Status::Ok | Status::StreamEnd) && !progressed {
            break;
        }
    }
    out.ends_with(&SYNC_TRAILER).then_some(out)
}

/// Inflates a client's `permessage-deflate` payload per RFC 7692 §7.2.2 and
/// §7.2.3.4–7.2.3.5, aborting with [`WsError::TooBig`] the moment output
/// exceeds `max_bytes`.
///
/// # Errors
///
/// Returns [`WsError::TooBig`] when inflated bytes exceed `max_bytes`, or
/// [`WsError::Protocol`] when `compressed` is empty, truncated, corrupt, or
/// fails to terminate on a byte-aligned DEFLATE block boundary.
#[expect(
    clippy::missing_panics_doc,
    reason = "consumed and produced bytes never exceed input or chunk slice lengths"
)]
pub fn inflate_message(
    compressed: &[u8],
    max_bytes: pepa_primitives::Bytes,
) -> Result<Vec<u8>, WsError> {
    if compressed.is_empty() {
        return Err(WsError::Protocol);
    }
    let max = max_bytes.as_usize();
    INFLATER.with_borrow_mut(|decompress| {
        decompress.reset(false);
        let initial = compressed.len().saturating_mul(2).clamp(64, 4096).min(max);
        let mut out = Vec::with_capacity(initial);
        let mut chunk = [0_u8; 4096];
        let mut bare_final = false;
        for (is_trailer, input) in [(false, compressed), (true, &SYNC_TRAILER[..])] {
            if bare_final {
                break;
            }
            let mut pos = 0;
            // Every call that doesn't fail consumes input or writes output,
            // so more calls than this mean a hang.
            let mut calls_left = input.len().saturating_add(max).saturating_add(16);
            loop {
                calls_left = calls_left.checked_sub(1).ok_or(WsError::Protocol)?;
                let before_in = decompress.total_in();
                let before_out = decompress.total_out();
                let status = decompress
                    .decompress(&input[pos..], &mut chunk, FlushDecompress::Sync)
                    .map_err(|_| WsError::Protocol)?;
                let consumed = usize::try_from(decompress.total_in() - before_in)
                    .expect("consumed <= input.len()");
                let produced = usize::try_from(decompress.total_out() - before_out)
                    .expect("produced <= chunk.len()");
                pos += consumed;
                if out.len().saturating_add(produced) > max {
                    return Err(WsError::TooBig);
                }
                out.extend_from_slice(&chunk[..produced]);
                match status {
                    Status::StreamEnd => {
                        if !is_trailer && pos == input.len() {
                            bare_final = true;
                            break;
                        }
                        // RFC 7692 §7.2.3.4 / §7.2.3.5 allow a `BFINAL = 1`
                        // block followed by an empty stored block or further
                        // blocks in the same message.
                        decompress.reset(false);
                        if pos == input.len() {
                            break;
                        }
                    }
                    Status::Ok | Status::BufError => {
                        if pos == input.len() && produced < chunk.len() {
                            break;
                        }
                        if consumed == 0 && produced == 0 {
                            return Err(WsError::Protocol);
                        }
                    }
                }
            }
        }
        if !bare_final {
            let before_in = decompress.total_in();
            let before_out = decompress.total_out();
            let mut probe = [0_u8; 1];
            let status = decompress
                .decompress(&FINAL_EMPTY_BLOCK, &mut probe, FlushDecompress::Finish)
                .map_err(|_| WsError::Protocol)?;
            let consumed = decompress.total_in() - before_in;
            let produced = decompress.total_out() - before_out;
            if status != Status::StreamEnd
                || consumed != FINAL_EMPTY_BLOCK.len() as u64
                || produced != 0
            {
                return Err(WsError::Protocol);
            }
        }
        Ok(out)
    })
}

/// Splits `payload` into one or more `WebSocket` data frames of `kind` of at
/// most [`PIECE`], setting `RSV1` on the first frame alone when `encoding` is
/// [`PayloadEncoding::Deflated`].
#[must_use]
pub fn pieces_of(kind: DataKind, payload: Bytes, encoding: PayloadEncoding) -> Vec<Frame> {
    let piece = PIECE.as_usize();
    let deflated = encoding == PayloadEncoding::Deflated;
    let first_opcode = kind.opcode();
    if payload.len() <= piece {
        let mut frame = Frame::message(payload, OpCode::Data(first_opcode), true);
        frame.header_mut().rsv1 = deflated;
        return vec![frame];
    }
    let len = payload.len();
    (0..len)
        .step_by(piece)
        .map(|start| {
            let end = len.min(start + piece);
            let opcode = if start == 0 {
                first_opcode
            } else {
                Data::Continue
            };
            let mut frame =
                Frame::message(payload.slice(start..end), OpCode::Data(opcode), end == len);
            frame.header_mut().rsv1 = deflated && start == 0;
            frame
        })
        .collect()
}

/// Splits a UTF-8 text `payload` into one or more `WebSocket` data frames of
/// at most [`PIECE`], setting `RSV1` on the first frame alone when `encoding`
/// is [`PayloadEncoding::Deflated`].
#[must_use]
pub fn pieces(payload: Bytes, encoding: PayloadEncoding) -> Vec<Frame> {
    pieces_of(DataKind::Text, payload, encoding)
}

/// What a client frame stream yields to a connection task.
#[derive(Debug, PartialEq, Eq)]
pub enum Incoming {
    Text(Utf8Bytes),
    Binary(Bytes),
    Close,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WsError {
    TooBig,
    Protocol,
    Io,
}

/// Buffer capacities and incoming message size limit for a [`Socket`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SocketConfig {
    pub max_message: pepa_primitives::Bytes,
    pub read_buffer: pepa_primitives::Bytes,
    pub max_write_buffer: pepa_primitives::Bytes,
}

impl Default for SocketConfig {
    fn default() -> Self {
        Self {
            max_message: MAX_MESSAGE,
            read_buffer: READ_BUFFER,
            max_write_buffer: MAX_WRITE_BUFFER,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Active,
    ClosedByUs,
    ClosedByPeer,
    CloseAcknowledged,
    Terminated,
}

impl State {
    fn can_read(self) -> bool {
        matches!(self, Self::Active | Self::ClosedByUs)
    }
}

/// Whether `Socket::next` is still open or fused after an end or error, kept
/// separate from [`State`] so `TooBig` still writes its close frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadHalf {
    Open,
    Ended,
}

#[derive(Debug)]
struct Incomplete {
    kind: DataKind,
    buffer: BytesMut,
    encoding: PayloadEncoding,
}

/// Server-role `WebSocket` stream over `S`, supporting plain RFC 6455 and
/// stateless RFC 7692 `permessage-deflate`.
#[derive(Debug)]
pub struct Socket<S> {
    stream: S,
    compression: Compression,
    config: SocketConfig,
    state: State,
    read_half: ReadHalf,
    in_buffer: BytesMut,
    out_buffer: BytesMut,
    header: Option<(FrameHeader, usize)>,
    incomplete: Option<Incomplete>,
    additional_send: Option<Frame>,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Socket<S> {
    #[must_use]
    pub fn new(stream: S, compression: Compression) -> Self {
        Self::with_config(stream, compression, SocketConfig::default())
    }

    #[must_use]
    pub fn with_config(stream: S, compression: Compression, config: SocketConfig) -> Self {
        Self {
            stream,
            compression,
            config,
            state: State::Active,
            read_half: ReadHalf::Open,
            in_buffer: BytesMut::new(),
            out_buffer: BytesMut::new(),
            header: None,
            incomplete: None,
            additional_send: None,
        }
    }

    #[must_use]
    pub fn compression(&self) -> Compression {
        self.compression
    }

    #[cfg(test)]
    #[must_use]
    pub fn config(&self) -> SocketConfig {
        self.config
    }

    pub fn get_mut(&mut self) -> &mut S {
        &mut self.stream
    }

    /// Reads the next text or binary message or close frame, answering `Ping`
    /// frames along the way. Cancel-safe: all partial frame, fragment, and
    /// reply state lives in `self`.
    pub async fn next(&mut self) -> Option<Result<Incoming, WsError>> {
        std::future::poll_fn(|cx| self.poll_next(cx)).await
    }

    /// Formats and flushes one outgoing `WebSocket` frame.
    ///
    /// # Errors
    ///
    /// Returns [`WsError::Protocol`] if the socket is already closing or
    /// closed, or [`WsError::Io`] if the write buffer exceeds
    /// [`SocketConfig::max_write_buffer`] or the underlying stream fails.
    pub async fn send(&mut self, frame: Frame) -> Result<(), WsError> {
        if self.state != State::Active {
            return Err(WsError::Protocol);
        }
        self.queue_additional()?;
        if self.out_buffer.len().saturating_add(frame.len())
            > self.config.max_write_buffer.as_usize()
        {
            return Err(WsError::Io);
        }
        encode_frame(frame, &mut self.out_buffer)?;
        std::future::poll_fn(|cx| self.poll_flush_out(cx)).await
    }

    /// Compresses (when negotiated and worthwhile), fragments and flushes a
    /// UTF-8 [`WireMessage`].
    ///
    /// # Errors
    ///
    /// As [`Self::send`].
    pub async fn send_text(&mut self, message: &WireMessage) -> Result<(), WsError> {
        for frame in message.frames(self.compression) {
            self.send(frame).await?;
        }
        Ok(())
    }

    /// Compresses (when negotiated and worthwhile), fragments and flushes a
    /// [`BinaryMessage`].
    ///
    /// # Errors
    ///
    /// As [`Self::send`].
    pub async fn send_binary(&mut self, message: &BinaryMessage) -> Result<(), WsError> {
        for frame in message.frames(self.compression) {
            self.send(frame).await?;
        }
        Ok(())
    }

    /// Initiates or finishes the server's close frame write.
    ///
    /// # Errors
    ///
    /// Returns [`WsError::Io`] if encoding or flushing the close frame fails.
    pub async fn close(&mut self, ours: Option<CloseFrame>) -> Result<(), WsError> {
        if self.state == State::Active {
            self.state = State::ClosedByUs;
            self.additional_send = None;
            encode_frame(Frame::close(ours), &mut self.out_buffer)?;
        } else {
            self.queue_additional()?;
        }
        std::future::poll_fn(|cx| self.poll_flush_out(cx)).await
    }

    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Incoming, WsError>>> {
        if self.read_half == ReadHalf::Ended || self.state == State::Terminated {
            return Poll::Ready(None);
        }
        loop {
            if let Err(err) = self.queue_additional() {
                self.read_half = ReadHalf::Ended;
                return Poll::Ready(Some(Err(err)));
            }
            if !self.state.can_read() {
                match self.poll_flush_out(cx) {
                    Poll::Ready(Ok(())) => {
                        self.state = State::Terminated;
                        self.read_half = ReadHalf::Ended;
                        return Poll::Ready(None);
                    }
                    Poll::Ready(Err(err)) => {
                        self.state = State::Terminated;
                        self.read_half = ReadHalf::Ended;
                        return Poll::Ready(Some(Err(err)));
                    }
                    Poll::Pending => return Poll::Pending,
                }
            }
            if !self.out_buffer.is_empty()
                && let Poll::Ready(Err(err)) = self.poll_flush_out(cx)
            {
                self.read_half = ReadHalf::Ended;
                return Poll::Ready(Some(Err(err)));
            }
            let frame = match ready!(self.poll_read_frame(cx)) {
                Ok(Some(frame)) => frame,
                Ok(None) => {
                    // `ClosedByPeer` and `CloseAcknowledged` already returned
                    // in `!can_read()` above, so EOF here lacked a close frame.
                    self.state = State::Terminated;
                    self.read_half = ReadHalf::Ended;
                    return Poll::Ready(Some(Err(WsError::Protocol)));
                }
                Err(err) => {
                    self.read_half = ReadHalf::Ended;
                    return Poll::Ready(Some(Err(err)));
                }
            };
            match self.handle_frame(frame) {
                Ok(Some(incoming)) => {
                    if self.additional_send.is_some()
                        && self.queue_additional().is_ok()
                        && let Poll::Ready(Err(err)) = self.poll_flush_out(cx)
                    {
                        self.read_half = ReadHalf::Ended;
                        return Poll::Ready(Some(Err(err)));
                    }
                    return Poll::Ready(Some(Ok(incoming)));
                }
                Ok(None) => {}
                Err(err) => {
                    self.read_half = ReadHalf::Ended;
                    return Poll::Ready(Some(Err(err)));
                }
            }
        }
    }

    fn poll_read_frame(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<Frame>, WsError>> {
        loop {
            if self.header.is_none() {
                let len_indicator = self.in_buffer.get(1).map(|b| b & 0x7f);
                let mut cursor = Cursor::new(&self.in_buffer[..]);
                let parsed = FrameHeader::parse(&mut cursor).map_err(|_| WsError::Protocol)?;
                if let Some((header, length)) = parsed {
                    match len_indicator {
                        Some(126) if length < 126 => {
                            return Poll::Ready(Err(WsError::Protocol));
                        }
                        Some(127) if u16::try_from(length).is_ok() || (length >> 63) != 0 => {
                            return Poll::Ready(Err(WsError::Protocol));
                        }
                        _ => {}
                    }
                    let header_bytes =
                        usize::try_from(cursor.position()).expect("cursor position <= buffer len");
                    debug_assert!(header_bytes > 0, "a parsed frame header consumes bytes");
                    self.in_buffer.advance(header_bytes);
                    let len = self.validate_header(&header, length)?;
                    let reserve = len
                        .saturating_sub(self.in_buffer.len())
                        .min(self.config.read_buffer.as_usize());
                    self.in_buffer.reserve(reserve);
                    self.header = Some((header, len));
                } else {
                    self.in_buffer.reserve(MAX_FRAME_HEADER);
                }
            }
            if let Some((_, len)) = &self.header
                && self.in_buffer.len() >= *len
            {
                let (mut header, len) = self.header.take().expect("checked Some above");
                let mut payload = self.in_buffer.split_to(len);
                let Some(mask) = header.mask.take() else {
                    return Poll::Ready(Err(WsError::Protocol));
                };
                unmask(&mut payload, mask);
                if self.in_buffer.is_empty()
                    && self.in_buffer.capacity() > self.config.read_buffer.as_usize()
                {
                    self.in_buffer = BytesMut::new();
                }
                return Poll::Ready(Ok(Some(Frame::from_payload(header, payload.freeze()))));
            }
            let mut scratch = [0_u8; READ_SCRATCH];
            let mut read_buf = ReadBuf::new(&mut scratch);
            ready!(Pin::new(&mut self.stream).poll_read(cx, &mut read_buf))
                .map_err(|_| WsError::Io)?;
            let filled = read_buf.filled();
            if filled.is_empty() {
                return Poll::Ready(Ok(None));
            }
            self.in_buffer.extend_from_slice(filled);
        }
    }

    fn validate_header(&self, header: &FrameHeader, length: u64) -> Result<usize, WsError> {
        if header.mask.is_none() || header.rsv2 || header.rsv3 {
            return Err(WsError::Protocol);
        }
        match header.opcode {
            OpCode::Control(Control::Ping | Control::Pong | Control::Close) => {
                if !header.is_final || header.rsv1 || length > MAX_CONTROL_PAYLOAD as u64 {
                    return Err(WsError::Protocol);
                }
            }
            OpCode::Control(Control::Reserved(_)) | OpCode::Data(Data::Reserved(_)) => {
                return Err(WsError::Protocol);
            }
            OpCode::Data(Data::Text | Data::Binary) => {
                if self.incomplete.is_some() {
                    return Err(WsError::Protocol);
                }
                if header.rsv1 && self.compression == Compression::Plain {
                    return Err(WsError::Protocol);
                }
            }
            OpCode::Data(Data::Continue) => {
                if self.incomplete.is_none() || header.rsv1 {
                    return Err(WsError::Protocol);
                }
            }
        }
        if length > self.config.max_message.get() {
            return Err(WsError::TooBig);
        }
        let len = usize::try_from(length).map_err(|_| WsError::TooBig)?;
        if let OpCode::Data(Data::Continue) = header.opcode
            && let Some(incomplete) = &self.incomplete
            && incomplete.buffer.len().saturating_add(len) > self.config.max_message.as_usize()
        {
            return Err(WsError::TooBig);
        }
        Ok(len)
    }

    fn handle_frame(&mut self, frame: Frame) -> Result<Option<Incoming>, WsError> {
        let header = frame.header().clone();
        let payload = frame.into_payload();
        let max_message = self.config.max_message;
        match header.opcode {
            OpCode::Control(Control::Ping) => {
                if self.state == State::Active {
                    self.set_additional(Frame::pong(payload));
                }
                Ok(None)
            }
            OpCode::Control(Control::Pong) => Ok(None),
            OpCode::Control(Control::Close) => {
                let close = parse_close(&payload)?;
                Ok(self.on_close(close))
            }
            OpCode::Control(Control::Reserved(_)) | OpCode::Data(Data::Reserved(_)) => {
                Err(WsError::Protocol)
            }
            OpCode::Data(data @ (Data::Text | Data::Binary)) => {
                let kind = match data {
                    Data::Text => DataKind::Text,
                    Data::Binary => DataKind::Binary,
                    Data::Continue | Data::Reserved(_) => unreachable!(),
                };
                let encoding = PayloadEncoding::of_header(&header);
                if header.is_final {
                    decode_data(kind, payload, encoding, max_message).map(Some)
                } else {
                    let mut buffer = BytesMut::with_capacity(payload.len());
                    buffer.extend_from_slice(&payload);
                    self.incomplete = Some(Incomplete {
                        kind,
                        buffer,
                        encoding,
                    });
                    Ok(None)
                }
            }
            OpCode::Data(Data::Continue) => {
                let Some(incomplete) = &mut self.incomplete else {
                    return Err(WsError::Protocol);
                };
                if incomplete.buffer.len().saturating_add(payload.len()) > max_message.as_usize() {
                    return Err(WsError::TooBig);
                }
                incomplete.buffer.extend_from_slice(&payload);
                if header.is_final {
                    let finished = self.incomplete.take().expect("checked Some above");
                    decode_data(
                        finished.kind,
                        finished.buffer.freeze(),
                        finished.encoding,
                        max_message,
                    )
                    .map(Some)
                } else {
                    Ok(None)
                }
            }
        }
    }

    fn on_close(&mut self, close: Option<CloseFrame>) -> Option<Incoming> {
        match self.state {
            State::Active => {
                self.state = State::ClosedByPeer;
                let reply = close.map(|frame| {
                    if frame.code.is_allowed() {
                        frame
                    } else {
                        CloseFrame {
                            code: CloseCode::Protocol,
                            reason: Utf8Bytes::from_static("Protocol violation"),
                        }
                    }
                });
                self.additional_send = Some(Frame::close(reply));
                Some(Incoming::Close)
            }
            State::ClosedByUs => {
                self.state = State::CloseAcknowledged;
                Some(Incoming::Close)
            }
            State::ClosedByPeer | State::CloseAcknowledged | State::Terminated => None,
        }
    }

    fn set_additional(&mut self, frame: Frame) {
        let can_replace = self
            .additional_send
            .as_ref()
            .is_none_or(|queued| queued.header().opcode == OpCode::Control(Control::Pong));
        if can_replace {
            self.additional_send = Some(frame);
        }
    }

    fn queue_additional(&mut self) -> Result<(), WsError> {
        let Some(frame) = self.additional_send.take() else {
            return Ok(());
        };
        let is_close = frame.header().opcode == OpCode::Control(Control::Close);
        if !is_close
            && self.out_buffer.len().saturating_add(frame.len())
                > self.config.max_write_buffer.as_usize()
        {
            self.additional_send = Some(frame);
            return Ok(());
        }
        encode_frame(frame, &mut self.out_buffer)
    }

    fn poll_flush_out(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), WsError>> {
        while !self.out_buffer.is_empty() {
            let written = ready!(Pin::new(&mut self.stream).poll_write(cx, &self.out_buffer))
                .map_err(|_| WsError::Io)?;
            if written == 0 {
                return Poll::Ready(Err(WsError::Io));
            }
            self.out_buffer.advance(written);
        }
        if self.out_buffer.capacity() > self.config.read_buffer.as_usize() {
            self.out_buffer = BytesMut::new();
        }
        ready!(Pin::new(&mut self.stream).poll_flush(cx)).map_err(|_| WsError::Io)?;
        Poll::Ready(Ok(()))
    }
}

fn encode_frame(frame: Frame, out: &mut BytesMut) -> Result<(), WsError> {
    out.reserve(frame.len());
    frame.format(&mut out.writer()).map_err(|_| WsError::Io)
}

fn unmask(payload: &mut [u8], mask: [u8; 4]) {
    let (chunks, tail) = payload.as_chunks_mut::<4>();
    let mask_u32 = u32::from_ne_bytes(mask);
    for chunk in chunks {
        *chunk = (u32::from_ne_bytes(*chunk) ^ mask_u32).to_ne_bytes();
    }
    for (byte, &key) in tail.iter_mut().zip(&mask) {
        *byte ^= key;
    }
}

fn parse_close(payload: &Bytes) -> Result<Option<CloseFrame>, WsError> {
    match payload.len() {
        0 => Ok(None),
        1 => Err(WsError::Protocol),
        _ => {
            let code = CloseCode::from(u16::from_be_bytes([payload[0], payload[1]]));
            let reason = Utf8Bytes::try_from(payload.slice(2..)).map_err(|_| WsError::Protocol)?;
            Ok(Some(CloseFrame { code, reason }))
        }
    }
}

fn decode_data(
    kind: DataKind,
    payload: Bytes,
    encoding: PayloadEncoding,
    max_message: pepa_primitives::Bytes,
) -> Result<Incoming, WsError> {
    let bytes = match encoding {
        PayloadEncoding::Deflated => Bytes::from(inflate_message(&payload, max_message)?),
        PayloadEncoding::Plain => payload,
    };
    match kind {
        DataKind::Text => Utf8Bytes::try_from(bytes)
            .map(Incoming::Text)
            .map_err(|_| WsError::Protocol),
        DataKind::Binary => Ok(Incoming::Binary(bytes)),
    }
}

#[cfg(test)]
pub(crate) mod tests;
