//! Seeded properties of the `WebSocket`'s `permessage-deflate` payloads and
//! frame state machine (`Socket::next`), over lengths around the buffer
//! boundaries and arbitrary chunk splits.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

use bytes::{Bytes, BytesMut};
use flate2::{Compress, Decompress, FlushCompress, FlushDecompress, Status};
use pepa_frames::MAX_MESSAGE;
use proptest::prelude::*;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tungstenite::protocol::frame::coding::{CloseCode, Data, OpCode};
use tungstenite::protocol::frame::{CloseFrame, Frame, Utf8Bytes};

use super::{deflated_whole, encode_client_frame, next_u64};
use crate::conf::MIN_COMPRESS_BYTES;
use crate::ws::{
    Compression, Incoming, SYNC_TRAILER, Socket, WsError, deflate_message, inflate_message,
};

/// The empty stored block a compressor writes when a sync flush meets a
/// full buffer and a second call flushes again.
const SECOND_SYNC_MARKER_BYTES: usize = 5;

/// Calls a helper below makes on one input before calling it a hang.
const MOST_CALLS: usize = 1_000;

/// A text drawn from `alphabet` symbols by a seeded xorshift, so a failure
/// prints three numbers rather than the bytes.
#[derive(Debug, Clone, Copy)]
struct Text {
    length: usize,
    alphabet: u16,
    seed: u64,
}

impl Text {
    fn bytes(self) -> Vec<u8> {
        let mut state = self.seed | 1;
        (0..self.length)
            .map(|_| {
                let symbol = next_u64(&mut state) % u64::from(self.alphabet);
                b' '.wrapping_add(u8::try_from(symbol).expect("at most 256 symbols"))
            })
            .collect()
    }
}

/// Lengths around the compression floor, the 4 KiB inflate chunk and deflate
/// growth, and a frame piece.
fn texts() -> impl Strategy<Value = Text> {
    texts_of(prop_oneof![
        0..=300_usize,
        3_900..=4_300_usize,
        8_000..=8_400_usize,
        65_400..=65_700_usize,
        130_900..=131_300_usize,
    ])
}

fn small_texts() -> impl Strategy<Value = Text> {
    texts_of(prop_oneof![0..=300_usize, 4_050..=4_150_usize])
}

fn texts_of(length: impl Strategy<Value = usize>) -> impl Strategy<Value = Text> {
    (length, 1..=256_u16, any::<u64>()).prop_map(|(length, alphabet, seed)| Text {
        length,
        alphabet,
        seed,
    })
}

/// How a client ends its compressed message.
#[derive(Debug, Clone, Copy)]
enum ClientEnd {
    /// A sync flush with its trailer stripped, as browsers send.
    SyncStripped,
    /// A `BFINAL = 1` block with nothing after it.
    Final,
    /// A `BFINAL = 1` block and an empty stored block.
    FinalAndEmptyStored,
}

#[derive(Debug, Clone, Copy)]
struct ClientDeflate {
    level: u32,
    chunk: usize,
    end: ClientEnd,
}

fn client_deflates() -> impl Strategy<Value = ClientDeflate> {
    let end = prop_oneof![
        Just(ClientEnd::SyncStripped),
        Just(ClientEnd::Final),
        Just(ClientEnd::FinalAndEmptyStored),
    ];
    (0..=9_u32, 1..=70_000_usize, end).prop_map(|(level, chunk, end)| ClientDeflate {
        level,
        chunk,
        end,
    })
}

/// Compresses `text` as a client may: fed in chunks, at any level, ended
/// any way RFC 7692 allows.
fn client_deflate(text: &[u8], how: ClientDeflate) -> Vec<u8> {
    let mut compress = Compress::new(flate2::Compression::new(how.level), false);
    let mut out = Vec::new();
    let end = match how.end {
        ClientEnd::SyncStripped => FlushCompress::Sync,
        ClientEnd::Final | ClientEnd::FinalAndEmptyStored => FlushCompress::Finish,
    };
    let feeds = text
        .chunks(how.chunk)
        .map(|chunk| (chunk, FlushCompress::None))
        .chain([(&[][..], end)]);
    for (chunk, flush) in feeds {
        let start = compress.total_in();
        let mut calls = 0;
        loop {
            calls += 1;
            assert!(calls <= MOST_CALLS, "client deflate stopped progressing");
            out.reserve(4096);
            let read = usize::try_from(compress.total_in() - start).expect("small");
            let status = compress
                .compress_vec(&chunk[read..], &mut out, flush)
                .expect("compressing");
            let all_read = compress.total_in() - start == chunk.len() as u64;
            let finished = match flush {
                FlushCompress::Finish => status == Status::StreamEnd,
                _ => all_read && out.len() < out.capacity(),
            };
            if finished {
                break;
            }
        }
    }
    match how.end {
        ClientEnd::SyncStripped => {
            assert!(out.ends_with(&SYNC_TRAILER));
            out.truncate(out.len() - SYNC_TRAILER.len());
        }
        ClientEnd::Final => {}
        ClientEnd::FinalAndEmptyStored => out.push(0x00),
    }
    out
}

/// Inflates a server payload as a browser does: restores the trailer and
/// decompresses into whatever room it has.
fn browser_inflate(payload: &[u8]) -> Vec<u8> {
    let mut input = payload.to_vec();
    input.extend_from_slice(&SYNC_TRAILER);
    let mut decompress = Decompress::new(false);
    let mut out = Vec::new();
    for _ in 0..MOST_CALLS {
        out.reserve(4096);
        let read = usize::try_from(decompress.total_in()).expect("small");
        decompress
            .decompress_vec(&input[read..], &mut out, FlushDecompress::Sync)
            .expect("a valid raw deflate stream");
        if decompress.total_in() == input.len() as u64 && out.len() < out.capacity() {
            return out;
        }
    }
    panic!("browser inflate stopped progressing");
}

fn byte_cap(length: usize) -> pepa_primitives::Bytes {
    pepa_primitives::Bytes::new(length as u64)
}

/// Whether the in-memory stream alternates `Poll::Pending` before every I/O
/// call, exercising cancel-safety and partial state across yields.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PendingMode {
    Never,
    Alternating,
}

/// Whether `Socket::next` starts on a live socket or after the server has
/// already sent its close frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StartState {
    Active,
    ClosedByUs,
}

#[derive(Debug, Clone)]
struct StreamSchedule {
    read_chunks: Vec<usize>,
    write_limit: Option<usize>,
    pending: PendingMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NextPoll {
    Pending,
    Ready,
}

/// In-memory `AsyncRead + AsyncWrite` stream feeding `input` according to a
/// cyclic chunk schedule and counting every I/O poll against a step limit.
struct ChunkedStream {
    input: Vec<u8>,
    cursor: usize,
    read_chunks: Vec<usize>,
    read_step: usize,
    write_limit: Option<usize>,
    pending: PendingMode,
    next_poll: NextPoll,
    io_calls: usize,
    max_io_calls: usize,
    written: Vec<u8>,
}

impl ChunkedStream {
    fn new(input: Vec<u8>, schedule: StreamSchedule, max_io_calls: usize) -> Self {
        Self {
            input,
            cursor: 0,
            read_chunks: schedule.read_chunks,
            read_step: 0,
            write_limit: schedule.write_limit,
            pending: schedule.pending,
            next_poll: NextPoll::Pending,
            io_calls: 0,
            max_io_calls,
            written: Vec::new(),
        }
    }

    fn count_call(&mut self, op: &str) {
        self.io_calls += 1;
        assert!(
            self.io_calls <= self.max_io_calls,
            "{op} exceeded step limit of {} I/O calls",
            self.max_io_calls
        );
    }

    fn should_yield(&mut self) -> bool {
        if self.pending == PendingMode::Never {
            return false;
        }
        let yield_now = self.next_poll == NextPoll::Pending;
        self.next_poll = if yield_now {
            NextPoll::Ready
        } else {
            NextPoll::Pending
        };
        yield_now
    }
}

impl AsyncRead for ChunkedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.count_call("poll_read");
        if self.should_yield() {
            return Poll::Pending;
        }
        if self.cursor >= self.input.len() {
            return Poll::Ready(Ok(()));
        }
        let chunk = self
            .read_chunks
            .get(self.read_step % self.read_chunks.len().max(1))
            .copied()
            .unwrap_or(usize::MAX)
            .max(1);
        self.read_step += 1;
        let remaining = self.input.len() - self.cursor;
        let take = chunk.min(buf.remaining()).min(remaining);
        let end = self.cursor + take;
        buf.put_slice(&self.input[self.cursor..end]);
        self.cursor = end;
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for ChunkedStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.count_call("poll_write");
        if self.should_yield() {
            return Poll::Pending;
        }
        let take = self
            .write_limit
            .map_or(buf.len(), |limit| buf.len().min(limit.max(1)));
        self.written.extend_from_slice(&buf[..take]);
        Poll::Ready(Ok(take))
    }

    fn poll_flush(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.count_call("poll_flush");
        if self.should_yield() {
            return Poll::Pending;
        }
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.count_call("poll_shutdown");
        if self.should_yield() {
            return Poll::Pending;
        }
        Poll::Ready(Ok(()))
    }
}

/// Polls `socket.next()` up to `limit` polls, dropping and recreating the
/// future on every `Poll::Pending` so cancel-safety is genuinely exercised.
fn next_cancel_safe(
    socket: &mut Socket<ChunkedStream>,
    limit: usize,
    context: &str,
) -> Option<Result<Incoming, WsError>> {
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..limit {
        let mut future = std::pin::pin!(socket.next());
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return output;
        }
    }
    panic!("{context}: exceeded {limit} polls");
}

#[derive(Debug, PartialEq, Eq)]
enum EndKind {
    Close,
    Error(WsError),
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ReceivedMessage {
    Text(String),
    Binary(Vec<u8>),
}

impl ReceivedMessage {
    fn opcode(&self) -> Data {
        match self {
            Self::Text(_) => Data::Text,
            Self::Binary(_) => Data::Binary,
        }
    }

    fn bytes(&self) -> &[u8] {
        match self {
            Self::Text(text) => text.as_bytes(),
            Self::Binary(bytes) => bytes,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Drained {
    messages: Vec<ReceivedMessage>,
    end: EndKind,
    written: Vec<u8>,
}

/// Feeds `wire` through `Socket::next` under `schedule` until the socket ends
/// in a close or an error, asserting the stream stays fused afterward.
fn drain_socket(
    wire: Vec<u8>,
    compression: Compression,
    start: StartState,
    schedule: StreamSchedule,
) -> Drained {
    let step_limit = wire.len().saturating_mul(6).saturating_add(4_096);
    let max_messages = wire.len() / 2 + 16;
    let stream = ChunkedStream::new(wire, schedule, step_limit);
    let mut socket = Socket::new(stream, compression);
    if start == StartState::ClosedByUs {
        let ours = CloseFrame {
            code: CloseCode::Normal,
            reason: Utf8Bytes::from_static("bye"),
        };
        let mut close_fut = std::pin::pin!(socket.close(Some(ours)));
        let mut cx = Context::from_waker(Waker::noop());
        let closed = (0..step_limit)
            .find_map(|_| match close_fut.as_mut().poll(&mut cx) {
                Poll::Ready(out) => Some(out),
                Poll::Pending => None,
            })
            .unwrap_or_else(|| panic!("Socket::close: exceeded {step_limit} polls"));
        assert_eq!(closed, Ok(()));
    }

    let mut messages = Vec::new();
    for _ in 0..max_messages {
        match next_cancel_safe(&mut socket, step_limit, "Socket::next") {
            Some(Ok(Incoming::Text(text))) => {
                messages.push(ReceivedMessage::Text(text.as_str().to_owned()));
            }
            Some(Ok(Incoming::Binary(bytes))) => {
                messages.push(ReceivedMessage::Binary(bytes.to_vec()));
            }
            Some(Ok(Incoming::Close)) => {
                // One further read flushes the close reply and ends the stream.
                let flush_end =
                    next_cancel_safe(&mut socket, step_limit, "Socket::next after Close");
                assert_eq!(flush_end, None, "stream ends after flushing close reply");
                let fused = next_cancel_safe(&mut socket, step_limit, "Socket::next fused");
                assert_eq!(fused, None, "stream stays fused after Close");
                return Drained {
                    messages,
                    end: EndKind::Close,
                    written: socket.get_mut().written.clone(),
                };
            }
            Some(Err(err)) => {
                let fused = next_cancel_safe(&mut socket, step_limit, "Socket::next fused");
                assert_eq!(fused, None, "stream stays fused after error {err:?}");
                return Drained {
                    messages,
                    end: EndKind::Error(err),
                    written: socket.get_mut().written.clone(),
                };
            }
            None => panic!("Socket::next returned None without a prior Close or Error"),
        }
    }
    panic!("Socket::next exceeded {max_messages} messages");
}

/// Deterministic byte buffer printed as length and seed rather than raw bytes.
#[derive(Debug, Clone, Copy)]
struct RandomBytes {
    length: usize,
    seed: u64,
}

impl RandomBytes {
    fn bytes(self) -> Vec<u8> {
        let mut state = self.seed | 1;
        (0..self.length)
            .map(|_| (next_u64(&mut state) & 0xff) as u8)
            .collect()
    }
}

fn random_bytes(max_len: usize) -> impl Strategy<Value = RandomBytes> {
    (0..=max_len, any::<u64>()).prop_map(|(length, seed)| RandomBytes { length, seed })
}

/// Deterministic UTF-8 string mixing ASCII and multi-byte characters so
/// fragment splits land inside multi-byte UTF-8 sequences.
#[derive(Debug, Clone, Copy)]
struct Utf8Sample {
    chars: usize,
    seed: u64,
    mode: Utf8Mode,
}

#[derive(Debug, Clone, Copy)]
enum Utf8Mode {
    Ascii,
    Multibyte,
    Repetitive,
}

impl Utf8Sample {
    fn text(self) -> String {
        const MULTIBYTE: &[char] = &[
            'a', ' ', 'ě', 'š', 'č', 'ř', 'ž', 'ý', 'á', 'í', 'é', 'ů', 'ú', '€', '—', '🦀',
        ];
        let mut state = self.seed | 1;
        let mut out = String::new();
        let max_bytes = MAX_MESSAGE.as_usize();
        for _ in 0..self.chars {
            let value = next_u64(&mut state);
            let ch = match self.mode {
                Utf8Mode::Ascii => {
                    let b = b' ' + u8::try_from(value % 95).expect("< 95");
                    char::from(b)
                }
                Utf8Mode::Multibyte => {
                    let idx = usize::try_from(value % MULTIBYTE.len() as u64).expect("in range");
                    MULTIBYTE[idx]
                }
                Utf8Mode::Repetitive => char::from(b'a' + u8::try_from(value % 4).expect("< 4")),
            };
            if out.len() + ch.len_utf8() > max_bytes {
                break;
            }
            out.push(ch);
        }
        out
    }
}

fn utf8_samples() -> impl Strategy<Value = Utf8Sample> {
    let chars = prop_oneof![
        0..=32_usize,
        33..=300_usize,
        4_050..=4_150_usize,
        8_150..=8_210_usize,
    ];
    let mode = prop_oneof![
        Just(Utf8Mode::Ascii),
        Just(Utf8Mode::Multibyte),
        Just(Utf8Mode::Repetitive),
    ];
    (chars, any::<u64>(), mode).prop_map(|(chars, seed, mode)| Utf8Sample { chars, seed, mode })
}

/// How to corrupt a valid deflate payload for `inflate_message` fuzzing.
#[derive(Debug, Clone)]
enum CorruptInflate {
    Raw(RandomBytes),
    Truncated {
        text: Text,
        how: ClientDeflate,
        keep_percent: u8,
    },
    Appended {
        text: Text,
        how: ClientDeflate,
        tail: RandomBytes,
    },
    BitFlipped {
        text: Text,
        how: ClientDeflate,
        flips: Vec<(usize, u8)>,
    },
}

impl CorruptInflate {
    fn bytes(&self) -> Vec<u8> {
        match self {
            Self::Raw(raw) => raw.bytes(),
            Self::Truncated {
                text,
                how,
                keep_percent,
            } => {
                let mut payload = client_deflate(&text.bytes(), *how);
                let keep = payload.len() * usize::from(*keep_percent) / 100;
                payload.truncate(keep);
                payload
            }
            Self::Appended { text, how, tail } => {
                let mut payload = client_deflate(&text.bytes(), *how);
                payload.extend_from_slice(&tail.bytes());
                payload
            }
            Self::BitFlipped { text, how, flips } => {
                let mut payload = client_deflate(&text.bytes(), *how);
                if !payload.is_empty() {
                    for &(index, xor) in flips {
                        let slot = index % payload.len();
                        payload[slot] ^= xor;
                    }
                }
                payload
            }
        }
    }
}

fn corrupt_inflates() -> impl Strategy<Value = CorruptInflate> {
    let raw = prop_oneof![
        random_bytes(256),
        (4_080..=4_120_usize, any::<u64>()).prop_map(|(length, seed)| RandomBytes { length, seed })
    ]
    .prop_map(CorruptInflate::Raw);
    let truncated =
        (small_texts(), client_deflates(), 0..=100_u8).prop_map(|(text, how, keep_percent)| {
            CorruptInflate::Truncated {
                text,
                how,
                keep_percent,
            }
        });
    let appended = (small_texts(), client_deflates(), random_bytes(32))
        .prop_map(|(text, how, tail)| CorruptInflate::Appended { text, how, tail });
    let flipped = (
        small_texts(),
        client_deflates(),
        prop::collection::vec((any::<usize>(), 1..=u8::MAX), 1..=4),
    )
        .prop_map(|(text, how, flips)| CorruptInflate::BitFlipped { text, how, flips });
    prop_oneof![raw, truncated, appended, flipped]
}

fn inflate_caps() -> impl Strategy<Value = usize> {
    prop_oneof![
        0..=128_usize,
        4_090..=4_105_usize,
        (MAX_MESSAGE.as_usize() - 8)..=(MAX_MESSAGE.as_usize() + 8),
    ]
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fin {
    Final,
    Fragment,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LenEncoding {
    Canonical,
    Extended64,
}

/// Encodes one raw RFC 6455 frame directly so fuzz cases can produce reserved
/// opcodes, invalid flags, non-canonical or oversize lengths, and unmasked frames.
fn encode_raw_frame(spec: &RawFrameSpec, out: &mut Vec<u8>) {
    let payload = spec.payload.bytes();
    let declared_len = match spec.declared_len {
        DeclaredLen::Actual => payload.len() as u64,
        DeclaredLen::OverControl => 126,
        DeclaredLen::OverMessage => MAX_MESSAGE.get() + 1,
        DeclaredLen::Huge => u64::MAX >> 1,
        DeclaredLen::MsbSet => 1_u64 << 63,
    };
    let fin_bit = if spec.fin == Fin::Final { 0x80 } else { 0x00 };
    let first = fin_bit | ((spec.rsv & 0x07) << 4) | (spec.opcode & 0x0f);
    out.push(first);
    let mask_bit = if spec.mask.is_some() { 0x80 } else { 0x00 };
    if let Ok(short) = u8::try_from(declared_len)
        && short <= 125
        && spec.len_encoding == LenEncoding::Canonical
    {
        out.push(mask_bit | short);
    } else if let Ok(medium) = u16::try_from(declared_len)
        && spec.len_encoding == LenEncoding::Canonical
    {
        out.push(mask_bit | 0x7e);
        out.extend_from_slice(&medium.to_be_bytes());
    } else {
        out.push(mask_bit | 0x7f);
        out.extend_from_slice(&declared_len.to_be_bytes());
    }
    if let Some(mask) = spec.mask {
        out.extend_from_slice(&mask);
        for (i, byte) in payload.iter().enumerate() {
            out.push(byte ^ mask[i % 4]);
        }
    } else {
        out.extend_from_slice(&payload);
    }
}

#[derive(Debug, Clone, Copy)]
enum DeclaredLen {
    Actual,
    OverControl,
    OverMessage,
    Huge,
    MsbSet,
}

#[derive(Debug, Clone)]
enum FuzzPayload {
    Raw(RandomBytes),
    Deflated(CorruptInflate),
    ZipBomb { over_by: usize, byte: u8 },
    OneByteClose(u8),
    Close { code: u16, reason: RandomBytes },
}

impl FuzzPayload {
    fn bytes(&self) -> Vec<u8> {
        match self {
            Self::Raw(raw) => raw.bytes(),
            Self::Deflated(deflated) => deflated.bytes(),
            Self::ZipBomb { over_by, byte } => {
                let plain = vec![*byte; MAX_MESSAGE.as_usize() + *over_by];
                client_deflate(
                    &plain,
                    ClientDeflate {
                        level: 1,
                        chunk: 4096,
                        end: ClientEnd::SyncStripped,
                    },
                )
            }
            Self::OneByteClose(byte) => vec![*byte],
            Self::Close { code, reason } => {
                let mut out = code.to_be_bytes().to_vec();
                out.extend_from_slice(&reason.bytes());
                out
            }
        }
    }
}

#[derive(Debug, Clone)]
struct RawFrameSpec {
    fin: Fin,
    rsv: u8,
    opcode: u8,
    mask: Option<[u8; 4]>,
    declared_len: DeclaredLen,
    len_encoding: LenEncoding,
    payload: FuzzPayload,
}

#[derive(Debug, Clone)]
enum FuzzWire {
    Arbitrary(RandomBytes),
    RawFrames {
        frames: Vec<RawFrameSpec>,
        truncate_percent: u8,
    },
    OversizeFragmented {
        first_len: usize,
        second_len: usize,
        mask: [u8; 4],
    },
}

impl FuzzWire {
    fn bytes(&self) -> Vec<u8> {
        match self {
            Self::Arbitrary(raw) => raw.bytes(),
            Self::RawFrames {
                frames,
                truncate_percent,
            } => {
                let mut out = Vec::new();
                for frame in frames {
                    encode_raw_frame(frame, &mut out);
                }
                let keep = out.len() * usize::from(*truncate_percent) / 100;
                out.truncate(keep);
                out
            }
            Self::OversizeFragmented {
                first_len,
                second_len,
                mask,
            } => {
                let mut out = BytesMut::new();
                let first = Frame::message(
                    Bytes::from(vec![b'a'; *first_len]),
                    OpCode::Data(Data::Text),
                    false,
                );
                let second = Frame::message(
                    Bytes::from(vec![b'b'; *second_len]),
                    OpCode::Data(Data::Continue),
                    true,
                );
                encode_client_frame(first, *mask, &mut out);
                encode_client_frame(second, *mask, &mut out);
                out.to_vec()
            }
        }
    }
}

fn fuzz_wires() -> impl Strategy<Value = FuzzWire> {
    let opcode = prop_oneof![
        3 => Just(0_u8),
        4 => Just(1_u8),
        1 => Just(2_u8),
        2 => Just(8_u8),
        2 => Just(9_u8),
        2 => Just(10_u8),
        1 => 0..16_u8,
    ];
    let rsv = prop_oneof![
        4 => Just(0_u8),
        3 => Just(4_u8),
        1 => 0..8_u8,
    ];
    let mask = prop_oneof![
        5 => any::<[u8; 4]>().prop_map(Some),
        1 => Just(None),
    ];
    let declared_len = prop_oneof![
        6 => Just(DeclaredLen::Actual),
        1 => Just(DeclaredLen::OverControl),
        1 => Just(DeclaredLen::OverMessage),
        1 => Just(DeclaredLen::Huge),
        1 => Just(DeclaredLen::MsbSet),
    ];
    let payload = prop_oneof![
        3 => random_bytes(160).prop_map(FuzzPayload::Raw),
        3 => corrupt_inflates().prop_map(FuzzPayload::Deflated),
        2 => (1..=512_usize, b'a'..=b'z')
            .prop_map(|(over_by, byte)| FuzzPayload::ZipBomb { over_by, byte }),
        1 => any::<u8>().prop_map(FuzzPayload::OneByteClose),
        2 => (any::<u16>(), random_bytes(32))
            .prop_map(|(code, reason)| FuzzPayload::Close { code, reason }),
    ];
    let raw_frame = (
        prop_oneof![Just(Fin::Final), Just(Fin::Fragment)],
        rsv,
        opcode,
        mask,
        declared_len,
        prop_oneof![5 => Just(LenEncoding::Canonical), 1 => Just(LenEncoding::Extended64)],
        payload,
    )
        .prop_map(
            |(fin, rsv, opcode, mask, declared_len, len_encoding, payload)| RawFrameSpec {
                fin,
                rsv,
                opcode,
                mask,
                declared_len,
                len_encoding,
                payload,
            },
        );
    let oversize_fragmented = (
        (MAX_MESSAGE.as_usize() / 2 + 1)..=MAX_MESSAGE.as_usize(),
        (MAX_MESSAGE.as_usize() / 2 + 1)..=MAX_MESSAGE.as_usize(),
        any::<[u8; 4]>(),
    )
        .prop_map(
            |(first_len, second_len, mask)| FuzzWire::OversizeFragmented {
                first_len,
                second_len,
                mask,
            },
        );
    prop_oneof![
        3 => random_bytes(512).prop_map(FuzzWire::Arbitrary),
        4 => (
            prop::collection::vec(raw_frame, 1..=6),
            prop_oneof![3 => Just(100_u8), 1 => 0..=100_u8]
        )
            .prop_map(|(frames, truncate_percent)| FuzzWire::RawFrames {
                frames,
                truncate_percent,
            }),
        1 => oversize_fragmented,
    ]
}

fn stream_schedules() -> impl Strategy<Value = StreamSchedule> {
    let chunk = prop_oneof![
        4 => 1..=16_usize,
        2 => 17..=256_usize,
        1 => 4_090..=4_110_usize,
    ];
    let read_chunks = prop::collection::vec(chunk, 1..=12);
    let write_limit = prop_oneof![
        2 => Just(None),
        2 => (1..=32_usize).prop_map(Some),
    ];
    let pending = prop_oneof![Just(PendingMode::Never), Just(PendingMode::Alternating)];
    (read_chunks, write_limit, pending).prop_map(|(read_chunks, write_limit, pending)| {
        StreamSchedule {
            read_chunks,
            write_limit,
            pending,
        }
    })
}

fn compressions() -> impl Strategy<Value = Compression> {
    prop_oneof![Just(Compression::Plain), Just(Compression::Deflate)]
}

fn start_states() -> impl Strategy<Value = StartState> {
    prop_oneof![Just(StartState::Active), Just(StartState::ClosedByUs)]
}

#[derive(Debug, Clone, Copy)]
enum ControlKind {
    Ping,
    Pong,
}

#[derive(Debug, Clone, Copy)]
struct ControlFrame {
    kind: ControlKind,
    payload: RandomBytes,
    mask: [u8; 4],
}

impl ControlFrame {
    fn encode(self, wire: &mut BytesMut) {
        let payload = Bytes::from(self.payload.bytes());
        let frame = match self.kind {
            ControlKind::Ping => Frame::ping(payload),
            ControlKind::Pong => Frame::pong(payload),
        };
        encode_client_frame(frame, self.mask, wire);
    }
}

fn control_frames(kind: ControlKind) -> impl Strategy<Value = ControlFrame> {
    (random_bytes(125), any::<[u8; 4]>()).prop_map(move |(payload, mask)| ControlFrame {
        kind,
        payload,
        mask,
    })
}

#[derive(Debug, Clone, Copy)]
enum DataSample {
    Text(Utf8Sample),
    Binary(RandomBytes),
}

impl DataSample {
    fn message(self) -> ReceivedMessage {
        match self {
            Self::Text(sample) => ReceivedMessage::Text(sample.text()),
            Self::Binary(sample) => ReceivedMessage::Binary(sample.bytes()),
        }
    }
}

#[derive(Debug, Clone)]
struct DataMessage {
    sample: DataSample,
    compress: Option<ClientDeflate>,
    fragments: usize,
    mask: [u8; 4],
    interleaved: Option<ControlFrame>,
}

#[derive(Debug, Clone)]
enum ValidOp {
    Data(DataMessage),
    Control(ControlFrame),
}

#[derive(Debug, Clone)]
enum CloseSpec {
    Empty([u8; 4]),
    WithCode {
        code: u16,
        reason: Utf8Sample,
        mask: [u8; 4],
    },
}

#[derive(Debug, Clone)]
struct ValidSequence {
    ops: Vec<ValidOp>,
    close: Option<CloseSpec>,
}

impl DataMessage {
    /// Writes the message's frames to `wire` and returns what the server
    /// should receive of them.
    fn encode(&self, compression: Compression, wire: &mut BytesMut) -> ReceivedMessage {
        let message = self.sample.message();
        let (payload, deflated) = match (compression, self.compress) {
            (Compression::Deflate, Some(how)) => {
                let deflated = client_deflate(message.bytes(), how);
                if deflated.len() <= MAX_MESSAGE.as_usize() {
                    (Bytes::from(deflated), true)
                } else {
                    (Bytes::copy_from_slice(message.bytes()), false)
                }
            }
            _ => (Bytes::copy_from_slice(message.bytes()), false),
        };
        let count = self.fragments.max(1);
        let mut pos = 0;
        for idx in 0..count {
            let is_first = idx == 0;
            let is_last = idx + 1 == count;
            let end = if is_last {
                payload.len()
            } else {
                let remaining = payload.len() - pos;
                pos + remaining / (count - idx)
            };
            let opcode = if is_first {
                OpCode::Data(message.opcode())
            } else {
                OpCode::Data(Data::Continue)
            };
            let mut frame = Frame::message(payload.slice(pos..end), opcode, is_last);
            frame.header_mut().rsv1 = deflated && is_first;
            let mut frame_mask = self.mask;
            let delta = u8::try_from(idx % 256).expect("< 256");
            frame_mask[0] = frame_mask[0].wrapping_add(delta);
            encode_client_frame(frame, frame_mask, wire);
            pos = end;
            if is_first
                && !is_last
                && let Some(control) = self.interleaved
            {
                control.encode(wire);
            }
        }
        message
    }
}

impl ValidSequence {
    fn encode(&self, compression: Compression) -> (Vec<u8>, Vec<ReceivedMessage>) {
        let mut wire = BytesMut::new();
        let mut expected_messages = Vec::new();
        for op in &self.ops {
            match op {
                ValidOp::Data(data) => {
                    expected_messages.push(data.encode(compression, &mut wire));
                }
                ValidOp::Control(control) => control.encode(&mut wire),
            }
        }
        if let Some(close) = &self.close {
            match close {
                CloseSpec::Empty(mask) => {
                    encode_client_frame(Frame::close(None), *mask, &mut wire);
                }
                CloseSpec::WithCode { code, reason, mask } => {
                    let mut reason_text = reason.text();
                    while reason_text.len() > 123 {
                        reason_text.pop();
                    }
                    let close_frame = CloseFrame {
                        code: CloseCode::from(*code),
                        reason: Utf8Bytes::from(reason_text),
                    };
                    encode_client_frame(Frame::close(Some(close_frame)), *mask, &mut wire);
                }
            }
        }
        (wire.to_vec(), expected_messages)
    }
}

fn binary_samples() -> impl Strategy<Value = RandomBytes> {
    let length = prop_oneof![
        0..=32_usize,
        33..=300_usize,
        4_050..=4_150_usize,
        8_150..=MAX_MESSAGE.as_usize(),
    ];
    (length, any::<u64>()).prop_map(|(length, seed)| RandomBytes { length, seed })
}

fn valid_sequences() -> impl Strategy<Value = ValidSequence> {
    let interleaved = prop_oneof![
        2 => Just(None),
        1 => control_frames(ControlKind::Ping).prop_map(Some),
        1 => control_frames(ControlKind::Pong).prop_map(Some),
    ];
    let sample = prop_oneof![
        utf8_samples().prop_map(DataSample::Text),
        binary_samples().prop_map(DataSample::Binary),
    ];
    let data = (
        sample,
        prop_oneof![Just(None), client_deflates().prop_map(Some)],
        1..=5_usize,
        any::<[u8; 4]>(),
        interleaved,
    )
        .prop_map(
            |(sample, compress, fragments, mask, interleaved)| DataMessage {
                sample,
                compress,
                fragments,
                mask,
                interleaved,
            },
        );
    let op = prop_oneof![
        6 => data.prop_map(ValidOp::Data),
        1 => control_frames(ControlKind::Ping).prop_map(ValidOp::Control),
        1 => control_frames(ControlKind::Pong).prop_map(ValidOp::Control),
    ];
    let close_code = prop_oneof![
        Just(1000_u16),
        Just(1001_u16),
        Just(3000_u16),
        Just(999_u16),
        Just(1005_u16),
        Just(1006_u16),
        Just(5000_u16),
    ];
    let close_reason = (0..=40_usize, any::<u64>()).prop_map(|(chars, seed)| Utf8Sample {
        chars,
        seed,
        mode: Utf8Mode::Multibyte,
    });
    let close = prop_oneof![
        2 => Just(None),
        1 => any::<[u8; 4]>().prop_map(|m| Some(CloseSpec::Empty(m))),
        2 => (close_code, close_reason, any::<[u8; 4]>())
            .prop_map(|(code, reason, mask)| Some(CloseSpec::WithCode { code, reason, mask })),
    ];
    (prop::collection::vec(op, 1..=6), close).prop_map(|(ops, close)| ValidSequence { ops, close })
}

proptest! {
    /// What the server deflates, a browser and the server's own inflate read
    /// back whole; it stays plain only below the floor or when deflate
    /// wouldn't shrink it.
    #[test]
    fn server_deflate_round_trips_through_browser_and_own_inflate(text in texts()) {
        let bytes = text.bytes();
        if let Some(payload) = deflate_message(&bytes) {
            prop_assert!(bytes.len() >= MIN_COMPRESS_BYTES.as_usize());
            prop_assert!(payload.len() < bytes.len());
            prop_assert_eq!(browser_inflate(&payload), bytes.clone());
            prop_assert_eq!(inflate_message(&payload, byte_cap(bytes.len())), Ok(bytes));
        } else {
            let shrinks_by = bytes.len().saturating_sub(deflated_whole(&bytes).len());
            prop_assert!(
                bytes.len() < MIN_COMPRESS_BYTES.as_usize() || shrinks_by <= SECOND_SYNC_MARKER_BYTES,
                "stayed plain though deflate shrinks it by {shrinks_by} bytes"
            );
        }
    }

    /// What a client deflates, the server inflates whole under a cap of its
    /// exact length, and refuses as too big under one byte less.
    #[test]
    fn client_deflate_round_trips_through_inflate_message_up_to_its_cap(
        text in texts(),
        how in client_deflates(),
    ) {
        let bytes = text.bytes();
        let payload = client_deflate(&bytes, how);
        prop_assert_eq!(inflate_message(&payload, byte_cap(bytes.len())), Ok(bytes.clone()));
        if !bytes.is_empty() {
            prop_assert_eq!(
                inflate_message(&payload, byte_cap(bytes.len() - 1)),
                Err(WsError::TooBig)
            );
        }
    }

    /// Arbitrary or corrupted deflate streams never panic `inflate_message`
    /// and never return more bytes than the cap.
    #[test]
    fn inflate_message_never_panics_on_arbitrary_or_mutated_bytes(
        input in corrupt_inflates(),
        cap in inflate_caps(),
    ) {
        let bytes = input.bytes();
        match inflate_message(&bytes, byte_cap(cap)) {
            Ok(out) => prop_assert!(out.len() <= cap),
            Err(WsError::Protocol | WsError::TooBig) => {}
            Err(WsError::Io) => prop_assert!(false, "inflate_message returned Io"),
        }
    }

    /// Arbitrary bytes and malformed frame sequences fed to `Socket::next` in
    /// arbitrary chunks never panic, stay within the step limit, and end in
    /// an error or a close.
    #[test]
    fn socket_next_never_panics_and_ends_on_arbitrary_or_malformed_bytes(
        wire in fuzz_wires(),
        compression in compressions(),
        start in start_states(),
        schedule in stream_schedules(),
    ) {
        let drained = drain_socket(wire.bytes(), compression, start, schedule);
        prop_assert!(matches!(
            drained.end,
            EndKind::Close | EndKind::Error(WsError::Protocol | WsError::TooBig)
        ));
    }

    /// Valid frame sequences split at arbitrary read and write boundaries yield
    /// the same messages, ending, and replies as when fed whole.
    #[test]
    fn valid_frame_sequences_yield_the_same_messages_under_any_chunking(
        sequence in valid_sequences(),
        compression in compressions(),
        start in start_states(),
        schedule in stream_schedules(),
    ) {
        let (wire, expected_messages) = sequence.encode(compression);
        let whole_schedule = StreamSchedule {
            read_chunks: vec![wire.len().max(1)],
            write_limit: None,
            pending: PendingMode::Never,
        };
        let whole = drain_socket(wire.clone(), compression, start, whole_schedule);
        let chunked = drain_socket(wire, compression, start, schedule);
        let expected_end = if sequence.close.is_some() {
            EndKind::Close
        } else {
            EndKind::Error(WsError::Protocol)
        };
        prop_assert_eq!(&whole.messages, &expected_messages);
        prop_assert_eq!(&chunked.messages, &expected_messages);
        prop_assert_eq!(&whole.end, &expected_end);
        prop_assert_eq!(&chunked.end, &expected_end);
        if sequence.close.is_some() {
            prop_assert_eq!(chunked.written, whole.written);
        } else {
            prop_assert!(
                whole.written.starts_with(&chunked.written),
                "chunked replies diverged from whole replies before EOF"
            );
        }
    }
}
