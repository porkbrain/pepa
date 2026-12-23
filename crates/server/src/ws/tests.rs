//! Unit tests for `permessage-deflate` negotiation, lazy shared compression,
//! piece splitting, inflation edge cases, and configurable [`SocketConfig`]
//! limits; seeded state-machine properties live in [`properties`].

mod properties;

use std::fmt::Write as _;

use bytes::{BufMut, Bytes, BytesMut};
use flate2::{Compress, FlushCompress};
use hyper::header::{HeaderMap, HeaderValue, SEC_WEBSOCKET_EXTENSIONS};
use pepa_frames::MAX_MESSAGE;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tungstenite::protocol::frame::coding::{Data, OpCode};
use tungstenite::protocol::frame::{Frame, Utf8Bytes};

use super::{
    BinaryMessage, Compression, DataKind, FirstCompressed, Incoming, PayloadEncoding, SYNC_TRAILER,
    Socket, SocketConfig, WireMessage, WirePayload, WsError, inflate_message,
    negotiate_compression, pieces, pieces_of,
};
use crate::conf::{MIN_COMPRESS_BYTES, PIECE};

fn headers_with(values: &[&str]) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for value in values {
        headers.append(
            SEC_WEBSOCKET_EXTENSIONS,
            HeaderValue::from_str(value).expect("a header value"),
        );
    }
    headers
}

/// JSON that raw deflate shrinks to under a third.
pub(crate) fn sample_records(count: usize) -> Utf8Bytes {
    let mut out = String::from("{\"records\":[");
    for i in 0..count {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"id\":{i},\"name\":\"Zoë {i}\",\"start\":{},\"end\":{},\"tags\":[1,2,3,4,5,6]}}",
            i * 100,
            i * 100,
        );
    }
    out.push_str("]}");
    Utf8Bytes::from(out)
}

/// The next value of a seeded xorshift.
pub(crate) fn next_u64(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

/// Pseudo-random printable ASCII string of `len` bytes that raw DEFLATE cannot
/// shrink.
fn incompressible_ascii(len: usize) -> String {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    (0..len)
        .map(|_| char::from(b'!' + u8::try_from(next_u64(&mut state) % 94).expect("< 94")))
        .collect()
}

/// Raw deflate of `bytes` in one call into ample room, sync-flushed and
/// stripped of its trailer, however short they are.
fn deflated_whole(bytes: &[u8]) -> Vec<u8> {
    let mut compress = Compress::new(flate2::Compression::fast(), false);
    let mut out = Vec::with_capacity(bytes.len() + bytes.len() / 8 + 64);
    compress
        .compress_vec(bytes, &mut out, FlushCompress::Sync)
        .expect("compressing");
    assert_eq!(
        compress.total_in(),
        bytes.len() as u64,
        "room for all of it"
    );
    assert!(out.ends_with(&SYNC_TRAILER));
    out.truncate(out.len() - SYNC_TRAILER.len());
    out
}

fn encode_client_frame(mut frame: Frame, mask: [u8; 4], out: &mut BytesMut) {
    frame.header_mut().mask = Some(mask);
    out.reserve(frame.len());
    frame
        .format(&mut out.writer())
        .expect("formatting valid client frame");
}

/// A frame whose `RSV1` bit says its message is compressed.
fn with_rsv1(mut frame: Frame) -> Frame {
    frame.header_mut().rsv1 = true;
    frame
}

/// Sends `frames` from a client to a new server socket and asserts what as
/// many reads as `expected` yield.
async fn assert_receives<const READS: usize>(
    compression: Compression,
    config: SocketConfig,
    frames: impl IntoIterator<Item = Frame>,
    expected: [Result<Incoming, WsError>; READS],
) {
    let mut wire = BytesMut::new();
    for frame in frames {
        encode_client_frame(frame, [1, 2, 3, 4], &mut wire);
    }
    let (mut client, server) = tokio::io::duplex(4096);
    client.write_all(&wire).await.expect("write");
    let mut socket = Socket::with_config(server, compression, config);
    for expected in expected {
        assert_eq!(socket.next().await, Some(expected));
    }
}

#[test]
fn extension_offers_negotiate_stateless_deflate_or_fall_back_to_plain() {
    for accepted in [
        &["permessage-deflate; client_max_window_bits"][..],
        &["permessage-deflate"],
        &[
            "permessage-deflate; server_no_context_takeover; client_no_context_takeover; client_max_window_bits=\"15\"",
        ],
        &["permessage-deflate; client_max_window_bits=8"],
        &[
            "permessage-deflate; server_max_window_bits=12",
            "permessage-deflate; client_max_window_bits",
        ],
        &["other-ext; param=\"a,b;c\", permessage-deflate"],
    ] {
        assert_eq!(
            negotiate_compression(&headers_with(accepted)),
            Compression::Deflate,
            "{accepted:?}"
        );
    }

    assert_eq!(negotiate_compression(&HeaderMap::new()), Compression::Plain);
    for declined in [
        &["permessage-deflate; server_max_window_bits=12"][..],
        &["permessage-deflate; server_max_window_bits=15"],
        &["permessage-deflate; client_max_window_bits; client_max_window_bits=15"],
        &["permessage-deflate; server_no_context_takeover; server_no_context_takeover"],
        &["permessage-deflate; server_no_context_takeover=1"],
        &["permessage-deflate; client_no_context_takeover=1"],
        &["permessage-deflate; client_max_window_bits=7"],
        &["permessage-deflate; client_max_window_bits=16"],
        &["permessage-deflate; client_max_window_bits=08"],
        &["permessage-deflate; client_max_window_bits="],
        &["permessage-deflate; client_max_window_bits=\"15"],
        &["permessage-deflate; unknown_param"],
        &["x-webkit-deflate-frame"],
    ] {
        assert_eq!(
            negotiate_compression(&headers_with(declined)),
            Compression::Plain,
            "{declined:?}"
        );
    }
}

#[test]
fn short_or_incompressible_messages_stay_plain_while_pushes_compress_once_and_fragment_cleanly() {
    let short = WireMessage::from("{\"heartbeat\":{}}".to_owned());
    assert!(short.text().len() < MIN_COMPRESS_BYTES.as_usize());
    assert!(!short.is_deflated());
    let short_first = short.payload(Compression::Deflate);
    assert_eq!(short_first.encoding, PayloadEncoding::Plain);
    assert_eq!(short_first.first_compressed, FirstCompressed::Yes);
    let short_second = short.payload(Compression::Deflate);
    assert_eq!(short_second.encoding, PayloadEncoding::Plain);
    assert_eq!(short_second.first_compressed, FirstCompressed::No);

    let noisy = incompressible_ascii(MIN_COMPRESS_BYTES.as_usize() + 32);
    assert!(noisy.len() >= MIN_COMPRESS_BYTES.as_usize());
    let noisy_msg = WireMessage::from(noisy);
    assert!(!noisy_msg.is_deflated());
    let noisy_first = noisy_msg.payload(Compression::Deflate);
    assert_eq!(noisy_first.encoding, PayloadEncoding::Plain);
    assert_eq!(noisy_first.first_compressed, FirstCompressed::Yes);
    let noisy_second = noisy_msg.payload(Compression::Deflate);
    assert_eq!(noisy_second.encoding, PayloadEncoding::Plain);
    assert_eq!(noisy_second.first_compressed, FirstCompressed::No);

    let raw = sample_records(80);
    let shared = WireMessage::new(raw.clone());
    let cloned = shared.clone();
    assert!(
        !shared.is_deflated(),
        "deferred until first compressed write"
    );
    assert_eq!(
        shared.payload(Compression::Plain),
        WirePayload {
            bytes: Bytes::from(raw.clone()),
            encoding: PayloadEncoding::Plain,
            first_compressed: FirstCompressed::No,
        }
    );
    assert!(!shared.is_deflated(), "plain write never deflates");
    let first = shared.payload(Compression::Deflate);
    let second = cloned.payload(Compression::Deflate);
    assert!(shared.is_deflated());
    assert!(cloned.is_deflated());
    assert_eq!(first.encoding, PayloadEncoding::Deflated);
    assert_eq!(second.encoding, PayloadEncoding::Deflated);
    assert_eq!(first.first_compressed, FirstCompressed::Yes);
    assert_eq!(second.first_compressed, FirstCompressed::No);
    assert_eq!(
        first.bytes.as_ptr(),
        second.bytes.as_ptr(),
        "shared Bytes allocation"
    );
    assert!(first.bytes.len() * 3 < raw.len());

    // Multi-piece compressed message: RSV1 is set on the first fragment alone.
    let huge = sample_records(30_000);
    let huge_wire = WireMessage::new(huge.clone());
    let WirePayload {
        bytes: huge_deflated,
        encoding: huge_enc,
        ..
    } = huge_wire.payload(Compression::Deflate);
    assert_eq!(huge_enc, PayloadEncoding::Deflated);
    assert!(huge_deflated.len() > PIECE.as_usize());
    let frames = pieces(huge_deflated, huge_enc);
    assert!(frames.len() >= 2);
    assert!(frames[0].header().rsv1);
    assert_eq!(
        PayloadEncoding::of_header(frames[0].header()),
        PayloadEncoding::Deflated
    );
    assert_eq!(frames[0].header().opcode, OpCode::Data(Data::Text));
    assert!(!frames[0].header().is_final);
    for middle in &frames[1..frames.len() - 1] {
        assert!(!middle.header().rsv1);
        assert_eq!(middle.header().opcode, OpCode::Data(Data::Continue));
        assert!(!middle.header().is_final);
    }
    let last = frames.last().expect("at least two frames");
    assert!(!last.header().rsv1);
    assert_eq!(last.header().opcode, OpCode::Data(Data::Continue));
    assert!(last.header().is_final);

    let reassembled: Vec<u8> = frames
        .iter()
        .flat_map(|frame| frame.payload().to_vec())
        .collect();
    let cap = pepa_primitives::Bytes::new(huge.len() as u64);
    let inflated = inflate_message(&reassembled, cap).expect("valid RFC 7692 deflate");
    assert_eq!(inflated, huge.as_bytes());
}

#[test]
fn a_long_message_goes_out_in_pieces_that_join_into_it() {
    let piece = PIECE.as_usize();
    // Three bytes, so a piece ends inside a character.
    let text: String = "€".repeat(piece / 3 + 1);
    assert_ne!(piece % 3, 0);
    let frames = pieces(Bytes::from(text.clone()), PayloadEncoding::Plain);
    let opcodes: Vec<_> = frames.iter().map(|frame| frame.header().opcode).collect();
    assert_eq!(opcodes, [Data::Text, Data::Continue].map(OpCode::Data));
    let finals: Vec<_> = frames.iter().map(|frame| frame.header().is_final).collect();
    assert_eq!(finals, [false, true]);
    let rsv1: Vec<_> = frames.iter().map(|frame| frame.header().rsv1).collect();
    assert_eq!(rsv1, [false, false]);
    assert!(frames.iter().all(|frame| frame.payload().len() <= piece));
    let joined: Vec<u8> = frames
        .iter()
        .flat_map(|frame| frame.payload().to_vec())
        .collect();
    assert_eq!(joined, text.as_bytes());
}

#[test]
fn a_message_of_one_piece_goes_out_whole() {
    let text = "a".repeat(PIECE.as_usize());
    let frames = pieces(Bytes::from(text.clone()), PayloadEncoding::Plain);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].header().opcode, OpCode::Data(Data::Text));
    assert!(frames[0].header().is_final);
    assert!(!frames[0].header().rsv1);
    assert_eq!(frames[0].payload(), text.as_bytes());
}

#[test]
fn inflate_handles_bfinal_blocks_and_rejects_truncated_or_trailing_garbage_streams() {
    // RFC 7692 §7.2.3.4: "Hello" in a `BFINAL = 1` block + empty stored block (`0x00`).
    let rfc_bfinal = [0xf3, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00, 0x00];
    assert_eq!(
        inflate_message(&rfc_bfinal, MAX_MESSAGE),
        Ok(b"Hello".to_vec())
    );

    // Bare `BFINAL = 1` block without trailing empty stored block, including at the 4096-byte chunk boundary.
    assert_eq!(
        inflate_message(&rfc_bfinal[..7], MAX_MESSAGE),
        Ok(b"Hello".to_vec())
    );
    let exact_chunk = vec![b'a'; 4096];
    let mut finish_4096 = Vec::with_capacity(256);
    let end = Compress::new(flate2::Compression::fast(), false)
        .compress_vec(&exact_chunk, &mut finish_4096, FlushCompress::Finish)
        .expect("finishing 4096 bytes");
    assert_eq!(end, flate2::Status::StreamEnd);
    assert_eq!(
        inflate_message(&finish_4096, MAX_MESSAGE),
        Ok(exact_chunk.clone())
    );
    let mut finish_4096_with_empty = finish_4096;
    finish_4096_with_empty.push(0x00);
    assert_eq!(
        inflate_message(&finish_4096_with_empty, MAX_MESSAGE),
        Ok(exact_chunk)
    );

    // RFC 7692 §7.2.3.5: two concatenated compressed blocks (`BFINAL = 1` + synced block).
    let mut two_blocks = rfc_bfinal[..7].to_vec();
    two_blocks.extend_from_slice(&deflated_whole(b" there"));
    assert_eq!(
        inflate_message(&two_blocks, MAX_MESSAGE),
        Ok(b"Hello there".to_vec())
    );

    // Empty stored payload (`[0x00]`) encodes `""`.
    assert_eq!(inflate_message(&[0x00], MAX_MESSAGE), Ok(Vec::new()));

    for invalid in [
        // Empty compressed payload.
        &[][..],
        // Trailing garbage after a `BFINAL = 1` block.
        &[0xf3, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00, 0xaa],
        // Truncated stored block claiming `LEN = 10` (`Nlen = !10 = 0xfff5`) with 1 byte.
        &[0x00, 0x0a, 0x00, 0xf5, 0xff, b'a'],
        // Truncated fixed-Huffman block without end-of-block symbol.
        &[0xf2, 0x48],
    ] {
        assert_eq!(
            inflate_message(invalid, MAX_MESSAGE),
            Err(WsError::Protocol),
            "{invalid:02x?}"
        );
    }
}

#[test]
fn concurrent_compressed_payload_reads_deflate_once_for_one_caller() {
    let raw = sample_records(80);
    let shared = WireMessage::new(raw);
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
    let results: Vec<_> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let msg = shared.clone();
                let barrier = std::sync::Arc::clone(&barrier);
                scope.spawn(move || {
                    barrier.wait();
                    msg.payload(Compression::Deflate)
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().expect("joined"))
            .collect()
    });
    let firsts = results
        .iter()
        .filter(|payload| payload.first_compressed == FirstCompressed::Yes)
        .count();
    assert_eq!(firsts, 1);
    let ptr = results[0].bytes.as_ptr();
    assert!(results.iter().all(|payload| payload.bytes.as_ptr() == ptr));
}

#[tokio::test]
async fn custom_socket_config_enforces_configured_message_and_write_buffer_caps() {
    let config = SocketConfig {
        max_message: pepa_primitives::Bytes::new(32),
        read_buffer: pepa_primitives::Bytes::new(64),
        max_write_buffer: pepa_primitives::Bytes::new(48),
    };
    let (mut client, server) = tokio::io::duplex(4096);
    let mut socket = Socket::with_config(server, Compression::Deflate, config);
    assert_eq!(socket.config(), config);
    assert_eq!(socket.compression(), Compression::Deflate);

    // Outgoing frame exceeding `max_write_buffer` is rejected with `WsError::Io`.
    let big_out = Frame::message(Bytes::from(vec![b'x'; 64]), OpCode::Data(Data::Text), true);
    assert_eq!(socket.send(big_out).await, Err(WsError::Io));

    // Incoming compressed message that fits on wire (< 32 B) but inflates past `max_message` (32 B).
    let bomb = with_rsv1(Frame::message(
        deflated_whole(&[b'a'; 64]),
        OpCode::Data(Data::Text),
        true,
    ));
    let mut wire = BytesMut::new();
    encode_client_frame(bomb, [1, 2, 3, 4], &mut wire);
    client.write_all(&wire).await.expect("write");

    assert_eq!(socket.next().await, Some(Err(WsError::TooBig)));
    assert_eq!(socket.next().await, None);
}

#[test]
fn binary_message_lazily_deflates_once_and_fragments_with_binary_opcode() {
    let mut raw = Vec::with_capacity(PIECE.as_usize() * 3);
    for idx in 0..(PIECE.as_usize() * 3) {
        let pattern = [
            0xff_u8,
            0xfe,
            0x00,
            0x80,
            u8::try_from(idx % 7).expect("< 7"),
        ];
        raw.push(pattern[idx % pattern.len()]);
    }
    assert!(std::str::from_utf8(&raw).is_err());

    let binary = BinaryMessage::from(raw.clone());
    let cloned = binary.clone();
    assert!(!binary.is_deflated());
    assert_eq!(binary.bytes().as_ref(), raw.as_slice());
    assert_eq!(binary.shared_bytes().as_ref(), raw.as_slice());
    let plain = binary.payload(Compression::Plain);
    assert_eq!(plain.encoding, PayloadEncoding::Plain);
    assert_eq!(plain.first_compressed, FirstCompressed::No);
    assert!(!binary.is_deflated());

    let first = binary.payload(Compression::Deflate);
    let second = cloned.payload(Compression::Deflate);
    assert!(binary.is_deflated());
    assert_eq!(first.encoding, PayloadEncoding::Deflated);
    assert_eq!(first.first_compressed, FirstCompressed::Yes);
    assert_eq!(second.first_compressed, FirstCompressed::No);
    assert_eq!(first.bytes.as_ptr(), second.bytes.as_ptr());

    let mut huge_raw = Vec::with_capacity(PIECE.as_usize() * 80);
    let mut rng = 0x517c_c1b7_2722_0a95_u64;
    for idx in 0..(PIECE.as_usize() * 80) {
        if idx % 3 == 0 {
            next_u64(&mut rng);
        }
        huge_raw.push((rng & 0xff) as u8 ^ 0x80);
    }
    let huge = BinaryMessage::from(huge_raw.clone());
    let frames = huge.frames(Compression::Deflate);
    assert!(frames.len() >= 2);
    assert!(frames[0].header().rsv1);
    assert_eq!(frames[0].header().opcode, OpCode::Data(Data::Binary));
    assert!(!frames[0].header().is_final);
    for tail in &frames[1..] {
        assert!(!tail.header().rsv1);
        assert_eq!(tail.header().opcode, OpCode::Data(Data::Continue));
    }
    assert!(frames.last().expect("frames").header().is_final);
    let reassembled: Vec<u8> = frames.iter().flat_map(|f| f.payload().to_vec()).collect();
    let inflated = inflate_message(
        &reassembled,
        pepa_primitives::Bytes::new(huge_raw.len() as u64),
    )
    .expect("valid deflated binary");
    assert_eq!(inflated, huge_raw);
    assert_eq!(
        pieces_of(
            DataKind::Binary,
            Bytes::from_static(&[0xff, 0x00]),
            PayloadEncoding::Plain
        )[0]
        .header()
        .opcode,
        OpCode::Data(Data::Binary)
    );
}

#[tokio::test]
async fn socket_receives_fragmented_non_utf8_binary_and_enforces_caps() {
    let config = SocketConfig {
        max_message: pepa_primitives::Bytes::new(128),
        read_buffer: pepa_primitives::Bytes::new(256),
        max_write_buffer: pepa_primitives::Bytes::new(512),
    };
    let binary = OpCode::Data(Data::Binary);
    let non_utf8 = Bytes::from_static(&[0xff, 0xfe, 0x00, 0x81, 0x99, 0xc3, 0x28]);
    let deflated = Bytes::from(deflated_whole(&non_utf8));
    let split = deflated.len() / 2;
    assert_receives(
        Compression::Deflate,
        config,
        [
            Frame::message(non_utf8.clone(), binary, true),
            // Fragmented and compressed, around a `Ping`.
            with_rsv1(Frame::message(deflated.slice(..split), binary, false)),
            Frame::ping(Bytes::from_static(&[0xaa, 0xbb])),
            Frame::message(deflated.slice(split..), OpCode::Data(Data::Continue), true),
            // As text, the same bytes are refused.
            Frame::message(non_utf8.clone(), OpCode::Data(Data::Text), true),
        ],
        [
            Ok(Incoming::Binary(non_utf8.clone())),
            Ok(Incoming::Binary(non_utf8.clone())),
            Err(WsError::Protocol),
        ],
    )
    .await;

    let bomb = with_rsv1(Frame::message(deflated_whole(&[0xff; 200]), binary, true));
    assert_receives(Compression::Deflate, config, [bomb], [Err(WsError::TooBig)]).await;

    // A new message may not start while a fragmented one is incomplete.
    assert_receives(
        Compression::Plain,
        config,
        [
            Frame::message(Bytes::from_static(&[0xff]), binary, false),
            Frame::message(Bytes::from_static(b"hi"), OpCode::Data(Data::Text), true),
        ],
        [Err(WsError::Protocol)],
    )
    .await;
}

#[tokio::test]
async fn empty_binary_round_trips_and_rsv1_or_utf8_violations_fail_protocol() {
    let config = SocketConfig::default();
    let binary = OpCode::Data(Data::Binary);

    let (mut client, server) = tokio::io::duplex(4096);
    Socket::with_config(server, Compression::Deflate, config)
        .send_binary(&BinaryMessage::from(Vec::new()))
        .await
        .expect("send empty binary");
    let mut sent = [0; 2];
    client.read_exact(&mut sent).await.expect("read");
    assert_eq!(sent, [0x82, 0x00], "an unmasked final empty binary frame");

    assert_receives(
        Compression::Deflate,
        config,
        [
            Frame::message(Bytes::new(), binary, true),
            with_rsv1(Frame::message(deflated_whole(&[]), binary, true)),
            // Invalid UTF-8 is refused in compressed text too.
            with_rsv1(Frame::message(
                deflated_whole(&[0xff, 0xfe, 0x00, 0x81]),
                OpCode::Data(Data::Text),
                true,
            )),
        ],
        [
            Ok(Incoming::Binary(Bytes::new())),
            Ok(Incoming::Binary(Bytes::new())),
            Err(WsError::Protocol),
        ],
    )
    .await;

    // `RSV1` may be set neither on a continuation nor when compression wasn't negotiated.
    assert_receives(
        Compression::Deflate,
        config,
        [
            Frame::message(Bytes::from_static(&[0x01]), binary, false),
            with_rsv1(Frame::message(
                Bytes::from_static(&[0x02]),
                OpCode::Data(Data::Continue),
                true,
            )),
        ],
        [Err(WsError::Protocol)],
    )
    .await;
    assert_receives(
        Compression::Plain,
        config,
        [with_rsv1(Frame::message(
            deflated_whole(&[0xaa]),
            binary,
            true,
        ))],
        [Err(WsError::Protocol)],
    )
    .await;
}

#[tokio::test]
async fn non_minimal_payload_lengths_and_msb_set_64bit_lengths_fail_protocol() {
    let config = SocketConfig::default();
    let cases: &[&[u8]] = &[
        // 16-bit extended length encoding (126) used for a 5-byte payload (< 126).
        &[0x82, 0x80 | 0x7e, 0x00, 0x05, 1, 2, 3, 4, 0, 0, 0, 0, 0],
        // 64-bit extended length encoding (127) used for a 200-byte payload (<= 65535).
        &[0x82, 0x80 | 0x7f, 0, 0, 0, 0, 0, 0, 0, 200, 1, 2, 3, 4],
        // 64-bit extended length encoding (127) with MSB = 1.
        &[0x82, 0x80 | 0x7f, 0x80, 0, 0, 0, 0, 1, 0, 0, 1, 2, 3, 4],
    ];
    for raw in cases {
        let (mut client, server) = tokio::io::duplex(256);
        client.write_all(raw).await.expect("write");
        let mut socket = Socket::with_config(server, Compression::Plain, config);
        assert_eq!(socket.next().await, Some(Err(WsError::Protocol)), "{raw:?}");
    }
}
