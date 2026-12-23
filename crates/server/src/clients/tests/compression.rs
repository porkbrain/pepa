//! Live-socket `permessage-deflate` negotiation, the sizes of compressed
//! pushes, and how a connection ends over a frame that inflates too far or not
//! at all.

use std::fmt::Write as _;
use std::io::Cursor;
use std::net::SocketAddr;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use flate2::{Compress, FlushCompress};
use hyper::header::{AUTHORIZATION, SEC_WEBSOCKET_EXTENSIONS};
use pepa_frames::{Close, MAX_MESSAGE, Outcome};
use pepa_primitives::{CallerId, Token};
use pepa_test_signals::Times;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;
use tungstenite::Utf8Bytes;
use tungstenite::protocol::frame::coding::{Control, Data, OpCode};
use tungstenite::protocol::frame::{Frame, FrameHeader};

use super::super::*;
use super::harness::{
    HOST, PROTOCOL, TestServer, answer, answered, bearer, request, service_mark, tls, token,
};
use crate::pushes::Projected;
use crate::pushes::tests::{TestPart, TestShared};
use crate::ws::tests::sample_records;
use crate::ws::{EXTENSION_HEADER, PayloadEncoding, WireMessage, deflate_message, inflate_message};

const DEFLATE: &str = "permessage-deflate; client_max_window_bits";

/// A client that sees each frame as it is on the wire.
struct RawSocket {
    stream: TlsStream<TcpStream>,
    buffer: BytesMut,
}

impl RawSocket {
    /// Upgraded offering `extensions`, and the head it was answered with.
    async fn open(address: SocketAddr, token: &Token, extensions: Option<&str>) -> (Self, String) {
        let mut stream = tls(address).await;
        let mut request = format!(
            "GET /?{}={PROTOCOL} HTTP/1.1\r\n\
             Host: {HOST}\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
             Sec-WebSocket-Version: 13\r\n\
             {AUTHORIZATION}: {}\r\n",
            pepa_frames::PROTOCOL_PARAM,
            bearer(token),
        );
        if let Some(extensions) = extensions {
            let _ = write!(request, "{SEC_WEBSOCKET_EXTENSIONS}: {extensions}\r\n");
        }
        request.push_str("\r\n");
        stream.write_all(request.as_bytes()).await.expect("sent");
        stream.flush().await.expect("flushed");

        let mut buffer = BytesMut::new();
        let head = loop {
            let read = stream.read_buf(&mut buffer).await.expect("reading 101");
            assert!(read > 0, "EOF before the 101's head finished");
            if let Some(end) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = buffer.split_to(end + 4);
                break String::from_utf8(head.to_vec()).expect("an ASCII head");
            }
        };
        assert!(head.starts_with("HTTP/1.1 101 "), "{head}");
        (Self { stream, buffer }, head)
    }

    /// Opened, and past its welcome and the service push.
    async fn connect(server: &TestServer, caller: u32, extensions: Option<&str>) -> Self {
        server.push_service(0);
        let (mut socket, _) = Self::open(server.address, &token(caller), extensions).await;
        let _welcome = socket.message().await;
        server.clients.prime_waiting(CallerId::from(caller));
        let _service = socket.message().await;
        socket
    }

    /// `None` once the server ended the connection.
    async fn frame(&mut self) -> Option<Frame> {
        loop {
            let mut cursor = Cursor::new(&self.buffer[..]);
            if let Some((header, len)) =
                FrameHeader::parse(&mut cursor).expect("a valid server header")
            {
                let head_len = usize::try_from(cursor.position()).expect("small");
                let len = usize::try_from(len).expect("small");
                if self.buffer.len() >= head_len + len {
                    self.buffer.advance(head_len);
                    let payload = self.buffer.split_to(len);
                    assert!(header.mask.is_none(), "server frames are never masked");
                    return Some(Frame::from_payload(header, payload.freeze()));
                }
            }
            match self.stream.read_buf(&mut self.buffer).await {
                Ok(0) | Err(_) => return None,
                Ok(_) => {}
            }
        }
    }

    /// The next text message's payload as it was on the wire.
    async fn message(&mut self) -> (Bytes, PayloadEncoding) {
        let first = self.frame().await.expect("a message's first frame");
        assert_eq!(first.header().opcode, OpCode::Data(Data::Text));
        let encoding = PayloadEncoding::of_header(first.header());
        let mut payload = BytesMut::from(first.payload());
        let mut done = first.header().is_final;
        while !done {
            let next = self.frame().await.expect("a continuation frame");
            assert_eq!(next.header().opcode, OpCode::Data(Data::Continue));
            assert!(!next.header().rsv1, "RSV1 only on the first frame");
            done = next.header().is_final;
            payload.extend_from_slice(next.payload());
        }
        (payload.freeze(), encoding)
    }

    async fn plain_json(&mut self) -> Value {
        let (payload, encoding) = self.message().await;
        assert_eq!(encoding, PayloadEncoding::Plain);
        serde_json::from_slice(&payload).expect("json")
    }

    /// The next message's bytes on the wire, which inflate to `raw` with no
    /// dictionary from the messages before: `server_no_context_takeover`.
    async fn deflated(&mut self, raw: &Utf8Bytes) -> Bytes {
        let (payload, encoding) = self.message().await;
        assert_eq!(encoding, PayloadEncoding::Deflated);
        assert!(payload.len() * 3 < raw.len());
        let cap = pepa_primitives::Bytes::new(raw.len() as u64);
        assert_eq!(
            inflate_message(&payload, cap).expect("inflated"),
            raw.as_bytes()
        );
        payload
    }

    async fn send(&mut self, mut frame: Frame) {
        frame.header_mut().mask = Some([0x37, 0xfa, 0x21, 0x3d]);
        let mut encoded = BytesMut::with_capacity(frame.len());
        frame
            .format(&mut (&mut encoded).writer())
            .expect("formatting a client frame");
        self.stream.write_all(&encoded).await.expect("sent");
        self.stream.flush().await.expect("flushed");
    }
}

/// Compresses `text` into an RFC 7692 payload however short it is, as a browser
/// may send it.
fn client_deflate(text: &str) -> Bytes {
    if let Some(deflated) = deflate_message(text.as_bytes()) {
        return deflated;
    }
    let mut compress = Compress::new(flate2::Compression::fast(), false);
    let mut out = Vec::with_capacity(text.len() + 32);
    compress
        .compress_vec(text.as_bytes(), &mut out, FlushCompress::Sync)
        .expect("compressing");
    assert!(out.ends_with(&[0x00, 0x00, 0xff, 0xff]));
    out.truncate(out.len() - 4);
    Bytes::from(out)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fin {
    Last,
    MoreFollow,
}

/// A frame whose `RSV1` bit says its message is compressed.
fn compressed_frame(payload: impl Into<Bytes>, kind: Data, fin: Fin) -> Frame {
    let mut frame = Frame::message(payload, OpCode::Data(kind), fin == Fin::Last);
    frame.header_mut().rsv1 = true;
    frame
}

fn push_summary(server: &TestServer, text: &Utf8Bytes) {
    server
        .clients
        .push_shared_kind(TestShared::Summary, WireMessage::new(text.clone()));
}

fn push_profile(server: &TestServer, text: &Utf8Bytes) {
    server.clients.push_projections([Projected::from_text(
        CallerId::from(1),
        TestPart::Profile,
        text.clone(),
    )]);
}

#[tokio::test(start_paused = true)]
async fn a_client_negotiating_deflate_gets_compressed_pushes_and_may_send_compressed_requests() {
    let server = TestServer::start();
    server.push_service(0);
    let first_summary = sample_records(50);
    push_summary(&server, &first_summary);

    let (mut client, head) = RawSocket::open(server.address, &token(1), Some(DEFLATE)).await;
    let extensions = format!(
        "sec-websocket-extensions: {}",
        EXTENSION_HEADER.to_str().expect("ASCII")
    );
    assert!(head.to_ascii_lowercase().contains(&extensions), "{head}");

    let welcome = client.plain_json().await;
    assert_eq!(welcome["welcome"]["caller"], json!("1"));
    server.clients.prime_waiting(CallerId::from(1));
    assert_eq!(service_mark(&client.plain_json().await), 0);
    let first_wire = client.deflated(&first_summary).await;
    let second_summary = sample_records(60);
    push_summary(&server, &second_summary);
    let second_wire = client.deflated(&second_summary).await;

    let whole = client_deflate(&request(1).to_string());
    client
        .send(compressed_frame(whole, Data::Text, Fin::Last))
        .await;
    let split = client_deflate(&request(2).to_string());
    let half = split.len() / 2;
    client
        .send(compressed_frame(
            split.slice(..half),
            Data::Text,
            Fin::MoreFollow,
        ))
        .await;
    client.send(Frame::ping(Bytes::from_static(b"hi"))).await;
    client
        .send(Frame::message(
            split.slice(half..),
            OpCode::Data(Data::Continue),
            true,
        ))
        .await;

    let commands = server.commands(Times(2)).await;
    let req_ids: Vec<_> = commands.iter().map(|c| c.req_id.0.get()).collect();
    assert_eq!(req_ids, [1, 2]);
    for pending in commands {
        pending.reply(Outcome::Ok(answer()));
    }

    let mut pongs = 0;
    let mut replies = Vec::new();
    while replies.len() < 2 || pongs == 0 {
        let frame = client.frame().await.expect("a pong or a reply");
        match frame.header().opcode {
            OpCode::Control(Control::Pong) => {
                assert_eq!(frame.payload(), b"hi");
                pongs += 1;
            }
            OpCode::Data(Data::Text) => {
                let reply = if frame.header().rsv1 {
                    inflate_message(frame.payload(), MAX_MESSAGE).expect("inflated")
                } else {
                    frame.payload().to_vec()
                };
                replies.push(serde_json::from_slice::<Value>(&reply).expect("json"));
            }
            other => panic!("unexpected opcode {other:?}"),
        }
    }
    assert_eq!(replies, [answered(1), answered(2)]);

    let sent: Vec<_> = server
        .recorded()
        .sent
        .into_iter()
        .filter(|(kind, _)| *kind == SentKind::Shared(TestShared::Summary))
        .map(|(_, bytes)| bytes.as_usize())
        .collect();
    assert_eq!(sent, [first_wire.len(), second_wire.len()]);
}

#[tokio::test(start_paused = true)]
async fn a_compressed_message_that_inflates_past_the_longest_allowed_closes_as_too_big() {
    let server = TestServer::start();
    let mut client = RawSocket::connect(&server, 1, Some("permessage-deflate")).await;

    let bomb = json!({"padding": "x".repeat(MAX_MESSAGE.as_usize())}).to_string();
    let deflated = client_deflate(&bomb);
    assert!(
        deflated.len() < 256,
        "longer on the wire than it may be inflated: {}",
        deflated.len()
    );
    client
        .send(compressed_frame(deflated, Data::Text, Fin::Last))
        .await;

    let close = loop {
        let frame = client.frame().await.expect("a close frame");
        if frame.header().opcode == OpCode::Control(Control::Close) {
            break frame;
        }
    };
    let code = u16::from_be_bytes([close.payload()[0], close.payload()[1]]);
    assert_eq!(code, Close::TooBig.code());
    assert_eq!(server.recorded().socket_ends, [SocketEnd::TooBig]);
    server.no_more_commands().await;
}

#[tokio::test(start_paused = true)]
async fn a_client_that_offers_no_deflate_is_answered_without_it() {
    let server = TestServer::start();
    let (_client, head) = RawSocket::open(server.address, &token(1), None).await;
    assert!(
        !head
            .to_ascii_lowercase()
            .contains("sec-websocket-extensions"),
        "{head}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_frame_compressed_against_the_rules_drops_the_connection() {
    let server = TestServer::start();
    let request = client_deflate(&request(1).to_string());
    let mut ping = Frame::ping(Bytes::from_static(b"x"));
    ping.header_mut().rsv1 = true;
    let not_deflate = Bytes::from_static(&[0xff, 0xff, 0xff]);
    let deflate = Some("permessage-deflate");
    for (what, extensions, sent) in [
        (
            "without deflate negotiated",
            None,
            vec![compressed_frame(request, Data::Text, Fin::Last)],
        ),
        (
            "not a deflate stream",
            deflate,
            vec![compressed_frame(not_deflate, Data::Text, Fin::Last)],
        ),
        (
            "empty",
            deflate,
            vec![compressed_frame(Bytes::new(), Data::Text, Fin::Last)],
        ),
        ("a compressed ping", deflate, vec![ping]),
        (
            "a compressed continuation",
            deflate,
            vec![
                compressed_frame(Bytes::from_static(&[0]), Data::Text, Fin::MoreFollow),
                compressed_frame(Bytes::from_static(&[0]), Data::Continue, Fin::Last),
            ],
        ),
    ] {
        let before = server.recorded().socket_ends.len();
        let mut client = RawSocket::connect(&server, 2, extensions).await;
        for frame in sent {
            client.send(frame).await;
        }
        assert!(client.frame().await.is_none(), "{what}: answered");
        let ends = server.sockets_ended(before + 1).await;
        assert_eq!(ends[before..], [SocketEnd::ClientGone], "{what}");
    }
    server.no_more_commands().await;
}

#[tokio::test(start_paused = true)]
async fn a_pushs_compressed_size_is_recorded_once_and_a_parts_only_when_it_is_the_largest() {
    let server = TestServer::start();
    let profile = sample_records(40);
    let summary = sample_records(50);
    let sizes = || server.recorded().pushed_sizes;
    let size = |wire: &Bytes| pepa_primitives::Bytes::new(wire.len() as u64);

    // A plain socket gets both without anything compressed to measure.
    let (mut plain, _) = RawSocket::open(server.address, &token(1), None).await;
    let _welcome = plain.message().await;
    push_profile(&server, &profile);
    push_summary(&server, &summary);
    for _ in 0..2 {
        assert_eq!(plain.message().await.1, PayloadEncoding::Plain);
    }
    assert_eq!(sizes(), []);

    // The first compressed socket compresses each and records its size.
    let (mut first, _) = RawSocket::open(server.address, &token(1), Some(DEFLATE)).await;
    let _welcome = first.message().await;
    let profile_wire = first.deflated(&profile).await;
    let summary_wire = first.deflated(&summary).await;
    let mut expected = vec![
        ("profile", size(&profile_wire)),
        ("summary", size(&summary_wire)),
    ];
    assert_eq!(sizes(), expected);

    // A second one gets the same bytes, and neither is recorded again.
    let (mut second, _) = RawSocket::open(server.address, &token(1), Some(DEFLATE)).await;
    let _welcome = second.message().await;
    assert_eq!(second.deflated(&profile).await, profile_wire);
    assert_eq!(second.deflated(&summary).await, summary_wire);
    assert_eq!(sizes(), expected);

    // A smaller part isn't recorded.
    push_profile(&server, &Utf8Bytes::from_static("{}"));
    assert_eq!(first.message().await.1, PayloadEncoding::Plain);
    assert_eq!(second.message().await.1, PayloadEncoding::Plain);
    assert_eq!(sizes(), expected);

    // A larger part is, and so is a shared push of any size.
    let larger_profile = sample_records(90);
    let smaller_summary = sample_records(10);
    push_profile(&server, &larger_profile);
    push_summary(&server, &smaller_summary);
    let larger_wire = first.deflated(&larger_profile).await;
    let smaller_wire = first.deflated(&smaller_summary).await;
    assert!(larger_wire.len() > profile_wire.len());
    assert!(smaller_wire.len() < summary_wire.len());
    expected.push(("profile", size(&larger_wire)));
    expected.push(("summary", size(&smaller_wire)));
    assert_eq!(sizes(), expected);
}
