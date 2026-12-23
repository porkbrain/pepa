//! What crosses an open socket: requests in, pushes, notices, replies and
//! heartbeats out, and what a client that doesn't read costs it.

use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use pepa_frames::{Close, ErrorCode, IN_FLIGHT, MAX_MESSAGE, Outcome};
use pepa_lifecycle::{ClientNotice, CloseReason, Intake};
use pepa_primitives::{Bytes, CallerId, Timestamp};
use pepa_test_signals::{Times, WaitingFutures, advance_to, until};
use serde_json::json;
use tokio::io::AsyncReadExt;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

use super::super::*;
use super::harness::{
    Asked, Setup, SimulationSide, TestServer, TestSocket, Told, answer, answered,
    close_from_client, closed_with, code, ended_cleanly, json_message, marked_service, refused,
    refused_with, request, request_keyed, request_without_a_key, say, service_mark, small_tcp,
    token, upgrade_over,
};
use super::inbox_pushes::AdditionsFrames;
use crate::conf::{
    COMMAND_BURST, COMMAND_EVERY, NOTICES, PIECE, STILL_CONNECTED_EVERY, WHOLE_MESSAGE_TIMEOUT,
    WRITE_TIMEOUT,
};
use crate::inbox_slot::NoInbox;
use crate::pushes::tests::TestShared;
use crate::testing::{HEARTBEATS_DUE, STALLED_WRITES, WRITES_DUE};
use crate::ws::WireMessage;

#[tokio::test(start_paused = true)]
async fn a_message_too_big_closes_the_connection() {
    let server = TestServer::start();
    let mut socket = server.connect(1).await;
    say(
        &mut socket,
        &json!({"padding": "x".repeat(MAX_MESSAGE.as_usize())}),
    )
    .await;
    // Unread, or answered if the server still reads.
    say(&mut socket, &request_without_a_key()).await;
    assert_eq!(closed_with(&mut socket).await.code, code(Close::TooBig));
    ended_cleanly(socket).await;
}

#[tokio::test(start_paused = true)]
async fn a_client_with_too_many_requests_in_flight_is_not_read() {
    let server = TestServer::start();
    let mut socket = server.connect(1).await;
    for n in 0..IN_FLIGHT.get() + 8 {
        say(&mut socket, &request(n)).await;
    }
    let first = server.commands(Times(IN_FLIGHT.get())).await;
    server.no_more_commands().await;
    for pending in first {
        pending.reply(Outcome::Ok(answer()));
    }
    assert_eq!(server.commands(Times(8)).await.len(), 8);
    assert_eq!(json_message(&mut socket).await, answered(0));
}

/// A service that changes faster than a client reads must not keep it from
/// being read.
#[tokio::test(start_paused = true)]
async fn a_busy_service_still_reads_requests() {
    // The connection picks at random between a push and a request that both
    // wait, so this many pushes don't all go first by luck.
    const PUSHES: Times = Times(20_000);
    let server = TestServer::start();
    let socket = server.connect(1).await;
    let (mut sink, mut stream) = socket.split();
    let reader = tokio::spawn(async move { while stream.next().await.is_some() {} });
    // Another push waits whenever one was written.
    let clients = Arc::downgrade(&server.clients);
    server.clients.observer.after_each_message(move || {
        if let Some(clients) = clients.upgrade() {
            clients.push_shared(marked_service(1));
        }
    });
    let written = HEARTBEATS_DUE.mark();
    server.push_service(1);
    sink.send(Message::text(request(1).to_string()))
        .await
        .expect("sent");
    tokio::select! {
        biased;
        pending = server.command() => assert_eq!(pending.req_id.0.get(), 1),
        () = written.passed(PUSHES, "the request read") => panic!("only pushes were written"),
    }
    reader.abort();
}

#[tokio::test(start_paused = true)]
async fn notices_reach_every_client() {
    let server = TestServer::start();
    let mut sockets = [server.connect(1).await, server.connect(2).await];
    server
        .clients
        .broadcast(pepa_frames::notice(ClientNotice::Draining));
    // Its handshake takes many turns, in which both are written.
    let _other = server.connect(3).await;
    let sent = server.recorded().sent;
    let notices = sent.iter().filter(|(kind, _)| *kind == SentKind::Notice);
    assert_eq!(notices.count(), 2);
    for socket in &mut sockets {
        let mut message = json_message(socket).await;
        // Pushes and notices arrive in either order.
        while message.get("service").is_some() {
            message = json_message(socket).await;
        }
        assert_eq!(message, json!({"notice": "draining"}));
    }
}

#[derive(Debug)]
struct CustomWelcome;

impl WelcomeBuilder for CustomWelcome {
    fn welcome(&self, _now: Timestamp, caller: CallerId) -> String {
        json!({"hello": caller.get()}).to_string()
    }
}

#[tokio::test(start_paused = true)]
async fn a_services_own_welcome_is_the_first_frame_as_it_built_it() {
    let server = Setup {
        welcome: Arc::new(CustomWelcome),
        ..Setup::default()
    }
    .start();
    server.push_service(0);
    let mut socket = server.open(&token(42)).await;
    assert_eq!(json_message(&mut socket).await, json!({"hello": 42}));
}

/// The test's thread broadcasts them all before the connection's task
/// writes any.
#[tokio::test(start_paused = true)]
async fn a_client_whose_notices_pile_up_is_told_it_was_slow() {
    let server = TestServer::start();
    let mut socket = server.connect(1).await;
    for _ in 0..=NOTICES.get() {
        server
            .clients
            .broadcast(pepa_frames::notice(ClientNotice::Draining));
    }
    assert_eq!(server.recorded().sockets_closing, 1);
    assert_eq!(closed_with(&mut socket).await.code, code(Close::Slow));
    ended_cleanly(socket).await;
    server.connections_become(0).await;
}

#[tokio::test(start_paused = true)]
async fn a_connection_hears_a_heartbeat_only_when_nothing_else_was_written() {
    let heartbeat = Duration::from_millis(100);
    let server = Setup {
        timeouts: ConnectionTimeouts {
            heartbeat,
            ..ConnectionTimeouts::default()
        },
        ..Setup::default()
    }
    .start();
    // Each message written sets the heartbeat's deadline anew, the first
    // push's too, so time moves on only once it has.
    let mut beats = HEARTBEATS_DUE.mark();
    let mut socket = server.connect(1).await;
    let mut due = beats.next("the first push written").await;
    for mark in 1..=12 {
        server.push_service(mark);
        assert_eq!(service_mark(&json_message(&mut socket).await), mark);
        due = beats.next("the push written").await;
        tokio::time::advance(heartbeat / 4).await;
    }
    for _ in 0..2 {
        advance_to(due).await;
        assert_eq!(json_message(&mut socket).await, json!({"heartbeat": {}}));
        due = beats.next("the heartbeat written").await;
    }
}

/// No write waits for its client to read.
const NONE_STALLED: WaitingFutures = WaitingFutures(0);

/// A server whose sockets fill soon when their client doesn't read.
fn soon_full() -> TestServer {
    Setup {
        send_buffer: Some(Bytes::new(4096)),
        ..Setup::default()
    }
    .start()
}

/// Lets a client in over a connection that fills soon.
async fn connect_soon_full(server: &TestServer) -> TestSocket {
    server.push_service(0);
    let token = token(1);
    let socket = upgrade_over(small_tcp(server.address).await, Asked::with_token(&token))
        .await
        .expect("upgraded");
    server.let_in(socket).await
}

/// Lets a client in over a connection that fills soon, and writes to it
/// until a write waits for the client to read, with another pushed behind
/// it.
async fn unread(server: &TestServer) -> TestSocket {
    let socket = connect_soon_full(server).await;
    let writes = HEARTBEATS_DUE.mark();
    while STALLED_WRITES.waiting_now() == NONE_STALLED {
        let written = writes.since();
        server.push_service(1);
        until("a write stalls or is done", || {
            STALLED_WRITES.waiting_now() > NONE_STALLED || writes.since() > written
        })
        .await;
    }
    server.push_service(1);
    socket
}

#[tokio::test(start_paused = true)]
async fn a_client_that_reads_nothing_is_dropped_once_a_write_times_out() {
    let server = soon_full();
    let _socket = unread(&server).await;
    let timed_out = || !server.recorded().socket_ends.is_empty();
    let writes = HEARTBEATS_DUE.mark();
    let mut dues = WRITES_DUE.mark();
    loop {
        // Something to write next, should the kernel still take the write
        // waiting, as it packs what the client holds.
        let written = writes.since();
        server.push_service(1);
        until("timed out, or a write stalls or is done", || {
            timed_out() || STALLED_WRITES.waiting_now() > NONE_STALLED || writes.since() > written
        })
        .await;
        if timed_out() {
            break;
        }
        if STALLED_WRITES.waiting_now() == NONE_STALLED {
            continue;
        }
        // The write waiting set the latest deadline, as it holds the next.
        advance_to(dues.latest().expect("the stalled write's deadline")).await;
        until("timed out, or the stalled write done", || {
            timed_out() || STALLED_WRITES.waiting_now() == NONE_STALLED
        })
        .await;
    }
    server.connections_become(0).await;
    assert_eq!(server.recorded().socket_ends, [SocketEnd::WriteTimeout]);
}

/// Reads two pieces each quarter of a write timeout, so no piece waits for
/// one, as a piece is written by the time two more were read past what the
/// buffers hold; but the whole takes longer than it may.
#[tokio::test(start_paused = true)]
async fn a_client_that_reads_each_piece_in_time_but_not_a_long_message_whole_is_dropped() {
    let server = soon_full();
    let mut socket = connect_soon_full(&server).await;
    let step = WRITE_TIMEOUT / 4;
    let each = 2 * PIECE.as_usize();
    let steps = 10;
    assert!(step * steps > WHOLE_MESSAGE_TIMEOUT, "read whole in time");
    let long = "x".repeat(each * usize::try_from(steps).expect("small"));
    let bytes = long.len();
    let pushed = tokio::time::Instant::now();
    server
        .clients
        .push_shared_kind(TestShared::Summary, WireMessage::from(long));
    let mut read = 0;
    loop {
        let got = read_past_frames(&mut socket, each).await;
        read += got;
        if got < each {
            break;
        }
        assert!(read < bytes, "read whole");
        tokio::time::advance(step).await;
    }
    assert!(pushed.elapsed() >= WHOLE_MESSAGE_TIMEOUT, "dropped early");
    server.connections_become(0).await;
    assert_eq!(server.recorded().socket_ends, [SocketEnd::WriteTimeout]);
}

/// Reads `want` bytes of what the WebSocket carries, its frames' headers
/// included, or fewer once the server closed.
async fn read_past_frames(socket: &mut TestSocket, want: usize) -> usize {
    let stream = socket.get_mut();
    let mut buffer = vec![0; want];
    let mut got = 0;
    while got < want {
        match stream.read(&mut buffer[got..]).await {
            Ok(0) | Err(_) => break,
            Ok(n) => got += n,
        }
    }
    got
}

#[tokio::test(start_paused = true)]
async fn a_client_that_resets_its_connection_while_written_to_is_dropped() {
    let server = soon_full();
    let socket = unread(&server).await;
    let (tcp, _) = socket.get_ref().get_ref();
    tcp.set_zero_linger().expect("a reset on close");
    drop(socket);
    server.connections_become(0).await;
    assert_eq!(server.recorded().socket_ends, [SocketEnd::WriteFailed]);
}

/// Closing all connections aborts a stalled write at once rather than waiting
/// out its timeout.
#[tokio::test(start_paused = true)]
async fn closing_connections_interrupts_a_stalled_write_without_waiting_for_its_timeout() {
    let server = soon_full();
    let _stalled = connect_soon_full(&server).await;
    // Of a piece the socket's buffers can't hold, so the write can't be done
    // before the client reads.
    let long = "x".repeat(PIECE.as_usize());
    server
        .clients
        .push_shared_kind(TestShared::Summary, WireMessage::from(long));
    until("the write stalls", || {
        STALLED_WRITES.waiting_now() > NONE_STALLED
    })
    .await;
    server.clients.close_all(CloseReason::Handoff);
    // Its handshake takes many turns, in which the write is aborted.
    let mut late = server.open(&token(2)).await;
    assert_eq!(refused(&mut late).await.code, code(Close::Restart));
    assert_eq!(STALLED_WRITES.waiting_now(), NONE_STALLED);
    let handoff = SocketEnd::Closed(ServerClose::Lifecycle(CloseReason::Handoff));
    assert_eq!(server.sockets_ended(1).await, [handoff]);
    tokio::time::advance(server.clients.timeouts.close).await;
    server.clients.closed().await;
    assert_eq!(server.clients.connection_count().get(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_malformed_request_closes_the_connection() {
    let server = TestServer::start();
    let mut socket = server.connect(1).await;
    say(&mut socket, &json!({"req_id": 1, "command": "Read"})).await;
    // Unread, or answered if the server still reads.
    say(&mut socket, &request_without_a_key()).await;
    let frame = closed_with(&mut socket).await;
    assert_eq!(frame.code, code(Close::Policy));
    assert_eq!(frame.reason.as_str(), "malformed request");
    ended_cleanly(socket).await;
}

#[tokio::test(start_paused = true)]
async fn requests_the_service_cant_take_are_answered_at_once() {
    let server = TestServer::start();
    let mut socket = server.connect(1).await;
    say(&mut socket, &request_keyed(1, Uuid::nil())).await;
    assert_eq!(
        server.answered_at_once(&mut socket).await,
        refused_with(1, "invalid_key")
    );

    server.clients.set_intake(Intake::RejectRetry);
    say(&mut socket, &request(2)).await;
    assert_eq!(
        server.answered_at_once(&mut socket).await,
        refused_with(2, "retry")
    );
    assert_eq!(
        server.recorded().refused_commands,
        [ErrorCode::InvalidKey, ErrorCode::Retry]
    );
    server.clients.set_intake(Intake::Accept);
    server.no_more_commands().await;
}

/// Only the simulation knows which commands a freeze lets through.
#[tokio::test(start_paused = true)]
async fn a_request_sent_while_frozen_still_reaches_the_simulation() {
    let server = TestServer::start();
    let mut socket = server.connect(1).await;
    server.clients.set_intake(Intake::RejectFrozen);
    say(&mut socket, &request(1)).await;
    let pending = tokio::select! {
        biased;
        answer = json_message(&mut socket) => panic!("answered at once: {answer}"),
        pending = server.command() => pending,
    };
    assert_eq!(pending.req_id.0.get(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_stopped_simulation_answers_retry() {
    let server = Setup {
        simulation: SimulationSide::Stopped,
        ..Setup::default()
    }
    .start();
    let mut socket = server.connect(1).await;
    say(&mut socket, &request(1)).await;
    // Answered in turn, so this answer comes first if the other is lost.
    say(&mut socket, &request_keyed(2, Uuid::nil())).await;
    assert_eq!(json_message(&mut socket).await, refused_with(1, "retry"));
}

#[tokio::test(start_paused = true)]
async fn a_welcomed_socket_tells_the_simulation() {
    let server = TestServer::start();
    let _socket = server.connect(1).await;
    assert_eq!(server.told().await, [Told::Connected(CallerId::from(1))]);
}

/// On the tests' one-thread runtime a socket's task tells the simulation in
/// the same turn it unregisters, so once the server counts one connection
/// fewer, whatever it would tell is told.
#[tokio::test(start_paused = true)]
async fn a_callers_last_socket_closing_tells_the_simulation_and_no_other_does() {
    let server = TestServer::start();
    let first = server.connect(1).await;
    let second = server.connect(1).await;
    let _other = server.connect(2).await;
    assert_eq!(server.told().await.len(), 3);
    close_from_client(first).await;
    server.connections_become(2).await;
    assert_eq!(server.told().await, []);
    close_from_client(second).await;
    server.connections_become(1).await;
    assert_eq!(server.told().await, [Told::Left(CallerId::from(1))]);
}

/// With no heartbeat due, so only the pushes are written.
#[tokio::test(start_paused = true)]
async fn an_open_socket_tells_the_simulation_again_every_while() {
    let server = Setup {
        timeouts: ConnectionTimeouts {
            heartbeat: STILL_CONNECTED_EVERY * 2,
            ..ConnectionTimeouts::default()
        },
        ..Setup::default()
    }
    .start();
    let mut socket = server.connect(1).await;
    assert_eq!(server.told().await, [Told::Connected(CallerId::from(1))]);
    tokio::time::advance(STILL_CONNECTED_EVERY / 2).await;
    // A tick due by now is taken before the second push is written: the
    // connection waits on nothing else after the first.
    let mut two_pushes = async || {
        for mark in 1..=2 {
            server.push_service(mark);
            assert_eq!(service_mark(&json_message(&mut socket).await), mark);
        }
    };
    two_pushes().await;
    assert_eq!(server.told().await, []);
    tokio::time::advance(STILL_CONNECTED_EVERY / 2).await;
    two_pushes().await;
    assert_eq!(server.told().await, [Told::Connected(CallerId::from(1))]);
}

#[tokio::test(start_paused = true)]
async fn a_callers_excess_commands_and_marks_are_refused_as_too_fast_until_the_refill() {
    let server = Setup::with(AdditionsFrames, NoInbox).start();
    let mut first = server.connect(1).await;
    let mut second = server.let_in(server.open(&token(1)).await).await;
    let mut other = server.let_in(server.open(&token(2)).await).await;
    let mark = |req_id: usize| json!({"mark_additions": {"req_id": req_id, "through": 0}});

    // The caller's full burst across both sockets, each within `IN_FLIGHT`.
    let half = COMMAND_BURST.get() / 2;
    for socket in [&mut first, &mut second] {
        for n in 0..half {
            say(socket, &request(n)).await;
        }
        for pending in server.commands(Times(half)).await {
            pending.reply(Outcome::Ok(answer()));
        }
        for n in 0..half {
            assert_eq!(json_message(socket).await, answered(n));
        }
    }

    // Past the burst, neither a command nor a mark goes through.
    say(&mut first, &request(100)).await;
    assert_eq!(
        server.answered_at_once(&mut first).await,
        refused_with(100, "too_fast")
    );
    say(&mut second, &mark(101)).await;
    // Refused after the mark, so a mark let through and unanswered shows.
    say(&mut second, &request(110)).await;
    for n in [101, 110] {
        assert_eq!(
            server.answered_at_once(&mut second).await,
            refused_with(n, "too_fast")
        );
    }
    server.no_more_commands().await;
    assert_eq!(server.recorded().refused_commands, [ErrorCode::TooFast; 3]);

    // Another caller has a burst of their own.
    say(&mut other, &request(200)).await;
    let pending = server.command().await;
    assert_eq!(pending.submission.caller, CallerId::from(2));
    pending.reply(Outcome::Ok(answer()));
    assert_eq!(json_message(&mut other).await, answered(200));

    // One refill lets one command through, and refuses the mark after it.
    tokio::time::advance(COMMAND_EVERY).await;
    say(&mut first, &request(102)).await;
    server.command().await.reply(Outcome::Ok(answer()));
    assert_eq!(json_message(&mut first).await, answered(102));
    say(&mut second, &mark(103)).await;
    assert_eq!(
        server.answered_at_once(&mut second).await,
        refused_with(103, "too_fast")
    );
    server.no_more_commands().await;
    assert_eq!(server.recorded().refused_commands, [ErrorCode::TooFast; 4]);

    tokio::time::advance(COMMAND_EVERY).await;
    say(&mut second, &request(104)).await;
    server.command().await.reply(Outcome::Ok(answer()));
    assert_eq!(json_message(&mut second).await, answered(104));
}

#[tokio::test(start_paused = true)]
async fn marks_on_a_service_without_an_inbox_reply_retry_at_once_without_wedging_the_socket() {
    let server = Setup::with(AdditionsFrames, NoInbox).start();
    let mut socket = server.connect(1).await;
    let total = pepa_frames::IN_FLIGHT.get() + 4;
    for n in 0..total {
        say(
            &mut socket,
            &json!({"mark_additions": {"req_id": n, "through": 0}}),
        )
        .await;
        assert_eq!(
            server.answered_at_once(&mut socket).await,
            refused_with(n, "retry")
        );
    }
    say(&mut socket, &request(999)).await;
    server.command().await.reply(Outcome::Ok(answer()));
    assert_eq!(json_message(&mut socket).await, answered(999));
}
