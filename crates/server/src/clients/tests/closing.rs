//! How a socket ends: the close frames cross, then TLS's `close_notify` and
//! the FINs, with no reset.

use pepa_frames::{Close, IN_FLIGHT};
use pepa_lifecycle::CloseReason;
use pepa_test_signals::Times;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

use super::super::*;
use super::harness::{
    TestServer, closed_with, code, ended_cleanly, json_message, request, say, service_mark,
};
use crate::conf::PER_CALLER;

/// How a page closes its socket as it goes away.
fn going() -> CloseFrame {
    CloseFrame {
        code: CloseCode::Away,
        reason: "".into(),
    }
}

/// Firefox counts a socket the server ends without its close frame as
/// failed, and holds back the page's next one to the same server.
#[tokio::test(start_paused = true)]
async fn a_client_that_closes_is_answered_before_the_connection_ends() {
    let server = TestServer::start();
    let mut socket = server.connect(1).await;
    socket.close(Some(going())).await.expect("closing");
    assert_eq!(closed_with(&mut socket).await.code, CloseCode::Away);
    ended_cleanly(socket).await;
    server.connections_become(0).await;
    assert_eq!(server.recorded().socket_ends, [SocketEnd::ClientClosed]);
}

/// Requests the server never read are still in its socket when it closes,
/// which Linux would turn into a reset that may lose the close frame.
#[tokio::test(start_paused = true)]
async fn the_server_closes_without_a_reset_while_the_client_still_sends() {
    let server = TestServer::start();
    let mut socket = server.connect(1).await;
    for n in 0..IN_FLIGHT.get() {
        say(&mut socket, &request(n)).await;
    }
    let _in_flight = server.commands(Times(IN_FLIGHT.get())).await;
    // Unread, as the server reads no more while every reply slot is taken.
    for n in IN_FLIGHT.get()..IN_FLIGHT.get() + 8 {
        say(&mut socket, &request(n)).await;
    }
    server.clients.close_all(CloseReason::Shutdown);
    assert_eq!(closed_with(&mut socket).await.code, code(Close::Away));
    ended_cleanly(socket).await;
    server.connections_become(0).await;
}

/// A reloaded tab's old socket waits for the answer to its close frame
/// while the new one arrives, and must not count as open meanwhile, or the
/// new one replaces another tab's.
#[tokio::test(start_paused = true)]
async fn a_socket_the_client_closed_makes_room_for_its_tabs_next_one() {
    let server = TestServer::start();
    let mut live = Vec::new();
    for _ in 1..PER_CALLER.get() {
        live.push(server.connect(1).await);
    }
    let mut reloaded = server.connect(1).await;
    reloaded.close(Some(going())).await.expect("closing");
    assert_eq!(server.sockets_ended(1).await, [SocketEnd::ClientClosed]);
    live.push(server.connect(1).await);
    assert_eq!(
        server.clients.connection_count().get(),
        PER_CALLER.get() + 1,
        "the closed socket was gone before the next one came"
    );
    // A replaced socket's task reads its close before the push, and its
    // close frame panics `json_message`.
    server.push_service(1);
    for socket in &mut live {
        while service_mark(&json_message(socket).await) != 1 {}
    }
    drop(reloaded);
}
