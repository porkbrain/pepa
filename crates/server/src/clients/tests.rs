//! Connections as clients see them, over sockets of a [`TestServer`], and the
//! registry and handshake table on their own.
//!
//! Most tests hold tokio's clock and move it themselves, so nothing times out
//! on a busy machine. A test on several threads, or beside a real inbox thread,
//! runs on real time instead, where every timeout is an hour.
//!
//! [`TestServer`]: harness::TestServer

use std::sync::Arc;

use futures_util::{FutureExt, SinkExt, StreamExt};
use pepa_frames::Close;
use pepa_lifecycle::{ClientNotice, CloseReason, Intake};
use pepa_primitives::{CallerId, Limit};
use pepa_test_signals::{Times, WaitingFutures, advance_to, until};
use tokio_tungstenite::tungstenite::Message;

use super::*;
use crate::conf::{
    HANDSHAKES_PER_ADDRESS, MAX_PENDING_INBOX_MARKS, NOTICES, PER_CALLER, PER_CALLER_CLOSING,
    STALLED_AFTER,
};
use crate::inbox_slot::PendingMarks;
use crate::pushes::tests::{TestPart, TestShared};
use crate::rooms::{RoomFuture, RoomSocketEnd, RoomSockets, RoomUpgrade};
use crate::testing::{STALLED_WRITES, WRITES_DUE};
use crate::ws::tests::next_u64;
use crate::ws::{BinaryMessage, Incoming};

mod admission;
mod closing;
mod compression;
mod concurrency;
mod harness;
mod http;
mod http_client;
mod inbox_pushes;
mod observer;
mod pages_and_routes;
mod pushes;
mod registry;
mod routes;
mod traffic;

use harness::{
    Asked, Setup, TestClients, TestServer, TestSocket, closed_with, code, ended_cleanly, refused,
    seq, tls, token, welcomed,
};

fn address(ip: &str) -> Address {
    Address::new(ip.parse().expect("an IP address"))
}

#[test]
fn an_address_is_an_ipv4_address_or_the_48_of_an_ipv6_one() {
    assert_eq!(address("2001:db8:1:2::1"), address("2001:db8:1:ffff::9"));
    assert_ne!(address("2001:db8:1:2::1"), address("2001:db8:2:2::1"));
    assert_eq!(address("::ffff:192.0.2.7"), address("192.0.2.7"));
    assert_ne!(address("192.0.2.7"), address("192.0.2.8"));
}

#[test]
fn an_address_holds_only_so_many_handshake_slots_until_they_are_dropped() {
    let slots = HANDSHAKES_PER_ADDRESS.get() + 1;
    let handshakes = Arc::new(Handshakes::new(Limit::new(slots), STALLED_AFTER));
    let observer = Arc::new(());
    let take = |ip: &str| {
        let permit = Arc::clone(handshakes.slots())
            .try_acquire_owned()
            .expect("a free slot");
        handshakes
            .take::<TestShared, ()>(permit, address(ip), Arc::clone(&observer))
            .map(|(slot, _closed_for_newcomer)| slot)
    };
    let mut held: Vec<_> = (0..HANDSHAKES_PER_ADDRESS.get())
        .map(|n| take(&format!("2001:db8:1:2::{n:x}")).expect("a slot"))
        .collect();
    for _ in 0..3 {
        // The permit comes back with the refusal.
        assert!(take("2001:db8:1:2:ffff::1").is_err());
    }
    held.push(take("2001:db8:2::1").expect("a slot"));
    assert_eq!(handshakes.address_count().get(), 2);
    drop(held);
    assert_eq!(handshakes.address_count().get(), 0);
    assert_eq!(handshakes.slots().available_permits(), slots);
}

/// The semaphore hands a freed slot straight to the newcomer's wait, so
/// counting the free ones alone would close the oldest for nothing. A
/// newcomer picks its branch at random, hence the rounds.
#[tokio::test(start_paused = true)]
async fn a_slot_freed_as_the_oldest_stalls_closes_nobody() {
    let observer = Arc::new(());
    for _ in 0..32 {
        let handshakes = Arc::new(Handshakes::new(Limit::new(2), STALLED_AFTER));
        let take = || {
            let permit = Arc::clone(handshakes.slots())
                .try_acquire_owned()
                .expect("a free slot");
            handshakes
                .take::<TestShared, ()>(permit, address("192.0.2.7"), Arc::clone(&observer))
                .expect("a slot")
        };
        let (_oldest, mut oldest_closed) = take();
        let (younger, _) = take();
        let free_slot = handshakes.free_slot();
        let mut free_slot = std::pin::pin!(free_slot);
        assert!(
            free_slot.as_mut().now_or_never().is_none(),
            "a slot while every one was taken"
        );
        tokio::time::advance(STALLED_AFTER).await;
        drop(younger);
        assert!(
            free_slot.as_mut().now_or_never().is_some(),
            "no slot once one was freed"
        );
        assert!(
            oldest_closed.wait().now_or_never().is_none(),
            "closed the oldest while a slot was free"
        );
    }
}

#[test]
fn a_connection_that_reads_no_notices_is_closed_but_counted_until_it_leaves() {
    let clients = Arc::new(TestClients::new());
    let max = Limit::new(100);
    let c1 = CallerId::from(1);
    let c2 = CallerId::from(2);

    let slow = clients.register(c1, max).expect("registered");
    let mut reading = clients.register(c2, max).expect("registered");
    for _ in 0..NOTICES.get() {
        clients.broadcast(pepa_frames::notice(ClientNotice::Draining));
        reading.notices.try_recv().expect("a notice");
    }
    assert_eq!(*slow.close.borrow(), None);
    clients.broadcast(pepa_frames::notice(ClientNotice::Resumed));
    assert_eq!(*slow.close.borrow(), Some(ServerClose::Slow));
    assert_eq!(*reading.close.borrow(), None);
    assert_eq!(clients.connection_count().get(), 2);
    drop(slow);
    assert_eq!(clients.connection_count().get(), 1);
}

/// Frames of a service with an inbox, for the registry alone: no socket reads
/// or writes them.
#[derive(Debug)]
struct MarkingFrames;

impl ClientFrames for MarkingFrames {
    type Command = u32;
    type Reply = u32;
    type Mark = u32;
    type MarkSummary = ();

    fn decode(&self, _text: &str) -> Result<DecodedFrame<u32, u32>, FrameDecodeError> {
        Err(FrameDecodeError)
    }

    fn encode_inbox_marks(&self, _marks: PendingMarks<u32, ()>) -> String {
        String::new()
    }
}

#[test]
fn a_connection_that_overflows_its_pending_inbox_marks_is_closed_and_its_callers_other_is_not() {
    let clients = Arc::new(Clients::<TestShared, TestPart, MarkingFrames>::new());
    let max = Limit::new(10);
    let caller = CallerId::from(1);
    let slow = clients.register(caller, max).expect("registered");
    let reading = clients.register(caller, max).expect("registered");
    for mark in 0..MAX_PENDING_INBOX_MARKS.get() {
        clients.push_inbox_mark(caller, &u32::try_from(mark).expect("small"), &());
        assert_eq!(reading.inbox.drain_ready().len(), 1);
    }
    assert_eq!(*slow.close.borrow(), None);
    clients.push_inbox_mark(caller, &999, &());
    assert_eq!(*slow.close.borrow(), Some(ServerClose::Slow));
    assert_eq!(*reading.close.borrow(), None);
}

#[test]
fn a_callers_excess_connections_are_replaced_then_refused_until_one_leaves() {
    let clients = Arc::new(TestClients::new());
    let max = Limit::new(100);
    let caller = CallerId::from(1);
    let mut held = Vec::new();
    for _ in 0..PER_CALLER_CLOSING.get() {
        held.push(clients.register(caller, max).expect("registered"));
    }
    let replaced = held
        .iter()
        .filter(|r| *r.close.borrow() == Some(ServerClose::Replaced))
        .count();
    assert_eq!(replaced, PER_CALLER_CLOSING.get() - PER_CALLER.get());
    let refused = clients.register(caller, max).expect_err("caller full");
    assert_eq!(refused, Unregistered::CallerFull);
    assert_eq!(refused.reason(), "", "can't tell how long");
    // A caller's own pile-up, as from a reconnect loop, is no full service.
    assert_eq!(refused.close().code(), Close::TooOften);
    assert!(clients.register(CallerId::from(2), max).is_ok());
    drop(held.remove(0));
    assert!(clients.register(caller, max).is_ok());
}

#[derive(Debug)]
struct EchoBinaryRooms;

impl RoomSockets for EchoBinaryRooms {
    fn handles(&self, path: &str) -> bool {
        path.starts_with("/rooms/")
    }

    fn serve<'a>(&'a self, mut upgrade: RoomUpgrade<'a>) -> RoomFuture<'a> {
        Box::pin(async move {
            loop {
                if let Some(close) = *upgrade.close.borrow() {
                    return RoomSocketEnd::Closed(close);
                }
                tokio::select! {
                    changed = upgrade.close.changed() => {
                        if changed.is_err() {
                            return RoomSocketEnd::Disconnected;
                        }
                    }
                    incoming = upgrade.socket.next() => match incoming {
                        Some(Ok(Incoming::Binary(bytes))) => {
                            let mut echoed = vec![u8::try_from(u64::from(upgrade.caller)).unwrap_or(0)];
                            echoed.extend_from_slice(&bytes);
                            if let Err(end) = upgrade
                                .send_binary(&BinaryMessage::new(echoed.into()))
                                .await
                            {
                                return end;
                            }
                        }
                        Some(Ok(Incoming::Text(_))) => return RoomSocketEnd::Malformed,
                        Some(Ok(Incoming::Close)) => return RoomSocketEnd::ClientClosed,
                        Some(Err(_)) | None => return RoomSocketEnd::Disconnected,
                    }
                }
            }
        })
    }
}

#[tokio::test(start_paused = true)]
async fn binary_frame_on_main_service_socket_closes_with_policy_and_records_malformed() {
    let server = TestServer::start();
    let mut socket = server.open(&token(1)).await;
    welcomed(&mut socket).await;

    socket
        .send(Message::Binary(vec![0xff, 0x00, 0xfe].into()))
        .await
        .expect("send unexpected binary frame");
    let close = closed_with(&mut socket).await;
    assert_eq!(close.code, code(Close::Policy));
    assert_eq!(close.reason, "malformed request");

    assert_eq!(server.sockets_ended(1).await, [SocketEnd::Malformed]);
}

#[tokio::test(start_paused = true)]
async fn room_upgrade_authenticates_exchanges_binary_frames_and_closes_on_handoff() {
    let server = Setup {
        rooms: Arc::new(EchoBinaryRooms),
        ..Setup::default()
    }
    .start();

    // Unauthenticated upgrade to a room path closes with Unauthorized (4002).
    let mut unauth = server
        .open_asking(Asked {
            path: "/rooms/7",
            ..Asked::default()
        })
        .await;
    let Some(Ok(Message::Close(Some(unauth_close)))) = unauth.next().await else {
        panic!("expected Unauthorized close frame");
    };
    assert_eq!(unauth_close.code, code(Close::Unauthorized));

    // Authenticated upgrade exchanges non-UTF-8 binary frames and drains on handoff.
    let mut room_ws = server
        .open_asking(Asked {
            path: "/rooms/7",
            token: Some(&token(5)),
            ..Asked::default()
        })
        .await;
    room_ws
        .send(Message::Binary(vec![0xff, 0xfe, 0x00, 0x42].into()))
        .await
        .expect("send binary room move");
    let Some(Ok(Message::Binary(reply))) = room_ws.next().await else {
        panic!("expected binary echo from room");
    };
    assert_eq!(&reply[..], &[5, 0xff, 0xfe, 0x00, 0x42]);

    server.clients.close_all(CloseReason::Handoff);
    let closed_wait = server.clients.closed();
    tokio::pin!(closed_wait);
    let Some(Ok(Message::Close(Some(handoff_close)))) = room_ws.next().await else {
        panic!("expected handoff Restart close frame");
    };
    assert_eq!(handoff_close.code, code(Close::Restart));
    ended_cleanly(room_ws).await;
    closed_wait.await;
}

#[test]
fn register_room_enforces_global_per_caller_and_ban_caps_symmetrically() {
    let clients = Arc::new(TestClients::new());
    clients.set_intake(Intake::Accept);
    let c1 = CallerId::from(1);
    let c2 = CallerId::from(2);

    // Per-caller concurrent room cap (`PER_CALLER_CLOSING`) protects global slots.
    let mut held_rooms = Vec::new();
    for _ in 0..PER_CALLER_CLOSING.get() {
        held_rooms.push(
            clients
                .register_room(c1, Limit::new(128))
                .expect("room slot within per-caller cap"),
        );
    }
    assert_eq!(
        clients
            .register_room(c1, Limit::new(128))
            .expect_err("per-caller room cap"),
        Unregistered::CallerFull
    );

    // Global `max_connections` accounts for `connections + rooms` in both directions.
    let cap = Limit::new(PER_CALLER_CLOSING.get() + 1);
    let main_c2 = clients
        .register(c2, cap)
        .expect("one remaining global slot");
    assert_eq!(
        clients
            .register_room(c2, cap)
            .expect_err("global cap reached via room"),
        Unregistered::Full
    );
    assert_eq!(
        clients
            .register(c2, cap)
            .expect_err("global cap reached via main"),
        Unregistered::Full
    );
    drop(main_c2);
    drop(held_rooms);

    // Banning a caller closes their open room socket and refuses further room upgrades.
    let mut banned_room = clients
        .register_room(c2, Limit::new(32))
        .expect("room registered before ban");
    clients.changed(
        seq(1),
        &std::collections::BTreeMap::from([(c2, crate::standing::CallerStanding::Banned)]),
    );
    assert_eq!(
        *banned_room.close.borrow_and_update(),
        Some(ServerClose::Banned)
    );
    assert_eq!(
        clients
            .register_room(c2, Limit::new(32))
            .expect_err("banned caller refused"),
        Unregistered::Banned
    );
}

#[derive(Debug)]
struct FloodBinaryRooms;

impl RoomSockets for FloodBinaryRooms {
    fn handles(&self, path: &str) -> bool {
        path.starts_with("/rooms/")
    }

    fn serve<'a>(&'a self, mut upgrade: RoomUpgrade<'a>) -> RoomFuture<'a> {
        Box::pin(async move {
            let mut noisy = Vec::with_capacity(256 * 1024);
            let mut state = 0x9e37_79b9_7f4a_7c15_u64;
            for _ in 0..(256 * 1024) {
                noisy.push((next_u64(&mut state) & 0xff) as u8);
            }
            let payload = BinaryMessage::from(noisy);
            loop {
                if let Err(end) = upgrade.send_binary(&payload).await {
                    return end;
                }
            }
        })
    }
}

/// A server whose room writes to its one client, which never reads, until a
/// write stalls.
async fn flooded_room() -> (TestServer, TestSocket) {
    let server = Setup {
        rooms: Arc::new(FloodBinaryRooms),
        ..Setup::default()
    }
    .start();
    let socket = server
        .open_asking(Asked {
            path: "/rooms/1",
            token: Some(&token(8)),
            ..Asked::default()
        })
        .await;
    until("the room's write stalls", || {
        STALLED_WRITES.waiting_now() > WaitingFutures(0)
    })
    .await;
    (server, socket)
}

#[tokio::test(start_paused = true)]
async fn a_room_whose_client_reads_nothing_ends_once_a_write_times_out() {
    let mut dues = WRITES_DUE.mark();
    let (server, _socket) = flooded_room().await;
    let gone = || server.clients.room_connection_count().get() == 0;
    while !gone() {
        // The write waiting set the latest deadline, as it holds the next.
        advance_to(dues.latest().expect("the stalled write's deadline")).await;
        // A handshake takes many turns, in which the write times out, or the
        // kernel takes it, as it packs what the client holds, and the room
        // writes on.
        drop(tls(server.address).await);
        assert!(gone() || dues.since() > Times(0), "outlived its deadline");
        until("the room gone, or its write stalls", || {
            gone() || STALLED_WRITES.waiting_now() > WaitingFutures(0)
        })
        .await;
    }
}

#[tokio::test(start_paused = true)]
async fn closing_connections_interrupts_a_rooms_stalled_write() {
    let (server, _socket) = flooded_room().await;
    server.clients.close_all(CloseReason::Shutdown);
    // Its handshake takes many turns, in which the write is aborted.
    let mut late = server.open(&token(2)).await;
    refused(&mut late).await;
    assert_eq!(STALLED_WRITES.waiting_now(), WaitingFutures(0));
    tokio::time::advance(server.clients.timeouts.close).await;
    server.clients.closed().await;
}
