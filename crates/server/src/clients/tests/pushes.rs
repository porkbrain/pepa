//! Shared pushes and a caller's parts: who gets which, in what order on the
//! wire, and what a connection that opens later or writes slowly is spared.
//!
//! The tests of the order alone read a registered connection's pushes without
//! a socket, where what waits and what doesn't is known at once.

use std::sync::Arc;

use futures_util::FutureExt;
use pepa_frames::Outcome;
use pepa_primitives::{CallerId, Limit};
use serde_json::{Value, json};

use super::super::*;
use super::harness::{
    Setup, TestClients, TestFrames, TestServer, TestSocket, answer, answered, json_message,
    marked_service, request, request_without_a_key, say,
};
use super::observer::RecordingObserver;
use crate::conf::COMMAND_BURST;
use crate::pushes::tests::{TestKind, TestPart, TestShared};
use crate::pushes::{Projected, Push, Pushes};
use crate::ws::WireMessage;

type TestPushes = Pushes<TestShared, TestPart>;
type Connection = Registered<TestShared, TestPart, TestFrames, RecordingObserver>;

fn part(caller: u32, part: TestPart, mark: u64) -> Projected<TestPart> {
    let text = part_pushed(mark).to_string();
    Projected::from_text(CallerId::from(caller), part, text.into())
}

fn part_pushed(mark: u64) -> Value {
    json!({ "part": mark })
}

fn withdrawal(caller: u32, item: u32) -> Projected<TestPart> {
    let text = withdrawn(item).to_string();
    Projected::from_text(
        CallerId::from(caller),
        TestPart::Withdrawn(item),
        text.into(),
    )
}

fn withdrawn(item: u32) -> Value {
    json!({ "withdrawn": item })
}

fn service(mark: u64) -> Value {
    serde_json::from_str(marked_service(mark).text()).expect("json")
}

fn summary(mark: u64) -> Value {
    json!({ "summary": mark })
}

fn roster(mark: u64) -> Value {
    json!({ "roster": mark })
}

fn push_summary(clients: &TestClients, mark: u64) {
    let message = WireMessage::from(summary(mark).to_string());
    clients.push_shared_kind(TestShared::Summary, message);
}

fn push_roster(clients: &TestClients, mark: u64) {
    let message = WireMessage::from(roster(mark).to_string());
    clients.push_shared_kind(TestShared::Roster, message);
}

/// What the socket was pushed until now, in the order it was written. The
/// server answers a request only after the pushes that wait, and this one it
/// answers itself, so nothing pushed before is still on its way after the
/// answer.
async fn heard(socket: &mut TestSocket) -> Vec<Value> {
    say(socket, &request_without_a_key()).await;
    let mut heard = Vec::new();
    loop {
        let frame = json_message(socket).await;
        if frame.get("reply").is_some() {
            return heard;
        }
        heard.push(frame);
    }
}

fn register(clients: &Arc<TestClients>, caller: u32) -> Connection {
    clients
        .register(CallerId::from(caller), Limit::new(10))
        .expect("registered")
}

fn said(push: &Push<TestShared, TestKind>) -> Value {
    let text = match push {
        Push::Shared(_, stamped) => stamped.text(),
        Push::Projection(_, message) => message.text(),
    };
    serde_json::from_str(text).expect("json")
}

/// The pushes that wait for the connection now, in the order it writes them.
fn waiting(pushes: &mut TestPushes) -> Vec<Value> {
    let ready = pushes.drain_ready().expect("an open server");
    ready.iter().map(said).collect()
}

fn nothing_waits(pushes: &mut TestPushes) -> bool {
    pushes.next().now_or_never().is_none()
}

#[tokio::test(start_paused = true)]
async fn a_part_reaches_every_connection_of_its_caller_and_no_other() {
    let server = TestServer::start();
    let mut first = server.connect(1).await;
    let mut second = server.connect(1).await;
    let mut other = server.connect(2).await;
    // Past the service pushes each connect made.
    for socket in [&mut first, &mut second, &mut other] {
        heard(socket).await;
    }
    server
        .clients
        .push_projections([part(1, TestPart::Item(1), 1), part(1, TestPart::Profile, 2)]);
    let both = [part_pushed(1), part_pushed(2)];
    assert_eq!(heard(&mut first).await, both);
    assert_eq!(heard(&mut second).await, both);
    assert_eq!(heard(&mut other).await, [] as [Value; 0]);
}

#[tokio::test(start_paused = true)]
async fn a_part_for_a_caller_without_a_connection_is_dropped_and_keeps_no_outbox() {
    let server = TestServer::start();
    server
        .clients
        .push_projections([part(1, TestPart::Profile, 1), part(2, TestPart::Profile, 2)]);
    assert_eq!(server.clients.outbox_count().get(), 0);
    let mut socket = server.connect(1).await;
    assert_eq!(server.clients.outbox_count().get(), 1);
    assert_eq!(heard(&mut socket).await, [] as [Value; 0]);
}

#[tokio::test(start_paused = true)]
async fn a_second_connection_starts_with_the_latest_of_each_of_its_callers_parts() {
    let server = TestServer::start();
    let mut first = server.connect(1).await;
    server
        .clients
        .push_projections([part(1, TestPart::Item(1), 1), part(1, TestPart::Profile, 3)]);
    server
        .clients
        .push_projections([part(1, TestPart::Item(1), 2)]);
    let latest = [part_pushed(2), part_pushed(3)];
    assert_eq!(heard(&mut first).await, latest);
    // Without anything pushed again.
    let mut second = server.connect(1).await;
    assert_eq!(heard(&mut second).await, latest);
    assert_eq!(heard(&mut first).await, [service(0)]);
}

#[tokio::test(start_paused = true)]
async fn a_callers_outbox_goes_with_their_last_connection() {
    let server = TestServer::start();
    let first = server.connect(1).await;
    let second = server.connect(1).await;
    server
        .clients
        .push_projections([part(1, TestPart::Profile, 1)]);
    drop(first);
    server.connections_become(1).await;
    assert_eq!(server.clients.outbox_count().get(), 1);
    drop(second);
    server.connections_become(0).await;
    assert_eq!(server.clients.outbox_count().get(), 0);
    // A later connection starts without the part.
    let mut reopened = server.connect(1).await;
    assert_eq!(heard(&mut reopened).await, [] as [Value; 0]);
}

/// A connection that wrote the shared pushes first would show its caller a
/// service without their own state.
#[test]
fn a_connection_writes_nothing_until_its_callers_outbox_is_ready() {
    let clients = Arc::new(TestClients::new());
    clients.push_shared(marked_service(1));
    push_summary(&clients, 1);
    let mut first = register(&clients, 1);
    let mut tab = register(&clients, 1);
    for connection in [&mut first, &mut tab] {
        assert!(nothing_waits(&mut connection.pushes));
        // Nor does asking for what waits lose it.
        assert_eq!(waiting(&mut connection.pushes), [] as [Value; 0]);
    }
    clients.prime_waiting(CallerId::from(1));
    for connection in [&mut first, &mut tab] {
        assert_eq!(waiting(&mut connection.pushes), [service(1), summary(1)]);
    }
}

/// The simulation builds parts for the callers it saw online, and one of them
/// may have left and come back since.
#[test]
fn parts_made_for_an_outbox_its_caller_has_left_since_are_dropped() {
    let clients = Arc::new(TestClients::new());
    let caller = CallerId::from(1);
    let left = register(&clients, 1);
    let seen_online = clients.online_outboxes();
    drop(left);
    let mut back = register(&clients, 1);
    clients.push_for_online(&seen_online, [part(1, TestPart::Profile, 1)], [caller]);
    assert!(nothing_waits(&mut back.pushes));

    let online = clients.online_outboxes();
    clients.push_for_online(&online, [part(1, TestPart::Profile, 2)], [caller]);
    assert_eq!(waiting(&mut back.pushes), [part_pushed(2)]);
}

#[test]
fn parts_for_an_outbox_that_wasnt_made_ready_wait_with_it() {
    let clients = Arc::new(TestClients::new());
    let caller = CallerId::from(1);
    let mut connection = register(&clients, 1);
    let online = clients.online_outboxes();
    clients.push_for_online(&online, [part(1, TestPart::Profile, 1)], None);
    assert!(nothing_waits(&mut connection.pushes));
    clients.push_for_online(&online, None, [caller]);
    assert_eq!(waiting(&mut connection.pushes), [part_pushed(1)]);
}

#[test]
fn an_outbox_made_ready_hands_every_waiting_connection_its_first_pushes_in_wire_order() {
    let clients = Arc::new(TestClients::new());
    push_roster(&clients, 1);
    push_summary(&clients, 1);
    clients.push_shared(marked_service(1));
    let mut first = register(&clients, 1);
    let mut tab = register(&clients, 1);
    let online = clients.online_outboxes();
    clients.push_for_online(
        &online,
        [part(1, TestPart::Profile, 2), part(1, TestPart::Item(1), 1)],
        [CallerId::from(1)],
    );
    let in_wire_order = [
        service(1),
        part_pushed(1),
        part_pushed(2),
        summary(1),
        roster(1),
    ];
    for connection in [&mut first, &mut tab] {
        assert_eq!(waiting(&mut connection.pushes), in_wire_order);
    }
    // One that joins the ready outbox doesn't wait.
    let mut later = register(&clients, 1);
    assert_eq!(waiting(&mut later.pushes), in_wire_order);
}

#[tokio::test(start_paused = true)]
async fn shared_pushes_still_reach_every_connection_beside_a_callers_parts() {
    let server = TestServer::start();
    let mut caller = server.connect(1).await;
    let mut other = server.connect(2).await;
    for socket in [&mut caller, &mut other] {
        heard(socket).await;
    }
    server.push_service(2);
    server
        .clients
        .push_projections([part(1, TestPart::Profile, 1)]);
    assert_eq!(heard(&mut caller).await, [service(2), part_pushed(1)]);
    assert_eq!(heard(&mut other).await, [service(2)]);
    server.push_service(3);
    assert_eq!(heard(&mut caller).await, [service(3)]);
    assert_eq!(heard(&mut other).await, [service(3)]);
}

/// The simulation pushes an entry's service view before its parts; here as
/// fast as it goes while the client reads, the service's marks counting up,
/// one part in every entry and another in every third. On real time, as
/// [`super`] says.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_part_never_reaches_a_connection_before_the_shared_push_made_before_it() {
    const LAST: u64 = 99;
    for round in 1..=8 {
        // Encoded first, so each service push and its parts go out back to
        // back.
        let entries: Vec<_> = (1..=LAST)
            .map(|n| {
                let mut parts = vec![part(1, TestPart::Item(1), n)];
                if n % 3 == 0 {
                    parts.push(part(1, TestPart::Profile, n));
                }
                (marked_service(n), parts)
            })
            .collect();
        let server = Setup::on_several_threads().start();
        let mut socket = server.connect(1).await;
        let clients = Arc::clone(&server.clients);
        let pushing = tokio::spawn(async move {
            for (n, (service, parts)) in (1..=LAST).zip(entries) {
                clients.push_shared(service);
                clients.push_projections(parts);
                if n % round == 0 {
                    tokio::task::yield_now().await;
                }
            }
        });
        let mut latest_service = 0;
        let mut last_parts = 0;
        while last_parts < 2 {
            let frame = json_message(&mut socket).await;
            if let Some(mark) = frame["service"]["mark"].as_u64() {
                latest_service = mark;
                continue;
            }
            let mark = frame["part"].as_u64().expect("a part");
            assert!(
                mark <= latest_service,
                "round {round}: part {mark} came after service {latest_service}"
            );
            if mark == LAST {
                last_parts += 1;
            }
        }
        pushing.await.expect("pushed");
        assert_eq!(heard(&mut socket).await, [] as [Value; 0], "round {round}");
    }
}

#[test]
fn a_connection_writes_the_latest_shared_push_before_the_parts_waiting_with_it() {
    let clients = Arc::new(TestClients::new());
    let mut connection = register(&clients, 1);
    clients.push_shared(marked_service(1));
    clients.push_projections([part(1, TestPart::Profile, 1)]);
    clients.push_shared(marked_service(2));
    clients.push_projections([part(1, TestPart::Item(1), 2)]);
    assert_eq!(
        waiting(&mut connection.pushes),
        [service(2), part_pushed(2), part_pushed(1)]
    );
    clients.push_projections([part(2, TestPart::Profile, 3)]);
    assert!(nothing_waits(&mut connection.pushes));
}

#[test]
fn a_part_pushed_again_replaces_only_itself_for_a_connection_that_hasnt_written_it() {
    let clients = Arc::new(TestClients::new());
    let mut connection = register(&clients, 1);
    clients.push_projections([part(1, TestPart::Item(1), 1), part(1, TestPart::Profile, 2)]);
    clients.push_projections([part(1, TestPart::Item(1), 3)]);
    assert_eq!(
        waiting(&mut connection.pushes),
        [part_pushed(3), part_pushed(2)]
    );
    assert!(nothing_waits(&mut connection.pushes));
}

#[test]
fn a_shared_push_made_again_reaches_every_caller_only_as_its_latest() {
    let clients = Arc::new(TestClients::new());
    let mut one = register(&clients, 1);
    let mut two = register(&clients, 2);
    for caller in [1, 2] {
        clients.prime_waiting(CallerId::from(caller));
    }
    for mark in [1, 2] {
        clients.push_shared(marked_service(mark));
        push_summary(&clients, mark);
        push_roster(&clients, mark);
    }
    for connection in [&mut one, &mut two] {
        assert_eq!(
            waiting(&mut connection.pushes),
            [service(2), summary(2), roster(2)]
        );
        assert!(nothing_waits(&mut connection.pushes));
    }
}

#[test]
fn a_shared_push_ordered_after_the_parts_follows_a_part_that_waits_with_it() {
    let clients = Arc::new(TestClients::new());
    let mut connection = register(&clients, 1);
    push_summary(&clients, 1);
    clients.push_projections([part(1, TestPart::Profile, 1)]);
    push_summary(&clients, 2);
    assert_eq!(
        waiting(&mut connection.pushes),
        [part_pushed(1), summary(2)]
    );
}

/// A waiting connection is woken by the shared pushes or by its caller's
/// parts, whichever `select!` picks of those ready, and must look at both
/// before it writes.
#[tokio::test(start_paused = true)]
async fn pushes_made_together_go_out_in_wire_order_whichever_wakes_the_connection() {
    for round in 0..64 {
        let clients = Arc::new(TestClients::new());
        let mut connection = register(&clients, 1);
        clients.prime_waiting(CallerId::from(1));
        let pushes = &mut connection.pushes;
        {
            let mut next = std::pin::pin!(pushes.next());
            let waits = next.as_mut().now_or_never();
            assert!(waits.is_none(), "round {round}: a push from nowhere");
            clients.push_shared(marked_service(1));
            clients.push_projections([part(1, TestPart::Profile, 1)]);
            push_summary(&clients, 1);
            push_roster(&clients, 1);
            assert_eq!(
                said(&next.await.expect("a push")),
                service(1),
                "round {round}"
            );
        }
        for expected in [part_pushed(1), summary(1), roster(1)] {
            let push = pushes.next().await.expect("a push");
            assert_eq!(said(&push), expected, "round {round}");
        }
    }
}

/// Polled by hand, so a connection that nothing would wake shows at once.
#[tokio::test(start_paused = true)]
async fn a_connection_waiting_for_a_push_is_handed_one_made_since_shared_or_its_callers_own() {
    let shared: &dyn Fn(&TestClients) = &|clients| push_summary(clients, 1);
    let own: &dyn Fn(&TestClients) =
        &|clients| clients.push_projections([part(1, TestPart::Profile, 1)]);
    for (push, pushed) in [(shared, summary(1)), (own, part_pushed(1))] {
        let clients = Arc::new(TestClients::new());
        let mut connection = register(&clients, 1);
        clients.prime_waiting(CallerId::from(1));
        let mut next = std::pin::pin!(connection.pushes.next());
        assert!(next.as_mut().now_or_never().is_none());
        push(&clients);
        let Some(Ok(handed)) = next.as_mut().now_or_never() else {
            panic!("still waits after {pushed}");
        };
        assert_eq!(said(&handed), pushed);
    }
}

#[tokio::test(start_paused = true)]
async fn a_shared_push_of_megabytes_still_arrives() {
    let server = TestServer::start();
    let long = json!({ "summary": "x".repeat(2 * 1024 * 1024) });
    let message = WireMessage::from(long.to_string());
    server
        .clients
        .push_shared_kind(TestShared::Summary, message);
    let mut socket = server.connect(1).await;
    assert_eq!(heard(&mut socket).await, [long]);
}

/// Enough for the race to show without the order kept.
const RACES: usize = 300;

/// The simulation pushes an entry's parts, then what is ordered after them;
/// here as fast as it goes from a thread of its own while the connection
/// reads, so each changes between the connection's looks at the others. No
/// socket and no timer, so no clock to hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_push_never_overtakes_what_was_pushed_before_it_and_is_written_ahead_of_it() {
    const LAST: u64 = 99;
    for _ in 0..RACES {
        let clients = Arc::new(TestClients::new());
        let mut connection = register(&clients, 1);
        let pushing = {
            let clients = Arc::clone(&clients);
            std::thread::spawn(move || {
                for n in 1..=LAST {
                    clients.push_projections([part(1, TestPart::Profile, n)]);
                    push_summary(&clients, n);
                    push_roster(&clients, n);
                }
            })
        };
        let (mut parts, mut summaries, mut rosters) = (0, 0, 0);
        while rosters < LAST {
            let push = said(&connection.pushes.next().await.expect("a push"));
            if let Some(n) = push["part"].as_u64() {
                parts = n;
            } else if let Some(n) = push["summary"].as_u64() {
                assert!(n <= parts, "summary {n} came after part {parts}");
                summaries = n;
            } else {
                let n = push["roster"].as_u64().expect("a roster");
                assert!(n <= summaries, "roster {n} came after summary {summaries}");
                rosters = n;
            }
        }
        pushing.join().expect("pushed");
    }
}

/// A connection picks at random between a reply and a push that both wait, so
/// this many rounds don't all write the pushes first by luck.
const ROUNDS: usize = 32;

// A request over the burst is refused, and never reaches the test.
const _: () = assert!(ROUNDS <= COMMAND_BURST.get());

#[tokio::test(start_paused = true)]
async fn pushes_waiting_when_a_command_is_answered_go_out_before_its_reply_in_wire_order() {
    let server = TestServer::start();
    let mut socket = server.connect(1).await;
    for round in 1..=ROUNDS {
        say(&mut socket, &request(round)).await;
        let pending = server.command().await;
        let mark = round as u64;
        server.push_service(mark);
        server
            .clients
            .push_projections([part(1, TestPart::Profile, mark)]);
        push_summary(&server.clients, mark);
        push_roster(&server.clients, mark);
        pending.reply(Outcome::Ok(answer()));

        let mut frames = Vec::new();
        while frames.last() != Some(&answered(round)) {
            frames.push(json_message(&mut socket).await);
        }
        assert_eq!(
            frames,
            [
                service(mark),
                part_pushed(mark),
                summary(mark),
                roster(mark),
                answered(round)
            ],
            "round {round}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_connection_opened_later_starts_with_the_latest_of_every_shared_push() {
    let server = TestServer::start();
    push_roster(&server.clients, 1);
    push_summary(&server.clients, 1);
    push_summary(&server.clients, 2);
    // Connecting reads the service push.
    let mut socket = server.connect(1).await;
    assert_eq!(heard(&mut socket).await, [summary(2), roster(1)]);
}

#[tokio::test(start_paused = true)]
async fn a_withdrawal_tells_open_connections_and_one_opened_later_gets_neither_it_nor_its_parts() {
    let server = TestServer::start();
    let caller = CallerId::from(1);
    let mut first = server.connect(1).await;
    server.clients.push_projections([
        part(1, TestPart::Item(1), 1),
        part(1, TestPart::Item(2), 2),
        part(1, TestPart::Profile, 3),
    ]);
    assert_eq!(
        heard(&mut first).await,
        [part_pushed(1), part_pushed(2), part_pushed(3)]
    );

    server.clients.push_projections([withdrawal(1, 1)]);
    assert_eq!(heard(&mut first).await, [withdrawn(1)]);
    let kept = |part| server.clients.projection_pushed(caller, part).is_some();
    assert!(!kept(TestPart::Item(1)));
    assert!(kept(TestPart::Item(2)));
    assert!(kept(TestPart::Profile));

    let mut second = server.connect(1).await;
    assert_eq!(heard(&mut second).await, [part_pushed(2), part_pushed(3)]);
}

#[tokio::test(start_paused = true)]
async fn a_part_added_again_after_its_withdrawal_reaches_every_connection_without_it() {
    let server = TestServer::start();
    let mut first = server.connect(1).await;
    server
        .clients
        .push_projections([part(1, TestPart::Item(1), 1)]);
    assert_eq!(heard(&mut first).await, [part_pushed(1)]);
    server.clients.push_projections([withdrawal(1, 1)]);
    assert_eq!(heard(&mut first).await, [withdrawn(1)]);
    let mut second = server.connect(1).await;
    for socket in [&mut first, &mut second] {
        heard(socket).await;
    }
    server
        .clients
        .push_projections([part(1, TestPart::Item(1), 2)]);
    assert_eq!(heard(&mut first).await, [part_pushed(2)]);
    assert_eq!(heard(&mut second).await, [part_pushed(2)]);
}

/// The connection wrote the parts once, so it is told of their withdrawal,
/// but not what they became since.
#[test]
fn a_withdrawal_drops_its_parts_a_slow_connection_hasnt_written_and_no_others() {
    let clients = Arc::new(TestClients::new());
    let mut slow = register(&clients, 1);
    clients.push_projections([part(1, TestPart::Item(1), 1), part(1, TestPart::Item(2), 2)]);
    assert_eq!(waiting(&mut slow.pushes), [part_pushed(1), part_pushed(2)]);
    clients.push_projections([part(1, TestPart::Item(1), 3), part(1, TestPart::Item(2), 4)]);
    clients.push_projections([withdrawal(1, 1)]);
    assert_eq!(waiting(&mut slow.pushes), [withdrawn(1), part_pushed(4)]);
    assert!(nothing_waits(&mut slow.pushes));
}

#[test]
fn a_withdrawal_drops_its_parts_a_connection_took_and_hasnt_written_yet() {
    let clients = Arc::new(TestClients::new());
    let mut slow = register(&clients, 1);
    clients.push_projections([part(1, TestPart::Item(1), 1), part(1, TestPart::Item(2), 2)]);
    // It takes both and writes the first.
    let written = slow.pushes.next().now_or_never().expect("a push");
    assert_eq!(said(&written.expect("an open server")), part_pushed(1));
    clients.push_projections([withdrawal(1, 2)]);
    assert_eq!(waiting(&mut slow.pushes), [withdrawn(2)]);
}

/// Written the other way round, the client would drop the part it was just
/// given again.
#[test]
fn a_withdrawal_is_written_before_the_part_added_again_after_it() {
    let clients = Arc::new(TestClients::new());
    let mut slow = register(&clients, 1);
    clients.push_projections([part(1, TestPart::Item(1), 1)]);
    assert_eq!(waiting(&mut slow.pushes), [part_pushed(1)]);
    clients.push_projections([withdrawal(1, 1)]);
    clients.push_projections([part(1, TestPart::Item(1), 2)]);
    assert_eq!(waiting(&mut slow.pushes), [withdrawn(1), part_pushed(2)]);

    let mut newcomer = register(&clients, 1);
    assert_eq!(waiting(&mut newcomer.pushes), [part_pushed(2)]);
}
