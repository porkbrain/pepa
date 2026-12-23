use std::collections::BTreeMap;
use std::ops::ControlFlow;
use std::sync::mpsc::Receiver;
use std::time::{Duration, Instant};

use pepa_example_counter::{
    Counter, CounterAnswer, CounterChange, CounterCommand, RoomId, RoomRecord,
};
use pepa_frames::{Encoded, Reply, ReqId};
use pepa_lifecycle::{Input, Seq};
use pepa_primitives::{CallerId, IdempotencyKey, Timestamp, U53};
use pepa_runtime::{ConnectionLogged, Envelope, OutboxSeq, Submission};
use tokio::sync::mpsc;
use tracing::Span;

use super::counter_service::{ComesDue, ProjectionCall, RecordingProjections};
use super::harness::{
    AtHand, CALLER, EPOCH, Harness, History, add, answered, change, changes, room, wall_at_start,
};
use crate::threads::{ChangesOutcome, Pending, Work};

/// When [`RecordingProjections`] come due after the start, later than any
/// room's deadline here.
const DUE_AFTER: Duration = Duration::from_hours(3);

fn recorded() -> (Harness, Receiver<ProjectionCall>) {
    let (projections, calls) = RecordingProjections::new(ComesDue::OnceAfter(DUE_AFTER));
    (Harness::start_showing(|_| projections), calls)
}

fn hours_after_start(hours: u64) -> Timestamp {
    wall_at_start().saturating_add(Duration::from_hours(hours))
}

fn online_since(outbox: OutboxSeq) -> BTreeMap<CallerId, OutboxSeq> {
    BTreeMap::from([(CALLER, outbox)])
}

/// A room of [`CALLER`]'s past its deadline, so their next connection is
/// logged.
fn overdue_room() -> History {
    let deadline = wall_at_start().saturating_sub(Duration::from_mins(1));
    History::new().rooms(
        deadline.saturating_sub(Duration::from_hours(1)),
        &[deadline],
    )
}

#[test]
fn every_projections_hook_runs_when_its_moment_comes() {
    let (mut harness, calls) = recorded();
    harness.restore();
    harness.send([
        Work::Start(EPOCH),
        harness.command(1, add(10)),
        Work::Fence,
        harness.command(2, CounterCommand::OpenRoom(room(1, hours_after_start(1)))),
    ]);
    assert_eq!(harness.reply(), answered(1, 10));
    let _opened = harness.reply();
    let (thaw, thawed) = changes(&[(1, CounterChange::Unfrozen)]);
    harness.send([Work::Changes(thaw)]);
    assert_eq!(thawed.blocking_recv(), Ok(ChangesOutcome::Applied));

    // The first connection after the room's deadline is logged, the second
    // isn't.
    harness.wall.move_to(hours_after_start(2));
    let open = harness.clients.hold_open(CALLER);
    harness.send([
        Work::Connected(CALLER),
        Work::Fence,
        Work::Connected(CALLER),
    ]);
    harness.settle();
    drop(open);
    harness.send([Work::Left(CALLER)]);
    harness.settle();

    let due = harness
        .wall
        .waited_on("the simulation waits for what's due");
    assert_eq!(due, wall_at_start().saturating_add(DUE_AFTER));
    harness.wall.move_to(due);
    let mut called = Vec::new();
    while called.last() != Some(&ProjectionCall::PushDue) {
        called.push(calls.recv().expect("pushed what came due"));
    }
    harness.send([Work::Stop(Span::none())]);
    let stopped = harness.input();
    assert!(
        matches!(stopped, Input::SimulationStopped { .. }),
        "{stopped:?}"
    );
    let _ = harness.finish();
    called.extend(calls);
    assert_eq!(
        called,
        [
            ProjectionCall::Restored,
            ProjectionCall::Started(BTreeMap::new()),
            ProjectionCall::PushChanged,
            ProjectionCall::PushChanged,
            ProjectionCall::PushChanged,
            ProjectionCall::PushConnections(ConnectionLogged::Yes, online_since(OutboxSeq::FIRST)),
            ProjectionCall::PushConnections(ConnectionLogged::No, online_since(OutboxSeq::FIRST)),
            ProjectionCall::CallerLeft(CALLER),
            ProjectionCall::PushConnections(ConnectionLogged::No, BTreeMap::new()),
            ProjectionCall::PushDue,
            ProjectionCall::Stopped,
        ]
    );
}

#[test]
fn a_connection_and_its_close_before_the_start_are_not_logged_and_reach_no_projection() {
    let (mut harness, calls) = recorded();
    let history = overdue_room();
    harness.log(&history);
    harness.restore();
    drop(harness.clients.hold_open(CALLER));
    harness.send([Work::Connected(CALLER), Work::Left(CALLER)]);
    assert_eq!(harness.finish().log_head(), history.head());
    assert_eq!(calls.iter().collect::<Vec<_>>(), [ProjectionCall::Restored]);
}

/// As a handoff that was called off does: its connections waited while the
/// simulation was stopped.
#[test]
fn the_start_tells_the_projections_who_connected_while_stopped() {
    let (harness, calls) = recorded();
    let _open = harness.clients.hold_open(CALLER);
    harness.send([Work::Connected(CALLER), Work::Start(EPOCH)]);
    let _ = harness.finish();
    assert_eq!(
        calls.iter().collect::<Vec<_>>(),
        [ProjectionCall::Started(online_since(OutboxSeq::FIRST))]
    );
}

/// The page reloaded before the simulation took the close, whose news is then
/// stale: the caller has a new outbox to fill.
#[test]
fn a_close_of_a_caller_connected_again_only_tells_the_projections_of_the_new_outbox() {
    let (harness, calls) = recorded();
    let first = harness.clients.hold_open(CALLER);
    harness.send([Work::Start(EPOCH)]);
    harness.settle();
    drop(first);
    let _second = harness.clients.hold_open(CALLER);
    harness.send([Work::Left(CALLER)]);
    let _ = harness.finish();
    assert_eq!(
        calls.iter().collect::<Vec<_>>(),
        [
            ProjectionCall::Started(online_since(OutboxSeq::FIRST)),
            ProjectionCall::PushConnections(
                ConnectionLogged::No,
                online_since(OutboxSeq::FIRST.next())
            ),
        ]
    );
}

/// As one batch, so the new page is shown its projections once.
#[test]
fn a_close_and_a_connection_taken_together_push_the_projections_once() {
    let (harness, calls) = recorded();
    let first = harness.clients.hold_open(CALLER);
    harness.send([Work::Start(EPOCH)]);
    harness.settle();
    drop(first);
    let _second = harness.clients.hold_open(CALLER);
    harness.send([Work::Left(CALLER), Work::Connected(CALLER)]);
    let _ = harness.finish();
    assert_eq!(
        calls.iter().collect::<Vec<_>>(),
        [
            ProjectionCall::Started(online_since(OutboxSeq::FIRST)),
            ProjectionCall::PushConnections(
                ConnectionLogged::No,
                online_since(OutboxSeq::FIRST.next())
            ),
        ]
    );
}

#[test]
fn a_reconnect_that_logs_nothing_is_shown_the_projections_again() {
    let harness = Harness::start();
    harness.send([Work::Start(EPOCH)]);
    for _ in 0..2 {
        let open = harness.clients.hold_open(CALLER);
        assert_eq!(harness.balance_shown(CALLER), None);
        harness.send([Work::Connected(CALLER)]);
        harness.settle();
        assert_eq!(harness.balance_shown(CALLER), Some(0));

        drop(open);
        harness.send([Work::Left(CALLER)]);
        harness.settle();
        assert_eq!(harness.clients.outbox_count().get(), 0);
    }
    assert_eq!(harness.finish().log_head(), Seq::ZERO);
}

/// A due moment that never passes would wake the thread again at once, ahead
/// of all work.
#[test]
fn projections_still_due_after_their_push_starve_neither_work_nor_the_stop() {
    let (projections, calls) = RecordingProjections::new(ComesDue::Always);
    let mut harness = Harness::start_showing(|_| projections);
    harness.send([Work::Start(EPOCH)]);
    while calls.recv().expect("pushed") != ProjectionCall::PushDue {}
    harness.settle();
    harness.send([harness.command(1, add(5)), Work::Stop(Span::none())]);
    assert_eq!(harness.reply(), answered(1, 5));
    let stopped = harness.input();
    assert!(
        matches!(stopped, Input::SimulationStopped { .. }),
        "{stopped:?}"
    );
    let _ = harness.finish();
}

fn command_keyed(created: Timestamp) -> Submission<CounterCommand> {
    Submission {
        caller: CALLER,
        key: IdempotencyKey::v7(created, [1; 10]),
        command: add(1),
    }
}

/// `submission` to give the simulation by hand, and where its reply arrives.
fn pending(
    submission: Submission<CounterCommand>,
) -> (
    Pending<CounterCommand, CounterAnswer>,
    mpsc::Receiver<Encoded<Reply<CounterAnswer>>>,
) {
    let (sender, replies) = mpsc::channel(1);
    let pending = Pending {
        submission,
        req_id: ReqId(U53::from(1)),
        slot: sender.try_reserve_owned().expect("room"),
        received: Instant::now(),
        span: Span::none(),
    };
    (pending, replies)
}

/// The view a quiet wake settled, which only a refund tells from the logged
/// counter.
fn settled(at_hand: &AtHand, refunded: RoomId) -> Envelope<Counter> {
    let state = at_hand.simulation.state();
    let settled = state.cached_settled().expect("settled by the wake").clone();
    assert_eq!(settled.app().room(refunded), Some(&RoomRecord::Refunded));
    assert!(matches!(
        state.logged().app().room(refunded),
        Some(RoomRecord::Open(_))
    ));
    settled
}

#[test]
fn a_batch_change_or_connection_that_logs_nothing_keeps_the_settled_view() {
    let opened_at = wall_at_start();
    let deadline = hours_after_start(1);
    let history = History::new()
        .change(opened_at, 1, CounterChange::Unfrozen)
        .rooms(opened_at, &[deadline]);
    let mut at_hand = AtHand::after(&history);
    at_hand.wake_at(deadline);
    let before = settled(&at_hand, RoomId::new(1));

    let (expired, mut replies) = pending(command_keyed(opened_at));
    assert_eq!(
        at_hand.simulation.batch(vec![expired]),
        ControlFlow::Continue(())
    );
    assert!(replies.try_recv().is_ok(), "answered");
    assert_eq!(settled(&at_hand, RoomId::new(1)), before, "a batch");

    let (applied_already, outcome) = changes(&[(1, CounterChange::Unfrozen)]);
    assert_eq!(
        at_hand.simulation.changes(applied_already),
        ControlFlow::Continue(())
    );
    assert_eq!(outcome.blocking_recv(), Ok(ChangesOutcome::Applied));
    assert_eq!(settled(&at_hand, RoomId::new(1)), before, "a change");

    assert_eq!(
        at_hand.simulation.connected(&[CALLER]),
        ControlFlow::Continue(())
    );
    assert_eq!(settled(&at_hand, RoomId::new(1)), before, "a connection");
    assert_eq!(at_hand.simulation.state().logged(), &history.counter);
}

#[test]
fn an_entry_logged_before_the_settled_view_s_time_applies_to_the_logged_state() {
    let deadline = hours_after_start(1);
    let mut history = History::new().rooms(wall_at_start(), &[deadline]);
    let mut at_hand = AtHand::after(&history);
    let ahead = at_hand.simulation.state_mut().settled(deadline).clone();
    assert_eq!(settled(&at_hand, RoomId::new(1)), ahead);

    let now = at_hand.simulation.clients().time().now();
    assert!(now < deadline);
    let (freeze, outcome) = changes(&[(1, CounterChange::Frozen)]);
    assert_eq!(
        at_hand.simulation.changes(freeze),
        ControlFlow::Continue(())
    );
    assert_eq!(outcome.blocking_recv(), Ok(ChangesOutcome::Applied));
    let _ = history
        .counter
        .apply_changes(now, &[change(1, CounterChange::Frozen)]);
    let state = at_hand.simulation.state();
    assert!(state.cached_settled().is_none());
    assert_eq!(state.logged(), &history.counter);
}

/// Where the first room's record lives, which stays put when its counter moves
/// and which no copy of the counter shares.
fn identity(counter: &Envelope<Counter>) -> *const RoomRecord {
    std::ptr::from_ref(counter.app().room(RoomId::new(1)).expect("a room"))
}

fn settled_identity(at_hand: &AtHand) -> *const RoomRecord {
    let state = at_hand.simulation.state();
    let settled = identity(state.cached_settled().expect("settled by the wake"));
    assert_ne!(settled, identity(state.logged()), "a copy");
    settled
}

/// Each finds a room refunded by a wake that logged nothing, makes that very
/// copy the logged counter, and leaves it as one that never woke.
#[test]
fn a_batch_connection_and_change_each_log_on_top_of_the_view_a_wake_settled() {
    let deadlines = [1, 2, 3, 4].map(hours_after_start);
    let history = History::new().rooms(wall_at_start(), &deadlines);
    let mut at_hand = AtHand::after(&history);
    let mut never_woken = history.counter;

    at_hand.wake_at(deadlines[0]);
    let _ = settled(&at_hand, RoomId::new(1));
    let copy = settled_identity(&at_hand);
    let at = deadlines[0].saturating_add(Duration::from_secs(10));
    at_hand.simulation.clients().time().reach(at);
    let submission = command_keyed(at);
    let _ = never_woken.apply_batch(at, std::slice::from_ref(&submission));
    let (command, mut replies) = pending(submission);
    assert_eq!(
        at_hand.simulation.batch(vec![command]),
        ControlFlow::Continue(())
    );
    assert!(replies.try_recv().is_ok(), "answered");
    assert!(at_hand.simulation.state().cached_settled().is_none());
    assert_eq!(identity(at_hand.simulation.state().logged()), copy);
    assert_eq!(at_hand.simulation.state().logged(), &never_woken, "a batch");

    at_hand.wake_at(deadlines[1]);
    let _ = settled(&at_hand, RoomId::new(2));
    let copy = settled_identity(&at_hand);
    // Past the third room's deadline too, so the connection is logged.
    at_hand.simulation.clients().time().reach(deadlines[2]);
    let _ = never_woken.connected(deadlines[2], CALLER).expect("logged");
    assert_eq!(
        at_hand.simulation.connected(&[CALLER]),
        ControlFlow::Continue(())
    );
    assert!(at_hand.simulation.state().cached_settled().is_none());
    assert_eq!(identity(at_hand.simulation.state().logged()), copy);
    assert_eq!(
        at_hand.simulation.state().logged(),
        &never_woken,
        "a connection"
    );

    at_hand.wake_at(deadlines[3]);
    let _ = settled(&at_hand, RoomId::new(4));
    let copy = settled_identity(&at_hand);
    let (freeze, outcome) = changes(&[(1, CounterChange::Frozen)]);
    let _ = never_woken.apply_changes(deadlines[3], &[change(1, CounterChange::Frozen)]);
    assert_eq!(
        at_hand.simulation.changes(freeze),
        ControlFlow::Continue(())
    );
    assert_eq!(outcome.blocking_recv(), Ok(ChangesOutcome::Applied));
    assert!(at_hand.simulation.state().cached_settled().is_none());
    assert_eq!(identity(at_hand.simulation.state().logged()), copy);
    assert_eq!(
        at_hand.simulation.state().logged(),
        &never_woken,
        "a change"
    );
    assert_eq!(
        at_hand.observer.head().expect("head").log_head,
        never_woken.applied()
    );
}
