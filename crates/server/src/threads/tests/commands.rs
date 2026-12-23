use std::collections::BTreeMap;
use std::time::Duration;

use pepa_lifecycle::{Fatal, Input, Seq};
use tracing::Span;

use super::counter_service::{ComesDue, ProjectionCall, RecordingProjections};
use super::harness::{CALLER, EPOCH, Harness, History, add, answered, refused, wall_at_start};
use crate::threads::Work;

#[test]
fn commands_before_the_start_are_answered_retry() {
    let mut harness = Harness::start();
    harness.send([harness.command(1, add(5))]);
    assert_eq!(harness.reply(), refused(1, "retry"));
    assert_eq!(harness.finish().log_head(), Seq::ZERO);
}

#[test]
fn a_batch_answers_in_order_and_stops_at_other_work() {
    let mut harness = Harness::start();
    harness.send([
        Work::Start(EPOCH),
        harness.command(1, add(5)),
        harness.command(2, add(2)),
        Work::Stop(Span::none()),
        harness.command(3, add(1)),
    ]);
    assert_eq!(harness.reply(), answered(1, 5));
    assert_eq!(harness.reply(), answered(2, 7));
    assert_eq!(
        harness.input(),
        Input::SimulationStopped {
            head: Seq::new(2),
            rooms: None
        }
    );
    assert_eq!(harness.reply(), refused(3, "retry"));
    assert_eq!(harness.finish().log_head(), Seq::new(2));
}

/// A reply says the command is safe and shown, so both come first.
#[test]
fn a_batch_is_logged_and_its_projections_pushed_before_its_reply() {
    let (projections, calls, release) = RecordingProjections::held_at_changes();
    let mut harness = Harness::start_showing(|_| projections);
    harness.send([Work::Start(EPOCH), harness.command(1, add(5))]);
    while calls.recv().expect("pushed") != ProjectionCall::PushChanged {}
    assert_eq!(
        harness.observer.head().expect("head").log_head,
        Seq::new(1),
        "logged before it is shown"
    );
    assert!(
        harness.replies.is_empty(),
        "answered before the projections were pushed"
    );
    release.send(()).expect("held");
    assert_eq!(harness.reply(), answered(1, 5));
}

#[test]
fn a_batch_shows_an_online_caller_what_it_changed_by_its_reply() {
    let mut harness = Harness::start();
    let _open = harness.clients.hold_open(CALLER);
    harness.send([Work::Start(EPOCH)]);
    harness.settle();
    assert_eq!(harness.balance_shown(CALLER), Some(0));
    harness.send([harness.command(1, add(5))]);
    assert_eq!(harness.reply(), answered(1, 5));
    assert_eq!(harness.balance_shown(CALLER), Some(5));
}

#[test]
fn a_lost_epoch_ends_the_simulation_without_a_reply_or_a_snapshot() {
    let mut harness = Harness::start();
    harness.lose_the_epoch();
    harness.send([
        Work::Start(EPOCH),
        harness.command(1, add(5)),
        Work::Snapshot(EPOCH, Span::none()),
    ]);
    assert_eq!(harness.input(), Input::Fatal(Fatal::EpochLost));
    harness.ended_without_a_reply_or_a_snapshot();
}

#[test]
fn a_connection_that_cant_be_logged_ends_the_simulation_without_a_reply_or_a_snapshot() {
    // Unlike balances shown, these never settle the refund before the caller
    // connects, so the connection is logged.
    let comes_due = ComesDue::OnceAfter(Duration::from_hours(1));
    let (projections, calls) = RecordingProjections::new(comes_due);
    let mut harness = Harness::start_showing(|_| projections);
    let deadline = wall_at_start().saturating_sub(Duration::from_hours(1));
    let opened_at = deadline.saturating_sub(Duration::from_hours(1));
    harness.log(&History::new().rooms(opened_at, &[deadline]));
    harness.restore();
    harness.lose_the_epoch();
    harness.send([
        Work::Start(EPOCH),
        Work::Connected(CALLER),
        harness.command(1, add(5)),
        Work::Snapshot(EPOCH, Span::none()),
    ]);
    assert_eq!(harness.input(), Input::Fatal(Fatal::EpochLost));
    harness.ended_without_a_reply_or_a_snapshot();
    assert_eq!(
        calls.iter().collect::<Vec<_>>(),
        [
            ProjectionCall::Restored,
            ProjectionCall::Started(BTreeMap::new())
        ],
        "the connection reached the projections"
    );
}

/// After the wall clock stepped back by more than the expiry, a client keys
/// its commands by the time it was welcomed with, and they still apply.
#[test]
fn a_counter_restored_ahead_of_the_wall_clock_keeps_taking_commands() {
    let wall = wall_at_start();
    let ahead = wall.saturating_add(Duration::from_mins(10));
    let mut harness = Harness::start();
    harness.log(&History::new().command(ahead, CALLER, add(5)));
    harness.restore();
    let welcomed = harness.clients.time().now();
    assert!(welcomed >= ahead, "{welcomed:?} is before {ahead:?}");
    harness.send([
        Work::Start(EPOCH),
        harness.command_keyed(wall, 1, add(1)),
        harness.command_keyed(welcomed, 2, add(2)),
    ]);
    assert_eq!(harness.reply(), refused(1, "expired"));
    assert_eq!(harness.reply(), answered(2, 7));
}
