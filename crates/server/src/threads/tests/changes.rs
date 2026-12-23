use pepa_example_counter::CounterChange;
use pepa_lifecycle::{Fatal, Input, Seq};
use pepa_primitives::{ChangeSeq, Freeze};
use serde_json::json;
use tracing::Span;

use super::counter_service::BANNED;
use super::harness::{EPOCH, Harness, add, changes};
use crate::threads::{ChangesOutcome, Work};

#[test]
fn changes_wait_for_the_start() {
    let harness = Harness::start();
    let (sent, outcome) = changes(&[(1, CounterChange::Frozen)]);
    harness.send([Work::Changes(sent)]);
    assert_eq!(outcome.blocking_recv(), Ok(ChangesOutcome::NotRunning));
    assert_eq!(harness.finish().log_head(), Seq::ZERO);
}

#[test]
fn changes_are_logged_once_and_told_to_the_clients_with_who_they_ban() {
    let harness = Harness::start();
    let (first, applied) = changes(&[(1, CounterChange::Unfrozen), (2, CounterChange::Unfrozen)]);
    let (again, applied_again) = changes(&[(2, CounterChange::Unfrozen)]);
    harness.send([
        Work::Start(EPOCH),
        Work::Changes(first),
        Work::Changes(again),
    ]);
    assert_eq!(applied.blocking_recv(), Ok(ChangesOutcome::Applied));
    assert_eq!(applied_again.blocking_recv(), Ok(ChangesOutcome::Applied));
    assert_eq!(
        harness.clients.applied_change(),
        ChangeSeq::new(2).expect("small")
    );
    assert!(harness.clients.is_banned(BANNED));
    assert_eq!(harness.finish().log_head(), Seq::new(2));
}

#[test]
fn changes_that_cant_be_logged_are_fatal_and_reach_no_client() {
    let mut harness = Harness::start();
    harness.lose_the_epoch();
    let (sent, outcome) = changes(&[(1, CounterChange::Frozen)]);
    harness.send([
        Work::Start(EPOCH),
        Work::Changes(sent),
        harness.command(1, add(5)),
        Work::Snapshot(EPOCH, Span::none()),
    ]);
    assert_eq!(harness.input(), Input::Fatal(Fatal::EpochLost));
    assert!(outcome.blocking_recv().is_err(), "no outcome");
    assert!(!harness.clients.is_banned(BANNED));
    assert_eq!(harness.clients.applied_change(), ChangeSeq::ZERO);
    assert_eq!(harness.clients.freeze(), Freeze::Unfrozen);
    assert_eq!(harness.freeze_shown(), None);
    harness.ended_without_a_reply_or_a_snapshot();
}

#[test]
fn the_service_view_is_pushed_only_when_a_change_freezes_it() {
    let mut harness = Harness::start();
    harness.send([Work::Start(EPOCH), harness.command(1, add(5))]);
    let _ = harness.reply();
    let (thaw, thawed) = changes(&[(1, CounterChange::Unfrozen)]);
    harness.send([Work::Changes(thaw)]);
    assert_eq!(thawed.blocking_recv(), Ok(ChangesOutcome::Applied));
    assert_eq!(harness.freeze_shown(), None, "nothing froze or thawed");
    let (freeze, froze) = changes(&[(2, CounterChange::Frozen)]);
    harness.send([Work::Changes(freeze)]);
    assert_eq!(froze.blocking_recv(), Ok(ChangesOutcome::Applied));
    assert_eq!(harness.freeze_shown(), Some(json!("frozen")));
}

/// The lifecycle hears only of a freeze that changed the service.
#[test]
fn a_freeze_and_a_thaw_are_logged_then_told_to_the_lifecycle_and_the_clients() {
    let mut harness = Harness::start();
    let (freeze, froze) = changes(&[(1, CounterChange::Frozen)]);
    harness.send([Work::Start(EPOCH), Work::Changes(freeze)]);
    assert_eq!(harness.input(), Input::FreezeApplied);
    assert_eq!(froze.blocking_recv(), Ok(ChangesOutcome::Applied));
    assert_eq!(harness.clients.freeze(), Freeze::Frozen);
    assert_eq!(harness.freeze_shown(), Some(json!("frozen")));

    let (again, still) = changes(&[(2, CounterChange::Frozen)]);
    let (thaw, thawed) = changes(&[(3, CounterChange::Unfrozen)]);
    harness.send([Work::Changes(again), Work::Changes(thaw)]);
    assert_eq!(still.blocking_recv(), Ok(ChangesOutcome::Applied));
    assert_eq!(harness.input(), Input::UnfreezeApplied);
    assert_eq!(thawed.blocking_recv(), Ok(ChangesOutcome::Applied));
    assert_eq!(harness.clients.freeze(), Freeze::Unfrozen);
    assert_eq!(harness.freeze_shown(), Some(json!("unfrozen")));

    let mut finished = harness.finish();
    assert_eq!(finished.log_head(), Seq::new(3));
    assert!(finished.events.try_recv().is_err(), "nothing else");
}
