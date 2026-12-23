use std::time::Duration;

use pepa_example_counter::CounterChange;
use pepa_lifecycle::{Input, Seq, StepFailure};
use pepa_primitives::{ChangeSeq, Freeze};
use tracing::Span;

use super::counter_service::{BANNED, ComesDue, ProjectionCall, RecordingProjections};
use super::harness::{CALLER, Harness, History, add, wall_at_start};
use crate::pushes::ServiceOnlyPush;
use crate::threads::Work;

#[test]
fn a_restore_tells_the_clients_who_is_banned_and_the_last_change_applied() {
    let mut harness = Harness::start();
    harness.log(
        &History::new()
            .command(wall_at_start(), BANNED, add(-1))
            .change(wall_at_start(), 6, CounterChange::Unfrozen),
    );
    harness.restore();
    assert_eq!(
        harness.clients.applied_change(),
        ChangeSeq::new(6).expect("small")
    );
    assert!(harness.clients.is_banned(BANNED));
    assert_eq!(harness.clients.freeze(), Freeze::Unfrozen);
}

#[test]
fn a_restore_tells_the_bans_of_the_restored_counter() {
    let mut harness = Harness::start();
    let history = History::new().command(wall_at_start(), CALLER, add(5));
    harness.log(&history);
    harness.restore();
    let told: Vec<_> = harness.standing_restored.try_iter().collect();
    assert_eq!(told, [history.counter.app().clone()]);
}

#[test]
fn a_service_restored_frozen_tells_the_clients() {
    let mut harness = Harness::start();
    harness.log(&History::new().change(wall_at_start(), 1, CounterChange::Frozen));
    harness.restore();
    assert_eq!(harness.clients.freeze(), Freeze::Frozen);
}

#[test]
fn a_restore_that_fails_says_so_and_leaves_the_clients_as_they_were() {
    let comes_due = ComesDue::OnceAfter(Duration::from_hours(1));
    let (projections, calls) = RecordingProjections::new(comes_due);
    let mut harness = Harness::start_showing(|_| projections);
    harness.log(
        &History::new()
            .command(wall_at_start(), BANNED, add(-1))
            .change(wall_at_start(), 6, CounterChange::Frozen),
    );
    harness.restore();
    let mut service = harness.clients.shared_watched(ServiceOnlyPush::Service);
    service.borrow_and_update();

    let no_snapshot = Seq::new(2);
    harness.send([Work::Restore(Some(no_snapshot), Span::none())]);
    assert_eq!(harness.input(), Input::StepFailed(StepFailure::Transient));
    harness.settle();
    assert_eq!(
        harness.clients.applied_change(),
        ChangeSeq::new(6).expect("small")
    );
    assert!(harness.clients.is_banned(BANNED));
    assert_eq!(harness.clients.freeze(), Freeze::Frozen);
    assert!(!service.has_changed().expect("open"));
    assert!(harness.no_input_waits(), "nothing else");
    let _ = harness.finish();
    assert_eq!(
        calls.iter().collect::<Vec<_>>(),
        [ProjectionCall::Restored],
        "only the first restore reaches the projections"
    );
}
