use std::sync::{Arc, Mutex};
use std::time::Duration;

use pepa_lifecycle::{
    Claim, Epoch, FallbackReason, FollowError, FromPredecessor, FromSuccessor, Handover, Input,
    Lifecycle, LifecycleState, Mode, PeerEvent, Restored, Seq, Settings, SnapshotHash, StateKind,
    StepFailure, Timeouts, Transition,
};
use pepa_primitives::Freeze;
use pepa_runtime::Fed;

use super::{
    HandoffOutcome, HandoffOwned, HandoffRole, LifecycleObserver, LifecycleStates,
    fallback_reason_label, handover_label,
};

#[derive(Debug, Default)]
struct Recorded {
    inited: usize,
    handoffs: Vec<HandoffOwned>,
    unavailable: Vec<Option<Handover>>,
}

#[derive(Debug, Clone, Default)]
struct TestObserver(Arc<Mutex<Recorded>>);

impl LifecycleObserver for TestObserver {
    fn init_states(&self) {
        self.0.lock().expect("lock").inited += 1;
    }

    fn on_handoff_owned(&self, handoff: HandoffOwned) {
        self.0.lock().expect("lock").handoffs.push(handoff);
    }

    fn on_handoff_unavailable(&self, handover: Option<Handover>, _elapsed: Duration) {
        self.0.lock().expect("lock").unavailable.push(handover);
    }
}

fn timeouts() -> Timeouts {
    let second = Duration::from_secs(1);
    Timeouts {
        successor_ready: second,
        following: second,
        standby: second,
        draining: second,
        persisting: second,
        awaiting_successor: second,
        exiting: second,
    }
}

fn step(lc: &mut Lifecycle, states: &mut LifecycleStates<TestObserver>, input: &Input) {
    let previous = lc.state().clone();
    let span = states.span(&previous, input);
    let _entered = span.enter();
    let input_kind = input.kind();
    let effects = lc.step(input.clone());
    let current = lc.state().clone();
    let transition = (previous != current || !effects.is_empty()).then_some(Transition {
        from: previous.kind(),
        input: input_kind,
        to: current.kind(),
    });
    states.fed(
        input,
        Fed {
            transition,
            exit: None,
        },
        &current,
    );
}

fn run(mode: Mode, inputs: &[Input]) -> (LifecycleState, Recorded) {
    let observer = TestObserver::default();
    let recorded = Arc::clone(&observer.0);
    let (mut lc, _) = Lifecycle::new(mode, timeouts());
    let mut states = LifecycleStates::with_observer(mode, observer);
    for input in inputs {
        step(&mut lc, &mut states, input);
    }
    let recorded = std::mem::take(&mut *recorded.lock().expect("lock"));
    (lc.state().clone(), recorded)
}

fn settings() -> Settings {
    Settings {
        snapshot_every: Duration::from_secs(3600),
        follow_timeout: None,
    }
}

fn restored() -> Restored {
    Restored {
        snapshot: Seq::ZERO,
        epoch: Epoch::new(1),
        freeze: Freeze::Unfrozen,
        log_head: Seq::ZERO,
    }
}

const CLAIM: Claim = Claim {
    epoch: Epoch::new(1),
    log_head: Seq::ZERO,
};

fn snapshot_at() -> Input {
    Input::Predecessor(PeerEvent::Message(FromPredecessor::SnapshotAt {
        claim: CLAIM,
        rooms: None,
    }))
}

/// Runs a successor that takes over once `followed` has passed, and returns
/// what it recorded. `case` names the run in a failure.
fn take_over_after(case: &str, followed: impl IntoIterator<Item = Input>) -> Recorded {
    let mut inputs = vec![Input::ConfigLoaded(settings())];
    inputs.extend(followed);
    inputs.extend([
        Input::Restored(restored()),
        Input::TakeoverSucceeded,
        Input::MainPidSent,
    ]);
    let (state, recorded) = run(Mode::Successor, &inputs);
    assert_eq!(state.kind(), StateKind::Running, "{case}");
    recorded
}

fn took_over(handover: Handover, fallback: Option<FallbackReason>) -> HandoffOwned {
    HandoffOwned {
        role: HandoffRole::Successor,
        outcome: HandoffOutcome::TookOver,
        handover: Some(handover),
        fallback,
    }
}

/// Runs a predecessor that wrote its handoff snapshot for a ready successor,
/// then `ending`.
fn hand_over_then(ending: impl IntoIterator<Item = Input>) -> (LifecycleState, Recorded) {
    let mut inputs = vec![
        Input::ConfigLoaded(settings()),
        Input::Prepared,
        Input::Restored(restored()),
        Input::TakeoverSucceeded,
        Input::HandoffRequested,
        Input::Successor(PeerEvent::Message(FromSuccessor::Ready)),
        Input::SimulationStopped {
            head: Seq::ZERO,
            rooms: None,
        },
        Input::SnapshotWritten {
            seq: Seq::ZERO,
            sha256: None,
        },
    ];
    inputs.extend(ending);
    run(Mode::ColdStart, &inputs)
}

#[test]
fn successor_taking_over_records_took_over_handoff_and_unavailable_time() {
    let recorded = take_over_after("snapshot", [Input::Prepared, snapshot_at()]);
    assert_eq!(recorded.inited, 1);
    assert_eq!(recorded.handoffs, [took_over(Handover::Snapshot, None)]);
    assert_eq!(recorded.unavailable, [Some(Handover::Snapshot)]);
}

#[test]
fn log_following_successor_records_log_handover_and_unavailable_time() {
    let recorded = take_over_after(
        "log",
        [
            Input::PreparedToCatchUp,
            Input::CaughtUp,
            Input::Predecessor(PeerEvent::Message(FromPredecessor::Fingerprint {
                seq: Seq::ZERO,
                sha256: SnapshotHash::new([0x11; 32]),
            })),
            Input::FingerprintMatched,
            Input::Predecessor(PeerEvent::Message(FromPredecessor::SwitchAt {
                claim: CLAIM,
                rooms: None,
            })),
        ],
    );
    assert_eq!(recorded.handoffs, [took_over(Handover::Log, None)]);
    assert_eq!(recorded.unavailable, [Some(Handover::Log)]);
}

#[test]
fn all_four_follow_fallbacks_record_snapshot_handover_and_reason() {
    let (following, _) = run(
        Mode::Successor,
        &[Input::ConfigLoaded(settings()), Input::PreparedToCatchUp],
    );
    let LifecycleState::Following { timer, .. } = following else {
        panic!("expected Following");
    };
    for (failed, reason) in [
        (
            Input::FollowFailed(FollowError::FingerprintMismatch),
            FallbackReason::FingerprintMismatch,
        ),
        (
            Input::FollowFailed(FollowError::ReplayFailed),
            FallbackReason::ReplayFailed,
        ),
        (
            Input::FollowFailed(FollowError::FellBehind),
            FallbackReason::FellBehind,
        ),
        (Input::TimerFired(timer), FallbackReason::FollowTimeout),
    ] {
        let recorded = take_over_after(
            fallback_reason_label(Some(reason)),
            [Input::PreparedToCatchUp, failed, snapshot_at()],
        );
        assert_eq!(
            recorded.handoffs,
            [took_over(Handover::Snapshot, Some(reason))]
        );
        assert_eq!(
            recorded.unavailable,
            [Some(Handover::Snapshot)],
            "{reason:?}"
        );
    }
}

#[test]
fn every_part_of_a_handoff_has_its_metric_label() {
    assert_eq!(HandoffRole::Successor.label(), "successor");
    assert_eq!(HandoffRole::Predecessor.label(), "predecessor");
    assert_eq!(HandoffOutcome::TookOver.label(), "took_over");
    assert_eq!(HandoffOutcome::Resumed.label(), "resumed");
    assert_eq!(handover_label(Some(Handover::Log)), "log");
    assert_eq!(handover_label(Some(Handover::Snapshot)), "snapshot");
    assert_eq!(handover_label(None), "none");
    for (reason, label) in [
        (None, "none"),
        (
            Some(FallbackReason::FingerprintMismatch),
            "fingerprint_mismatch",
        ),
        (Some(FallbackReason::ReplayFailed), "replay_failed"),
        (Some(FallbackReason::FellBehind), "fell_behind"),
        (Some(FallbackReason::FollowTimeout), "follow_timeout"),
    ] {
        assert_eq!(fallback_reason_label(reason), label);
    }
}

#[test]
fn predecessor_resuming_after_failed_handoff_records_resumed_without_unavailable_time() {
    let (state, recorded) =
        hand_over_then([Input::Successor(PeerEvent::Gone), Input::TakeoverSucceeded]);
    assert_eq!(state.kind(), StateKind::Running);
    assert_eq!(
        recorded.handoffs,
        [HandoffOwned {
            role: HandoffRole::Predecessor,
            outcome: HandoffOutcome::Resumed,
            handover: Some(Handover::Snapshot),
            fallback: None,
        }]
    );
    assert_eq!(recorded.unavailable, []);
}

#[test]
fn exiting_predecessors_and_failed_successors_record_no_owned_handoff() {
    let (state, recorded) = hand_over_then([
        Input::Successor(PeerEvent::Message(FromSuccessor::TookOver)),
        Input::ConnectionsClosed,
        Input::Successor(PeerEvent::Gone),
    ]);
    assert_eq!(state.kind(), StateKind::Exited);
    assert_eq!(recorded.handoffs, []);

    let (state, recorded) = run(
        Mode::Successor,
        &[
            Input::ConfigLoaded(settings()),
            Input::StepFailed(StepFailure::Transient),
        ],
    );
    assert_eq!(state.kind(), StateKind::Failed);
    assert_eq!(recorded.handoffs, []);
}

#[test]
fn a_cold_start_and_shutdown_record_no_handoff_or_unavailable_time() {
    let (state, recorded) = run(
        Mode::ColdStart,
        &[
            Input::ConfigLoaded(settings()),
            Input::Prepared,
            Input::Restored(restored()),
            Input::TakeoverSucceeded,
            Input::Terminate,
            Input::SimulationStopped {
                head: Seq::ZERO,
                rooms: None,
            },
            Input::SnapshotWritten {
                seq: Seq::ZERO,
                sha256: None,
            },
            Input::ConnectionsClosed,
        ],
    );
    assert_eq!(state.kind(), StateKind::Exited);
    assert_eq!(recorded.handoffs, []);
    assert_eq!(recorded.unavailable, []);
}
