use super::*;

#[test]
fn a_stop_drains_writes_a_snapshot_and_exits_zero() {
    let mut lc = machine(running());
    let effects = lc.step(Input::Terminate);
    assert!(effects.contains(&Effect::Systemd(SystemdNotify::Stopping)));
    assert!(effects.contains(&Effect::StopSimulation));
    assert_eq!(lc.step(simulation_stopped(N))[0], Effect::WriteSnapshot(E));
    assert!(
        lc.step(snapshot_written(N))
            .contains(&Effect::CloseConnections(CloseReason::Shutdown))
    );
    assert_eq!(
        lc.step(Input::ConnectionsClosed),
        [Effect::Exit(ExitCode::Success)]
    );
}

#[test]
fn freezing_changes_what_is_accepted() {
    let mut lc = machine(running());
    assert_eq!(lc.step(Input::UnfreezeApplied), [] as [Effect; 0]);
    assert_eq!(
        lc.step(Input::FreezeApplied),
        [Effect::SetIntake(Intake::RejectFrozen)]
    );
    assert!(matches!(lc.state(), S::Frozen(_)));
    assert_eq!(lc.step(Input::FreezeApplied), [] as [Effect; 0]);
    assert_eq!(
        lc.step(Input::UnfreezeApplied),
        [Effect::SetIntake(Intake::Accept)]
    );
    assert_eq!(*lc.state(), running());
}

#[test]
fn a_freeze_or_unfreeze_in_the_last_batch_updates_drain_freeze() {
    let unfrozen = drain(Handoff::Pending(Handover::Snapshot), Sigterm::NotReceived);
    let frozen = Drain {
        freeze: Freeze::Frozen,
        ..unfrozen.clone()
    };
    let mut lc = machine(S::Draining(unfrozen.clone()));
    assert_eq!(lc.step(Input::FreezeApplied), [] as [Effect; 0]);
    assert_eq!(*lc.state(), S::Draining(frozen));
    assert_eq!(lc.step(Input::UnfreezeApplied), [] as [Effect; 0]);
    assert_eq!(*lc.state(), S::Draining(unfrozen));
}

#[test]
fn a_fatal_error_or_a_timeout_while_owning_aborts_the_successor() {
    let starting = S::Running(Owner {
        successor: Successor::Starting(T),
        ..owner(Periodic::Waiting(SNAPSHOT))
    });
    let handing_off = drain(Handoff::Pending(Handover::Snapshot), Sigterm::NotReceived);
    let cases = [
        (
            starting,
            Input::Fatal(Fatal::EpochLost),
            FailReason::EpochLost,
        ),
        (
            S::Draining(handing_off.clone()),
            Input::Fatal(Fatal::LogWriteFailed),
            FailReason::LogWriteFailed,
        ),
        (
            S::Draining(handing_off.clone()),
            Input::TimerFired(T),
            FailReason::DrainTimeout,
        ),
        (
            S::Persisting(handing_off),
            Input::TimerFired(T),
            FailReason::PersistTimeout,
        ),
    ];
    for (state, input, reason) in cases {
        let mut lc = machine(state.clone());
        assert_eq!(
            lc.step(input),
            [
                Effect::SendSuccessor(FromPredecessor::Abort),
                Effect::Exit(ExitCode::Failure),
            ],
            "{state:?}"
        );
        assert_eq!(*lc.state(), S::Failed { reason });
    }
}

#[test]
fn exiting_waits_for_connections_but_not_forever() {
    for input in [Input::ConnectionsClosed, Input::TimerFired(T)] {
        let mut lc = machine(S::Exiting {
            timer: T,
            wait: ExitWait::Connections(ExitCode::Failure),
        });
        assert_eq!(lc.step(input), [Effect::Exit(ExitCode::Failure)]);
    }
}

#[test]
fn the_snapshot_timer_starts_again_once_the_snapshot_is_written_or_failed() {
    for answer in [snapshot_written(N), Input::SnapshotFailed] {
        for freeze in FREEZES {
            let mut lc = machine(owner_state(owner(Periodic::Waiting(SNAPSHOT)), freeze));
            assert_eq!(
                lc.step(Input::TimerFired(SNAPSHOT)),
                [Effect::WriteSnapshot(E)]
            );
            assert_eq!(*lc.state(), owner_state(owner(Periodic::Writing), freeze));
            assert!(
                lc.step(Input::StepFailed(StepFailure::Transient))
                    .is_empty(),
                "not the snapshot"
            );
            assert_eq!(lc.step(answer.clone()), [timer(100, TimerKind::Snapshot)]);
            let waiting = owner(Periodic::Waiting(TimerId(100)));
            assert_eq!(*lc.state(), owner_state(waiting, freeze));
        }
    }
}

#[test]
fn a_periodic_snapshot_that_ends_before_the_simulation_stops_is_forgotten() {
    for answer in [snapshot_written(Seq::new(1)), Input::SnapshotFailed] {
        let mut lc = machine(S::Running(owner(Periodic::Writing)));
        let _ = lc.step(Input::Terminate);
        assert_eq!(lc.step(answer.clone()), [] as [Effect; 0]);
        assert!(
            lc.step(simulation_stopped(N))
                .contains(&Effect::WriteSnapshot(E))
        );
        let effects = lc.step(snapshot_written(N));
        assert!(effects.contains(&Effect::CloseConnections(CloseReason::Shutdown)));
    }
}
