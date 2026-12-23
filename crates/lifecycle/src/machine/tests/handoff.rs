use super::*;

const RESUME: TakeoverOrigin = TakeoverOrigin::Resume(HeardFromSuccessor::Nothing);

/// A resume that lost to the successor.
fn lost_resume() -> Lifecycle {
    let mut lc = machine(taking_over(RESUME, Sigterm::NotReceived));
    let effects = lc.step(Input::TakeoverConflict);
    assert!(!effects.contains(&Effect::KillSuccessor));
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::Exit(_)))
    );
    lc
}

/// Unless the successor took over, the epoch moved without a new main
/// process, so systemd restarts the unit.
#[test]
fn a_lost_resume_waits_for_connections_and_its_successor_and_exits_zero_only_if_it_took_over() {
    let took_over = successor(FromSuccessor::TookOver);
    let gone = Input::Successor(PeerEvent::Gone);
    let closed = Input::ConnectionsClosed;
    let timed_out = Input::TimerFired(TimerId(100));
    for (first, last, code) in [
        (Some(&closed), &took_over, ExitCode::Success),
        (Some(&took_over), &closed, ExitCode::Success),
        (Some(&closed), &gone, ExitCode::Failure),
        (Some(&gone), &closed, ExitCode::Failure),
        (None, &timed_out, ExitCode::Failure),
    ] {
        let mut lc = lost_resume();
        if let Some(first) = first {
            assert_eq!(lc.step(first.clone()), [] as [Effect; 0], "{first:?}");
        }
        assert_eq!(
            lc.step(last.clone()),
            [Effect::Exit(code)],
            "{last:?} after {first:?}"
        );
    }
}

#[test]
fn a_lost_resume_remembers_the_successor_took_over_during_the_takeover() {
    let mut lc = machine(taking_over(RESUME, Sigterm::NotReceived));
    assert_eq!(
        lc.step(successor(FromSuccessor::TookOver)),
        [] as [Effect; 0]
    );
    let _ = lc.step(Input::TakeoverConflict);
    assert_eq!(
        lc.step(Input::ConnectionsClosed),
        [Effect::Exit(ExitCode::Success)]
    );
}

/// The successor can no longer say it took over, so only the connections
/// closing delays systemd's restart.
#[test]
fn a_lost_resume_closes_connections_then_exits_non_zero_when_the_successor_went_first() {
    let mut during = machine(taking_over(RESUME, Sigterm::NotReceived));
    assert_eq!(
        during.step(Input::Successor(PeerEvent::Gone)),
        [] as [Effect; 0]
    );
    let mut before = machine(awaiting(Sigterm::NotReceived));
    assert_eq!(
        before.step(Input::Successor(PeerEvent::Gone)),
        [Effect::TakeOver(CLAIM)]
    );
    for mut lc in [during, before] {
        assert_eq!(
            lc.step(Input::TakeoverConflict),
            [
                Effect::CloseConnections(CloseReason::Handoff),
                timer(100, TimerKind::Exiting),
            ]
        );
        assert_eq!(
            lc.step(Input::ConnectionsClosed),
            [Effect::Exit(ExitCode::Failure)]
        );
    }
}

#[test]
fn a_resume_after_sigterm_exits_zero_either_way() {
    let resuming = taking_over(RESUME, Sigterm::Received);
    let mut lc = machine(resuming.clone());
    let _ = lc.step(Input::TakeoverConflict);
    assert!(matches!(
        lc.state(),
        S::Exiting {
            wait: ExitWait::Connections(ExitCode::Success),
            ..
        }
    ));
    let mut lc = machine(resuming);
    let effects = lc.step(Input::StepFailed(StepFailure::Transient));
    assert_eq!(effects, [Effect::Exit(ExitCode::Success)]);
}

#[test]
fn a_failed_handoff_resumes_with_the_claim_the_snapshot_was_written_at() {
    let failures = [
        successor(FromSuccessor::Abort),
        Input::Successor(PeerEvent::Gone),
        Input::TimerFired(T),
    ];
    for failure in failures {
        for freeze in FREEZES {
            let mut lc = machine(S::AwaitingSuccessor {
                claim: CLAIM,
                freeze,
                sigterm: Sigterm::NotReceived,
                timer: T,
            });
            let mut expected = Vec::new();
            if failure == Input::TimerFired(T) {
                expected.push(Effect::SendSuccessor(FromPredecessor::Abort));
            }
            expected.push(Effect::TakeOver(CLAIM));
            assert_eq!(lc.step(failure.clone()), expected, "{failure:?} {freeze:?}");

            let mut resumed = vec![Effect::KillSuccessor, Effect::Systemd(SystemdNotify::Ready)];
            resumed.extend(owning(E.next(), freeze, None, Resumed::Yes));
            assert_eq!(
                lc.step(Input::TakeoverSucceeded),
                resumed,
                "{failure:?} {freeze:?}"
            );
            let resumed_owner = Owner {
                epoch: E.next(),
                ..owner(Periodic::Waiting(TimerId(100)))
            };
            assert_eq!(
                *lc.state(),
                owner_state(resumed_owner, freeze),
                "{failure:?} {freeze:?}"
            );
        }
    }
}

/// The process still holds the rooms it stopped, so it starts with none
/// handed over.
#[test]
fn a_failed_handoff_snapshot_resumes_without_a_takeover() {
    for freeze in FREEZES {
        for rooms in sample_rooms() {
            let mut lc = machine(S::Persisting(Drain {
                freeze,
                rooms: rooms.clone(),
                ..drain(Handoff::Pending(Handover::Snapshot), Sigterm::NotReceived)
            }));
            let mut expected = vec![
                Effect::SendSuccessor(FromPredecessor::Abort),
                Effect::KillSuccessor,
                Effect::Systemd(SystemdNotify::Ready),
            ];
            expected.extend(owning(E, freeze, None, Resumed::Yes));
            assert_eq!(
                lc.step(Input::SnapshotFailed),
                expected,
                "{freeze:?} {rooms:?}"
            );
            let resumed_owner = owner(Periodic::Waiting(TimerId(100)));
            assert_eq!(
                *lc.state(),
                owner_state(resumed_owner, freeze),
                "{freeze:?} {rooms:?}"
            );
        }
    }
}

#[test]
fn a_successor_lost_before_the_snapshot_resumes_once_it_is_written() {
    let mut lc = machine(S::Persisting(drain(
        Handoff::Pending(Handover::Snapshot),
        Sigterm::NotReceived,
    )));
    assert_eq!(
        lc.step(Input::Successor(PeerEvent::Gone)),
        [Effect::KillSuccessor]
    );
    let mut expected = vec![Effect::Systemd(SystemdNotify::Ready)];
    expected.extend(owning(E, Freeze::Unfrozen, None, Resumed::Yes));
    assert_eq!(lc.step(snapshot_written(N)), expected);
}

#[test]
fn a_successor_that_never_gets_ready_is_killed() {
    let mut lc = machine(running());
    assert_eq!(
        lc.step(Input::HandoffRequested),
        [
            Effect::Systemd(SystemdNotify::Reloading),
            Effect::SpawnSuccessor,
            timer(100, TimerKind::SuccessorReady),
        ]
    );
    assert!(
        lc.step(Input::HandoffRequested).is_empty(),
        "a second reload is ignored"
    );
    assert_eq!(
        lc.step(Input::TimerFired(TimerId(100))),
        [
            Effect::SendSuccessor(FromPredecessor::Abort),
            Effect::KillSuccessor,
            Effect::Systemd(SystemdNotify::Ready),
        ]
    );
    assert_eq!(*lc.state(), running());
}

#[test]
fn a_successful_handoff_never_tells_systemd_it_is_stopping() {
    // SIGTERM before the successor is ready aborts the handoff instead.
    for sigterm_at in [None, Some(2), Some(3), Some(4)] {
        let mut lc = machine(running());
        let mut inputs = vec![
            Input::HandoffRequested,
            successor(FromSuccessor::Ready),
            simulation_stopped(N),
            snapshot_written(N),
            successor(FromSuccessor::TookOver),
            Input::ConnectionsClosed,
        ];
        if let Some(at) = sigterm_at {
            inputs.insert(at, Input::Terminate);
        }
        let effects = run(&mut lc, &inputs);
        assert!(
            !effects.contains(&Effect::Systemd(SystemdNotify::Stopping)),
            "SIGTERM at {sigterm_at:?}: {effects:?}"
        );
        assert_eq!(
            *lc.state(),
            S::Exited {
                code: ExitCode::Success
            }
        );
    }
}

/// systemd waits for `READY=1` or a new main process after `RELOADING=1`,
/// so a reload that ends in a stop must say so.
#[test]
fn a_handoff_that_ends_in_a_stop_tells_systemd_once() {
    let sigterm = Input::Terminate;
    let stopped = simulation_stopped(N);
    let written = snapshot_written(N);
    let gone = Input::Successor(PeerEvent::Gone);
    let aborted = successor(FromSuccessor::Abort);
    // The fourth timer of the run: ready, draining, persisting, awaiting.
    let awaiting_timed_out = Input::TimerFired(TimerId(103));
    // Once the snapshot is sent, the process resumes and drains again.
    let resumed = |inputs: &[Input]| {
        [
            inputs,
            &[Input::TakeoverSucceeded, stopped.clone(), written.clone()],
        ]
        .concat()
    };
    let cases = [
        (
            vec![
                sigterm.clone(),
                gone.clone(),
                stopped.clone(),
                written.clone(),
            ],
            ExitCode::Success,
        ),
        (
            vec![
                gone.clone(),
                sigterm.clone(),
                stopped.clone(),
                written.clone(),
            ],
            ExitCode::Success,
        ),
        (
            vec![
                stopped.clone(),
                sigterm.clone(),
                gone.clone(),
                written.clone(),
            ],
            ExitCode::Success,
        ),
        (
            resumed(&[
                stopped.clone(),
                sigterm.clone(),
                written.clone(),
                gone.clone(),
            ]),
            ExitCode::Success,
        ),
        (
            resumed(&[
                stopped.clone(),
                written.clone(),
                sigterm.clone(),
                aborted.clone(),
            ]),
            ExitCode::Success,
        ),
        (
            resumed(&[
                stopped.clone(),
                written.clone(),
                sigterm.clone(),
                awaiting_timed_out,
            ]),
            ExitCode::Success,
        ),
        (
            vec![stopped, sigterm, Input::SnapshotFailed],
            ExitCode::Failure,
        ),
    ];
    for (middle, code) in cases {
        let mut lc = machine(running());
        let mut inputs = vec![Input::HandoffRequested, successor(FromSuccessor::Ready)];
        inputs.extend(middle.iter().cloned());
        inputs.push(Input::ConnectionsClosed);
        let effects = run(&mut lc, &inputs);
        let stopping = effects
            .iter()
            .filter(|e| **e == Effect::Systemd(SystemdNotify::Stopping))
            .count();
        assert_eq!(stopping, 1, "{middle:?}: {effects:?}");
        assert_eq!(*lc.state(), S::Exited { code }, "{middle:?}");
    }
}

/// The successor may have won before it went away or the wait timed out.
/// Then it is the main process, and a `STOPPING=1` from this one would stop
/// the unit under it.
#[test]
fn a_handoff_the_successor_won_never_tells_systemd_it_is_stopping() {
    let failures = [
        successor(FromSuccessor::Abort),
        Input::Successor(PeerEvent::Gone),
        Input::TimerFired(T),
    ];
    for failure in failures {
        let mut lc = machine(awaiting(Sigterm::Received));
        let mut effects = lc.step(failure.clone());
        assert!(effects.contains(&Effect::TakeOver(CLAIM)), "{failure:?}");
        effects.extend(lc.step(Input::TakeoverConflict));
        effects.extend(lc.step(Input::ConnectionsClosed));
        assert!(
            !effects.contains(&Effect::Systemd(SystemdNotify::Stopping)),
            "{failure:?}: {effects:?}"
        );
        assert_eq!(
            *lc.state(),
            S::Exited {
                code: ExitCode::Success
            }
        );
    }
}

#[test]
fn clients_reconnect_at_once_only_when_a_successor_takes_over() {
    let resume = |sigterm| taking_over(RESUME, sigterm);
    let shutdown = S::Persisting(drain(Handoff::None, Sigterm::Received));
    let cases = [
        (
            awaiting(Sigterm::NotReceived),
            successor(FromSuccessor::TookOver),
            CloseReason::Handoff,
        ),
        (
            resume(Sigterm::NotReceived),
            Input::TakeoverConflict,
            CloseReason::Handoff,
        ),
        (
            resume(Sigterm::Received),
            Input::TakeoverConflict,
            CloseReason::Handoff,
        ),
        (shutdown.clone(), snapshot_written(N), CloseReason::Shutdown),
        (shutdown, Input::SnapshotFailed, CloseReason::Shutdown),
    ];
    for (state, input, reason) in cases {
        let effects = machine(state.clone()).step(input.clone());
        assert!(
            effects.contains(&Effect::CloseConnections(reason)),
            "{state:?} --{input:?}--> {effects:?}"
        );
    }
}

#[test]
fn a_handoff_snapshot_waits_for_the_periodic_one_to_be_written_or_to_fail() {
    for periodic_answer in [snapshot_written(Seq::new(1)), Input::SnapshotFailed] {
        let rooms = Some(RoomHandover::new(vec![0x10, 0x20]));
        let mut lc = machine(S::Running(Owner {
            successor: Successor::Starting(T),
            ..owner(Periodic::Writing)
        }));
        let _ = lc.step(successor(FromSuccessor::Ready));
        let effects = lc.step(Input::SimulationStopped {
            head: N,
            rooms: rooms.clone(),
        });
        assert!(
            !effects.contains(&Effect::WriteSnapshot(E)),
            "{periodic_answer:?}: {effects:?}"
        );
        assert_eq!(
            lc.step(periodic_answer.clone()),
            [Effect::WriteSnapshot(E)],
            "{periodic_answer:?}"
        );
        assert!(
            matches!(lc.state(), S::Persisting(drain) if drain.periodic == PeriodicWrite::Idle),
            "{periodic_answer:?}: {:?}",
            lc.state()
        );
        let effects = lc.step(snapshot_written(N));
        assert_eq!(
            effects[0],
            Effect::SendSuccessor(FromPredecessor::SnapshotAt {
                claim: CLAIM,
                rooms,
            }),
            "{periodic_answer:?}"
        );
    }
}

fn starting_owner() -> S {
    S::Running(Owner {
        epoch: E,
        successor: Successor::Starting(T),
        snapshot: Periodic::Waiting(SNAPSHOT),
    })
}

#[test]
fn a_predecessor_switches_at_its_head_without_a_snapshot_once_a_caught_up_successor_waits() {
    let rooms = Some(RoomHandover::new(vec![0x77, 0x88]));
    let mut lc = machine(starting_owner());
    let _ = lc.step(successor(FromSuccessor::ReadyToSwitch));
    let S::Draining(drain) = lc.state() else {
        panic!("draining");
    };
    assert_eq!(drain.plan.handoff, Handoff::Pending(Handover::Log));
    assert_eq!(
        lc.step(Input::SimulationStopped {
            head: N,
            rooms: rooms.clone(),
        }),
        [
            Effect::SendSuccessor(FromPredecessor::SwitchAt {
                claim: CLAIM,
                rooms,
            }),
            timer(101, TimerKind::AwaitingSuccessor),
        ]
    );
    assert_eq!(
        *lc.state(),
        S::AwaitingSuccessor {
            claim: CLAIM,
            freeze: Freeze::Unfrozen,
            sigterm: Sigterm::NotReceived,
            timer: TimerId(101),
        }
    );
}

#[test]
fn a_switch_waits_for_a_periodic_snapshot_in_flight_to_be_written_or_to_fail() {
    for periodic_answer in [snapshot_written(Seq::new(38)), Input::SnapshotFailed] {
        let rooms = Some(RoomHandover::new(vec![0x42]));
        let mut lc = machine(S::Draining(Drain {
            periodic: PeriodicWrite::InFlight,
            ..drain(Handoff::Pending(Handover::Log), Sigterm::NotReceived)
        }));
        assert_eq!(
            lc.step(Input::SimulationStopped {
                head: N,
                rooms: rooms.clone(),
            }),
            [timer(100, TimerKind::Persisting)]
        );
        assert_eq!(
            lc.step(periodic_answer.clone()),
            [
                Effect::SendSuccessor(FromPredecessor::SwitchAt {
                    claim: CLAIM,
                    rooms,
                }),
                timer(101, TimerKind::AwaitingSuccessor),
            ],
            "{periodic_answer:?}"
        );
    }
}

#[test]
fn asking_for_a_fingerprint_writes_one_early_and_waits_out_any_periodic_write_in_flight() {
    let mut lc = machine(starting_owner());
    assert_eq!(
        lc.step(successor(FromSuccessor::AskFingerprint)),
        [Effect::WriteFingerprint(E)]
    );
    assert_eq!(
        *lc.state(),
        S::Running(Owner {
            epoch: E,
            successor: Successor::Starting(T),
            snapshot: Periodic::Fingerprinting,
        })
    );
    assert_eq!(
        lc.step(fingerprint_written(N, HASH)),
        [
            Effect::SendSuccessor(FromPredecessor::Fingerprint {
                seq: N,
                sha256: HASH,
            }),
            timer(100, TimerKind::Snapshot),
        ]
    );

    // When a periodic write is already in flight, its Seq may be behind what
    // the successor replayed; wait for it to finish and then write a fresh one.
    for first_answer in [snapshot_written(Seq::new(30)), Input::SnapshotFailed] {
        let mut busy = machine(S::Running(Owner {
            epoch: E,
            successor: Successor::Starting(T),
            snapshot: Periodic::Writing,
        }));
        assert_eq!(
            busy.step(successor(FromSuccessor::AskFingerprint)),
            [] as [Effect; 0]
        );
        assert_eq!(
            *busy.state(),
            S::Running(Owner {
                epoch: E,
                successor: Successor::Starting(T),
                snapshot: Periodic::WritingBeforeFingerprint,
            })
        );
        assert_eq!(busy.step(first_answer), [Effect::WriteFingerprint(E)]);
        assert_eq!(
            busy.step(fingerprint_written(N, HASH)),
            [
                Effect::SendSuccessor(FromPredecessor::Fingerprint {
                    seq: N,
                    sha256: HASH,
                }),
                timer(100, TimerKind::Snapshot),
            ]
        );
    }

    // Losing the successor while fingerprinting drops the queued answer.
    let mut lost = machine(S::Running(Owner {
        epoch: E,
        successor: Successor::Starting(T),
        snapshot: Periodic::WritingBeforeFingerprint,
    }));
    let _ = lost.step(Input::Successor(PeerEvent::Gone));
    assert_eq!(
        lost.step(snapshot_written(Seq::new(30))),
        [timer(100, TimerKind::Snapshot)]
    );
}

#[test]
fn a_switch_during_a_stop_remembers_the_sigterm_while_it_awaits_the_successor() {
    let mut lc = machine(S::Draining(drain(
        Handoff::Pending(Handover::Log),
        Sigterm::Received,
    )));
    let _ = lc.step(simulation_stopped(N));
    assert_eq!(
        *lc.state(),
        S::AwaitingSuccessor {
            claim: CLAIM,
            freeze: Freeze::Unfrozen,
            sigterm: Sigterm::Received,
            timer: TimerId(100),
        }
    );
}
