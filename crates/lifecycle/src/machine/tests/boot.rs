use super::*;

#[test]
fn a_cold_start_reaches_running() {
    let (mut lc, effects) = Lifecycle::new(Mode::ColdStart, Timeouts::default());
    assert_eq!(effects, [Effect::LoadConfig]);
    let settings = Settings {
        snapshot_every: Duration::from_mins(20),
        follow_timeout: None,
    };
    assert_eq!(lc.step(Input::ConfigLoaded(settings)), [Effect::Prepare]);
    assert_eq!(lc.step(Input::Prepared), [Effect::RestoreLatest]);
    assert_eq!(
        lc.step(restored(N, E, N.advance(Entries::new(12)))),
        [Effect::TakeOver(Claim {
            epoch: E,
            log_head: Seq::new(52)
        })]
    );
    assert_eq!(
        lc.step(Input::TakeoverSucceeded),
        [
            Effect::Systemd(SystemdNotify::Ready),
            Effect::StartSimulation {
                epoch: E.next(),
                rooms: None,
            },
            Effect::SetIntake(Intake::Accept),
            Effect::StartAccepting,
            Effect::StartTimer {
                id: TimerId(0),
                kind: TimerKind::Snapshot,
                after: settings.snapshot_every,
            },
        ]
    );
    assert_eq!(
        *lc.state(),
        S::Running(Owner {
            epoch: E.next(),
            successor: Successor::Absent,
            snapshot: Periodic::Waiting(TimerId(0)),
        })
    );
}

/// What a successor does once systemd knows it as the main process, with its
/// timers from 100.
fn announcing_takeover(rooms: Option<RoomHandover>) -> Vec<Effect> {
    let mut effects = vec![
        Effect::Systemd(SystemdNotify::Ready),
        Effect::SendPredecessor(FromSuccessor::TookOver),
    ];
    effects.extend(owning(E.next(), Freeze::Unfrozen, rooms, Resumed::No));
    effects
}

#[test]
fn a_successor_says_ready_once_prepared_and_waits_for_the_snapshot() {
    let (mut lc, _) = Lifecycle::new(Mode::Successor, Timeouts::default());
    assert_eq!(
        run(
            &mut lc,
            &[Input::ConfigLoaded(Settings::default()), Input::Prepared]
        ),
        [
            Effect::Prepare,
            Effect::SendPredecessor(FromSuccessor::Ready),
            timer(0, TimerKind::Standby),
        ]
    );
    assert_eq!(*lc.state(), S::Standby { timer: TimerId(0) });
}

#[test]
fn a_successor_restores_exactly_the_announced_snapshot_and_takes_over_with_its_rooms() {
    for rooms in sample_rooms() {
        let mut lc = machine(S::Standby { timer: T });
        let snapshot_at = Input::Predecessor(PeerEvent::Message(FromPredecessor::SnapshotAt {
            claim: CLAIM,
            rooms: rooms.clone(),
        }));
        assert_eq!(lc.step(snapshot_at), [Effect::RestoreSnapshot(N)]);
        assert_eq!(lc.step(restored(N, E, N)), [Effect::TakeOver(CLAIM)]);
        assert_eq!(lc.step(Input::TakeoverSucceeded), [Effect::NotifyMainPid]);
        assert_eq!(
            *lc.state(),
            S::NotifyingMainPid {
                epoch: E.next(),
                freeze: Freeze::Unfrozen,
                rooms: rooms.clone(),
                sigterm: Sigterm::NotReceived,
            }
        );
        assert_eq!(lc.step(Input::MainPidSent), announcing_takeover(rooms));
    }
}

#[test]
fn a_successor_that_cant_send_its_main_pid_fails_without_saying_it_took_over() {
    for sigterm in SIGTERMS {
        let mut lc = machine(notifying_main_pid(sigterm));
        assert_eq!(
            lc.step(Input::MainPidUnsent),
            [Effect::Exit(ExitCode::Failure)]
        );
        assert_eq!(
            *lc.state(),
            S::Failed {
                reason: FailReason::MainPidUnsent
            }
        );
    }
}

#[test]
fn a_successor_says_it_took_over_only_after_its_main_pid_went_out() {
    let mut lc = machine(taking_over(
        TakeoverOrigin::Successor(None),
        Sigterm::NotReceived,
    ));
    let effects = run(
        &mut lc,
        &[
            Input::TakeoverSucceeded,
            Input::Terminate,
            Input::Predecessor(PeerEvent::Message(FromPredecessor::Abort)),
            Input::Predecessor(PeerEvent::Gone),
        ],
    );
    assert_eq!(effects, [Effect::NotifyMainPid]);
    assert_eq!(*lc.state(), notifying_main_pid(Sigterm::Received));
}

#[test]
fn a_successor_gives_up_when_its_predecessor_never_sends_the_snapshot_or_the_switch() {
    let following = S::Following {
        timer: T,
        stage: FollowStage::ReadyToSwitch,
    };
    for state in [S::Standby { timer: T }, following] {
        let mut lc = machine(state.clone());
        assert_eq!(
            lc.step(Input::TimerFired(T)),
            [
                Effect::SendPredecessor(FromSuccessor::Abort),
                Effect::Exit(ExitCode::Failure),
            ],
            "{state:?}"
        );
        assert_eq!(
            *lc.state(),
            S::Failed {
                reason: FailReason::StandbyTimeout
            },
            "{state:?}"
        );
    }
}

#[test]
fn sigterm_during_boot_exits_zero_and_tells_the_predecessor() {
    for state in sample_states() {
        let Some(mode) = boot_mode(&state) else {
            continue;
        };
        let mut lc = machine(state.clone());
        let mut expected = Vec::new();
        if mode == Mode::Successor {
            expected.push(Effect::SendPredecessor(FromSuccessor::Abort));
        }
        expected.push(Effect::Exit(ExitCode::Success));
        assert_eq!(lc.step(Input::Terminate), expected, "{state:?}");
    }
}

#[test]
fn permanent_prepare_and_restore_failures_exit_unrecoverable() {
    for (state, reason) in [
        (
            S::Preparing {
                mode: Mode::ColdStart,
            },
            FailReason::IncompatibleStore,
        ),
        (
            S::Restoring {
                source: RestoreSource::Latest,
            },
            FailReason::UnrecoverableRestore,
        ),
    ] {
        let mut lc = machine(state);
        let effects = lc.step(Input::StepFailed(StepFailure::Permanent));
        assert_eq!(effects, [Effect::Exit(ExitCode::Unrecoverable)]);
        assert_eq!(*lc.state(), S::Failed { reason });
    }
}

#[test]
fn a_boot_takeover_after_sigterm_exits_zero_whatever_the_outcome() {
    for (mode, origin) in [
        (Mode::ColdStart, TakeoverOrigin::ColdStart),
        (Mode::Successor, TakeoverOrigin::Successor(None)),
    ] {
        for outcome in [
            Input::TakeoverConflict,
            Input::StepFailed(StepFailure::Transient),
        ] {
            let mut lc = machine(taking_over(origin.clone(), Sigterm::Received));
            let effects = lc.step(outcome.clone());
            assert_eq!(effects.last(), Some(&Effect::Exit(ExitCode::Success)));
            assert_eq!(
                effects.contains(&Effect::SendPredecessor(FromSuccessor::Abort)),
                mode == Mode::Successor
            );
        }
    }
}

#[test]
fn a_takeover_with_sigterm_pending_drains_at_once() {
    let mut lc = machine(taking_over(
        TakeoverOrigin::Successor(None),
        Sigterm::Received,
    ));
    assert_eq!(lc.step(Input::TakeoverSucceeded), [Effect::NotifyMainPid]);
    let effects = lc.step(Input::MainPidSent);
    assert_eq!(
        effects[..3],
        [
            Effect::Systemd(SystemdNotify::Ready),
            Effect::SendPredecessor(FromSuccessor::TookOver),
            Effect::SetIntake(Intake::RejectRetry),
        ]
    );
    assert!(effects.contains(&Effect::Systemd(SystemdNotify::Stopping)));
    assert!(matches!(lc.state(), S::Draining(drain) if drain.epoch == E.next()));
}

#[test]
fn a_frozen_service_stays_frozen_across_takeover() {
    let mut lc = machine(S::TakingOver {
        origin: TakeoverOrigin::Successor(None),
        claim: CLAIM,
        freeze: Freeze::Frozen,
        sigterm: Sigterm::NotReceived,
    });
    let effects = run(&mut lc, &[Input::TakeoverSucceeded, Input::MainPidSent]);
    assert!(effects.contains(&Effect::SetIntake(Intake::RejectFrozen)));
    assert!(matches!(lc.state(), S::Frozen(_)));
}

#[test]
fn a_handoff_restore_that_does_not_match_the_announcement_fails() {
    let snapshot = RestoreSource::Handoff {
        claim: CLAIM,
        rooms: None,
    };
    let switch = RestoreSource::Switch {
        claim: CLAIM,
        rooms: None,
    };
    let cases = [
        (snapshot.clone(), restored(N, E, N.advance(Entries::new(1)))),
        (snapshot.clone(), restored(Seq::new(39), E, N)),
        (snapshot, restored(N, Epoch::new(9), N)),
        (switch, restored(Seq::new(30), E, Seq::new(39))),
    ];
    for (source, input) in cases {
        let mut lc = machine(S::Restoring {
            source: source.clone(),
        });
        assert_eq!(
            lc.step(input.clone()),
            [
                Effect::SendPredecessor(FromSuccessor::Abort),
                Effect::Exit(ExitCode::Failure)
            ],
            "{source:?} {input:?}"
        );
        assert_eq!(
            *lc.state(),
            S::Failed {
                reason: FailReason::InconsistentHandoff
            },
            "{source:?} {input:?}"
        );
    }
}

#[test]
fn a_successor_that_may_follow_catches_up_checks_a_fingerprint_and_then_says_ready_to_switch() {
    let (mut lc, _) = Lifecycle::new(Mode::Successor, Timeouts::default());
    assert_eq!(
        run(
            &mut lc,
            &[
                Input::ConfigLoaded(Settings::default()),
                Input::PreparedToCatchUp
            ]
        ),
        [
            Effect::Prepare,
            Effect::CatchUp,
            timer(0, TimerKind::Following),
        ]
    );
    assert_eq!(
        *lc.state(),
        S::Following {
            timer: TimerId(0),
            stage: FollowStage::CatchingUp,
        }
    );
    assert_eq!(
        lc.step(Input::CaughtUp),
        [Effect::SendPredecessor(FromSuccessor::AskFingerprint)]
    );
    assert_eq!(
        *lc.state(),
        S::Following {
            timer: TimerId(0),
            stage: FollowStage::AwaitingFingerprint,
        }
    );
    let fp = Input::Predecessor(PeerEvent::Message(FromPredecessor::Fingerprint {
        seq: Seq::new(35),
        sha256: HASH,
    }));
    assert_eq!(
        lc.step(fp),
        [Effect::CheckFingerprint {
            seq: Seq::new(35),
            sha256: HASH,
        }]
    );
    assert_eq!(
        *lc.state(),
        S::Following {
            timer: TimerId(0),
            stage: FollowStage::CheckingFingerprint,
        }
    );
    assert_eq!(
        lc.step(Input::FingerprintMatched),
        [
            Effect::SendPredecessor(FromSuccessor::ReadyToSwitch),
            Effect::FollowLog,
            timer(1, TimerKind::Standby),
        ]
    );
    assert_eq!(
        *lc.state(),
        S::Following {
            timer: TimerId(1),
            stage: FollowStage::ReadyToSwitch,
        }
    );
}

#[test]
fn a_caught_up_successor_replays_to_the_switch_head_and_takes_over_with_its_rooms() {
    for rooms in sample_rooms() {
        let mut lc = machine(S::Following {
            timer: T,
            stage: FollowStage::ReadyToSwitch,
        });
        let switch_at = Input::Predecessor(PeerEvent::Message(FromPredecessor::SwitchAt {
            claim: CLAIM,
            rooms: rooms.clone(),
        }));
        assert_eq!(lc.step(switch_at), [Effect::ReplayTo(N)]);
        assert_eq!(
            lc.step(restored(Seq::new(30), E, N)),
            [Effect::TakeOver(CLAIM)]
        );
        assert_eq!(lc.step(Input::TakeoverSucceeded), [Effect::NotifyMainPid]);
        assert_eq!(lc.step(Input::MainPidSent), announcing_takeover(rooms));
    }
}

#[test]
fn a_successor_whose_predecessor_goes_while_it_follows_gives_up() {
    for stage in [
        FollowStage::CatchingUp,
        FollowStage::AwaitingFingerprint,
        FollowStage::CheckingFingerprint,
        FollowStage::ReadyToSwitch,
    ] {
        let mut lc = machine(S::Following { timer: T, stage });
        let _ = lc.step(Input::Predecessor(PeerEvent::Gone));
        assert_eq!(
            *lc.state(),
            S::Failed {
                reason: FailReason::PredecessorGone
            }
        );
    }
}

#[test]
fn a_follow_that_fails_or_times_out_before_ready_to_switch_drops_state_and_waits_for_a_snapshot() {
    for error in [
        FollowError::FingerprintMismatch,
        FollowError::ReplayFailed,
        FollowError::FellBehind,
    ] {
        for stage in [FollowStage::CatchingUp, FollowStage::CheckingFingerprint] {
            let mut lc = machine(S::Following { timer: T, stage });
            assert_eq!(
                lc.step(Input::FollowFailed(error)),
                [
                    Effect::DropFollowed,
                    Effect::SendPredecessor(FromSuccessor::Ready),
                    timer(100, TimerKind::Standby),
                ]
            );
            assert_eq!(
                *lc.state(),
                S::Standby {
                    timer: TimerId(100)
                }
            );
        }
    }
    for stage in [
        FollowStage::CatchingUp,
        FollowStage::AwaitingFingerprint,
        FollowStage::CheckingFingerprint,
    ] {
        let mut lc = machine(S::Following { timer: T, stage });
        assert_eq!(
            lc.step(Input::TimerFired(T)),
            [
                Effect::DropFollowed,
                Effect::SendPredecessor(FromSuccessor::Ready),
                timer(100, TimerKind::Standby),
            ],
            "{stage:?}"
        );
        assert_eq!(
            *lc.state(),
            S::Standby {
                timer: TimerId(100)
            }
        );
    }
}
