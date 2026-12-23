use std::collections::BTreeSet;

use super::owning::Resumed;
use super::*;
use crate::state::PeriodicWrite;
use crate::{
    Claim, ClientNotice, CloseReason, Drain, DrainPlan, Entries, Epoch, ExitWait, FailReason,
    Fatal, FollowError, FollowStage, Handover, HeardFromSuccessor, InputKind, Intake, Periodic,
    RestoreSource, Restored, RoomHandover, Seq, Sigterm, SnapshotHash, StateKind, StepFailure,
    Successor, SystemdNotify, TRANSITIONS, TakeoverOrigin, Transition, is_listed,
};

const T: TimerId = TimerId(7);
const SNAPSHOT: TimerId = TimerId(8);
const OTHER: TimerId = TimerId(99);
const E: Epoch = Epoch::new(3);
const N: Seq = Seq::new(40);
const HASH: SnapshotHash = SnapshotHash::new([0xab; 32]);
const CLAIM: Claim = Claim {
    epoch: E,
    log_head: N,
};

const FREEZES: [Freeze; 2] = [Freeze::Unfrozen, Freeze::Frozen];
const SIGTERMS: [Sigterm; 2] = [Sigterm::NotReceived, Sigterm::Received];

fn plans() -> Vec<DrainPlan> {
    let mut plans = Vec::new();
    for handoff in [
        Handoff::None,
        Handoff::Pending(Handover::Snapshot),
        Handoff::Pending(Handover::Log),
    ] {
        for sigterm in SIGTERMS {
            plans.push(DrainPlan { handoff, sigterm });
        }
    }
    plans
}

fn sample_rooms() -> [Option<RoomHandover>; 2] {
    [None, Some(RoomHandover::new(vec![0x12, 0x34]))]
}

/// Every state, with the variations of its data.
fn sample_states() -> Vec<S> {
    let mut states = Vec::new();
    for mode in [Mode::ColdStart, Mode::Successor] {
        states.push(S::Starting { mode });
        states.push(S::Preparing { mode });
    }
    states.push(S::Standby { timer: T });
    for stage in [
        FollowStage::CatchingUp,
        FollowStage::AwaitingFingerprint,
        FollowStage::CheckingFingerprint,
        FollowStage::ReadyToSwitch,
    ] {
        states.push(S::Following { timer: T, stage });
    }
    states.push(S::Restoring {
        source: RestoreSource::Latest,
    });
    for rooms in sample_rooms() {
        states.push(S::Restoring {
            source: RestoreSource::Handoff {
                claim: CLAIM,
                rooms: rooms.clone(),
            },
        });
        states.push(S::Restoring {
            source: RestoreSource::Switch {
                claim: CLAIM,
                rooms,
            },
        });
    }
    let mut origins = vec![
        TakeoverOrigin::ColdStart,
        TakeoverOrigin::Resume(HeardFromSuccessor::Nothing),
        TakeoverOrigin::Resume(HeardFromSuccessor::TookOver),
        TakeoverOrigin::Resume(HeardFromSuccessor::Gone),
    ];
    for rooms in sample_rooms() {
        origins.push(TakeoverOrigin::Successor(rooms));
    }
    for origin in origins {
        for freeze in FREEZES {
            for sigterm in SIGTERMS {
                states.push(S::TakingOver {
                    origin: origin.clone(),
                    claim: CLAIM,
                    freeze,
                    sigterm,
                });
            }
        }
    }
    for freeze in FREEZES {
        for sigterm in SIGTERMS {
            for rooms in sample_rooms() {
                states.push(S::NotifyingMainPid {
                    epoch: E,
                    freeze,
                    rooms,
                    sigterm,
                });
            }
        }
    }
    for successor in [Successor::Absent, Successor::Starting(T)] {
        for snapshot in [
            Periodic::Waiting(SNAPSHOT),
            Periodic::Writing,
            Periodic::WritingBeforeFingerprint,
            Periodic::Fingerprinting,
        ] {
            let owner = Owner {
                epoch: E,
                successor,
                snapshot,
            };
            states.push(S::Running(owner));
            states.push(S::Frozen(owner));
        }
    }
    for freeze in FREEZES {
        push_drain_and_awaiting_states(&mut states, freeze);
    }
    for code in [ExitCode::Success, ExitCode::Failure] {
        states.push(S::Exiting {
            timer: T,
            wait: ExitWait::Connections(code),
        });
        states.push(S::Exited { code });
    }
    for wait in [ExitWait::Successor, ExitWait::ConnectionsAndSuccessor] {
        states.push(S::Exiting { timer: T, wait });
    }
    states.push(S::Failed {
        reason: FailReason::Config,
    });
    states
}

fn push_drain_and_awaiting_states(states: &mut Vec<S>, freeze: Freeze) {
    for plan in plans() {
        for periodic in [PeriodicWrite::Idle, PeriodicWrite::InFlight] {
            for rooms in sample_rooms() {
                let drain = Drain {
                    epoch: E,
                    freeze,
                    plan,
                    timer: T,
                    periodic,
                    stopped_at: None,
                    rooms,
                };
                states.push(S::Draining(drain.clone()));
                states.push(S::Persisting(Drain {
                    stopped_at: Some(N),
                    ..drain
                }));
            }
        }
    }
    for sigterm in SIGTERMS {
        states.push(S::AwaitingSuccessor {
            claim: CLAIM,
            freeze,
            sigterm,
            timer: T,
        });
    }
}

/// Every input, including stale timers and restores that don't match the
/// announced snapshot.
fn sample_inputs() -> Vec<Input> {
    let mut inputs = vec![
        Input::ConfigLoaded(Settings::default()),
        Input::Prepared,
        Input::PreparedToCatchUp,
        Input::CaughtUp,
        Input::FingerprintMatched,
        Input::FollowFailed(FollowError::FingerprintMismatch),
        Input::FollowFailed(FollowError::ReplayFailed),
        Input::FollowFailed(FollowError::FellBehind),
        Input::TakeoverSucceeded,
        Input::TakeoverConflict,
        Input::MainPidSent,
        Input::MainPidUnsent,
        Input::SimulationStopped {
            head: N,
            rooms: None,
        },
        Input::SimulationStopped {
            head: N,
            rooms: Some(RoomHandover::new(vec![0xab])),
        },
        Input::SnapshotWritten {
            seq: N,
            sha256: None,
        },
        Input::SnapshotWritten {
            seq: N,
            sha256: Some(HASH),
        },
        Input::SnapshotFailed,
        Input::ConnectionsClosed,
        Input::StepFailed(StepFailure::Transient),
        Input::StepFailed(StepFailure::Permanent),
        Input::Terminate,
        Input::HandoffRequested,
        Input::FreezeApplied,
        Input::UnfreezeApplied,
        Input::Fatal(Fatal::LogWriteFailed),
        Input::Fatal(Fatal::EpochLost),
        Input::TimerFired(T),
        Input::TimerFired(SNAPSHOT),
        Input::TimerFired(OTHER),
    ];
    for (snapshot, epoch, log_head) in [
        (N, E, N),
        (Seq::new(1), E, Seq::new(1)),
        (N, Epoch::new(9), N),
        (N, E, N.advance(Entries::new(5))),
    ] {
        for freeze in FREEZES {
            inputs.push(Input::Restored(Restored {
                snapshot,
                epoch,
                freeze,
                log_head,
            }));
        }
    }
    for rooms in sample_rooms() {
        inputs.push(Input::Predecessor(PeerEvent::Message(
            FromPredecessor::SnapshotAt {
                claim: CLAIM,
                rooms: rooms.clone(),
            },
        )));
        inputs.push(Input::Predecessor(PeerEvent::Message(
            FromPredecessor::SwitchAt {
                claim: CLAIM,
                rooms,
            },
        )));
    }
    for event in [
        PeerEvent::Message(FromPredecessor::Fingerprint {
            seq: N,
            sha256: HASH,
        }),
        PeerEvent::Message(FromPredecessor::Abort),
        PeerEvent::Gone,
    ] {
        inputs.push(Input::Predecessor(event));
    }
    for event in [
        PeerEvent::Message(FromSuccessor::Ready),
        PeerEvent::Message(FromSuccessor::AskFingerprint),
        PeerEvent::Message(FromSuccessor::ReadyToSwitch),
        PeerEvent::Message(FromSuccessor::TookOver),
        PeerEvent::Message(FromSuccessor::Abort),
        PeerEvent::Gone,
    ] {
        inputs.push(Input::Successor(event));
    }
    inputs
}

fn machine(state: S) -> Lifecycle {
    Lifecycle {
        state,
        timeouts: Timeouts::default(),
        settings: Settings::default(),
        next_timer: TimerId(100),
    }
}

/// Steps through `inputs` and returns every effect.
fn run(lifecycle: &mut Lifecycle, inputs: &[Input]) -> Vec<Effect> {
    inputs
        .iter()
        .flat_map(|input| lifecycle.step(input.clone()))
        .collect()
}

fn timer(id: u64, kind: TimerKind) -> Effect {
    Effect::StartTimer {
        id: TimerId(id),
        kind,
        after: Lifecycle::new(Mode::ColdStart, Timeouts::default())
            .0
            .duration(kind),
    }
}

const fn simulation_stopped(head: Seq) -> Input {
    Input::SimulationStopped { head, rooms: None }
}

const fn snapshot_written(seq: Seq) -> Input {
    Input::SnapshotWritten { seq, sha256: None }
}

const fn fingerprint_written(seq: Seq, sha256: SnapshotHash) -> Input {
    Input::SnapshotWritten {
        seq,
        sha256: Some(sha256),
    }
}

fn restored(snapshot: Seq, epoch: Epoch, log_head: Seq) -> Input {
    Input::Restored(Restored {
        snapshot,
        epoch,
        freeze: Freeze::Unfrozen,
        log_head,
    })
}

fn owner(snapshot: Periodic) -> Owner {
    Owner {
        epoch: E,
        successor: Successor::Absent,
        snapshot,
    }
}

fn running() -> S {
    S::Running(owner(Periodic::Waiting(SNAPSHOT)))
}

fn drain(handoff: Handoff, sigterm: Sigterm) -> Drain {
    Drain {
        epoch: E,
        freeze: Freeze::Unfrozen,
        plan: DrainPlan { handoff, sigterm },
        timer: T,
        periodic: PeriodicWrite::Idle,
        stopped_at: None,
        rooms: None,
    }
}

fn awaiting(sigterm: Sigterm) -> S {
    S::AwaitingSuccessor {
        claim: CLAIM,
        freeze: Freeze::Unfrozen,
        sigterm,
        timer: T,
    }
}

fn notifying_main_pid(sigterm: Sigterm) -> S {
    S::NotifyingMainPid {
        epoch: E.next(),
        freeze: Freeze::Unfrozen,
        rooms: None,
        sigterm,
    }
}

fn taking_over(origin: TakeoverOrigin, sigterm: Sigterm) -> S {
    S::TakingOver {
        origin,
        claim: CLAIM,
        freeze: Freeze::Unfrozen,
        sigterm,
    }
}

const fn successor(message: FromSuccessor) -> Input {
    Input::Successor(PeerEvent::Message(message))
}

/// What a process that becomes the owner of `epoch` does, with its timers
/// from 100. The simulation starts before the intake opens or clients hear
/// of it, so that no command overtakes its start.
fn owning(
    epoch: Epoch,
    freeze: Freeze,
    rooms: Option<RoomHandover>,
    resumed: Resumed,
) -> Vec<Effect> {
    let intake = match freeze {
        Freeze::Unfrozen => Intake::Accept,
        Freeze::Frozen => Intake::RejectFrozen,
    };
    let mut effects = vec![
        Effect::StartSimulation { epoch, rooms },
        Effect::SetIntake(intake),
        Effect::StartAccepting,
    ];
    if resumed == Resumed::Yes {
        effects.push(Effect::NotifyClients(ClientNotice::Resumed));
    }
    effects.push(timer(100, TimerKind::Snapshot));
    effects
}

mod boot;
mod handoff;
mod owning;
mod table;
