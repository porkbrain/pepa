use super::owning::Resumed;
use super::{I, S, abort_boot, fail};
use crate::{
    Claim, CloseReason, DrainPlan, Effect, Epoch, ExitCode, ExitWait, FailReason, FollowStage,
    Freeze, FromPredecessor, FromSuccessor, Handoff, HeardFromSuccessor, Input, Lifecycle, Mode,
    PeerEvent, PeriodicWrite, RestoreSource, RoomHandover, Sigterm, StepFailure, SystemdNotify,
    TakeoverOrigin, TimerId, TimerKind,
};
use PeerEvent::{Gone, Message};

impl Lifecycle {
    pub(super) fn boot_step(&mut self, state: S, input: Input, fx: &mut Vec<Effect>) -> Option<S> {
        Some(match (state, input) {
            (S::Starting { mode }, I::ConfigLoaded(settings)) => {
                self.settings = settings;
                fx.push(Effect::Prepare);
                S::Preparing { mode }
            }
            (S::Starting { mode }, I::StepFailed(_)) => abort_boot(mode, FailReason::Config, fx),

            (
                S::Preparing {
                    mode: Mode::ColdStart,
                },
                I::Prepared,
            ) => {
                fx.push(Effect::RestoreLatest);
                S::Restoring {
                    source: RestoreSource::Latest,
                }
            }
            (
                S::Preparing {
                    mode: Mode::Successor,
                },
                I::Prepared,
            ) => {
                fx.push(Effect::SendPredecessor(FromSuccessor::Ready));
                let timer = self.start_timer(TimerKind::Standby, fx);
                S::Standby { timer }
            }
            (
                S::Preparing {
                    mode: Mode::Successor,
                },
                I::PreparedToCatchUp,
            ) => {
                fx.push(Effect::CatchUp);
                let timer = self.start_timer(TimerKind::Following, fx);
                S::Following {
                    timer,
                    stage: FollowStage::CatchingUp,
                }
            }
            (S::Preparing { mode }, I::StepFailed(StepFailure::Transient)) => {
                abort_boot(mode, FailReason::Preparation, fx)
            }
            (S::Preparing { mode }, I::StepFailed(StepFailure::Permanent)) => {
                abort_boot(mode, FailReason::IncompatibleStore, fx)
            }

            (
                S::Standby { .. },
                I::Predecessor(Message(FromPredecessor::SnapshotAt { claim, rooms })),
            ) => {
                fx.push(Effect::RestoreSnapshot(claim.log_head));
                S::Restoring {
                    source: RestoreSource::Handoff { claim, rooms },
                }
            }
            (S::Standby { timer }, I::TimerFired(id)) if id == timer => {
                abort_boot(Mode::Successor, FailReason::StandbyTimeout, fx)
            }

            (S::Following { timer, stage }, input) if !matches!(input, I::Predecessor(Gone)) => {
                return self.following_step(timer, stage, input, fx);
            }

            (S::Restoring { source }, input @ (I::Restored(_) | I::StepFailed(_))) => {
                return Self::restoring_step(source, &input, fx);
            }

            // Once the snapshot or the switch has arrived, `Gone` is ignored:
            // the successor restores, and the takeover decides.
            (
                S::Starting {
                    mode: Mode::Successor,
                }
                | S::Preparing {
                    mode: Mode::Successor,
                }
                | S::Standby { .. }
                | S::Following { .. },
                I::Predecessor(Gone),
            ) => abort_boot(Mode::Successor, FailReason::PredecessorGone, fx),

            _ => return None,
        })
    }

    fn following_step(
        &mut self,
        timer: TimerId,
        stage: FollowStage,
        input: Input,
        fx: &mut Vec<Effect>,
    ) -> Option<S> {
        Some(match (stage, input) {
            (FollowStage::CatchingUp, I::CaughtUp) => {
                fx.push(Effect::SendPredecessor(FromSuccessor::AskFingerprint));
                S::Following {
                    timer,
                    stage: FollowStage::AwaitingFingerprint,
                }
            }
            (
                FollowStage::AwaitingFingerprint,
                I::Predecessor(Message(FromPredecessor::Fingerprint { seq, sha256 })),
            ) => {
                fx.push(Effect::CheckFingerprint { seq, sha256 });
                S::Following {
                    timer,
                    stage: FollowStage::CheckingFingerprint,
                }
            }
            (FollowStage::CheckingFingerprint, I::FingerprintMatched) => {
                fx.push(Effect::SendPredecessor(FromSuccessor::ReadyToSwitch));
                fx.push(Effect::FollowLog);
                let timer = self.start_timer(TimerKind::Standby, fx);
                S::Following {
                    timer,
                    stage: FollowStage::ReadyToSwitch,
                }
            }
            (FollowStage::CatchingUp | FollowStage::CheckingFingerprint, I::FollowFailed(_)) => {
                self.fall_back_to_standby(fx)
            }
            (
                FollowStage::CatchingUp
                | FollowStage::AwaitingFingerprint
                | FollowStage::CheckingFingerprint,
                I::TimerFired(id),
            ) if id == timer => self.fall_back_to_standby(fx),
            (
                FollowStage::ReadyToSwitch,
                I::Predecessor(Message(FromPredecessor::SwitchAt { claim, rooms })),
            ) => {
                fx.push(Effect::ReplayTo(claim.log_head));
                S::Restoring {
                    source: RestoreSource::Switch { claim, rooms },
                }
            }
            (FollowStage::ReadyToSwitch, I::TimerFired(id)) if id == timer => {
                abort_boot(Mode::Successor, FailReason::StandbyTimeout, fx)
            }
            _ => return None,
        })
    }

    fn fall_back_to_standby(&mut self, fx: &mut Vec<Effect>) -> S {
        fx.push(Effect::DropFollowed);
        fx.push(Effect::SendPredecessor(FromSuccessor::Ready));
        let timer = self.start_timer(TimerKind::Standby, fx);
        S::Standby { timer }
    }

    fn restoring_step(source: RestoreSource, input: &Input, fx: &mut Vec<Effect>) -> Option<S> {
        Some(match *input {
            I::Restored(restored) => {
                let consistent = match &source {
                    RestoreSource::Handoff { claim, .. } => {
                        restored.log_head == restored.snapshot && restored.claim() == *claim
                    }
                    RestoreSource::Switch { claim, .. } => restored.claim() == *claim,
                    RestoreSource::Latest => true,
                };
                if !consistent {
                    return Some(abort_boot(
                        Mode::Successor,
                        FailReason::InconsistentHandoff,
                        fx,
                    ));
                }
                let claim = restored.claim();
                fx.push(Effect::TakeOver(claim));
                S::TakingOver {
                    origin: source.into_origin(),
                    claim,
                    freeze: restored.freeze,
                    sigterm: Sigterm::NotReceived,
                }
            }
            I::StepFailed(StepFailure::Transient) => {
                abort_boot(source.mode(), FailReason::Restore, fx)
            }
            I::StepFailed(StepFailure::Permanent) => {
                abort_boot(source.mode(), FailReason::UnrecoverableRestore, fx)
            }
            _ => return None,
        })
    }

    pub(super) fn takeover_step(
        &mut self,
        origin: TakeoverOrigin,
        claim: Claim,
        freeze: Freeze,
        sigterm: Sigterm,
        input: &Input,
        fx: &mut Vec<Effect>,
    ) -> Option<S> {
        Some(match (origin, input) {
            (origin, I::TakeoverSucceeded) => {
                let epoch = claim.epoch.next();
                let resumed = match origin {
                    TakeoverOrigin::Successor(rooms) => {
                        fx.push(Effect::NotifyMainPid);
                        return Some(S::NotifyingMainPid {
                            epoch,
                            freeze,
                            rooms,
                            sigterm,
                        });
                    }
                    TakeoverOrigin::ColdStart => {
                        fx.push(Effect::Systemd(SystemdNotify::Ready));
                        Resumed::No
                    }
                    TakeoverOrigin::Resume(_) => {
                        fx.push(Effect::KillSuccessor);
                        fx.push(Effect::Systemd(SystemdNotify::Ready));
                        Resumed::Yes
                    }
                };
                self.took_over(epoch, freeze, None, resumed, sigterm, fx)
            }
            (origin, input @ (I::TakeoverConflict | I::StepFailed(_)))
                if origin.boot_mode().is_some() =>
            {
                let mode = origin.boot_mode().expect("checked boot mode");
                let reason = match (sigterm, input) {
                    (Sigterm::Received, _) => FailReason::Terminated,
                    (Sigterm::NotReceived, I::TakeoverConflict) => FailReason::TakeoverConflict,
                    (Sigterm::NotReceived, _) => FailReason::TakeoverFailed,
                };
                abort_boot(mode, reason, fx)
            }
            // Wait for the winning successor to confirm MAINPID via `TookOver`
            // before exiting zero, or exit non-zero on timeout/disconnect so
            // systemd restarts the unit if no process owns it (unless SIGTERM
            // is already stopping the unit).
            (TakeoverOrigin::Resume(heard), I::TakeoverConflict) => {
                let wait = match (sigterm, heard) {
                    (Sigterm::Received, _) | (_, HeardFromSuccessor::TookOver) => {
                        ExitWait::Connections(ExitCode::Success)
                    }
                    (Sigterm::NotReceived, HeardFromSuccessor::Nothing) => {
                        ExitWait::ConnectionsAndSuccessor
                    }
                    (Sigterm::NotReceived, HeardFromSuccessor::Gone) => {
                        ExitWait::Connections(ExitCode::Failure)
                    }
                };
                self.enter_exiting(wait, CloseReason::Handoff, fx)
            }
            (TakeoverOrigin::Resume(HeardFromSuccessor::Nothing), I::Successor(event)) => {
                let heard = match *event {
                    Message(FromSuccessor::TookOver) => HeardFromSuccessor::TookOver,
                    Gone => HeardFromSuccessor::Gone,
                    Message(_) => return None,
                };
                S::TakingOver {
                    origin: TakeoverOrigin::Resume(heard),
                    claim,
                    freeze,
                    sigterm,
                }
            }
            (TakeoverOrigin::Resume(_), I::StepFailed(_)) => fail(
                match sigterm {
                    Sigterm::Received => FailReason::Terminated,
                    Sigterm::NotReceived => FailReason::TakeoverFailed,
                },
                fx,
            ),
            (origin, I::Terminate) if sigterm == Sigterm::NotReceived => S::TakingOver {
                origin,
                claim,
                freeze,
                sigterm: Sigterm::Received,
            },
            _ => return None,
        })
    }

    pub(super) fn main_pid_step(
        &mut self,
        epoch: Epoch,
        freeze: Freeze,
        rooms: Option<RoomHandover>,
        sigterm: Sigterm,
        input: &Input,
        fx: &mut Vec<Effect>,
    ) -> Option<S> {
        Some(match *input {
            I::MainPidSent => {
                fx.push(Effect::Systemd(SystemdNotify::Ready));
                fx.push(Effect::SendPredecessor(FromSuccessor::TookOver));
                self.took_over(epoch, freeze, rooms, Resumed::No, sigterm, fx)
            }
            // Without `TookOver`, the predecessor loses its resume and exits
            // non-zero, so systemd restarts the unit.
            I::MainPidUnsent => fail(FailReason::MainPidUnsent, fx),
            I::Terminate if sigterm == Sigterm::NotReceived => S::NotifyingMainPid {
                epoch,
                freeze,
                rooms,
                sigterm: Sigterm::Received,
            },
            _ => return None,
        })
    }

    fn took_over(
        &mut self,
        epoch: Epoch,
        freeze: Freeze,
        rooms: Option<RoomHandover>,
        resumed: Resumed,
        sigterm: Sigterm,
        fx: &mut Vec<Effect>,
    ) -> S {
        match sigterm {
            Sigterm::Received => {
                let plan = DrainPlan {
                    handoff: Handoff::None,
                    sigterm,
                };
                self.enter_draining(epoch, freeze, plan, PeriodicWrite::Idle, fx)
            }
            Sigterm::NotReceived => self.become_owner(epoch, freeze, rooms, resumed, fx),
        }
    }
}

pub(super) const fn boot_mode(state: &S) -> Option<Mode> {
    match state {
        S::Starting { mode } | S::Preparing { mode } => Some(*mode),
        S::Standby { .. } | S::Following { .. } => Some(Mode::Successor),
        S::Restoring { source } => Some(source.mode()),
        _ => None,
    }
}
