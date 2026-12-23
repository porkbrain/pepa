use super::owning::Resumed;
use super::{I, S, fail_owning};
use crate::{
    Claim, ClientNotice, CloseReason, Drain, DrainPlan, Effect, Epoch, ExitCode, ExitWait,
    FailReason, Freeze, FromPredecessor, FromSuccessor, Handoff, Handover, Input, Intake,
    Lifecycle, PeerEvent, PeriodicWrite, Seq, Sigterm, SystemdNotify, TimerKind,
};
use PeerEvent::{Gone, Message};

impl Lifecycle {
    pub(super) fn enter_draining(
        &mut self,
        epoch: Epoch,
        freeze: Freeze,
        plan: DrainPlan,
        periodic: PeriodicWrite,
        fx: &mut Vec<Effect>,
    ) -> S {
        fx.push(Effect::SetIntake(Intake::RejectRetry));
        fx.push(Effect::StopAccepting);
        fx.push(Effect::NotifyClients(ClientNotice::Draining));
        if plan == SHUTDOWN {
            fx.push(Effect::Systemd(SystemdNotify::Stopping));
        }
        fx.push(Effect::StopSimulation);
        let timer = self.start_timer(TimerKind::Draining, fx);
        S::Draining(Drain {
            epoch,
            freeze,
            plan,
            timer,
            periodic,
            stopped_at: None,
            rooms: None,
        })
    }

    pub(super) fn draining_step(
        &mut self,
        drain: Drain,
        input: Input,
        fx: &mut Vec<Effect>,
    ) -> Option<S> {
        Some(match input {
            I::SimulationStopped { head, rooms } => {
                let drain = Drain {
                    stopped_at: Some(head),
                    rooms,
                    ..drain
                };
                let switch = drain.plan.handoff == Handoff::Pending(Handover::Log);
                match drain.periodic {
                    PeriodicWrite::Idle if switch => return Some(self.switch(drain, head, fx)),
                    PeriodicWrite::Idle => fx.push(Effect::WriteSnapshot(drain.epoch)),
                    // A switch waits for it too: a takeover moves the epoch,
                    // which fails the write's epoch check, fatally.
                    PeriodicWrite::InFlight => {}
                }
                let timer = self.start_timer(TimerKind::Persisting, fx);
                S::Persisting(Drain { timer, ..drain })
            }
            I::SnapshotWritten { .. } | I::SnapshotFailed
                if drain.periodic == PeriodicWrite::InFlight =>
            {
                S::Draining(Drain {
                    periodic: PeriodicWrite::Idle,
                    ..drain
                })
            }
            I::FreezeApplied if drain.freeze == Freeze::Unfrozen => S::Draining(Drain {
                freeze: Freeze::Frozen,
                ..drain
            }),
            I::UnfreezeApplied if drain.freeze == Freeze::Frozen => S::Draining(Drain {
                freeze: Freeze::Unfrozen,
                ..drain
            }),
            I::TimerFired(id) if id == drain.timer => {
                fail_owning(drain.plan.handoff, FailReason::DrainTimeout, fx)
            }
            _ => match drain_step(drain, &input, fx)? {
                Drained::Stay(drain) => S::Draining(drain),
                Drained::Leave(state) => state,
            },
        })
    }

    pub(super) fn persisting_step(
        &mut self,
        drain: Drain,
        input: &Input,
        fx: &mut Vec<Effect>,
    ) -> Option<S> {
        Some(match *input {
            I::SnapshotWritten { .. } | I::SnapshotFailed
                if drain.periodic == PeriodicWrite::InFlight =>
            {
                if drain.plan.handoff == Handoff::Pending(Handover::Log)
                    && let Some(head) = drain.stopped_at
                {
                    return Some(self.switch(drain, head, fx));
                }
                fx.push(Effect::WriteSnapshot(drain.epoch));
                S::Persisting(Drain {
                    periodic: PeriodicWrite::Idle,
                    ..drain
                })
            }
            I::SnapshotWritten { seq, .. } => {
                let claim = Claim {
                    epoch: drain.epoch,
                    log_head: seq,
                };
                match drain.plan {
                    DrainPlan {
                        handoff: Handoff::Pending(_),
                        sigterm,
                    } => {
                        fx.push(Effect::SendSuccessor(FromPredecessor::SnapshotAt {
                            claim,
                            rooms: drain.rooms,
                        }));
                        let timer = self.start_timer(TimerKind::AwaitingSuccessor, fx);
                        S::AwaitingSuccessor {
                            claim,
                            freeze: drain.freeze,
                            sigterm,
                            timer,
                        }
                    }
                    SHUTDOWN => self.enter_exiting(
                        ExitWait::Connections(ExitCode::Success),
                        CloseReason::Shutdown,
                        fx,
                    ),
                    // The successor went away before it got the snapshot.
                    DrainPlan {
                        handoff: Handoff::None,
                        sigterm: Sigterm::NotReceived,
                    } => self.resume_without_takeover(&drain, fx),
                }
            }
            I::SnapshotFailed => {
                let pending = matches!(drain.plan.handoff, Handoff::Pending(_));
                if pending {
                    fx.push(Effect::SendSuccessor(FromPredecessor::Abort));
                    fx.push(Effect::KillSuccessor);
                }
                match drain.plan.sigterm {
                    Sigterm::Received => {
                        if pending {
                            fx.push(Effect::Systemd(SystemdNotify::Stopping));
                        }
                        self.enter_exiting(
                            ExitWait::Connections(ExitCode::Failure),
                            CloseReason::Shutdown,
                            fx,
                        )
                    }
                    Sigterm::NotReceived => self.resume_without_takeover(&drain, fx),
                }
            }
            I::TimerFired(id) if id == drain.timer => {
                fail_owning(drain.plan.handoff, FailReason::PersistTimeout, fx)
            }
            _ => match drain_step(drain, input, fx)? {
                Drained::Stay(drain) => S::Persisting(drain),
                Drained::Leave(state) => state,
            },
        })
    }

    /// Hands a successor that caught up the head to replay up to, in place
    /// of a snapshot.
    fn switch(&mut self, drain: Drain, head: Seq, fx: &mut Vec<Effect>) -> S {
        let claim = Claim {
            epoch: drain.epoch,
            log_head: head,
        };
        fx.push(Effect::SendSuccessor(FromPredecessor::SwitchAt {
            claim,
            rooms: drain.rooms,
        }));
        let timer = self.start_timer(TimerKind::AwaitingSuccessor, fx);
        S::AwaitingSuccessor {
            claim,
            freeze: drain.freeze,
            sigterm: drain.plan.sigterm,
            timer,
        }
    }

    /// No successor took over, and this process still owns the epoch.
    fn resume_without_takeover(&mut self, drain: &Drain, fx: &mut Vec<Effect>) -> S {
        fx.push(Effect::Systemd(SystemdNotify::Ready));
        self.become_owner(drain.epoch, drain.freeze, None, Resumed::Yes, fx)
    }
}

enum Drained {
    Stay(Drain),
    Leave(S),
}

/// The inputs `Draining` and `Persisting` handle alike.
fn drain_step(drain: Drain, input: &Input, fx: &mut Vec<Effect>) -> Option<Drained> {
    Some(match *input {
        I::Terminate if drain.plan.sigterm == Sigterm::NotReceived => {
            let plan = DrainPlan {
                sigterm: Sigterm::Received,
                ..drain.plan
            };
            Drained::Stay(replan(drain, plan, fx))
        }
        I::Successor(Message(FromSuccessor::Abort) | Gone)
            if matches!(drain.plan.handoff, Handoff::Pending(_)) =>
        {
            fx.push(Effect::KillSuccessor);
            let plan = DrainPlan {
                handoff: Handoff::None,
                ..drain.plan
            };
            Drained::Stay(replan(drain, plan, fx))
        }
        I::Fatal(fatal) => Drained::Leave(fail_owning(drain.plan.handoff, fatal.into(), fx)),
        _ => return None,
    })
}

const SHUTDOWN: DrainPlan = DrainPlan {
    handoff: Handoff::None,
    sigterm: Sigterm::Received,
};

/// Notifies systemd when a drain switches to a full stop, including mid-reload
/// (where systemd would otherwise keep waiting for `READY=1` or `MAINPID=`).
fn replan(drain: Drain, plan: DrainPlan, fx: &mut Vec<Effect>) -> Drain {
    if plan == SHUTDOWN {
        fx.push(Effect::Systemd(SystemdNotify::Stopping));
    }
    Drain { plan, ..drain }
}
