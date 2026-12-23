use super::{I, S, fail, owner_state};
use crate::{
    ClientNotice, DrainPlan, Effect, Epoch, Freeze, FromPredecessor, FromSuccessor, Handoff,
    Handover, Input, Intake, Lifecycle, Owner, PeerEvent, Periodic, RoomHandover, Sigterm,
    Successor, SystemdNotify, TimerKind,
};
use PeerEvent::{Gone, Message};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Resumed {
    No,
    Yes,
}

impl Lifecycle {
    pub(super) fn owner_step(
        &mut self,
        owner: Owner,
        freeze: Freeze,
        input: &Input,
        fx: &mut Vec<Effect>,
    ) -> Option<S> {
        let drop_successor = |fx: &mut Vec<Effect>| {
            fx.push(Effect::KillSuccessor);
            fx.push(Effect::Systemd(SystemdNotify::Ready));
            let owner = Owner {
                successor: Successor::Absent,
                snapshot: owner.snapshot.without_successor(),
                ..owner
            };
            owner_state(owner, freeze)
        };
        let starting = matches!(owner.successor, Successor::Starting(_));
        Some(match *input {
            I::Terminate => {
                if starting {
                    fx.push(Effect::SendSuccessor(FromPredecessor::Abort));
                    fx.push(Effect::KillSuccessor);
                }
                let plan = DrainPlan {
                    handoff: Handoff::None,
                    sigterm: Sigterm::Received,
                };
                self.enter_draining(owner.epoch, freeze, plan, owner.snapshot.write(), fx)
            }
            I::HandoffRequested if !starting => {
                fx.push(Effect::Systemd(SystemdNotify::Reloading));
                fx.push(Effect::SpawnSuccessor);
                let timer = self.start_timer(TimerKind::SuccessorReady, fx);
                let owner = Owner {
                    successor: Successor::Starting(timer),
                    ..owner
                };
                owner_state(owner, freeze)
            }
            I::Successor(Message(
                ready @ (FromSuccessor::Ready | FromSuccessor::ReadyToSwitch),
            )) if starting => {
                let handover = match ready {
                    FromSuccessor::ReadyToSwitch => Handover::Log,
                    _ => Handover::Snapshot,
                };
                let plan = DrainPlan {
                    handoff: Handoff::Pending(handover),
                    sigterm: Sigterm::NotReceived,
                };
                self.enter_draining(owner.epoch, freeze, plan, owner.snapshot.write(), fx)
            }
            I::Successor(Message(FromSuccessor::Abort) | Gone) if starting => drop_successor(fx),
            I::TimerFired(id) if owner.successor == Successor::Starting(id) => {
                fx.push(Effect::SendSuccessor(FromPredecessor::Abort));
                drop_successor(fx)
            }
            I::FreezeApplied if freeze == Freeze::Unfrozen => {
                fx.push(Effect::SetIntake(Intake::RejectFrozen));
                S::Frozen(owner)
            }
            I::UnfreezeApplied if freeze == Freeze::Frozen => {
                fx.push(Effect::SetIntake(Intake::Accept));
                S::Running(owner)
            }
            I::Fatal(fatal) => {
                if starting {
                    fx.push(Effect::SendSuccessor(FromPredecessor::Abort));
                }
                fail(fatal.into(), fx)
            }
            _ => return self.owner_snapshot_step(owner, freeze, input, fx),
        })
    }

    fn owner_snapshot_step(
        &mut self,
        owner: Owner,
        freeze: Freeze,
        input: &Input,
        fx: &mut Vec<Effect>,
    ) -> Option<S> {
        let starting = matches!(owner.successor, Successor::Starting(_));
        let snapshot = match (owner.snapshot, input) {
            (Periodic::Waiting(id), &I::TimerFired(fired)) if fired == id => {
                fx.push(Effect::WriteSnapshot(owner.epoch));
                Periodic::Writing
            }
            (Periodic::Waiting(_), I::Successor(Message(FromSuccessor::AskFingerprint)))
                if starting =>
            {
                fx.push(Effect::WriteFingerprint(owner.epoch));
                Periodic::Fingerprinting
            }
            (Periodic::Writing, I::Successor(Message(FromSuccessor::AskFingerprint)))
                if starting =>
            {
                Periodic::WritingBeforeFingerprint
            }
            (Periodic::Writing, I::SnapshotWritten { .. } | I::SnapshotFailed)
            | (Periodic::Fingerprinting, I::SnapshotFailed) => {
                Periodic::Waiting(self.start_timer(TimerKind::Snapshot, fx))
            }
            (Periodic::WritingBeforeFingerprint, I::SnapshotWritten { .. } | I::SnapshotFailed) => {
                fx.push(Effect::WriteFingerprint(owner.epoch));
                Periodic::Fingerprinting
            }
            (Periodic::Fingerprinting, &I::SnapshotWritten { seq, sha256 }) => {
                if starting && let Some(sha256) = sha256 {
                    fx.push(Effect::SendSuccessor(FromPredecessor::Fingerprint {
                        seq,
                        sha256,
                    }));
                }
                Periodic::Waiting(self.start_timer(TimerKind::Snapshot, fx))
            }
            _ => return None,
        };
        Some(owner_state(Owner { snapshot, ..owner }, freeze))
    }

    pub(super) fn become_owner(
        &mut self,
        epoch: Epoch,
        freeze: Freeze,
        rooms: Option<RoomHandover>,
        resumed: Resumed,
        fx: &mut Vec<Effect>,
    ) -> S {
        fx.push(Effect::StartSimulation { epoch, rooms });
        fx.push(Effect::SetIntake(match freeze {
            Freeze::Unfrozen => Intake::Accept,
            Freeze::Frozen => Intake::RejectFrozen,
        }));
        fx.push(Effect::StartAccepting);
        if resumed == Resumed::Yes {
            fx.push(Effect::NotifyClients(ClientNotice::Resumed));
        }
        let owner = Owner {
            epoch,
            successor: Successor::Absent,
            snapshot: Periodic::Waiting(self.start_timer(TimerKind::Snapshot, fx)),
        };
        owner_state(owner, freeze)
    }
}
