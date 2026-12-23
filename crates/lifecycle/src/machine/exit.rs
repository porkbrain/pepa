use super::{I, S, exit};
use crate::{
    Claim, CloseReason, Effect, ExitCode, ExitWait, Freeze, FromPredecessor, FromSuccessor,
    HeardFromSuccessor, Input, Lifecycle, PeerEvent, Sigterm, TakeoverOrigin, TimerId, TimerKind,
};
use FromSuccessor::TookOver;
use PeerEvent::{Gone, Message};

impl Lifecycle {
    pub(super) fn awaiting_step(
        &mut self,
        claim: Claim,
        freeze: Freeze,
        sigterm: Sigterm,
        timer: TimerId,
        input: &Input,
        fx: &mut Vec<Effect>,
    ) -> Option<S> {
        Some(match *input {
            I::Successor(Message(TookOver)) => self.enter_exiting(
                ExitWait::Connections(ExitCode::Success),
                CloseReason::Handoff,
                fx,
            ),
            I::Successor(Message(FromSuccessor::Abort)) => {
                Self::resume(claim, freeze, sigterm, HeardFromSuccessor::Nothing, fx)
            }
            I::Successor(Gone) => {
                Self::resume(claim, freeze, sigterm, HeardFromSuccessor::Gone, fx)
            }
            I::TimerFired(id) if id == timer => {
                fx.push(Effect::SendSuccessor(FromPredecessor::Abort));
                Self::resume(claim, freeze, sigterm, HeardFromSuccessor::Nothing, fx)
            }
            I::Terminate if sigterm == Sigterm::NotReceived => S::AwaitingSuccessor {
                claim,
                freeze,
                sigterm: Sigterm::Received,
                timer,
            },
            _ => return None,
        })
    }

    pub(super) fn enter_exiting(
        &mut self,
        wait: ExitWait,
        reason: CloseReason,
        fx: &mut Vec<Effect>,
    ) -> S {
        fx.push(Effect::CloseConnections(reason));
        let timer = self.start_timer(TimerKind::Exiting, fx);
        S::Exiting { timer, wait }
    }

    pub(super) fn exiting_step(
        timer: TimerId,
        wait: ExitWait,
        input: &Input,
        fx: &mut Vec<Effect>,
    ) -> Option<S> {
        use ExitWait::{Connections, ConnectionsAndSuccessor, Successor};
        let exiting = |wait| S::Exiting { timer, wait };
        Some(match (wait, input) {
            (_, &I::TimerFired(id)) if id == timer => exit(wait.timeout_code(), fx),
            (Connections(code), I::ConnectionsClosed) => exit(code, fx),
            (ConnectionsAndSuccessor, I::ConnectionsClosed) => exiting(Successor),
            (Successor, I::Successor(Message(TookOver))) => exit(ExitCode::Success, fx),
            (ConnectionsAndSuccessor, I::Successor(Message(TookOver))) => {
                exiting(Connections(ExitCode::Success))
            }
            // The epoch moved without a main process, so systemd should
            // restart the unit as soon as the connections are closed.
            (Successor, I::Successor(Gone)) => exit(ExitCode::Failure, fx),
            (ConnectionsAndSuccessor, I::Successor(Gone)) => {
                exiting(Connections(ExitCode::Failure))
            }
            _ => return None,
        })
    }

    /// Attempts a takeover compare-and-set to learn whether this process still
    /// owns the epoch before notifying systemd or resuming, even under SIGTERM.
    pub(super) fn resume(
        claim: Claim,
        freeze: Freeze,
        sigterm: Sigterm,
        heard: HeardFromSuccessor,
        fx: &mut Vec<Effect>,
    ) -> S {
        fx.push(Effect::TakeOver(claim));
        S::TakingOver {
            origin: TakeoverOrigin::Resume(heard),
            claim,
            freeze,
            sigterm,
        }
    }
}
