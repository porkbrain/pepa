use std::time::Duration;

use crate::{
    Effect, ExitCode, FailReason, Freeze, FromPredecessor, FromSuccessor, Handoff, Input,
    LifecycleState, Mode, Owner, PeerEvent, Settings, Timeouts, TimerId, TimerKind,
};
use PeerEvent::Message;

mod boot;
mod drain;
mod exit;
mod owning;

use boot::boot_mode;

/// The lifecycle of one service process. [`Lifecycle::step`] is the whole
/// transition function: no I/O, no clock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lifecycle {
    state: LifecycleState,
    timeouts: Timeouts,
    /// The defaults until the configuration loads.
    settings: Settings,
    next_timer: TimerId,
}

type S = LifecycleState;
type I = Input;

impl Lifecycle {
    #[must_use]
    pub fn new(mode: Mode, timeouts: Timeouts) -> (Self, Vec<Effect>) {
        let lifecycle = Self {
            state: S::Starting { mode },
            timeouts,
            settings: Settings::default(),
            next_timer: TimerId(0),
        };
        (lifecycle, vec![Effect::LoadConfig])
    }

    #[must_use]
    pub fn state(&self) -> &LifecycleState {
        &self.state
    }

    /// An input that doesn't apply to the current state changes nothing and
    /// returns no effects.
    #[must_use]
    pub fn step(&mut self, input: Input) -> Vec<Effect> {
        let mut fx = Vec::new();
        let current = self.state.clone();
        if let Some(next) = self.next(current, input, &mut fx) {
            self.state = next;
        }
        fx
    }

    /// `None` keeps the state, and then there are no effects.
    fn next(&mut self, state: S, input: Input, fx: &mut Vec<Effect>) -> Option<S> {
        // Before `TakingOver` nothing has been written, so giving up is safe.
        if let Some(mode) = boot_mode(&state) {
            match &input {
                I::Terminate => return Some(abort_boot(mode, FailReason::Terminated, fx)),
                I::Predecessor(Message(FromPredecessor::Abort)) if mode == Mode::Successor => {
                    return Some(abort_boot(mode, FailReason::PredecessorAborted, fx));
                }
                _ => {}
            }
        }
        match state {
            S::Starting { .. }
            | S::Preparing { .. }
            | S::Standby { .. }
            | S::Following { .. }
            | S::Restoring { .. } => self.boot_step(state, input, fx),
            S::TakingOver {
                origin,
                claim,
                freeze,
                sigterm,
            } => self.takeover_step(origin, claim, freeze, sigterm, &input, fx),
            S::NotifyingMainPid {
                epoch,
                freeze,
                rooms,
                sigterm,
            } => self.main_pid_step(epoch, freeze, rooms, sigterm, &input, fx),
            S::Running(owner) => self.owner_step(owner, Freeze::Unfrozen, &input, fx),
            S::Frozen(owner) => self.owner_step(owner, Freeze::Frozen, &input, fx),
            S::Draining(drain) => self.draining_step(drain, input, fx),
            S::Persisting(drain) => self.persisting_step(drain, &input, fx),
            S::AwaitingSuccessor {
                claim,
                freeze,
                sigterm,
                timer,
            } => self.awaiting_step(claim, freeze, sigterm, timer, &input, fx),
            S::Exiting { timer, wait } => Self::exiting_step(timer, wait, &input, fx),
            S::Exited { .. } | S::Failed { .. } => None,
        }
    }

    fn start_timer(&mut self, kind: TimerKind, fx: &mut Vec<Effect>) -> TimerId {
        let id = self.next_timer;
        self.next_timer = id.next();
        fx.push(Effect::StartTimer {
            id,
            kind,
            after: self.duration(kind),
        });
        id
    }

    fn duration(&self, kind: TimerKind) -> Duration {
        let t = &self.timeouts;
        match kind {
            TimerKind::SuccessorReady => t.successor_ready,
            TimerKind::Following => self.settings.follow_timeout.map_or(t.following, |timeout| {
                // Keep follow_timeout strictly below successor_ready so a slow
                // catch-up falls back to Standby before the predecessor kills it.
                timeout.min(t.successor_ready.saturating_sub(Duration::from_millis(1)))
            }),
            TimerKind::Standby => t.standby,
            TimerKind::Draining => t.draining,
            TimerKind::Persisting => t.persisting,
            TimerKind::AwaitingSuccessor => t.awaiting_successor,
            TimerKind::Exiting => t.exiting,
            TimerKind::Snapshot => self.settings.snapshot_every,
        }
    }
}

fn exit(code: ExitCode, fx: &mut Vec<Effect>) -> S {
    fx.push(Effect::Exit(code));
    S::Exited { code }
}

fn fail(reason: FailReason, fx: &mut Vec<Effect>) -> S {
    fx.push(Effect::Exit(reason.exit_code()));
    S::Failed { reason }
}

fn abort_boot(mode: Mode, reason: FailReason, fx: &mut Vec<Effect>) -> S {
    if mode == Mode::Successor {
        fx.push(Effect::SendPredecessor(FromSuccessor::Abort));
    }
    fail(reason, fx)
}

fn fail_owning(handoff: Handoff, reason: FailReason, fx: &mut Vec<Effect>) -> S {
    if let Handoff::Pending(_) = handoff {
        fx.push(Effect::SendSuccessor(FromPredecessor::Abort));
    }
    fail(reason, fx)
}

fn owner_state(owner: Owner, freeze: Freeze) -> S {
    match freeze {
        Freeze::Unfrozen => S::Running(owner),
        Freeze::Frozen => S::Frozen(owner),
    }
}

#[cfg(test)]
mod tests;
