//! Lifecycle paths as root tracing spans (`cold_start`, `handoff_predecessor`,
//! `handoff_successor`, `shutdown`) and observer hooks for state gauges, state
//! durations and handoff write-unavailability timings.

use std::time::{Duration, Instant};

use pepa_lifecycle::{
    FailReason, FallbackReason, Handover, Input, InputKind, LifecycleState, Mode, StateKind,
    Successor,
};
use pepa_runtime::Fed;
use tracing::Span;
use tracing::field::Empty;

/// Environment variable carrying the predecessor's W3C trace context to its
/// spawned successor.
pub const TRACEPARENT: &str = "TRACEPARENT";

/// Role of the surviving owner process when a handoff concludes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandoffRole {
    Successor,
    Predecessor,
}

impl HandoffRole {
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Successor => "successor",
            Self::Predecessor => "predecessor",
        }
    }
}

/// Outcome of a handoff path that concluded with this process owning the
/// service.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandoffOutcome {
    TookOver,
    Resumed,
}

impl HandoffOutcome {
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::TookOver => "took_over",
            Self::Resumed => "resumed",
        }
    }
}

/// Completed handoff reported to [`LifecycleObserver::on_handoff_owned`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HandoffOwned {
    pub role: HandoffRole,
    pub outcome: HandoffOutcome,
    pub handover: Option<Handover>,
    pub fallback: Option<FallbackReason>,
}

/// State change reported to [`LifecycleObserver::on_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StateTransition {
    pub from: StateKind,
    pub to: StateKind,
    pub mode: Mode,
    pub elapsed: Duration,
}

/// Metric hooks driven by [`LifecycleStates`] so each binary records under its
/// own metric names.
pub trait LifecycleObserver: Send + Sync + 'static {
    fn init_states(&self) {}
    fn on_handoff_owned(&self, _handoff: HandoffOwned) {}
    fn on_handoff_unavailable(&self, _handover: Option<Handover>, _elapsed: Duration) {}
    fn on_transition(&self, _transition: StateTransition) {}
}

impl LifecycleObserver for () {}

/// Tracks root lifecycle spans and drives a [`LifecycleObserver`] across
/// lifecycle transitions.
#[derive(Debug)]
pub struct LifecycleStates<O: LifecycleObserver = ()> {
    mode: Mode,
    since: Instant,
    /// When a successor told its predecessor it was ready, upon which the
    /// predecessor stops taking writes, until this process owns the service.
    ready_told: Option<Instant>,
    /// How the current path's handoff passes state, once chosen.
    handover: Option<Handover>,
    /// Why a log-following successor fell back to a snapshot handover.
    fallback: Option<FallbackReason>,
    path: Option<Path>,
    /// Opened for the input being fed, kept only if it changes something.
    opening: Option<Path>,
    observer: O,
}

#[derive(Debug)]
struct Path {
    kind: PathKind,
    span: Span,
    successor: SuccessorOutcome,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PathKind {
    ColdStart,
    Successor,
    Predecessor,
    Shutdown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SuccessorOutcome {
    Unknown,
    TookOver,
}

#[derive(Debug, Clone, Copy)]
enum End {
    Owning,
    Failed(FailReason),
    Exited,
}

impl Path {
    fn open(kind: PathKind) -> Self {
        let pid = std::process::id();
        let span = match kind {
            PathKind::ColdStart => {
                tracing::info_span!(parent: None, "cold_start", pid, outcome = Empty)
            }
            PathKind::Successor => {
                let span =
                    tracing::info_span!(parent: None, "handoff_successor", pid, outcome = Empty);
                if let Ok(traceparent) = std::env::var(TRACEPARENT) {
                    pepa_telemetry::continue_trace(
                        &span,
                        &pepa_telemetry::Traceparent::new(traceparent),
                    );
                }
                span
            }
            PathKind::Predecessor => {
                tracing::info_span!(parent: None, "handoff_predecessor", pid, outcome = Empty)
            }
            PathKind::Shutdown => {
                tracing::info_span!(parent: None, "shutdown", pid, outcome = Empty)
            }
        };
        Self {
            kind,
            span,
            successor: SuccessorOutcome::Unknown,
        }
    }

    fn close<O: LifecycleObserver>(
        self,
        end: End,
        handover: Option<Handover>,
        fallback: Option<FallbackReason>,
        observer: &O,
    ) {
        let outcome = match (end, self.kind, self.successor) {
            (End::Owning, PathKind::Successor, _) => HandoffOutcome::TookOver.label(),
            (End::Owning, PathKind::Predecessor, _) => HandoffOutcome::Resumed.label(),
            (End::Owning, PathKind::ColdStart | PathKind::Shutdown, _) => "running",
            (End::Failed(reason), ..) => fail_reason_label(reason),
            (End::Exited, PathKind::Predecessor, SuccessorOutcome::TookOver) => "handed_off",
            (End::Exited, ..) => "exited",
        };
        self.span.record("outcome", outcome);
        // Metrics are pull-only and only the surviving owner serves `/metrics`;
        // exiting processes report their outcome on the trace span above.
        if !matches!(end, End::Owning) {
            return;
        }
        let (role, handoff_outcome) = match self.kind {
            PathKind::Successor => (HandoffRole::Successor, HandoffOutcome::TookOver),
            PathKind::Predecessor => (HandoffRole::Predecessor, HandoffOutcome::Resumed),
            PathKind::ColdStart | PathKind::Shutdown => return,
        };
        observer.on_handoff_owned(HandoffOwned {
            role,
            outcome: handoff_outcome,
            handover,
            fallback,
        });
    }
}

impl LifecycleStates<()> {
    #[must_use]
    pub fn start(mode: Mode) -> Self {
        Self::with_observer(mode, ())
    }
}

impl<O: LifecycleObserver> LifecycleStates<O> {
    #[must_use]
    pub fn with_observer(mode: Mode, observer: O) -> Self {
        observer.init_states();
        let kind = match mode {
            Mode::ColdStart => PathKind::ColdStart,
            Mode::Successor => PathKind::Successor,
        };
        Self {
            mode,
            since: Instant::now(),
            ready_told: None,
            handover: None,
            fallback: None,
            path: Some(Path::open(kind)),
            opening: None,
            observer,
        }
    }

    /// The span to feed the next input in, so effects inherit it as parent.
    pub fn span(&mut self, state: &LifecycleState, input: &Input) -> Span {
        if self.path.is_none() && end(state).is_some_and(|end| matches!(end, End::Owning)) {
            self.opening = match *input {
                Input::HandoffRequested => Some(Path::open(PathKind::Predecessor)),
                Input::Terminate => Some(Path::open(PathKind::Shutdown)),
                _ => None,
            };
        }
        self.path
            .as_ref()
            .or(self.opening.as_ref())
            .map_or_else(Span::none, |path| path.span.clone())
    }

    /// The active root span before any input is fed.
    #[must_use]
    pub fn current(&self) -> Span {
        self.path
            .as_ref()
            .map_or_else(Span::none, |path| path.span.clone())
    }

    pub fn fed(&mut self, input: &Input, fed: Fed, state: &LifecycleState) {
        let Some(transition) = fed.transition else {
            if let Some(path) = self.opening.take() {
                path.span.record("outcome", "ignored");
            }
            return;
        };
        if let Some(path) = self.opening.take() {
            self.path = Some(path);
            self.handover = None;
            self.fallback = None;
        }
        if let Some(path) = &mut self.path
            && transition.input == InputKind::SuccessorTookOver
        {
            path.successor = SuccessorOutcome::TookOver;
        }
        if transition.from == StateKind::Following && transition.to == StateKind::Standby {
            self.fallback = match *input {
                Input::FollowFailed(error) => Some(FallbackReason::from(error)),
                Input::TimerFired(_) => Some(FallbackReason::FollowTimeout),
                _ => self.fallback,
            };
        }
        match transition.input {
            InputKind::FingerprintMatched
            | InputKind::PredecessorSwitchAt
            | InputKind::SuccessorReadyToSwitch => {
                self.handover = Some(Handover::Log);
            }
            InputKind::PredecessorSnapshotAt | InputKind::SuccessorReady => {
                self.handover = Some(Handover::Snapshot);
            }
            _ if transition.to == StateKind::Standby => {
                self.handover = Some(Handover::Snapshot);
            }
            _ => {}
        }
        let now = Instant::now();
        if (transition.to == StateKind::Standby && transition.from != StateKind::Standby)
            || transition.input == InputKind::FingerprintMatched
        {
            self.ready_told = Some(now);
        }
        // Close the path and time the handoff before switching the lifecycle
        // state gauge, so any scrape observing `running` or `frozen` already
        // sees the handoff counter and write-unavailable duration.
        if let Some(end) = end(state)
            && let Some(path) = self.path.take()
        {
            path.close(end, self.handover, self.fallback, &self.observer);
        }
        if transition.from != transition.to {
            let elapsed = now.saturating_duration_since(self.since);
            self.time_the_handoff(transition.to, now);
            self.observer.on_transition(StateTransition {
                from: transition.from,
                to: transition.to,
                mode: self.mode,
                elapsed,
            });
            self.since = now;
        }
    }

    fn time_the_handoff(&mut self, to: StateKind, now: Instant) {
        if matches!(to, StateKind::Running | StateKind::Frozen)
            && let Some(told) = self.ready_told.take()
        {
            self.observer
                .on_handoff_unavailable(self.handover, now.saturating_duration_since(told));
        }
    }
}

fn end(state: &LifecycleState) -> Option<End> {
    match state {
        LifecycleState::Running(owner) | LifecycleState::Frozen(owner)
            if owner.successor == Successor::Absent =>
        {
            Some(End::Owning)
        }
        LifecycleState::Failed { reason } => Some(End::Failed(*reason)),
        LifecycleState::Exited { .. } => Some(End::Exited),
        _ => None,
    }
}

#[must_use]
pub const fn mode_label(mode: Mode) -> &'static str {
    match mode {
        Mode::ColdStart => "cold_start",
        Mode::Successor => "successor",
    }
}

#[must_use]
pub const fn state_label(state: StateKind) -> &'static str {
    match state {
        StateKind::Starting => "starting",
        StateKind::Preparing => "preparing",
        StateKind::Standby => "standby",
        StateKind::Following => "following",
        StateKind::Restoring => "restoring",
        StateKind::TakingOver => "taking_over",
        StateKind::NotifyingMainPid => "notifying_main_pid",
        StateKind::Running => "running",
        StateKind::Frozen => "frozen",
        StateKind::Draining => "draining",
        StateKind::Persisting => "persisting",
        StateKind::AwaitingSuccessor => "awaiting_successor",
        StateKind::Exiting => "exiting",
        StateKind::Exited => "exited",
        StateKind::Failed => "failed",
    }
}

#[must_use]
pub const fn handover_label(handover: Option<Handover>) -> &'static str {
    match handover {
        Some(Handover::Snapshot) => "snapshot",
        Some(Handover::Log) => "log",
        None => "none",
    }
}

#[must_use]
pub const fn fallback_reason_label(reason: Option<FallbackReason>) -> &'static str {
    match reason {
        Some(reason) => reason.as_str(),
        None => "none",
    }
}

#[must_use]
pub const fn fail_reason_label(reason: FailReason) -> &'static str {
    match reason {
        FailReason::Config => "config",
        FailReason::Preparation => "preparation",
        FailReason::IncompatibleStore => "incompatible_store",
        FailReason::PredecessorAborted => "predecessor_aborted",
        FailReason::PredecessorGone => "predecessor_gone",
        FailReason::StandbyTimeout => "standby_timeout",
        FailReason::Restore => "restore",
        FailReason::UnrecoverableRestore => "unrecoverable_restore",
        FailReason::InconsistentHandoff => "inconsistent_handoff",
        FailReason::TakeoverFailed => "takeover_failed",
        FailReason::TakeoverConflict => "takeover_conflict",
        FailReason::MainPidUnsent => "main_pid_unsent",
        FailReason::Terminated => "terminated",
        FailReason::LogWriteFailed => "log_write_failed",
        FailReason::EpochLost => "epoch_lost",
        FailReason::DrainTimeout => "drain_timeout",
        FailReason::PersistTimeout => "persist_timeout",
    }
}

#[cfg(test)]
mod tests;
