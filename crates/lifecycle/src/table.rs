//! Every allowed transition. Tests check that the machine takes no other edge
//! and that random runs reach all of them.

use crate::{InputKind as I, StateKind as S, Transition};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Edge {
    pub from: S,
    pub input: I,
    pub to: S,
    pub(crate) note: &'static str,
}

const fn e(from: S, input: I, to: S, note: &'static str) -> Edge {
    Edge {
        from,
        input,
        to,
        note,
    }
}

#[rustfmt::skip]
pub const TRANSITIONS: &[Edge] = &[
    e(S::Starting, I::ConfigLoaded, S::Preparing, "config loaded"),
    e(S::Starting, I::StepFailed, S::Failed, "config failed"),
    e(S::Starting, I::Terminate, S::Failed, "SIGTERM"),
    e(S::Starting, I::PredecessorAbort, S::Failed, "predecessor aborted"),
    e(S::Starting, I::PredecessorGone, S::Failed, "predecessor gone"),

    e(S::Preparing, I::Prepared, S::Restoring, "cold start"),
    e(S::Preparing, I::Prepared, S::Standby, "handoff, ready sent"),
    e(S::Preparing, I::PreparedToCatchUp, S::Following, "handoff, follow log"),
    e(S::Preparing, I::StepFailed, S::Failed, "preparation failed"),
    e(S::Preparing, I::Terminate, S::Failed, "SIGTERM"),
    e(S::Preparing, I::PredecessorAbort, S::Failed, "predecessor aborted"),
    e(S::Preparing, I::PredecessorGone, S::Failed, "predecessor gone"),

    e(S::Standby, I::PredecessorSnapshotAt, S::Restoring, "snapshot at seq N"),
    e(S::Standby, I::TimerFired, S::Failed, "timeout"),
    e(S::Standby, I::Terminate, S::Failed, "SIGTERM"),
    e(S::Standby, I::PredecessorAbort, S::Failed, "predecessor aborted"),
    e(S::Standby, I::PredecessorGone, S::Failed, "predecessor gone"),

    e(S::Following, I::CaughtUp, S::Following, "caught up, fingerprint asked"),
    e(S::Following, I::PredecessorFingerprint, S::Following, "fingerprint at seq N"),
    e(S::Following, I::FingerprintMatched, S::Following, "fingerprint matched, ready to switch"),
    e(S::Following, I::FollowFailed, S::Standby, "follow failed, ready for a snapshot"),
    e(S::Following, I::TimerFired, S::Standby, "follow timeout, ready for a snapshot"),
    e(S::Following, I::PredecessorSwitchAt, S::Restoring, "switch at seq N"),
    e(S::Following, I::TimerFired, S::Failed, "standby timeout"),
    e(S::Following, I::Terminate, S::Failed, "SIGTERM"),
    e(S::Following, I::PredecessorAbort, S::Failed, "predecessor aborted"),
    e(S::Following, I::PredecessorGone, S::Failed, "predecessor gone"),

    e(S::Restoring, I::Restored, S::TakingOver, "restored"),
    e(S::Restoring, I::Restored, S::Failed, "snapshot or head mismatch"),
    e(S::Restoring, I::StepFailed, S::Failed, "restore failed"),
    e(S::Restoring, I::Terminate, S::Failed, "SIGTERM"),
    e(S::Restoring, I::PredecessorAbort, S::Failed, "predecessor aborted"),

    e(S::TakingOver, I::TakeoverSucceeded, S::NotifyingMainPid, "handoff, took over"),
    e(S::TakingOver, I::TakeoverSucceeded, S::Running, "took over"),
    e(S::TakingOver, I::TakeoverSucceeded, S::Frozen, "took over a frozen service"),
    e(S::TakingOver, I::TakeoverSucceeded, S::Draining, "took over, SIGTERM pending"),
    e(S::TakingOver, I::TakeoverConflict, S::Failed, "boot conflict"),
    e(S::TakingOver, I::TakeoverConflict, S::Exiting, "resume conflict"),
    e(S::TakingOver, I::StepFailed, S::Failed, "outcome unknown"),
    e(S::TakingOver, I::Terminate, S::TakingOver, "SIGTERM remembered"),
    e(S::TakingOver, I::SuccessorTookOver, S::TakingOver, "resume, successor took over"),
    e(S::TakingOver, I::SuccessorGone, S::TakingOver, "resume, successor gone"),

    e(S::NotifyingMainPid, I::MainPidSent, S::Running, "MAINPID sent"),
    e(S::NotifyingMainPid, I::MainPidSent, S::Frozen, "MAINPID sent, frozen service"),
    e(S::NotifyingMainPid, I::MainPidSent, S::Draining, "MAINPID sent, SIGTERM pending"),
    e(S::NotifyingMainPid, I::MainPidUnsent, S::Failed, "MAINPID unsent"),
    e(S::NotifyingMainPid, I::Terminate, S::NotifyingMainPid, "SIGTERM remembered"),

    e(S::Running, I::Terminate, S::Draining, "SIGTERM"),
    e(S::Running, I::HandoffRequested, S::Running, "successor spawned"),
    e(S::Running, I::SuccessorAskFingerprint, S::Running, "successor asked for fingerprint"),
    e(S::Running, I::SuccessorReady, S::Draining, "successor ready"),
    e(S::Running, I::SuccessorReadyToSwitch, S::Draining, "successor caught up"),
    e(S::Running, I::SuccessorAbort, S::Running, "successor aborted"),
    e(S::Running, I::SuccessorGone, S::Running, "successor gone"),
    e(S::Running, I::TimerFired, S::Running, "successor too slow, or snapshot due"),
    e(S::Running, I::SnapshotWritten, S::Running, "periodic snapshot written"),
    e(S::Running, I::SnapshotFailed, S::Running, "periodic snapshot failed"),
    e(S::Running, I::FreezeApplied, S::Frozen, "freeze"),
    e(S::Running, I::Fatal, S::Failed, "log write failed or epoch lost"),

    e(S::Frozen, I::Terminate, S::Draining, "SIGTERM"),
    e(S::Frozen, I::HandoffRequested, S::Frozen, "successor spawned"),
    e(S::Frozen, I::SuccessorAskFingerprint, S::Frozen, "successor asked for fingerprint"),
    e(S::Frozen, I::SuccessorReady, S::Draining, "successor ready"),
    e(S::Frozen, I::SuccessorReadyToSwitch, S::Draining, "successor caught up"),
    e(S::Frozen, I::SuccessorAbort, S::Frozen, "successor aborted"),
    e(S::Frozen, I::SuccessorGone, S::Frozen, "successor gone"),
    e(S::Frozen, I::TimerFired, S::Frozen, "successor too slow, or snapshot due"),
    e(S::Frozen, I::SnapshotWritten, S::Frozen, "periodic snapshot written"),
    e(S::Frozen, I::SnapshotFailed, S::Frozen, "periodic snapshot failed"),
    e(S::Frozen, I::UnfreezeApplied, S::Running, "unfreeze"),
    e(S::Frozen, I::Fatal, S::Failed, "log write failed or epoch lost"),

    e(S::Draining, I::SimulationStopped, S::Persisting, "batch finished"),
    e(S::Draining, I::SimulationStopped, S::AwaitingSuccessor, "batch finished, switch sent"),
    e(S::Draining, I::SnapshotWritten, S::Draining, "periodic snapshot written"),
    e(S::Draining, I::SnapshotFailed, S::Draining, "periodic snapshot failed"),
    e(S::Draining, I::TimerFired, S::Failed, "timeout"),
    e(S::Draining, I::Terminate, S::Draining, "SIGTERM remembered"),
    e(S::Draining, I::SuccessorAbort, S::Draining, "successor aborted"),
    e(S::Draining, I::SuccessorGone, S::Draining, "successor gone"),
    e(S::Draining, I::FreezeApplied, S::Draining, "freeze in last batch"),
    e(S::Draining, I::UnfreezeApplied, S::Draining, "unfreeze in last batch"),
    e(S::Draining, I::Fatal, S::Failed, "log write failed or epoch lost"),

    e(S::Persisting, I::SnapshotWritten, S::Persisting, "periodic snapshot written, final one next"),
    e(S::Persisting, I::SnapshotFailed, S::Persisting, "periodic snapshot failed, final one next"),
    e(S::Persisting, I::SnapshotWritten, S::AwaitingSuccessor, "handoff, snapshot or switch sent"),
    e(S::Persisting, I::SnapshotFailed, S::AwaitingSuccessor, "periodic snapshot failed, switch sent"),
    e(S::Persisting, I::SnapshotWritten, S::Exiting, "shutdown"),
    e(S::Persisting, I::SnapshotWritten, S::Running, "successor lost, resume"),
    e(S::Persisting, I::SnapshotWritten, S::Frozen, "successor lost, resume frozen"),
    e(S::Persisting, I::SnapshotFailed, S::Exiting, "shutdown, write failed"),
    e(S::Persisting, I::SnapshotFailed, S::Running, "handoff, write failed, resume"),
    e(S::Persisting, I::SnapshotFailed, S::Frozen, "handoff, write failed, resume frozen"),
    e(S::Persisting, I::TimerFired, S::Failed, "timeout"),
    e(S::Persisting, I::Terminate, S::Persisting, "SIGTERM remembered"),
    e(S::Persisting, I::SuccessorAbort, S::Persisting, "successor aborted"),
    e(S::Persisting, I::SuccessorGone, S::Persisting, "successor gone"),
    e(S::Persisting, I::Fatal, S::Failed, "log write failed or epoch lost"),

    e(S::AwaitingSuccessor, I::SuccessorTookOver, S::Exiting, "successor took over"),
    e(S::AwaitingSuccessor, I::SuccessorAbort, S::TakingOver, "resume"),
    e(S::AwaitingSuccessor, I::SuccessorGone, S::TakingOver, "resume"),
    e(S::AwaitingSuccessor, I::TimerFired, S::TakingOver, "resume"),
    e(S::AwaitingSuccessor, I::Terminate, S::AwaitingSuccessor, "SIGTERM remembered"),

    e(S::Exiting, I::ConnectionsClosed, S::Exited, "connections closed"),
    e(S::Exiting, I::ConnectionsClosed, S::Exiting, "closed, successor unheard"),
    e(S::Exiting, I::SuccessorTookOver, S::Exiting, "successor took over, closing"),
    e(S::Exiting, I::SuccessorTookOver, S::Exited, "successor took over"),
    e(S::Exiting, I::SuccessorGone, S::Exited, "successor gone"),
    e(S::Exiting, I::SuccessorGone, S::Exiting, "successor gone, closing"),
    e(S::Exiting, I::TimerFired, S::Exited, "timeout"),
];

#[must_use]
pub fn is_listed(transition: Transition) -> bool {
    TRANSITIONS
        .iter()
        .any(|edge| edge.transition() == transition)
}

impl Edge {
    #[must_use]
    pub fn transition(&self) -> Transition {
        Transition {
            from: self.from,
            input: self.input,
            to: self.to,
        }
    }
}
