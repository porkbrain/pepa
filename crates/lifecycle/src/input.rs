use crate::{
    Claim, Epoch, FailReason, FallbackReason, Freeze, RoomHandover, Seq, Settings, SnapshotHash,
    TimerId,
};

/// Whether a failed boot step may succeed on restart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepFailure {
    Transient,
    /// A deterministic store or restore failure that will repeat on every
    /// restart.
    Permanent,
}

/// Why catching up from the log or checking the snapshot fingerprint failed
/// before [`FromSuccessor::ReadyToSwitch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FollowError {
    FingerprintMismatch,
    ReplayFailed,
    FellBehind,
}

impl From<FollowError> for FallbackReason {
    fn from(error: FollowError) -> Self {
        match error {
            FollowError::FingerprintMismatch => Self::FingerprintMismatch,
            FollowError::ReplayFailed => Self::ReplayFailed,
            FollowError::FellBehind => Self::FellBehind,
        }
    }
}

/// Memory may be ahead of the log, so nothing may be written afterwards.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fatal {
    /// Always this, never [`Input::StepFailed`], when a command log write
    /// fails.
    LogWriteFailed,
    EpochLost,
}

impl From<Fatal> for FailReason {
    fn from(fatal: Fatal) -> Self {
        match fatal {
            Fatal::LogWriteFailed => Self::LogWriteFailed,
            Fatal::EpochLost => Self::EpochLost,
        }
    }
}

/// What a predecessor tells its successor in a handoff.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FromPredecessor {
    SnapshotAt {
        claim: Claim,
        rooms: Option<RoomHandover>,
    },
    /// Early periodic snapshot position and SHA-256 digest for the successor's
    /// pre-switch equivalence check.
    Fingerprint {
        seq: Seq,
        sha256: SnapshotHash,
    },
    /// Drained at this log head, without a snapshot, for a successor that
    /// caught up to replay up to.
    SwitchAt {
        claim: Claim,
        rooms: Option<RoomHandover>,
    },
    Abort,
}

/// What a successor tells its predecessor in a handoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FromSuccessor {
    /// Waits for a snapshot.
    Ready,
    /// Caught up to the store head and asks for an early periodic snapshot's
    /// [`FromPredecessor::Fingerprint`].
    AskFingerprint,
    /// Verified its snapshot fingerprint against the predecessor's, and waits
    /// for the head to replay up to.
    ReadyToSwitch,
    TookOver,
    Abort,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerEvent<M> {
    Message(M),
    /// The peer's process exited or the connection dropped.
    Gone,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Restored {
    pub snapshot: Seq,
    pub epoch: Epoch,
    pub freeze: Freeze,
    /// After replaying the log past the snapshot.
    pub log_head: Seq,
}

impl Restored {
    #[must_use]
    pub(crate) fn claim(&self) -> Claim {
        Claim {
            epoch: self.epoch,
            log_head: self.log_head,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Input {
    ConfigLoaded(Settings),
    Prepared,
    /// Prepared, and the predecessor judges the log by the same rules, so a
    /// successor may catch up from the log while the predecessor runs.
    PreparedToCatchUp,
    /// Restored the latest snapshot, replayed bounded log batches up to the
    /// store head, and paused before asking for a fingerprint.
    CaughtUp,
    /// Replayed up to the predecessor's fingerprint [`Seq`] and matched its
    /// SHA-256 digest.
    FingerprintMatched,
    /// Catching up or checking the fingerprint failed before
    /// [`FromSuccessor::ReadyToSwitch`].
    FollowFailed(FollowError),
    Restored(Restored),
    TakeoverSucceeded,
    TakeoverConflict,
    /// Also when systemd didn't confirm it in time: systemd processes
    /// notifications before the exits of the unit's processes.
    MainPidSent,
    MainPidUnsent,
    /// Drained at `head`, with any paused running rooms encoded for a pending
    /// successor.
    SimulationStopped {
        head: Seq,
        rooms: Option<RoomHandover>,
    },
    SnapshotWritten {
        seq: Seq,
        sha256: Option<SnapshotHash>,
    },
    /// The runtime logs why.
    SnapshotFailed,
    ConnectionsClosed,
    /// The step the current state waits for failed; the runtime logs why.
    StepFailed(StepFailure),
    Terminate,
    HandoffRequested,
    FreezeApplied,
    UnfreezeApplied,
    Fatal(Fatal),
    Predecessor(PeerEvent<FromPredecessor>),
    Successor(PeerEvent<FromSuccessor>),
    TimerFired(TimerId),
}

impl Input {
    #[must_use]
    pub fn kind(&self) -> InputKind {
        use PeerEvent::{Gone, Message};
        match self {
            Self::ConfigLoaded(_) => InputKind::ConfigLoaded,
            Self::Prepared => InputKind::Prepared,
            Self::PreparedToCatchUp => InputKind::PreparedToCatchUp,
            Self::CaughtUp => InputKind::CaughtUp,
            Self::FingerprintMatched => InputKind::FingerprintMatched,
            Self::FollowFailed(_) => InputKind::FollowFailed,
            Self::Restored(_) => InputKind::Restored,
            Self::TakeoverSucceeded => InputKind::TakeoverSucceeded,
            Self::TakeoverConflict => InputKind::TakeoverConflict,
            Self::MainPidSent => InputKind::MainPidSent,
            Self::MainPidUnsent => InputKind::MainPidUnsent,
            Self::SimulationStopped { .. } => InputKind::SimulationStopped,
            Self::SnapshotWritten { .. } => InputKind::SnapshotWritten,
            Self::SnapshotFailed => InputKind::SnapshotFailed,
            Self::ConnectionsClosed => InputKind::ConnectionsClosed,
            Self::StepFailed(_) => InputKind::StepFailed,
            Self::Terminate => InputKind::Terminate,
            Self::HandoffRequested => InputKind::HandoffRequested,
            Self::FreezeApplied => InputKind::FreezeApplied,
            Self::UnfreezeApplied => InputKind::UnfreezeApplied,
            Self::Fatal(_) => InputKind::Fatal,
            Self::Predecessor(Message(FromPredecessor::SnapshotAt { .. })) => {
                InputKind::PredecessorSnapshotAt
            }
            Self::Predecessor(Message(FromPredecessor::Fingerprint { .. })) => {
                InputKind::PredecessorFingerprint
            }
            Self::Predecessor(Message(FromPredecessor::SwitchAt { .. })) => {
                InputKind::PredecessorSwitchAt
            }
            Self::Predecessor(Message(FromPredecessor::Abort)) => InputKind::PredecessorAbort,
            Self::Predecessor(Gone) => InputKind::PredecessorGone,
            Self::Successor(Message(FromSuccessor::Ready)) => InputKind::SuccessorReady,
            Self::Successor(Message(FromSuccessor::AskFingerprint)) => {
                InputKind::SuccessorAskFingerprint
            }
            Self::Successor(Message(FromSuccessor::ReadyToSwitch)) => {
                InputKind::SuccessorReadyToSwitch
            }
            Self::Successor(Message(FromSuccessor::TookOver)) => InputKind::SuccessorTookOver,
            Self::Successor(Message(FromSuccessor::Abort)) => InputKind::SuccessorAbort,
            Self::Successor(Gone) => InputKind::SuccessorGone,
            Self::TimerFired(_) => InputKind::TimerFired,
        }
    }
}

pepa_primitives::kinds! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub enum InputKind {
        ConfigLoaded,
        Prepared,
        PreparedToCatchUp,
        CaughtUp,
        FingerprintMatched,
        FollowFailed,
        Restored,
        TakeoverSucceeded,
        TakeoverConflict,
        MainPidSent,
        MainPidUnsent,
        SimulationStopped,
        SnapshotWritten,
        SnapshotFailed,
        ConnectionsClosed,
        StepFailed,
        Terminate,
        HandoffRequested,
        FreezeApplied,
        UnfreezeApplied,
        Fatal,
        PredecessorSnapshotAt,
        PredecessorFingerprint,
        PredecessorSwitchAt,
        PredecessorAbort,
        PredecessorGone,
        SuccessorReady,
        SuccessorAskFingerprint,
        SuccessorReadyToSwitch,
        SuccessorTookOver,
        SuccessorAbort,
        SuccessorGone,
        TimerFired,
    }
}
