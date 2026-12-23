use crate::{Claim, Epoch, Freeze, InputKind, Mode, RoomHandover, Seq, TimerId};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LifecycleState {
    Starting {
        mode: Mode,
    },
    Preparing {
        mode: Mode,
    },
    Standby {
        timer: TimerId,
    },
    /// A successor catching up from the log, checking its snapshot fingerprint,
    /// and following new entries until the predecessor switches.
    Following {
        timer: TimerId,
        stage: FollowStage,
    },
    Restoring {
        source: RestoreSource,
    },
    TakingOver {
        origin: TakeoverOrigin,
        claim: Claim,
        freeze: Freeze,
        sigterm: Sigterm,
    },
    /// A successor that won the takeover, until systemd knows it is the main
    /// process.
    NotifyingMainPid {
        epoch: Epoch,
        freeze: Freeze,
        rooms: Option<RoomHandover>,
        sigterm: Sigterm,
    },
    Running(Owner),
    Frozen(Owner),
    Draining(Drain),
    Persisting(Drain),
    AwaitingSuccessor {
        claim: Claim,
        freeze: Freeze,
        sigterm: Sigterm,
        timer: TimerId,
    },
    Exiting {
        timer: TimerId,
        wait: ExitWait,
    },
    Exited {
        code: ExitCode,
    },
    Failed {
        reason: FailReason,
    },
}

impl LifecycleState {
    #[must_use]
    pub fn kind(&self) -> StateKind {
        match self {
            Self::Starting { .. } => StateKind::Starting,
            Self::Preparing { .. } => StateKind::Preparing,
            Self::Standby { .. } => StateKind::Standby,
            Self::Following { .. } => StateKind::Following,
            Self::Restoring { .. } => StateKind::Restoring,
            Self::TakingOver { .. } => StateKind::TakingOver,
            Self::NotifyingMainPid { .. } => StateKind::NotifyingMainPid,
            Self::Running(_) => StateKind::Running,
            Self::Frozen(_) => StateKind::Frozen,
            Self::Draining(_) => StateKind::Draining,
            Self::Persisting(_) => StateKind::Persisting,
            Self::AwaitingSuccessor { .. } => StateKind::AwaitingSuccessor,
            Self::Exiting { .. } => StateKind::Exiting,
            Self::Exited { .. } => StateKind::Exited,
            Self::Failed { .. } => StateKind::Failed,
        }
    }

    /// The epoch this process owns, in the states where it may write.
    #[must_use]
    pub fn writer_epoch(&self) -> Option<Epoch> {
        match self {
            Self::Running(owner) | Self::Frozen(owner) => Some(owner.epoch),
            Self::Draining(drain) | Self::Persisting(drain) => Some(drain.epoch),
            _ => None,
        }
    }

    /// Whether the state in memory is frozen, once it has been restored.
    #[must_use]
    pub fn freeze(&self) -> Option<Freeze> {
        match self {
            Self::TakingOver { freeze, .. }
            | Self::NotifyingMainPid { freeze, .. }
            | Self::AwaitingSuccessor { freeze, .. } => Some(*freeze),
            Self::Running(_) => Some(Freeze::Unfrozen),
            Self::Frozen(_) => Some(Freeze::Frozen),
            Self::Draining(drain) | Self::Persisting(drain) => Some(drain.freeze),
            _ => None,
        }
    }
}

/// A step that changed the state or had effects.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Transition {
    pub from: StateKind,
    pub input: InputKind,
    pub to: StateKind,
}

pepa_primitives::kinds! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub enum StateKind {
        Starting,
        Preparing,
        Standby,
        Following,
        Restoring,
        TakingOver,
        NotifyingMainPid,
        Running,
        Frozen,
        Draining,
        Persisting,
        AwaitingSuccessor,
        Exiting,
        Exited,
        Failed,
    }
}

/// Where a log-following successor stands before [`RestoreSource::Switch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FollowStage {
    /// Restoring the latest snapshot and replaying bounded batches up to the
    /// store head.
    CatchingUp,
    /// Paused at the caught-up head until the predecessor sends its early
    /// periodic snapshot fingerprint.
    AwaitingFingerprint,
    /// Replaying up to the fingerprint's [`Seq`] and hashing the encoding.
    CheckingFingerprint,
    /// Fingerprint matched and [`crate::FromSuccessor::ReadyToSwitch`] sent;
    /// following newly logged entries while the predecessor drains.
    ReadyToSwitch,
}

/// Why a log-following successor dropped its followed state and fell back to a
/// full snapshot handover.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FallbackReason {
    FingerprintMismatch,
    ReplayFailed,
    FellBehind,
    FollowTimeout,
}

impl FallbackReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FingerprintMismatch => "fingerprint_mismatch",
            Self::ReplayFailed => "replay_failed",
            Self::FellBehind => "fell_behind",
            Self::FollowTimeout => "follow_timeout",
        }
    }
}

impl std::fmt::Display for FallbackReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestoreSource {
    /// The latest snapshot plus the command log tail.
    Latest,
    /// Exactly the predecessor's snapshot, with an empty tail.
    Handoff {
        claim: Claim,
        rooms: Option<RoomHandover>,
    },
    /// The log after the service caught up, to the predecessor's last entry.
    Switch {
        claim: Claim,
        rooms: Option<RoomHandover>,
    },
}

impl RestoreSource {
    #[must_use]
    pub(crate) const fn mode(&self) -> Mode {
        match self {
            Self::Latest => Mode::ColdStart,
            Self::Handoff { .. } | Self::Switch { .. } => Mode::Successor,
        }
    }

    #[must_use]
    pub(crate) fn into_origin(self) -> TakeoverOrigin {
        match self {
            Self::Latest => TakeoverOrigin::ColdStart,
            Self::Handoff { rooms, .. } | Self::Switch { rooms, .. } => {
                TakeoverOrigin::Successor(rooms)
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TakeoverOrigin {
    ColdStart,
    Successor(Option<RoomHandover>),
    Resume(HeardFromSuccessor),
}

impl TakeoverOrigin {
    #[must_use]
    pub(crate) const fn boot_mode(&self) -> Option<Mode> {
        match self {
            Self::ColdStart => Some(Mode::ColdStart),
            Self::Successor(_) => Some(Mode::Successor),
            Self::Resume(_) => None,
        }
    }
}

/// What this process heard from the successor while its resume takeover was
/// pending.
/// Once it took over, the takeover can only conflict.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeardFromSuccessor {
    Nothing,
    TookOver,
    Gone,
}

/// Whether SIGTERM arrived, so the process exits once it may, instead of
/// resuming or running on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sigterm {
    NotReceived,
    Received,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Owner {
    pub epoch: Epoch,
    pub successor: Successor,
    pub snapshot: Periodic,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Successor {
    Absent,
    /// Until it reports ready or the timer runs out.
    Starting(TimerId),
}

/// The periodic snapshot. At most one snapshot write is in flight.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Periodic {
    /// Until this timer asks for the next one.
    Waiting(TimerId),
    Writing,
    /// A periodic write was already in flight when the successor asked for a
    /// fingerprint, so a fresh fingerprint snapshot starts once it finishes.
    WritingBeforeFingerprint,
    /// Writing an early periodic snapshot to answer the successor's
    /// fingerprint request.
    Fingerprinting,
}

impl Periodic {
    #[must_use]
    pub(crate) fn write(self) -> PeriodicWrite {
        match self {
            Self::Waiting(_) => PeriodicWrite::Idle,
            Self::Writing | Self::WritingBeforeFingerprint | Self::Fingerprinting => {
                PeriodicWrite::InFlight
            }
        }
    }

    #[must_use]
    pub(crate) fn without_successor(self) -> Self {
        match self {
            Self::Waiting(timer) => Self::Waiting(timer),
            Self::Writing | Self::WritingBeforeFingerprint | Self::Fingerprinting => Self::Writing,
        }
    }
}

/// Periodic snapshot state while draining, when no new periodic write starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PeriodicWrite {
    Idle,
    /// The final snapshot is asked for only once it is done.
    InFlight,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Drain {
    pub(crate) epoch: Epoch,
    pub(crate) freeze: Freeze,
    pub plan: DrainPlan,
    pub timer: TimerId,
    pub(crate) periodic: PeriodicWrite,
    /// The log head once the simulation stopped, which a switch waiting for
    /// the periodic snapshot hands the successor.
    pub(crate) stopped_at: Option<Seq>,
    /// Paused running rooms captured when the simulation stopped, handed to a
    /// pending successor over the peer socket without touching snapshots.
    pub(crate) rooms: Option<RoomHandover>,
}

/// What happens once the snapshot is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DrainPlan {
    pub handoff: Handoff,
    pub(crate) sigterm: Sigterm,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Handoff {
    None,
    /// A ready successor waits.
    Pending(Handover),
}

/// How the service passes to a successor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Handover {
    /// Through a final snapshot, written once the predecessor drained.
    Snapshot,
    /// Through the log: the successor replays what was logged since it
    /// caught up, up to the head the predecessor drained at.
    Log,
}

/// What an exiting process still waits for, before its exit timer runs out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitWait {
    Connections(ExitCode),
    /// The successor that won a takeover this process lost, which must tell
    /// systemd it is the main process before this one exits.
    Successor,
    ConnectionsAndSuccessor,
}

impl ExitWait {
    /// A successor that never said it took over leaves the epoch moved
    /// without a main process, so systemd should restart the unit.
    #[must_use]
    pub fn timeout_code(self) -> ExitCode {
        match self {
            Self::Connections(code) => code,
            Self::Successor | Self::ConnectionsAndSuccessor => ExitCode::Failure,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ExitCode {
    Success,
    Failure,
    /// A deterministic failure that will repeat on every restart, listed in
    /// systemd's `RestartPreventExitStatus=`.
    Unrecoverable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailReason {
    Config,
    Preparation,
    /// Opening the store failed deterministically (e.g. a newer schema).
    IncompatibleStore,
    PredecessorAborted,
    PredecessorGone,
    StandbyTimeout,
    Restore,
    /// Restoring the snapshot or replaying its tail failed deterministically.
    UnrecoverableRestore,
    /// The restored snapshot doesn't match what the predecessor announced.
    InconsistentHandoff,
    /// The takeover's outcome is unknown.
    TakeoverFailed,
    TakeoverConflict,
    /// Saying it took over would let the predecessor, still the main
    /// process, exit zero, and systemd stop the unit with this process in it.
    MainPidUnsent,
    Terminated,
    LogWriteFailed,
    EpochLost,
    DrainTimeout,
    PersistTimeout,
}

impl FailReason {
    #[must_use]
    pub(crate) fn exit_code(self) -> ExitCode {
        match self {
            Self::Terminated => ExitCode::Success,
            Self::IncompatibleStore | Self::UnrecoverableRestore => ExitCode::Unrecoverable,
            _ => ExitCode::Failure,
        }
    }
}
