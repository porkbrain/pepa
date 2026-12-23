use std::time::Duration;

use crate::{
    Claim, Epoch, ExitCode, FromPredecessor, FromSuccessor, RoomHandover, Seq, SnapshotHash,
    TimerId, TimerKind,
};
#[cfg(doc)]
use crate::{Fatal, Input};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Intake {
    Accept,
    RejectFrozen,
    RejectRetry,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SystemdNotify {
    Ready,
    Reloading,
    Stopping,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientNotice {
    Draining,
    Resumed,
}

/// Why connections close, so clients know whether to reconnect at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseReason {
    /// A successor owns the service, or most likely does.
    Handoff,
    Shutdown,
}

/// Performed in order. The step effects reply with the [`Input`] named.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    /// [`Input::ConfigLoaded`]
    LoadConfig,
    /// [`Input::Prepared`], or [`Input::PreparedToCatchUp`] for a successor
    /// that may catch up from the log.
    Prepare,
    /// [`Input::Restored`]
    RestoreLatest,
    /// [`Input::Restored`]
    RestoreSnapshot(Seq),
    /// Restores the latest snapshot without loading the tail in one
    /// transaction, replays bounded batches up to the store head, and pauses.
    /// [`Input::CaughtUp`] or [`Input::FollowFailed`].
    CatchUp,
    /// Replays bounded batches strictly up to `seq`, hashes the encoded state,
    /// and compares with `sha256`. [`Input::FingerprintMatched`] or
    /// [`Input::FollowFailed`].
    CheckFingerprint {
        seq: Seq,
        sha256: SnapshotHash,
    },
    /// Continuously polls and replays newly logged entries in bounded batches
    /// while the predecessor drains, until [`Effect::ReplayTo`] or
    /// [`Effect::DropFollowed`].
    FollowLog,
    /// Stops any active follow polling and drops the followed state in memory.
    DropFollowed,
    /// Replays the log after the restored state up to and including this
    /// entry. [`Input::Restored`], whose snapshot is the one first restored.
    ReplayTo(Seq),
    /// Moves the epoch to `claim.epoch.next()` if the store's epoch and log
    /// head match `claim`. [`Input::TakeoverSucceeded`],
    /// [`Input::TakeoverConflict`], or [`Input::StepFailed`] when the outcome
    /// is unknown, also after a timeout.
    TakeOver(Claim),
    /// Replies [`Input::SimulationStopped`] with the log head once the
    /// current batch and all its log writes are done, immediately if the
    /// simulation isn't running.
    StopSimulation,
    /// The simulation writes with `epoch`, installing any `rooms` handed over
    /// by a predecessor or unpausing still-held rooms when `rooms` is `None`.
    StartSimulation {
        epoch: Epoch,
        rooms: Option<RoomHandover>,
    },
    /// [`Input::SnapshotWritten`], [`Input::SnapshotFailed`], or
    /// [`Input::Fatal`] with [`Fatal::EpochLost`] when the epoch has moved
    /// past this one. A snapshot ahead of the log means memory is ahead of
    /// it, so the runtime aborts the process instead of replying.
    WriteSnapshot(Epoch),
    /// Writes an early periodic snapshot if the current head is past the last
    /// persisted snapshot, and hashes the encoded state either way. Replies
    /// [`Input::SnapshotWritten`] with `sha256` populated,
    /// [`Input::SnapshotFailed`], or [`Input::Fatal`] with
    /// [`Fatal::EpochLost`].
    WriteFingerprint(Epoch),
    SetIntake(Intake),
    StartAccepting,
    StopAccepting,
    /// Drops any earlier successor's connection first, so its events cannot
    /// reach the new one.
    SpawnSuccessor,
    KillSuccessor,
    SendPredecessor(FromSuccessor),
    SendSuccessor(FromPredecessor),
    /// Sent in order, each waiting for systemd (`sd_notify_barrier`) before
    /// the next notification, a successor spawn, [`FromSuccessor::TookOver`] or
    /// exit.
    Systemd(SystemdNotify),
    /// `MAINPID=`, waited for (`sd_notify_barrier`) before replying so it
    /// lands before the predecessor can exit. [`Input::MainPidSent`] or
    /// [`Input::MainPidUnsent`].
    NotifyMainPid,
    NotifyClients(ClientNotice),
    /// [`Input::ConnectionsClosed`]
    CloseConnections(CloseReason),
    /// [`Input::TimerFired`] with `id`.
    StartTimer {
        id: TimerId,
        kind: TimerKind,
        after: Duration,
    },
    Exit(ExitCode),
}
