//! What the lines the runtime and the server log tell of a start or a handoff.

use std::net::SocketAddr;

use pepa_lifecycle::Handover;
use pepa_primitives::Freeze;

/// A cold process owns the service.
pub const COLD_START_TOOK_OVER: &str = "before=TakingOver input=TakeoverSucceeded after=Running";
/// A successor owns the service. Only a successor sends `MAINPID=`; a
/// predecessor resuming after a failed handoff never logs this.
pub const SUCCESSOR_TOOK_OVER: &str = "before=NotifyingMainPid input=MainPidSent after=Running";
/// A successor owns the service but couldn't tell `systemd` it is the main
/// process, so it fails.
pub const MAIN_PID_UNSENT: &str = "before=NotifyingMainPid input=MainPidUnsent after=Failed";
/// [`SUCCESSOR_TOOK_OVER`] while frozen.
pub(crate) const SUCCESSOR_TOOK_OVER_FROZEN: &str =
    "before=NotifyingMainPid input=MainPidSent after=Frozen";
/// A process that stays the running owner wrote its periodic snapshot.
pub(crate) const RUNNING_SNAPSHOT_WRITTEN: &str =
    "before=Running input=SnapshotWritten after=Running";
/// The periodic snapshot of a frozen owner came due.
pub(crate) const FROZEN_SNAPSHOT_DUE: &str = "before=Frozen input=TimerFired after=Frozen";
/// [`RUNNING_SNAPSHOT_WRITTEN`] while frozen.
pub(crate) const FROZEN_SNAPSHOT_WRITTEN: &str = "before=Frozen input=SnapshotWritten after=Frozen";
/// A frozen owner applied an unfreeze change and is running again.
pub(crate) const UNFREEZE_APPLIED: &str = "before=Frozen input=UnfreezeApplied after=Running";
/// In a trial that crashes a process, a cold start after the crash takes over
/// as well as a successor does.
pub(crate) const CRASH_TRIAL_TOOK_OVER: [&str; 2] = [SUCCESSOR_TOOK_OVER, COLD_START_TOOK_OVER];

/// The line of a process that just became the owner of the store contains it.
pub(crate) const TAKEOVER_SUCCEEDED: &str = "input=TakeoverSucceeded";

pub(crate) const RESTORED_BY_LOG: &str =
    "before=Following input=PredecessorSwitchAt after=Restoring";
pub(crate) const RESTORED_BY_SNAPSHOT: &str =
    "before=Standby input=PredecessorSnapshotAt after=Restoring";

/// What the lines of a predecessor that kept the service, or took it back,
/// contain. Leaves out `before=Exiting input=SuccessorGone`, which an earlier
/// predecessor may log late.
pub(crate) const HANDOFF_FAILED: [[&str; 2]; 7] = [
    ["before=Running", "input=SuccessorGone"],
    ["before=Running", "input=SuccessorAbort"],
    ["before=Frozen", "input=SuccessorGone"],
    ["before=Frozen", "input=SuccessorAbort"],
    ["before=Persisting", "after=Running"],
    ["before=Persisting", "after=Frozen"],
    ["before=AwaitingSuccessor", "after=TakingOver"],
];

pub(crate) fn successor_took_over(freeze: Freeze) -> &'static str {
    match freeze {
        Freeze::Unfrozen => SUCCESSOR_TOOK_OVER,
        Freeze::Frozen => SUCCESSOR_TOOK_OVER_FROZEN,
    }
}

pub(crate) fn handoff_failed(line: &str) -> bool {
    HANDOFF_FAILED
        .iter()
        .any(|texts| texts.iter().all(|text| line.contains(text)))
}

/// Whether `line` says a process couldn't send `READY=1`. One sent but not
/// confirmed in time still comes.
pub(crate) fn ready_unsent(line: &str) -> bool {
    ["notifying systemd", "not sent:", "notice=Ready"]
        .iter()
        .all(|text| line.contains(text))
}

/// How the successor that logged `line` got its state, if it tells.
pub(crate) fn restored_by(line: &str) -> Option<Handover> {
    if line.contains(RESTORED_BY_LOG) {
        Some(Handover::Log)
    } else if line.contains(RESTORED_BY_SNAPSHOT) {
        Some(Handover::Snapshot)
    } else {
        None
    }
}

pub(crate) fn parse_bound_listener(line: &str) -> Option<SocketAddr> {
    let (_, rest) = line.split_once("bound the listener")?;
    rest.split_whitespace()
        .find_map(|field| field.strip_prefix("address="))?
        .parse()
        .ok()
}
