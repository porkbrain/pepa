use pepa_lifecycle::{Edge, Handover, InputKind, Mode, StateKind, TRANSITIONS};
use pepa_primitives::{ChangeSeq, Freeze};
use pepa_runtime::crash::CrashPoint;

use crate::change_feed::{ChangeFeed, SentChanges};
use crate::log::LogCursor;
use crate::transitions::{
    FROZEN_SNAPSHOT_DUE, FROZEN_SNAPSHOT_WRITTEN, RUNNING_SNAPSHOT_WRITTEN,
    SUCCESSOR_TOOK_OVER_FROZEN, UNFREEZE_APPLIED,
};
use crate::unit::{MainExit, Unit};

/// An edge of the lifecycle, in a process of one mode, for a unit to crash
/// right after.
#[derive(Debug, Clone, Copy)]
pub struct CrashTrial {
    pub at: CrashPoint,
    /// How the trial's successors must take the service over for one of its
    /// processes to take the edge.
    pub handover: Handover,
    /// Why [`run_recovery_scenario`] can't take the edge; `None` where it must.
    pub unreached: Option<&'static str>,
}

impl CrashTrial {
    /// `<role>::<from>::<input>::<to>`, unique among [`crash_trials`].
    #[must_use]
    pub fn name(&self) -> String {
        self.at.to_string().replace('/', "::")
    }
}

/// Every edge of the lifecycle in a cold process, then in a successor. Edges a
/// real process can't take without fault injection or controlled timing say
/// why; a trial of any other must fire.
#[must_use]
pub fn crash_trials() -> Vec<CrashTrial> {
    TRANSITIONS
        .iter()
        .flat_map(|edge| {
            [Mode::ColdStart, Mode::Successor].map(|mode| CrashTrial {
                at: CrashPoint {
                    mode,
                    transition: edge.transition(),
                },
                handover: handover_taking(edge),
                unreached: unreached(mode, edge),
            })
        })
        .collect()
}

fn handover_taking(edge: &Edge) -> Handover {
    use InputKind as I;
    use StateKind as S;
    match (edge.from, edge.input, edge.to) {
        (S::Standby, ..)
        | (_, _, S::Standby)
        | (_, I::PredecessorSnapshotAt | I::SuccessorReady, _)
        | (S::Persisting, I::SnapshotWritten, S::AwaitingSuccessor) => Handover::Snapshot,
        _ => Handover::Log,
    }
}

fn unreached(mode: Mode, edge: &Edge) -> Option<&'static str> {
    use InputKind as I;
    use StateKind as S;
    Some(match (mode, edge.from, edge.input, edge.to) {
        (_, _, I::StepFailed | I::SnapshotFailed | I::Fatal | I::TakeoverConflict, _) => {
            "needs a store fault"
        }
        (_, S::Following, I::FollowFailed, S::Standby) => "needs a follow fault or mismatch",
        (_, S::Restoring, I::Restored, S::Failed) => "needs an inconsistent handoff",
        (_, S::Exiting, I::ConnectionsClosed, S::Exiting)
        | (_, S::Exiting | S::TakingOver, I::SuccessorTookOver, _) => {
            "needs a resume that loses the takeover"
        }
        (_, from, I::TimerFired, _) if !matches!(from, S::Running | S::Frozen) => "needs a timeout",
        (_, S::Draining, I::FreezeApplied | I::UnfreezeApplied, _) => {
            "needs a freeze in the last batch"
        }
        (_, from @ (S::Draining | S::Persisting), I::SnapshotWritten, to) if from == to => {
            "needs a periodic snapshot at a chosen moment"
        }
        (Mode::ColdStart, _, _, S::Standby | S::Following | S::NotifyingMainPid)
        | (Mode::ColdStart, S::Standby | S::Following | S::NotifyingMainPid, _, _)
        | (
            Mode::ColdStart,
            _,
            I::PredecessorAbort | I::PredecessorGone | I::PreparedToCatchUp,
            _,
        ) => "a cold process has no predecessor",
        (Mode::Successor, S::Preparing, I::Prepared, S::Restoring) => {
            "a successor restores its predecessor's snapshot"
        }
        (_, from, I::Terminate, _) if !matches!(from, S::Running | S::Frozen) => {
            "needs SIGTERM at a chosen moment"
        }
        (_, S::TakingOver, I::TakeoverSucceeded, S::Draining)
        | (_, S::NotifyingMainPid, I::MainPidSent, S::Draining) => {
            "needs SIGTERM at a chosen moment"
        }
        (_, S::NotifyingMainPid, I::MainPidUnsent, S::Failed) => {
            "needs systemd gone during the reload"
        }
        (Mode::Successor, S::TakingOver, I::TakeoverSucceeded, S::Running | S::Frozen) => {
            "a successor reaches it only by resuming after a failed handoff"
        }
        (
            _,
            _,
            I::PredecessorAbort | I::PredecessorGone | I::SuccessorAbort | I::SuccessorGone,
            _,
        )
        | (_, S::Persisting, I::SnapshotWritten, S::Running | S::Frozen) => {
            "needs the other process to fail first"
        }
        _ => return None,
    })
}

/// The service a [`run_recovery_scenario`] runs, as its clients and its source
/// of changes see it.
pub trait RecoveringService {
    type Change;

    fn feed(&self) -> &ChangeFeed<Self::Change>;

    /// The change that leaves the service `freeze`.
    fn change_to(&self, freeze: Freeze) -> Self::Change;

    /// Whether the service acknowledged one yet of each thing the caller checks
    /// afterwards that none was lost: a command at least. An acknowledgement
    /// rings the unit's wake.
    fn acknowledged_any(&self) -> bool;

    /// Checks a cold process that owns the service before any handoff, in a
    /// unit without a crash point.
    ///
    /// # Errors
    ///
    /// If anything is wrong with it.
    fn check_cold_start(&self, unit: &mut Unit) -> Result<(), String>;

    /// Checks a successor that just took the service over, while its
    /// predecessor may still be exiting, in a unit without a crash point.
    ///
    /// # Errors
    ///
    /// If anything is wrong with it.
    fn check_successor(&self, unit: &mut Unit) -> Result<(), String>;
}

/// Freezes and unfreezes `service` around stops and handoffs, so that cold
/// processes and successors both take every edge [`crash_trials`] says is
/// reached. Once the unit's crash point has fired, a clean start and stop must
/// still work. Returns the changes the service applied, which its log must
/// hold.
///
/// The caller keeps clients sending commands meanwhile, and checks afterwards
/// that none acknowledged was lost.
///
/// # Errors
///
/// If the crash point never fires, a wait or a check fails, or, in a unit
/// without a crash point, a stop fails or the unit restarts.
pub fn run_recovery_scenario<Service: RecoveringService>(
    unit: &mut Unit,
    service: &Service,
) -> Result<Vec<ChangeSeq>, String> {
    let mut run = Scenario {
        unit,
        service,
        applied: Vec::new(),
    };
    match run.every_phase() {
        Ok(()) if run.unit.has_crash_point() => {
            return Err("the crash point never fired".to_owned());
        }
        Ok(()) | Err(Interruption::Crashed) => {}
        Err(Interruption::Failed(message)) => return Err(message),
    }
    run.unit.start()?;
    run.unit.wait_ready()?;
    if run.unit.stop()? == MainExit::Failure {
        return Err("the last stop failed".to_owned());
    }
    if !run.unit.has_crash_point() && run.unit.restarts().get() != 0 {
        return Err(format!("restarted {} times", run.unit.restarts().get()));
    }
    Ok(run.applied)
}

struct Scenario<'a, Service> {
    unit: &'a mut Unit,
    service: &'a Service,
    applied: Vec<ChangeSeq>,
}

/// Why the rest of the scenario is skipped.
#[derive(Debug)]
enum Interruption {
    /// The crash point fired, and the unit is stopped, for the clean start and
    /// stop that end the scenario.
    Crashed,
    Failed(String),
}

impl From<String> for Interruption {
    fn from(message: String) -> Self {
        Self::Failed(message)
    }
}

impl<Service: RecoveringService> Scenario<'_, Service> {
    fn every_phase(&mut self) -> Result<(), Interruption> {
        self.cold_start_and_freeze()?;
        self.frozen_reloads()?;
        self.running_reloads()?;
        self.start()?;
        self.stop()
    }

    fn start(&mut self) -> Result<(), Interruption> {
        self.unit.start()?;
        self.unit.wait_ready()?;
        Ok(())
    }

    /// Stops the unit, cleanly unless it has a crash point.
    fn stop(&mut self) -> Result<(), Interruption> {
        let exit = self.unit.stop()?;
        if self.unit.crashed() {
            return Err(Interruption::Crashed);
        }
        if exit == MainExit::Failure && !self.unit.has_crash_point() {
            return Err("a stop failed".to_owned().into());
        }
        Ok(())
    }

    fn stop_if_crashed(&mut self) -> Result<(), Interruption> {
        if self.unit.crashed() {
            self.stop()?;
        }
        Ok(())
    }

    fn change(&mut self, freeze: Freeze) -> Result<(), Interruption> {
        let feed = self.service.feed();
        let sent: SentChanges = feed.send([self.service.change_to(freeze)], Some(freeze));
        self.applied.push(
            self.unit
                .wait_for("the change applied", |_| feed.applied(sent))?,
        );
        self.stop_if_crashed()
    }

    /// Reloads. Without a crash point the successor must take over, `freeze` as
    /// the service was; a crash may leave that to a restart.
    fn reload(&mut self, freeze: Freeze) -> Result<(), Interruption> {
        if self.unit.has_crash_point() {
            self.unit.reload()?;
        } else {
            self.unit.hand_off(freeze)?;
            self.service.check_successor(self.unit)?;
        }
        Ok(())
    }

    fn cold_start_and_freeze(&mut self) -> Result<(), Interruption> {
        self.start()?;
        if !self.unit.has_crash_point() {
            self.service.check_cold_start(self.unit)?;
        }
        // The scenario freezes the service soon, which could otherwise leave a
        // fast run no unfrozen moment for a command.
        let service = self.service;
        self.unit
            .wait_for("one of each thing sent acknowledged", |_| {
                Ok(service.acknowledged_any().then_some(()))
            })?;
        self.stop_if_crashed()?;
        // Only here does a cold process stay running until a periodic snapshot:
        // later ones restore frozen, hand off or stop first. Without waiting, a
        // slow snapshot lets the freeze come first.
        self.unit
            .wait_for_logs_unless_crashed(LogCursor::START, &[RUNNING_SNAPSHOT_WRITTEN])?;
        self.stop_if_crashed()?;
        let seen = self.unit.log_cursor();
        self.change(Freeze::Frozen)?;
        // Only here is a cold process frozen with something new to snapshot:
        // later cold starts restore a snapshot that holds everything. Without
        // waiting, the stop often comes before the periodic snapshot.
        self.unit
            .wait_for_logs_unless_crashed(seen, &[FROZEN_SNAPSHOT_WRITTEN])?;
        // That one may have come due before the freeze.
        self.unit
            .wait_for_logs_unless_crashed(seen, &[FROZEN_SNAPSHOT_DUE])?;
        self.stop()
    }

    fn frozen_reloads(&mut self) -> Result<(), Interruption> {
        self.start()?;
        self.stop_if_crashed()?;
        self.reload(Freeze::Frozen)?;
        // The log lags behind the service, so from its end so far this line
        // could still come, and pass for the next successor's.
        let took_over = self
            .unit
            .wait_for_logs_unless_crashed(LogCursor::START, &[SUCCESSOR_TOOK_OVER_FROZEN])?;
        self.stop_if_crashed()?;
        self.change(Freeze::Unfrozen)?;
        self.change(Freeze::Frozen)?;
        self.reload(Freeze::Frozen)?;
        // Only here is a successor frozen; without waiting, the stop may come
        // before its periodic snapshot. A successor that crashed before taking
        // over never writes one.
        self.unit.wait_for_logs_unless_crashed(
            took_over,
            &[SUCCESSOR_TOOK_OVER_FROZEN, FROZEN_SNAPSHOT_WRITTEN],
        )?;
        self.stop()?;
        if !self.unit.has_crash_point() {
            self.unit.check_unscraped()?;
        }
        Ok(())
    }

    fn running_reloads(&mut self) -> Result<(), Interruption> {
        let before_start = self.unit.log_cursor();
        self.start()?;
        self.stop_if_crashed()?;
        self.change(Freeze::Unfrozen)?;
        let seen = self
            .unit
            .wait_for_logs_unless_crashed(before_start, &[UNFREEZE_APPLIED])?;
        self.reload(Freeze::Unfrozen)?;
        let seen = self.unit.wait_for_crash_trial_takeover(seen)?;
        self.stop_if_crashed()?;
        self.reload(Freeze::Unfrozen)?;
        // Once the newest successor took over, it alone runs the service, at
        // least until it has written its first periodic snapshot.
        let seen = self.unit.wait_for_crash_trial_takeover(seen)?;
        self.stop_if_crashed()?;
        self.unit
            .wait_for_logs_unless_crashed(seen, &[RUNNING_SNAPSHOT_WRITTEN])?;
        self.stop()
    }
}
