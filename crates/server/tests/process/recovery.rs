//! `Counter` crashed right after every edge of the lifecycle the recovery
//! scenario reaches, one at a time, with clients sending commands and outside
//! changes freezing it, and a handoff whose successor can't tell `systemd` it
//! is the main process.

use std::cell::Cell;

use libtest_mimic::{Failed, Trial};
use pepa_example_counter::CounterChange;
use pepa_lifecycle::{Handover, InputKind};
use pepa_primitives::{CallerId, Freeze};
use pepa_process_harness::{
    COLD_START_TOOK_OVER, ChangeFeed, LogCursor, MAIN_PID_UNSENT, MainExit, RecoveringService,
    TestWake, Unit, crash_trials, run_recovery_scenario, with_logs,
};
use pepa_runtime::crash::CrashPoint;
use pepa_server::HandoverBy;

use crate::checks::{
    CounterStoreCheck, check_counter_store, check_handoffs, wait_for_commands_and_marks,
};
use crate::client::{AcknowledgedMark, Load, MarkTraffic};
use crate::service::{SERVED_ADDITIONS_TABLES, handoff_lines};
use crate::unit::{CounterUnitArgs, Trouble, counter_unit, scrape};
use crate::{callers, changes, scratch};

pub(crate) fn trials() -> Vec<Trial> {
    let mut trials = vec![
        Trial::test("recovery_scenario_by_log_without_a_crash", || {
            recover(None, Handover::Log)
        }),
        Trial::test("recovery_scenario_by_snapshot_without_a_crash", || {
            recover(None, Handover::Snapshot)
        }),
        Trial::test(
            "a_successor_that_cant_send_its_main_pid_leaves_the_unit_to_restart",
            successor_without_main_pid,
        ),
    ];
    trials.extend(crash_trials().into_iter().map(|trial| {
        let name = trial.name();
        match trial.unreached {
            None => Trial::test(name, move || recover(Some(trial.at), trial.handover)),
            Some(reason) => Trial::test(name, move || Err(reason.into())).with_ignored_flag(true),
        }
    }));
    trials
}

struct RecoveringCounter<'a> {
    feed: &'a ChangeFeed<CounterChange>,
    load: &'a Load,
    /// How many successors the scenario had checked.
    successors: Cell<usize>,
}

impl RecoveringService for RecoveringCounter<'_> {
    type Change = CounterChange;

    fn feed(&self) -> &ChangeFeed<CounterChange> {
        self.feed
    }

    fn change_to(&self, freeze: Freeze) -> CounterChange {
        match freeze {
            Freeze::Frozen => CounterChange::Frozen,
            Freeze::Unfrozen => CounterChange::Unfrozen,
        }
    }

    fn acknowledged_any(&self) -> bool {
        // A client marks only what a command of its own added.
        self.load.acknowledged_any_mark()
    }

    fn check_cold_start(&self, unit: &mut Unit) -> Result<(), String> {
        scrape(unit).map(drop)
    }

    fn check_successor(&self, unit: &mut Unit) -> Result<(), String> {
        self.successors.update(|successors| successors + 1);
        scrape(unit).map(drop)
    }
}

fn recover(crash_at: Option<CrashPoint>, handover: Handover) -> Result<(), Failed> {
    let dir = scratch()?;
    let wake = TestWake::new()?;
    let feed = ChangeFeed::start(changes::encode_page, wake.clone())?;
    let handover_by = match handover {
        Handover::Log => HandoverBy::Log,
        Handover::Snapshot => HandoverBy::Snapshot,
    };
    let mut unit = counter_unit(CounterUnitArgs {
        trouble: crash_at.map_or(Trouble::None, Trouble::CrashAt),
        changes: Some(feed.address()),
        ..CounterUnitArgs::new(dir.path(), handover_by, &wake)
    })?;
    let load = Load::start(unit.address(), &callers(), MarkTraffic::WithMarks, &wake);
    let service = RecoveringCounter {
        feed: &feed,
        load: &load,
        successors: Cell::new(0),
    };
    let applied = run_recovery_scenario(&mut unit, &service);
    let successors = service.successors.get();
    let outcome = load.stop();
    applied
        .and_then(|applied| {
            check_counter_store(&CounterStoreCheck {
                unit: &unit,
                outcome: &outcome,
                changes: &applied,
                tables: SERVED_ADDITIONS_TABLES,
                marks: MarkTraffic::WithMarks,
            })?;
            if crash_at.is_some() {
                return Ok(());
            }
            let handoffs = vec![handoff_lines(handover, None); successors];
            check_handoffs(&unit.logs(), &handoffs)
        })
        .map_err(|e| with_logs(&e, &unit.logs()).into())
}

/// A successor that took over but couldn't send `MAINPID=` must not let its
/// predecessor exit zero, which would stop the unit with the successor in it
/// and nothing to restart it, but exit for the unit to restart.
fn successor_without_main_pid() -> Result<(), Failed> {
    let dir = scratch()?;
    let wake = TestWake::new()?;
    let active: [CallerId; 3] = callers();
    let mut unit = counter_unit(CounterUnitArgs {
        trouble: Trouble::SystemdGoneDuringReload,
        ..CounterUnitArgs::new(dir.path(), HandoverBy::Log, &wake)
    })?;
    let load = Load::start(unit.address(), &active, MarkTraffic::WithMarks, &wake);
    let result = (|| {
        unit.start()?;
        unit.wait_ready()?;
        wait_for_commands_and_marks(&mut unit, &load, AcknowledgedMark::default(), &active)?;
        unit.reload()?;
        let seen = unit.wait_for_log(LogCursor::START, MAIN_PID_UNSENT)?;
        // Every process writes to one pipe, so the predecessor's lines are in
        // once the restarted unit has taken over.
        unit.wait_for_log(seen, COLD_START_TOOK_OVER)?;
        let heard_it_took_over = format!("input={:?}", InputKind::SuccessorTookOver);
        if unit
            .logs()
            .iter()
            .any(|line| line.contains(&heard_it_took_over))
        {
            return Err("the successor said it took over".to_owned());
        }
        if unit.restarts().get() != 1 {
            return Err(format!("restarted {} times", unit.restarts().get()));
        }
        match unit.stop()? {
            MainExit::Success => Ok(()),
            MainExit::Failure => Err("the stop failed".to_owned()),
        }
    })();
    let outcome = load.stop();
    result
        .and_then(|()| {
            check_counter_store(&CounterStoreCheck {
                unit: &unit,
                outcome: &outcome,
                changes: &[],
                tables: SERVED_ADDITIONS_TABLES,
                marks: MarkTraffic::WithMarks,
            })
        })
        .map_err(|e| with_logs(&e, &unit.logs()).into())
}
