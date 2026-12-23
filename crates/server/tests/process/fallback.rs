//! Handoffs by log whose successor can't follow, one per reason it gives:
//! it drops the state it followed, asks for a snapshot instead and keeps
//! every acknowledged command. Nothing in production code is made to fail; the
//! store or the timeout is set up so that following must.

use std::path::Path;
use std::time::Duration;

use libtest_mimic::{Failed, Trial};
use pepa_example_counter::{Counter, CounterValue};
use pepa_lifecycle::{Epoch, FallbackReason, Handover};
use pepa_primitives::sqlite::WalCheckpoints;
use pepa_primitives::{CallerId, Freeze};
use pepa_process_harness::{MainExit, TestWake, Unit, with_logs};
use pepa_server::{HandoverBy, fallback_reason_label};
use pepa_store::Store;
use serde_json::json;

use crate::checks::{
    check_handoffs, check_persisted_marks, restore_to_head, wait_for_commands_and_marks,
};
use crate::client::{AcknowledgedMark, Load, LoadOutcome, MarkTraffic, PacedLoadArgs};
use crate::scratch;
use crate::service::{SERVED_ADDITIONS_TABLES, first_snapshot, handoff_lines};
use crate::spoiled_store::{change_one_row, open_sqlite, overwrite_first_snapshot};
use crate::unit::{CounterUnitArgs, UnitTuning, counter_unit, scrape};

pub(crate) fn trials() -> Vec<Trial> {
    vec![
        Trial::test(
            "fallback::fingerprint_mismatch_drops_followed_state_and_restores_snapshot",
            || store_perturbed_fallback(Perturbation::DivergedFirstSnapshot),
        ),
        Trial::test(
            "fallback::replay_failed_falls_back_to_snapshot_handoff",
            || store_perturbed_fallback(Perturbation::UnreadableFirstEntry),
        ),
        Trial::test(
            "fallback::fell_behind_falls_back_to_snapshot_handoff",
            || store_perturbed_fallback(Perturbation::MissingFirstEntry),
        ),
        Trial::test(
            "fallback::follow_timeout_falls_back_to_snapshot_handoff",
            follow_timeout_fallback,
        ),
    ]
}

#[derive(Debug, Clone, Copy)]
enum Perturbation {
    DivergedFirstSnapshot,
    UnreadableFirstEntry,
    MissingFirstEntry,
}

impl Perturbation {
    fn reason(self) -> FallbackReason {
        match self {
            Self::DivergedFirstSnapshot => FallbackReason::FingerprintMismatch,
            Self::UnreadableFirstEntry => FallbackReason::ReplayFailed,
            Self::MissingFirstEntry => FallbackReason::FellBehind,
        }
    }
}

/// Has a total only in the diverged first snapshot.
const DIVERGED_CALLER: u32 = 900;

/// Slow enough that the service still remembers every command of a trial, which
/// the checks look for, and refuses none as too fast, if a reload stalls on a
/// busy machine.
const PAUSE: Duration = Duration::from_millis(50);

fn fallback_callers() -> [CallerId; 2] {
    [1, 2].map(CallerId::from)
}

fn paced_load(unit: &Unit, active: &[CallerId], wake: &TestWake) -> Load {
    Load::paced(PacedLoadArgs {
        address: unit.address(),
        callers: active,
        marks: MarkTraffic::WithMarks,
        wake,
        pause: PAUSE,
    })
}

/// Its successors start from the first snapshot, as none follows within the
/// trial, and replay the whole log.
fn unit_without_periodic_snapshots(
    dir: &Path,
    follow_timeout: Duration,
    wake: &TestWake,
) -> Result<Unit, String> {
    counter_unit(CounterUnitArgs {
        tuning: UnitTuning {
            snapshot_every: Duration::from_hours(1),
            follow_timeout,
        },
        ..CounterUnitArgs::new(dir, HandoverBy::Log, wake)
    })
}

fn store_perturbed_fallback(perturbation: Perturbation) -> Result<(), Failed> {
    let dir = scratch()?;
    let wake = TestWake::new()?;
    let mut unit =
        unit_without_periodic_snapshots(dir.path(), UnitTuning::default().follow_timeout, &wake)?;
    let active = fallback_callers();
    let load = paced_load(&unit, &active, &wake);

    let scenario = (|| -> Result<(), String> {
        unit.start()?;
        unit.wait_ready()?;
        wait_for_commands_and_marks(&mut unit, &load, AcknowledgedMark::default(), &active)?;

        perturb_store(unit.store(), perturbation)?;

        let reload = unit.begin_reload()?;
        unit.finish_hand_off(reload, Freeze::Unfrozen, Handover::Snapshot)?;
        let handed_over = load.mark();
        wait_for_commands_and_marks(&mut unit, &load, handed_over, &active)?;
        scrape_and_stop(&mut unit)
    })();

    let outcome = load.stop();
    scenario
        .and_then(|()| check_fallback(&unit, perturbation.reason(), &outcome))
        .map_err(|e| with_logs(&e, &unit.logs()).into())
}

fn follow_timeout_fallback() -> Result<(), Failed> {
    let dir = scratch()?;
    let wake = TestWake::new()?;
    let mut unit = unit_without_periodic_snapshots(dir.path(), Duration::from_millis(20), &wake)?;
    let active = fallback_callers();
    let mut outcome = LoadOutcome::default();

    let scenario = (|| -> Result<(), String> {
        unit.start()?;
        unit.wait_ready()?;
        let load = paced_load(&unit, &active, &wake);
        let waited =
            wait_for_commands_and_marks(&mut unit, &load, AcknowledgedMark::default(), &active);
        outcome.extend(load.stop());
        waited?;

        // Hold SQLite's single writer lock so WAL readers still let the
        // successor catch up and ask for a fingerprint while the predecessor's
        // fingerprint snapshot write waits past `follow_timeout`.
        let lock = open_sqlite(unit.store())?;
        lock.execute_batch("BEGIN IMMEDIATE;")
            .map_err(|e| format!("locking the store: {e}"))?;
        let reload = unit.begin_reload()?;
        unit.wait_for_log_in_handoff(&reload, "reason=follow_timeout")?;
        drop(lock);
        unit.finish_hand_off(reload, Freeze::Unfrozen, Handover::Snapshot)?;

        let load = paced_load(&unit, &active, &wake);
        let waited =
            wait_for_commands_and_marks(&mut unit, &load, AcknowledgedMark::default(), &active);
        outcome.extend(load.stop());
        waited?;
        scrape_and_stop(&mut unit)
    })();

    scenario
        .and_then(|()| check_fallback(&unit, FallbackReason::FollowTimeout, &outcome))
        .map_err(|e| with_logs(&e, &unit.logs()).into())
}

fn scrape_and_stop(unit: &mut Unit) -> Result<(), String> {
    scrape(unit)?;
    match unit.stop()? {
        MainExit::Success => Ok(()),
        MainExit::Failure => Err("the stop failed".to_owned()),
    }
}

fn perturb_store(store: &Path, perturbation: Perturbation) -> Result<(), String> {
    match perturbation {
        Perturbation::DivergedFirstSnapshot => {
            let mut counts = serde_json::Map::new();
            counts.insert(DIVERGED_CALLER.to_string(), json!(1));
            let diverged: Counter = serde_json::from_value(json!({ "counts": counts }))
                .map_err(|e| format!("a diverged counter: {e}"))?;
            overwrite_first_snapshot(store, &first_snapshot(diverged))
        }
        Perturbation::UnreadableFirstEntry => change_one_row(
            store,
            "UPDATE command_log SET command = X'FF' WHERE seq = 1",
            [],
        ),
        Perturbation::MissingFirstEntry => {
            change_one_row(store, "DELETE FROM command_log WHERE seq = 1", [])
        }
    }
}

/// The log's first entry may be gone or unreadable, so the commands are looked
/// for among those the restored state remembers.
fn check_fallback(
    unit: &Unit,
    reason: FallbackReason,
    outcome: &LoadOutcome,
) -> Result<(), String> {
    let warned = format!(
        "falling back to a snapshot handoff reason={}",
        fallback_reason_label(Some(reason))
    );
    let logs = unit.logs();
    if !logs.iter().any(|line| line.contains(&warned)) {
        return Err(format!("no line says {warned:?}"));
    }
    check_handoffs(&logs, &[handoff_lines(Handover::Snapshot, Some(reason))])?;

    let store = Store::open(
        unit.store(),
        WalCheckpoints::Sqlite,
        SERVED_ADDITIONS_TABLES,
    )
    .map_err(|e| e.to_string())?;
    let head = store.head().map_err(|e| e.to_string())?;
    if head.epoch != Epoch::new(2) {
        return Err(format!(
            "expected epoch 2 after one handoff, got {:?}",
            head.epoch
        ));
    }
    let live = restore_to_head(&store)?;
    let restored = live.logged();
    let diverged = restored.app().value(CallerId::from(DIVERGED_CALLER));
    if diverged != CounterValue::new(0) {
        return Err(format!(
            "the followed state survived the fallback: caller {DIVERGED_CALLER} has {diverged:?}"
        ));
    }
    let remembered: Vec<(CallerId, [u8; 16])> = restored
        .recent()
        .keys()
        .map(|(caller, key)| (caller, key.into()))
        .collect();
    let lost: Vec<_> = outcome
        .acknowledged_commands
        .iter()
        .filter(|(caller, key)| !remembered.contains(&(*caller, *key.as_bytes())))
        .collect();
    if !lost.is_empty() {
        return Err(format!("acknowledged commands lost: {lost:?}"));
    }
    // Each command adds one.
    for caller in fallback_callers() {
        let total = restored.app().value(caller);
        let commands = remembered.iter().filter(|(by, _)| *by == caller).count();
        if i64::try_from(commands) != Ok(total.get()) {
            return Err(format!(
                "caller {caller} has {total:?} after {commands} commands"
            ));
        }
    }
    check_persisted_marks(&store, &outcome.acknowledged_marks)
}
