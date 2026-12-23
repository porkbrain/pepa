//! What the tests wait for and check of a `Counter` service, whatever they put
//! it through.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use pepa_example_counter::{ADDITIONS_INBOX, Counter, CounterCommand};
use pepa_lifecycle::{Epoch, Input, Seq};
use pepa_primitives::sqlite::WalCheckpoints;
use pepa_primitives::{CallerId, ChangeSeq};
use pepa_process_harness::Unit;
use pepa_runtime::{Decoded, Envelope, Live};
use pepa_store::{AppTables, FactNumber, Store};
use uuid::Uuid;

use crate::client::{AcknowledgedMark, Load, LoadOutcome, MarkTraffic};
use crate::service::{HANDOFF_OWNED, HANDOFF_TIMED, persisted_mark};

/// Waits until each of `callers` had a command and a mark acknowledged since
/// `since`.
pub(crate) fn wait_for_commands_and_marks(
    unit: &mut Unit,
    load: &Load,
    since: AcknowledgedMark,
    callers: &[CallerId],
) -> Result<(), String> {
    unit.wait_for("a command and a mark of each caller acknowledged", |_| {
        Ok((load.commands_acknowledged_for_all_since(since, callers)
            && load.marks_acknowledged_for_all_since(since, callers))
        .then_some(()))
    })
}

pub(crate) fn verify_drained_snapshot(
    store_path: &Path,
    expected_epoch: Epoch,
    tables: AppTables,
) -> Result<(), String> {
    let store =
        Store::open(store_path, WalCheckpoints::Sqlite, tables).map_err(|e| e.to_string())?;
    let head = store.head().map_err(|e| e.to_string())?;
    if head.epoch != expected_epoch {
        return Err(format!(
            "expected epoch {expected_epoch:?}, got {:?}",
            head.epoch
        ));
    }
    if store
        .snapshot_taken_at(head.log_head)
        .map_err(|e| e.to_string())?
        .is_none()
    {
        return Err(format!(
            "SIGTERM did not write a final snapshot at {:?}",
            head.log_head
        ));
    }
    restore_to_head(&store).map(drop)
}

/// The state a cold start restores, which must hold the whole log.
pub(crate) fn restore_to_head(store: &Store) -> Result<Live<Counter>, String> {
    let head = store.head().map_err(|e| e.to_string())?.log_head;
    let mut live = Live::new(Counter::default());
    match pepa_runtime::restore(store, None, |snapshot, data, tail| {
        live.restore(snapshot, data, tail)
    })
    .input
    {
        Input::Restored(_) => {}
        other => return Err(format!("the latest snapshot doesn't restore: {other:?}")),
    }
    let applied = live.logged().applied();
    if applied != head {
        return Err(format!("restored to {applied:?}, the log is at {head:?}"));
    }
    Ok(live)
}

/// `logs` tells of each handoff that left a successor the owner, in turn and
/// once, and of no other.
pub(crate) fn check_handoffs(logs: &[String], expected: &[[String; 2]]) -> Result<(), String> {
    let told: Vec<&str> = logs
        .iter()
        .filter_map(|line| {
            let at = line
                .find(HANDOFF_OWNED)
                .or_else(|| line.find(HANDOFF_TIMED))?;
            Some(&line[at..])
        })
        .collect();
    if told != expected.iter().flatten().collect::<Vec<_>>() {
        return Err(format!("expected the handoffs {expected:?}, got {told:?}"));
    }
    Ok(())
}

/// What a stopped unit's store is checked against.
pub(crate) struct CounterStoreCheck<'a> {
    pub(crate) unit: &'a Unit,
    pub(crate) outcome: &'a LoadOutcome,
    /// Each applied, in turn.
    pub(crate) changes: &'a [ChangeSeq],
    pub(crate) tables: AppTables,
    pub(crate) marks: MarkTraffic,
}

/// Every successful takeover moves the epoch by one, so the epoch counts the
/// owners there have been. Every acknowledged command and every applied change
/// must be in the log, each once, and the restored state must hold exactly what
/// the log does.
pub(crate) fn check_counter_store(check: &CounterStoreCheck<'_>) -> Result<(), String> {
    let &CounterStoreCheck {
        unit,
        outcome,
        changes,
        tables,
        marks,
    } = check;
    if outcome.acknowledged_commands.is_empty() {
        return Err("no command was acknowledged".to_owned());
    }
    let takeovers = unit.takeovers().get();
    let store =
        Store::open(unit.store(), WalCheckpoints::Sqlite, tables).map_err(|e| e.to_string())?;
    let head = store.head().map_err(|e| e.to_string())?;
    if head.epoch.get() != takeovers {
        return Err(format!(
            "store epoch {} != logged takeovers {takeovers}",
            head.epoch.get()
        ));
    }

    let mut logged_keys: BTreeSet<(CallerId, [u8; 16])> = BTreeSet::new();
    let mut expected_totals: BTreeMap<CallerId, i64> = BTreeMap::new();
    let mut logged_changes = Vec::new();
    let mut entry_count = 0_u64;
    store
        .for_each_entry(
            Seq::ZERO,
            |_, entry| -> Result<(), Box<dyn std::error::Error>> {
                entry_count += 1;
                match Envelope::<Counter>::decode_entry(&entry)? {
                    Decoded::Command {
                        caller,
                        key,
                        command,
                        ..
                    } => {
                        let key: [u8; 16] = key.into();
                        if !logged_keys.insert((caller, key)) {
                            let key = Uuid::from_bytes(key);
                            return Err(format!("caller {caller} logged {key} twice").into());
                        }
                        if let CounterCommand::Add(delta) = command {
                            *expected_totals.entry(caller).or_default() += delta.get();
                        }
                    }
                    Decoded::Change(seq, _) => logged_changes.push(seq),
                }
                Ok(())
            },
        )
        .map_err(|e| e.to_string())?;

    if logged_changes != changes {
        return Err(format!(
            "changes {changes:?} applied, {logged_changes:?} logged"
        ));
    }
    if entry_count != head.log_head.get() {
        return Err(format!(
            "iterated {entry_count} entries, head is {:?}",
            head.log_head
        ));
    }

    let lost: Vec<(CallerId, Uuid)> = outcome
        .acknowledged_commands
        .iter()
        .filter(|&&(caller, key)| !logged_keys.contains(&(caller, *key.as_bytes())))
        .copied()
        .collect();
    if !lost.is_empty() {
        return Err(format!("acknowledged commands missing from log: {lost:?}"));
    }

    let live = restore_to_head(&store)?;
    for (caller, expected) in &expected_totals {
        let actual = live.logged().app().value(*caller).get();
        if actual != *expected {
            return Err(format!(
                "caller {caller} restored total {actual} != log sum {expected}"
            ));
        }
    }

    if marks == MarkTraffic::WithMarks {
        check_persisted_marks(&store, &outcome.acknowledged_marks)?;
    }
    Ok(())
}

/// For clients that sent marks, so none acknowledged fails too.
pub(crate) fn check_persisted_marks(
    store: &Store,
    acknowledged_marks: &[(CallerId, FactNumber)],
) -> Result<(), String> {
    if acknowledged_marks.is_empty() {
        return Err("no mark was acknowledged".to_owned());
    }
    let _ = store
        .facts_folded(ADDITIONS_INBOX)
        .map_err(|e| e.to_string())?;
    for &(caller, ack_mark) in acknowledged_marks {
        let persisted = persisted_mark(store.connection(), caller).map_err(|e| e.to_string())?;
        if persisted < ack_mark {
            return Err(format!(
                "caller {caller} acknowledged mark {} lost (persisted {})",
                ack_mark.get(),
                persisted.get()
            ));
        }
    }
    Ok(())
}
