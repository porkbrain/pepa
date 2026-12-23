//! Stores no restart can make this build serve: the service says why with
//! `STATUS=`, for `systemctl status` to show, and exits 65 (`EX_DATAERR`),
//! which a unit lists in `RestartPreventExitStatus=` so that it is left failed
//! instead of restarted in a loop.

use std::path::Path;

use libtest_mimic::{Failed, Trial};
use pepa_example_counter::{Counter, CounterCommand, CounterDelta};
use pepa_lifecycle::Epoch;
use pepa_primitives::sqlite::WalCheckpoints;
use pepa_primitives::{CallerId, IdempotencyKey, Timestamp};
use pepa_process_harness::{MainExitCode, RefusedStart, TestWake, with_logs};
use pepa_runtime::{Envelope, Submission};
use pepa_server::HandoverBy;
use pepa_store::{SchemaVersion, Store};

use crate::scratch;
use crate::service::SERVED_ADDITIONS_TABLES;
use crate::spoiled_store::{change_one_row, overwrite_first_snapshot};
use crate::unit::{CounterUnitArgs, counter_unit};

const UNRECOVERABLE: MainExitCode = MainExitCode::new(pepa_server::conf::EXIT_UNRECOVERABLE as i32);

pub(crate) fn trials() -> Vec<Trial> {
    vec![
        Trial::test(
            "refused_start::a_log_that_replays_to_another_result_exits_unrecoverable",
            || {
                refuses(append_diverging_entry, |status| {
                    status == "replaying entry Seq(1) gives a different result than logged"
                })
            },
        ),
        Trial::test(
            "refused_start::a_snapshot_version_the_app_refuses_exits_unrecoverable",
            || {
                refuses(
                    |store| overwrite_first_snapshot(store, &[0]),
                    |status| status == "unknown counter snapshot version 0",
                )
            },
        ),
        Trial::test(
            "refused_start::a_corrupt_snapshot_exits_unrecoverable",
            || {
                refuses(
                    |store| overwrite_first_snapshot(store, &[]),
                    |status| status.starts_with("corrupt snapshot: "),
                )
            },
        ),
        Trial::test(
            "refused_start::a_schema_ahead_of_the_build_exits_unrecoverable",
            || {
                let ahead = SchemaVersion::new(pepa_store::schema().get() + 1);
                refuses(
                    |store| replace_with_store_marked_as(store, ahead),
                    |status| status == format!("unknown schema version {ahead}"),
                )
            },
        ),
        Trial::test(
            "refused_start::a_schema_behind_the_build_exits_unrecoverable",
            || {
                let oldest = pepa_store::oldest_schema().get();
                let behind = SchemaVersion::new(oldest - 1);
                refuses(
                    |store| replace_with_store_marked_as(store, behind),
                    |status| {
                        status
                            == format!(
                                "database schema is at version {behind}, behind this build's {oldest}"
                            )
                    },
                )
            },
        ),
        Trial::test(
            "refused_start::an_app_schema_ahead_of_the_build_exits_unrecoverable",
            || {
                let ahead = SERVED_ADDITIONS_TABLES.schema().get() + 1;
                refuses(
                    |store| change_one_row(store, "UPDATE service SET app_schema = ?1", [ahead]),
                    |status| status == format!("unknown app schema version {ahead}"),
                )
            },
        ),
    ]
}

/// Serves a new store after `spoil` changed it.
fn refuses(
    spoil: impl FnOnce(&Path) -> Result<(), String>,
    expected: impl Fn(&str) -> bool,
) -> Result<(), Failed> {
    let dir = scratch()?;
    let mut unit = counter_unit(CounterUnitArgs::new(
        dir.path(),
        HandoverBy::Log,
        &TestWake::new()?,
    ))?;
    spoil(unit.store())?;
    unit.start()?;
    let RefusedStart {
        code,
        notifications,
    } = unit.wait_for_refused_start()?;
    if code != UNRECOVERABLE {
        return Err(with_logs(&format!("exited with {code:?}"), &unit.logs()).into());
    }
    // The barrier keeps the process alive until systemd has read the status.
    match &notifications[..] {
        [status, barrier]
            if barrier == "BARRIER=1" && status.strip_prefix("STATUS=").is_some_and(expected) =>
        {
            Ok(())
        }
        _ => Err(with_logs(&format!("told systemd {notifications:?}"), &unit.logs()).into()),
    }
}

fn append_diverging_entry(store: &Path) -> Result<(), String> {
    let at = Timestamp::MIN;
    let entry_of = |command| {
        let key = IdempotencyKey::v7(at, [9; 10]);
        let caller = CallerId::from(1);
        Envelope::new(Counter::default())
            .apply_batch(
                at,
                &[Submission {
                    caller,
                    key,
                    command,
                }],
            )
            .entries
            .remove(0)
    };
    let mut diverging = entry_of(CounterCommand::Add(CounterDelta::new(1)));
    diverging.result = entry_of(CounterCommand::Read).result;
    Store::open(store, WalCheckpoints::Sqlite, SERVED_ADDITIONS_TABLES)
        .and_then(|mut store| store.append(Epoch::ZERO, &[diverging]))
        .map(drop)
        .map_err(|e| e.to_string())
}

fn replace_with_store_marked_as(store: &Path, version: SchemaVersion) -> Result<(), String> {
    std::fs::remove_file(store).map_err(|e| format!("removing the store: {e}"))?;
    pepa_store::create_marked_as(store, version).map_err(|e| e.to_string())
}
