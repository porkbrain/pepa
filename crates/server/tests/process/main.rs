//! Live socket and process tests booting [`pepa_example_counter::Counter`] on
//! [`pepa_server::run`] over TLS/HTTP/WebSocket, [`pepa_server::ServedInbox`],
//! [`pepa_server::Readers`], [`pepa_server::ChangePoller`], `systemd` notify sockets and
//! `SIGHUP` successor handoffs: crashed after each edge of the lifecycle the
//! recovery scenario reaches (`recovery`), handed over to successors that can't
//! follow (`fallback`), and started on stores they must refuse
//! (`refused_start`).

mod changes;
mod checks;
mod client;
mod fallback;
mod recovery;
mod refused_start;
mod rooms;
mod service;
mod spoiled_store;
mod unit;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use hyper::StatusCode;
use libtest_mimic::{Arguments, Failed, Trial};
use pepa_example_counter::{
    CounterAnswer, CounterChange, CounterCommand, CounterDelta, CounterValue, OpenRoom, RoomId,
    RoomPayout, RoomRulesVersion, RoomSeed, RoomStake, SettleRoom,
};
use pepa_frames::Close;
use pepa_lifecycle::{Epoch, Mode, Seq};
use pepa_primitives::sqlite::WalCheckpoints;
use pepa_primitives::{CallerId, Freeze};
use pepa_process_harness::{
    ChangeFeed, ConfiguredService, MainExit, StandaloneProcess, TestWake, Unit, with_logs,
};
use pepa_server::ws::Compression;
use pepa_server::{CommandCount, HandoverBy, ItemCount};
use pepa_store::{AppTables, FactNumber, Store};
use uuid::Uuid;

use crate::checks::{CounterStoreCheck, check_counter_store, verify_drained_snapshot};
use crate::client::{Load, MarkTraffic, RoomClient, Session, WireDeflated, https_get};
use crate::rooms::{ParticipantProgress, RoomStepSeq, RoomStepWeight, RoomTick, RoomWireStage};
use crate::service::{AdditionsView, MarkState, SERVED_ADDITIONS_TABLES};
use crate::unit::{CounterUnitArgs, ServeMode, configure_standalone_counter, counter_unit, scrape};

fn main() -> ExitCode {
    let raw_args: Vec<std::ffi::OsString> = std::env::args_os().collect();
    if let Some((flag, config, mode)) = parse_child_args(&raw_args) {
        pepa_primitives::abort_on_panic();
        return match flag {
            ServeMode::WithInbox => service::serve_with_inbox(config, mode),
            ServeMode::WithoutInbox => service::serve_without_inbox(config, mode),
        };
    }

    let args = Arguments::from_args();
    if let Err(e) = pepa_process_harness::end_groups_on_ending_signals() {
        eprintln!("{e}");
        return ExitCode::FAILURE;
    }

    let mut trials = vec![
        Trial::test(
            "standalone_cold_start_commands_marks_routes_and_sigterm_restore",
            standalone_cold_start_commands_marks_routes_and_sigterm_restore,
        ),
        Trial::test(
            "handoff_by_log_preserves_acknowledged_commands_and_marks",
            || handoff_preserves_acknowledged_commands_and_marks(HandoverBy::Log),
        ),
        Trial::test(
            "handoff_by_snapshot_preserves_acknowledged_commands_and_marks",
            || handoff_preserves_acknowledged_commands_and_marks(HandoverBy::Snapshot),
        ),
        Trial::test(
            "service_without_an_inbox_serves_commands_and_hands_over_cleanly",
            service_without_an_inbox_serves_commands_and_hands_over_cleanly,
        ),
        Trial::test(
            "binary_tick_room_crosses_log_handoff_and_settles_once",
            || binary_tick_room_crosses_handoff_and_settles_once(HandoverBy::Log),
        ),
        Trial::test(
            "binary_tick_room_crosses_snapshot_handoff_and_settles_once",
            || binary_tick_room_crosses_handoff_and_settles_once(HandoverBy::Snapshot),
        ),
        Trial::test(
            "room_refunds_stakes_when_deadline_passes",
            room_refunds_stakes_when_deadline_passes,
        ),
        Trial::test(
            "room_refunds_stakes_after_sigkill_crash",
            room_refunds_stakes_after_sigkill_crash,
        ),
    ];
    trials.extend(recovery::trials());
    trials.extend(fallback::trials());
    trials.extend(refused_start::trials());
    libtest_mimic::run(&args, trials).exit();
}

fn parse_child_args(args: &[std::ffi::OsString]) -> Option<(ServeMode, PathBuf, Mode)> {
    let first = args.get(1)?.to_str()?;
    let serve_mode = match first {
        "--serve" => ServeMode::WithInbox,
        "--serve-no-inbox" => ServeMode::WithoutInbox,
        _ => return None,
    };
    let config = PathBuf::from(args.get(2)?);
    let mode = if args[3..].iter().any(|arg| arg == "--successor") {
        Mode::Successor
    } else {
        Mode::ColdStart
    };
    Some((serve_mode, config, mode))
}

fn scratch() -> std::io::Result<tempfile::TempDir> {
    tempfile::TempDir::new_in("/dev/shm").or_else(|_| tempfile::tempdir())
}

fn callers() -> [CallerId; 3] {
    [1, 2, 3].map(CallerId::from)
}

struct FirstStandaloneOutcome {
    first_fact: FactNumber,
    second_fact: FactNumber,
    cached_key: Uuid,
}

fn standalone_cold_start_commands_marks_routes_and_sigterm_restore() -> Result<(), Failed> {
    let dir = scratch()?;
    let wake = TestWake::new().map_err(Failed::from)?;
    let changes = ChangeFeed::start(changes::encode_page, wake.clone()).map_err(Failed::from)?;
    // 1 hour prevents periodic timer snapshots from masking SIGTERM drain.
    let service =
        configure_standalone_counter(dir.path(), Some(changes.address()), Duration::from_hours(1))
            .map_err(Failed::from)?;

    let mut first = StandaloneProcess::spawn(&service.serve, wake.clone())?;
    let outcome = run_first_standalone_process(&mut first, &service, &changes)
        .map_err(|message| with_logs(&message, &first.logs()))?;
    let mut second = StandaloneProcess::spawn(&service.serve, wake)?;
    verify_restored_standalone_process(&mut second, &service, &outcome)
        .map_err(|message| with_logs(&message, &[first.logs(), second.logs()].concat()).into())
}

fn run_first_standalone_process(
    first: &mut StandaloneProcess,
    service: &ConfiguredService,
    changes: &ChangeFeed<CounterChange>,
) -> Result<FirstStandaloneOutcome, String> {
    let caller_one = CallerId::from(1);
    let caller_two = CallerId::from(2);

    let first_addr = first.wait_until_running()?;

    let mut one = Session::connect(first_addr, caller_one)?;
    let mut two = Session::connect(first_addr, caller_two)?;
    one.wait_for_freeze(Freeze::Unfrozen)?;
    one.wait_for_total(CounterValue::new(0))?;
    two.wait_for_total(CounterValue::new(0))?;

    one.expect_answer(
        &CounterCommand::Add(CounterDelta::new(5)),
        CounterAnswer::Value(CounterValue::new(5)),
    )?;
    one.wait_for_total(CounterValue::new(5))?;

    let cached_key = one.expect_answer(
        &CounterCommand::Add(CounterDelta::new(7)),
        CounterAnswer::Value(CounterValue::new(12)),
    )?;
    one.wait_for_total(CounterValue::new(12))?;
    let one_inbox = one.wait_for_additions(|view| view.item_count() == ItemCount::new(2))?;
    if one_inbox.unmarked_count() != ItemCount::new(2) {
        return Err(format!("expected 2 unmarked items, got {one_inbox:?}"));
    }
    let one_items = one_inbox.items();
    let first_fact = one_items[0].0;
    let second_fact = one_items[1].0;

    two.expect_answer(
        &CounterCommand::Add(CounterDelta::new(3)),
        CounterAnswer::Value(CounterValue::new(3)),
    )?;
    two.wait_for_total(CounterValue::new(3))?;
    let two_inbox = two.wait_for_additions(|view| view.item_count() == ItemCount::new(1))?;
    if two_inbox.unmarked_count() != ItemCount::new(1) {
        return Err(format!(
            "expected 1 unmarked item for caller 2, got {two_inbox:?}"
        ));
    }

    verify_mark_route_and_freeze(first, first_addr, changes, &mut one, first_fact)?;

    drop(two);
    first.send_sigterm()?;
    one.wait_for_close()?;
    first.wait_exit_zero()?;
    if first
        .logs()
        .iter()
        .any(|line| line.contains("before=Running input=SnapshotWritten"))
    {
        return Err("periodic snapshot fired during standalone run".to_owned());
    }
    verify_drained_snapshot(&service.store, Epoch::new(1), SERVED_ADDITIONS_TABLES)?;
    Ok(FirstStandaloneOutcome {
        first_fact,
        second_fact,
        cached_key,
    })
}

fn verify_mark_route_and_freeze(
    first: &mut StandaloneProcess,
    first_addr: std::net::SocketAddr,
    changes: &ChangeFeed<CounterChange>,
    one: &mut Session,
    first_fact: FactNumber,
) -> Result<(), String> {
    let caller_one = CallerId::from(1);
    let mark_reply = one
        .send_mark(first_fact)?
        .map_err(|code| format!("mark rejected: {code}"))?;
    if mark_reply != CounterAnswer::Value(CounterValue::new(0)) {
        return Err(format!("unexpected mark reply: {mark_reply:?}"));
    }
    let marked_push = one.wait_for_marked_push(ItemCount::new(1))?;
    if marked_push.marks != vec![first_fact] {
        return Err(format!("unexpected marked push: {marked_push:?}"));
    }

    let (unauth_status, _) = https_get(first_addr, "/additions", None)?;
    if unauth_status != StatusCode::UNAUTHORIZED {
        return Err(format!("expected 401 without token, got {unauth_status}"));
    }

    let route_view = first.wait_for("folded additions visible on HTTP route", |_| {
        let (status, body) = https_get(first_addr, "/additions", Some(caller_one))?;
        if status != StatusCode::OK {
            return Err(format!("GET /additions returned {status}: {body}"));
        }
        let view: AdditionsView =
            serde_json::from_str(&body).map_err(|e| format!("route JSON: {e}"))?;
        Ok(
            (view.item_count() == ItemCount::new(2) && view.marked_through() == first_fact)
                .then_some(view),
        )
    })?;
    let route_items = route_view.items();
    if route_view.unmarked_count() != ItemCount::new(1)
        || route_items[0].1 != MarkState::Marked
        || route_items[1].1 != MarkState::Unmarked
    {
        return Err(format!("unexpected HTTP /additions view: {route_view:?}"));
    }

    let frozen = changes::send(changes, CounterChange::Frozen);
    first.wait_for("Frozen change applied", |_| changes.applied(frozen))?;
    one.wait_for_freeze(Freeze::Frozen)?;
    let frozen_key = one.next_key();
    let frozen_attempt =
        one.send_command(frozen_key, &CounterCommand::Add(CounterDelta::new(9)))?;
    if frozen_attempt != Err("frozen".to_owned()) {
        return Err(format!("expected frozen error, got {frozen_attempt:?}"));
    }

    let unfrozen = changes::send(changes, CounterChange::Unfrozen);
    first.wait_for("Unfrozen change applied", |_| changes.applied(unfrozen))?;
    one.wait_for_freeze(Freeze::Unfrozen)
}

fn verify_restored_standalone_process(
    second: &mut StandaloneProcess,
    service: &ConfiguredService,
    first: &FirstStandaloneOutcome,
) -> Result<(), String> {
    let second_addr = second.wait_until_running()?;

    let mut one_restored = Session::connect(second_addr, CallerId::from(1))?;
    let mut two_restored = Session::connect(second_addr, CallerId::from(2))?;
    one_restored.wait_for_total(CounterValue::new(12))?;
    two_restored.wait_for_total(CounterValue::new(3))?;
    let restored_inbox =
        one_restored.wait_for_additions(|view| view.item_count() == ItemCount::new(2))?;
    if restored_inbox.marked_through() != first.first_fact
        || restored_inbox.unmarked_count() != ItemCount::new(1)
    {
        return Err(format!(
            "restored inbox lost mark state: {restored_inbox:?}"
        ));
    }

    let cached = one_restored
        .send_command(
            first.cached_key,
            &CounterCommand::Add(CounterDelta::new(99)),
        )?
        .map_err(|code| format!("idempotent retry rejected: {code}"))?;
    if cached != CounterAnswer::Value(CounterValue::new(12)) {
        return Err(format!("expected cached Value(12), got {cached:?}"));
    }

    one_restored
        .send_mark(first.second_fact)?
        .map_err(|code| format!("second mark rejected: {code}"))?;
    one_restored.wait_for_marked_push(ItemCount::new(0))?;

    one_restored.expect_answer(
        &CounterCommand::Add(CounterDelta::new(10)),
        CounterAnswer::Value(CounterValue::new(22)),
    )?;
    one_restored.wait_for_total(CounterValue::new(22))?;

    drop(one_restored);
    drop(two_restored);
    second.send_sigterm()?;
    second.wait_exit_zero()?;

    verify_drained_snapshot(&service.store, Epoch::new(2), SERVED_ADDITIONS_TABLES)
}

fn handoff_preserves_acknowledged_commands_and_marks(handover: HandoverBy) -> Result<(), Failed> {
    let dir = scratch()?;
    let wake = TestWake::new().map_err(Failed::from)?;
    let changes = ChangeFeed::start(changes::encode_page, wake.clone()).map_err(Failed::from)?;
    let mut unit = counter_unit(CounterUnitArgs {
        changes: Some(changes.address()),
        ..CounterUnitArgs::new(dir.path(), handover, &wake)
    })
    .map_err(Failed::from)?;

    let active_callers = callers();
    let load = Load::start(
        unit.address(),
        &active_callers,
        MarkTraffic::WithMarks,
        &wake,
    );

    let mut applied = Vec::new();
    let scenario = (|| -> Result<(), String> {
        unit.start()?;
        unit.wait_ready()?;
        let _ = scrape(&mut unit)?;

        let min_commands = CommandCount::new(6);
        let mark = load.mark();
        unit.wait_for("initial commands and marks acknowledged", |_| {
            Ok((load.count_since(mark) >= min_commands
                && load.marks_acknowledged_for_all_since(mark, &active_callers))
            .then_some(()))
        })?;

        // First live SIGHUP reload while commands and marks are in flight.
        unit.hand_off(Freeze::Unfrozen)?;

        let after_first_reload = load.mark();
        unit.wait_for("commands acknowledged on first successor", |_| {
            Ok((load.count_since(after_first_reload) >= min_commands).then_some(()))
        })?;

        // Freeze via outside change, reload while frozen, then unfreeze.
        let frozen = changes::send(&changes, CounterChange::Frozen);
        applied.push(unit.wait_for("Frozen change applied", |_| changes.applied(frozen))?);
        unit.hand_off(Freeze::Frozen)?;
        let unfrozen = changes::send(&changes, CounterChange::Unfrozen);
        applied.push(unit.wait_for("Unfrozen change applied", |_| changes.applied(unfrozen))?);

        // Third reload while running again.
        let after_unfreeze = load.mark();
        unit.wait_for("commands after unfreeze", |_| {
            Ok((load.count_since(after_unfreeze) >= min_commands).then_some(()))
        })?;
        unit.hand_off(Freeze::Unfrozen)?;
        let after_last_reload = load.mark();
        unit.wait_for("commands and marks on final successor", |_| {
            Ok((load.count_since(after_last_reload) >= min_commands
                && load.marks_acknowledged_for_all_since(after_last_reload, &active_callers))
            .then_some(()))
        })?;
        let _ = scrape(&mut unit)?;

        match unit.stop()? {
            MainExit::Success => Ok(()),
            MainExit::Failure => Err("final stop failed".to_owned()),
        }
    })();

    let outcome = load.stop();
    scenario
        .and_then(|()| {
            check_counter_store(&CounterStoreCheck {
                unit: &unit,
                outcome: &outcome,
                changes: &applied,
                tables: SERVED_ADDITIONS_TABLES,
                marks: MarkTraffic::WithMarks,
            })
        })
        .map_err(|message| with_logs(&message, &unit.logs()).into())
}

fn service_without_an_inbox_serves_commands_and_hands_over_cleanly() -> Result<(), Failed> {
    let dir = scratch()?;
    let wake = TestWake::new().map_err(Failed::from)?;
    let mut unit = counter_unit(CounterUnitArgs {
        mode: ServeMode::WithoutInbox,
        ..CounterUnitArgs::new(dir.path(), HandoverBy::Log, &wake)
    })
    .map_err(Failed::from)?;

    let active_callers = [CallerId::from(1), CallerId::from(2)];
    let load = Load::start(
        unit.address(),
        &active_callers,
        MarkTraffic::CommandsOnly,
        &wake,
    );

    let scenario = (|| -> Result<(), String> {
        unit.start()?;
        unit.wait_ready()?;

        let min_commands = CommandCount::new(6);
        let mark = load.mark();
        unit.wait_for("commands before handoff", |_| {
            Ok((load.count_since(mark) >= min_commands).then_some(()))
        })?;

        unit.hand_off(Freeze::Unfrozen)?;

        let after_reload = load.mark();
        unit.wait_for("commands after handoff", |_| {
            Ok((load.count_since(after_reload) >= min_commands).then_some(()))
        })?;

        match unit.stop()? {
            MainExit::Success => Ok(()),
            MainExit::Failure => Err("stop failed on NoInbox service".to_owned()),
        }
    })();

    let outcome = load.stop();
    scenario
        .and_then(|()| {
            check_counter_store(&CounterStoreCheck {
                unit: &unit,
                outcome: &outcome,
                changes: &[],
                tables: AppTables::NONE,
                marks: MarkTraffic::CommandsOnly,
            })
        })
        .map_err(|message| with_logs(&message, &unit.logs()).into())
}

struct PreHandoffRoomState {
    tick: RoomTick,
    one: ParticipantProgress,
    two: ParticipantProgress,
}

fn read_store_head(store_path: &Path) -> Result<Seq, String> {
    let store = Store::open(store_path, WalCheckpoints::Sqlite, SERVED_ADDITIONS_TABLES)
        .map_err(|e| format!("opening store head: {e}"))?;
    Ok(store.head().map_err(|e| e.to_string())?.log_head)
}

fn read_newest_snapshot(store_path: &Path) -> Result<Seq, String> {
    let store = Store::open(store_path, WalCheckpoints::Sqlite, SERVED_ADDITIONS_TABLES)
        .map_err(|e| format!("opening store snapshots: {e}"))?;
    let newest = store.restore_snapshot(None).map_err(|e| e.to_string())?;
    Ok(newest.snapshot)
}

fn fund_and_open_room(
    addr: std::net::SocketAddr,
    room_id: RoomId,
    stake: RoomStake,
    deadline_after: Duration,
) -> Result<(Session, Session), String> {
    let mut one = Session::connect(addr, CallerId::from(1))?;
    let mut two = Session::connect(addr, CallerId::from(2))?;
    one.expect_answer(
        &CounterCommand::Add(CounterDelta::new(20)),
        CounterAnswer::Value(CounterValue::new(20)),
    )?;
    two.expect_answer(
        &CounterCommand::Add(CounterDelta::new(20)),
        CounterAnswer::Value(CounterValue::new(20)),
    )?;

    let open = OpenRoom {
        room: room_id,
        participants: BTreeSet::from([CallerId::from(1), CallerId::from(2)]),
        stake,
        seed: RoomSeed::new(0x5eed_cafe_1234),
        rules_version: RoomRulesVersion::new(1),
        deadline: one.estimated_now().saturating_add(deadline_after),
    };
    one.expect_answer(
        &CounterCommand::OpenRoom(open.clone()),
        CounterAnswer::RoomOpened(open),
    )?;
    let expected = CounterValue::new(20 - i64::from(stake.get()));
    one.wait_for_total(expected)?;
    two.wait_for_total(expected)?;
    Ok((one, two))
}

fn play_first_half_and_handoff(
    unit: &mut Unit,
    room_id: RoomId,
) -> Result<PreHandoffRoomState, String> {
    let addr = unit.address();
    let mut room_one = RoomClient::connect(addr, room_id, CallerId::from(1), Compression::Deflate)?;
    let mut room_two = RoomClient::connect(addr, room_id, CallerId::from(2), Compression::Plain)?;

    let (_, def_one) = room_one
        .wait_for_tick(|f, _| f.tick >= RoomTick::new(2))
        .map_err(|e| format!("room_one initial tick: {e}"))?;
    let (_, def_two) = room_two
        .wait_for_tick(|f, _| f.tick >= RoomTick::new(2))
        .map_err(|e| format!("room_two initial tick: {e}"))?;
    if def_one != WireDeflated::Yes || def_two != WireDeflated::No {
        return Err(format!(
            "expected deflate=Yes and plain=No on wire, got ({def_one:?}, {def_two:?})"
        ));
    }

    room_one
        .send_step(RoomStepSeq::new(1), RoomStepWeight::new(9))
        .map_err(|e| format!("room_one send_step 1: {e}"))?;
    room_two
        .send_step(RoomStepSeq::new(1), RoomStepWeight::new(2))
        .map_err(|e| format!("room_two send_step 1: {e}"))?;

    let (snap, _) = room_one
        .wait_for_tick(|f, def| {
            def == WireDeflated::Yes
                && f.tick >= RoomTick::new(4)
                && f.stage == RoomWireStage::Active
                && f.participants
                    .get(&CallerId::from(1))
                    .is_some_and(|p| p.steps == RoomStepSeq::new(1))
                && f.participants
                    .get(&CallerId::from(2))
                    .is_some_and(|p| p.steps == RoomStepSeq::new(1))
        })
        .map_err(|e| format!("room_one post-step-1 tick: {e}"))?;
    let head_before = read_store_head(unit.store())?;
    if head_before != Seq::new(3) {
        return Err(format!(
            "expected 3 logged entries before handoff (no per-tick writes), got {head_before:?}"
        ));
    }

    unit.hand_off(Freeze::Unfrozen)?;
    let _ = room_one.wait_for_close_code(Close::Restart)?;
    let _ = room_two.wait_for_close_code(Close::Restart)?;

    Ok(PreHandoffRoomState {
        tick: snap.tick,
        one: snap.participants[&CallerId::from(1)],
        two: snap.participants[&CallerId::from(2)],
    })
}

fn finish_room_after_handoff_and_verify_settlement(
    unit: &Unit,
    room_id: RoomId,
    pre: &PreHandoffRoomState,
) -> Result<(), String> {
    let addr = unit.address();
    let mut room_one = RoomClient::connect(addr, room_id, CallerId::from(1), Compression::Deflate)?;
    let mut room_two = RoomClient::connect(addr, room_id, CallerId::from(2), Compression::Plain)?;

    let (resumed, def_one) = room_one.wait_for_tick(|_, _| true)?;
    if def_one != WireDeflated::Yes
        || resumed.tick < pre.tick
        || resumed.participants.get(&CallerId::from(1)) != Some(&pre.one)
        || resumed.participants.get(&CallerId::from(2)) != Some(&pre.two)
    {
        return Err(format!(
            "handed-over room state mismatch: pre=({:?}, {:?}, {:?}), resumed={resumed:?}",
            pre.tick, pre.one, pre.two
        ));
    }

    // Duplicate step 1 is ignored; step 2 completes the round and triggers settlement.
    room_one.send_step(RoomStepSeq::new(1), RoomStepWeight::new(9))?;
    room_one.send_step(RoomStepSeq::new(2), RoomStepWeight::new(10))?;
    room_two.send_step(RoomStepSeq::new(2), RoomStepWeight::new(1))?;

    let mut one = Session::connect(addr, CallerId::from(1))?;
    let mut two = Session::connect(addr, CallerId::from(2))?;
    // Stake was 6 each (pot = 12): consolation = 3 to caller 2 (14 + 3 = 17),
    // remainder = 9 to winner caller 1 (14 + 9 = 23).
    one.wait_for_total(CounterValue::new(23))?;
    two.wait_for_total(CounterValue::new(17))?;

    let head_after = read_store_head(unit.store())?;
    if head_after != Seq::new(4) {
        return Err(format!(
            "expected exactly 4 logged entries after settlement, got {head_after:?}"
        ));
    }

    let conflicting = SettleRoom {
        room: room_id,
        payouts: BTreeMap::from([
            (CallerId::from(1), RoomPayout::new(6)),
            (CallerId::from(2), RoomPayout::new(6)),
        ]),
    };
    one.expect_answer(
        &CounterCommand::SettleRoom(conflicting),
        CounterAnswer::RoomConflict(room_id),
    )?;
    one.expect_answer(
        &CounterCommand::Read,
        CounterAnswer::Value(CounterValue::new(23)),
    )?;
    Ok(())
}

fn binary_tick_room_crosses_handoff_and_settles_once(handover: HandoverBy) -> Result<(), Failed> {
    let dir = scratch()?;
    let wake = TestWake::new().map_err(Failed::from)?;
    let mut unit =
        counter_unit(CounterUnitArgs::new(dir.path(), handover, &wake)).map_err(Failed::from)?;

    let room_id = RoomId::new(101);
    let scenario = (|| -> Result<(), String> {
        unit.start()?;
        unit.wait_ready()?;

        let (one, two) = fund_and_open_room(
            unit.address(),
            room_id,
            RoomStake::new(6),
            Duration::from_hours(1),
        )?;
        drop(one);
        drop(two);

        let pre = play_first_half_and_handoff(&mut unit, room_id)?;
        finish_room_after_handoff_and_verify_settlement(&unit, room_id, &pre)?;

        match unit.stop()? {
            MainExit::Success => Ok(()),
            MainExit::Failure => Err("unit stop failed after room settlement".to_owned()),
        }
    })();

    scenario.map_err(|message| with_logs(&message, &unit.logs()).into())
}

fn room_refunds_stakes_when_deadline_passes() -> Result<(), Failed> {
    let dir = scratch()?;
    let wake = TestWake::new().map_err(Failed::from)?;
    let service = configure_standalone_counter(dir.path(), None, Duration::from_hours(1))
        .map_err(Failed::from)?;
    let mut process = StandaloneProcess::spawn(&service.serve, wake)?;

    let scenario = (|| -> Result<(), String> {
        let addr = process.wait_until_running()?;
        let deadline_room = RoomId::new(201);
        let (mut one, mut two) = fund_and_open_room(
            addr,
            deadline_room,
            RoomStake::new(5),
            Duration::from_secs(1),
        )?;
        one.wait_for_total(CounterValue::new(20))?;
        two.wait_for_total(CounterValue::new(20))?;
        drop(one);
        drop(two);
        process.send_sigterm()?;
        process.wait_exit_zero()
    })();

    scenario.map_err(|message| with_logs(&message, &process.logs()).into())
}

fn room_refunds_stakes_after_sigkill_crash() -> Result<(), Failed> {
    let dir = scratch()?;
    let wake = TestWake::new().map_err(Failed::from)?;
    let service = configure_standalone_counter(dir.path(), None, Duration::from_millis(15))
        .map_err(Failed::from)?;
    let mut first = StandaloneProcess::spawn(&service.serve, wake.clone())?;

    let crash_room = (|| -> Result<RoomId, String> {
        let first_addr = first.wait_until_running()?;

        // Open a room, wait for a periodic SQLite snapshot while it is ticking,
        // then SIGKILL the process and verify cold start has no in-memory room
        // and refunds stakes once the deadline passes.
        let crash_room = RoomId::new(202);
        let (one, two) = fund_and_open_room(
            first_addr,
            crash_room,
            RoomStake::new(7),
            Duration::from_secs(2),
        )?;
        let opened_at = read_store_head(&service.store)?;

        let mut crash_client = RoomClient::connect(
            first_addr,
            crash_room,
            CallerId::from(1),
            Compression::Deflate,
        )?;
        crash_client.send_step(RoomStepSeq::new(1), RoomStepWeight::new(8))?;
        let _ = crash_client.wait_for_tick(|f, _| f.tick >= RoomTick::new(2))?;
        first.wait_for("periodic snapshot written while crash room is open", |_| {
            Ok((read_newest_snapshot(&service.store)? >= opened_at).then_some(()))
        })?;
        drop(crash_client);
        drop(one);
        drop(two);

        first.sigkill_and_reap()?;
        let store = Store::open(
            &service.store,
            WalCheckpoints::Sqlite,
            SERVED_ADDITIONS_TABLES,
        )
        .map_err(|e| format!("opening store after crash: {e}"))?;
        let restored = store.restore(None).map_err(|e| e.to_string())?;
        let mut envelope = pepa_runtime::Envelope::<pepa_example_counter::Counter>::default();
        envelope
            .restore(restored.snapshot, &restored.data, &restored.tail)
            .map_err(|e| e.to_string())?;
        if !matches!(
            envelope.app().room(crash_room),
            Some(pepa_example_counter::RoomRecord::Open(_))
        ) {
            return Err("crash room settled or refunded before SIGKILL".to_owned());
        }
        Ok(crash_room)
    })()
    .map_err(|message| with_logs(&message, &first.logs()))?;

    let mut restarted = StandaloneProcess::spawn(&service.serve, wake)?;
    verify_cold_start_crash_refund(&mut restarted, crash_room)
        .map_err(|message| with_logs(&message, &[first.logs(), restarted.logs()].concat()).into())
}

fn verify_cold_start_crash_refund(
    restarted: &mut StandaloneProcess,
    crash_room: RoomId,
) -> Result<(), String> {
    let restarted_addr = restarted.wait_until_running()?;

    // SQLite snapshots never carry in-memory rooms, so `/rooms/202` is unknown on cold start.
    let mut orphan_room = RoomClient::connect(
        restarted_addr,
        crash_room,
        CallerId::from(1),
        Compression::Plain,
    )?;
    let orphan_reason = orphan_room.wait_for_close_code(Close::Policy)?;
    if orphan_reason != "unknown room" {
        return Err(format!(
            "expected crashed room to be absent on cold start, got {orphan_reason:?}"
        ));
    }

    let mut one = Session::connect(restarted_addr, CallerId::from(1))?;
    let mut two = Session::connect(restarted_addr, CallerId::from(2))?;
    one.wait_for_total(CounterValue::new(20))?;
    two.wait_for_total(CounterValue::new(20))?;

    one.expect_answer(
        &CounterCommand::Read,
        CounterAnswer::Value(CounterValue::new(20)),
    )?;
    drop(one);
    drop(two);
    restarted.send_sigterm()?;
    restarted.wait_exit_zero()
}
