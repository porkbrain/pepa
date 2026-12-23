//! The harness's own rules, over shell scripts that log what a service would.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::OnceLock;

use pepa_lifecycle::{Handover, TRANSITIONS};
use pepa_primitives::Freeze;
use rustix::process::{Pid, Signal, kill_process};

use crate::transitions::{
    FROZEN_SNAPSHOT_DUE, FROZEN_SNAPSHOT_WRITTEN, HANDOFF_FAILED, RESTORED_BY_LOG,
    RESTORED_BY_SNAPSHOT, RUNNING_SNAPSHOT_WRITTEN, SUCCESSOR_TOOK_OVER_FROZEN, TAKEOVER_SUCCEEDED,
};
use crate::{
    COLD_START_TOOK_OVER, ConfiguredService, CrashTrial, LogCursor, MAIN_PID_UNSENT, MainExitCode,
    NotifySocket, RefusedStart, RestartPolicy, SUCCESSOR_TOOK_OVER, ServiceCommand,
    StandaloneProcess, TestWake, Unit, UnitArgs, crash_trials, end_groups_on_ending_signals,
};

/// Sends what a service would to `address`, as a shell can't.
fn notify(address: &str, message: &str) {
    use std::os::linux::net::SocketAddrExt;
    use std::os::unix::net::{SocketAddr, UnixDatagram};
    let name = address.strip_prefix('@').expect("an abstract address");
    let address = SocketAddr::from_abstract_name(name).expect("an address");
    UnixDatagram::unbound()
        .and_then(|socket| socket.send_to_addr(message.as_bytes(), &address))
        .expect("a sent notification");
}

fn end_groups_once() {
    static LISTENING: OnceLock<()> = OnceLock::new();
    LISTENING.get_or_init(|| end_groups_on_ending_signals().expect("signals to listen for"));
}

const RESTARTED: &str = "the main process failed and the unit restarted";

fn shell(script: &str) -> ServiceCommand {
    ServiceCommand::new("sh").arg("-c").arg(script)
}

/// Logs `up`, then each of `lines` once reloaded.
fn logs_on_reload(lines: &[&str]) -> ServiceCommand {
    let logged: Vec<String> = lines
        .iter()
        .map(|line| format!("echo \"{line}\" >&2"))
        .collect();
    shell(&format!(
        "trap '{}' HUP; echo up >&2; while :; do sleep 3600 & wait; done",
        logged.join("; ")
    ))
}

fn unit(serve: ServiceCommand, restart: RestartPolicy) -> Unit {
    end_groups_once();
    let args = UnitArgs {
        handover: Handover::Log,
        restart,
        crash_at: None,
        notify_socket: NotifySocket::Kept,
        wake: TestWake::new().expect("a wake"),
    };
    let mut unit = Unit::new(args, |_| {
        Ok(ConfiguredService {
            store: PathBuf::new(),
            serve,
        })
    })
    .expect("a unit");
    unit.start().expect("a started unit");
    unit
}

#[test]
fn every_text_the_waits_look_for_is_an_edge_the_lifecycle_logs() {
    let edges: Vec<String> = TRANSITIONS
        .iter()
        .map(|edge| {
            format!(
                "before={:?} input={:?} after={:?}",
                edge.from, edge.input, edge.to
            )
        })
        .collect();
    for text in [
        COLD_START_TOOK_OVER,
        SUCCESSOR_TOOK_OVER,
        SUCCESSOR_TOOK_OVER_FROZEN,
        MAIN_PID_UNSENT,
        RESTORED_BY_LOG,
        RESTORED_BY_SNAPSHOT,
        RUNNING_SNAPSHOT_WRITTEN,
        FROZEN_SNAPSHOT_DUE,
        FROZEN_SNAPSHOT_WRITTEN,
    ] {
        assert!(edges.iter().any(|edge| edge == text), "{text}");
    }
    assert!(edges.iter().any(|edge| edge.contains(TAKEOVER_SUCCEEDED)));
    for texts in HANDOFF_FAILED {
        assert!(
            edges
                .iter()
                .any(|edge| texts.iter().all(|text| edge.contains(text))),
            "{texts:?}"
        );
    }
}

/// The script never sends `READY=1`, so a wait for that first would hang.
#[test]
fn a_handoff_fails_at_once_when_the_predecessor_keeps_the_service() {
    let kept = "before=Running input=SuccessorGone after=Running";
    let mut unit = unit(logs_on_reload(&[kept]), RestartPolicy::Never);
    unit.wait_for_log(LogCursor::START, "up").expect("up");
    let failure = unit.hand_off(Freeze::Unfrozen).expect_err("a failure");
    assert!(failure.contains(kept), "{failure}");
}

#[test]
fn a_handoff_by_another_mode_than_the_units_fails() {
    let mut unit = unit(
        logs_on_reload(&[RESTORED_BY_SNAPSHOT, SUCCESSOR_TOOK_OVER]),
        RestartPolicy::Never,
    );
    unit.wait_for_log(LogCursor::START, "up").expect("up");
    let failure = unit.hand_off(Freeze::Unfrozen).expect_err("a failure");
    let mismatch = "expected a handover by Log, got Some(Snapshot)";
    assert!(failure.starts_with(mismatch), "{failure}");
}

#[test]
fn a_handoff_fails_at_once_when_the_unit_restarts() {
    let script = "trap 'exit 1' HUP; echo up >&2; while :; do sleep 3600 & wait; done";
    let mut unit = unit(shell(script), RestartPolicy::OnFailure);
    unit.wait_for_log(LogCursor::START, "up").expect("up");
    let failure = unit.hand_off(Freeze::Unfrozen).expect_err("a failure");
    assert!(failure.starts_with(RESTARTED), "{failure}");
    assert_eq!(unit.restarts().get(), 1);
}

/// A cold start's `READY=1` would otherwise pass for the successor's.
#[test]
fn a_handoff_fails_when_the_successor_dies_between_its_takeover_and_being_ready() {
    let script = format!(
        "trap 'echo \"{RESTORED_BY_LOG}\" >&2; echo \"{SUCCESSOR_TOOK_OVER}\" >&2; exit 1' HUP; \
         echo up >&2; while :; do sleep 3600 & wait; done"
    );
    let mut unit = unit(shell(&script), RestartPolicy::OnFailure);
    unit.wait_for_log(LogCursor::START, "up").expect("up");
    let failure = unit.hand_off(Freeze::Unfrozen).expect_err("a failure");
    assert!(failure.starts_with(RESTARTED), "{failure}");
}

#[test]
fn a_handoff_fails_at_once_when_the_successor_cannot_send_that_it_is_ready() {
    let unsent = "ERROR pepa_server::ports: notifying systemd e=not sent: gone notice=Ready";
    let mut unit = unit(
        logs_on_reload(&[RESTORED_BY_LOG, SUCCESSOR_TOOK_OVER, unsent]),
        RestartPolicy::Never,
    );
    unit.wait_for_log(LogCursor::START, "up").expect("up");
    let failure = unit.hand_off(Freeze::Unfrozen).expect_err("a failure");
    assert!(failure.contains(unsent), "{failure}");
    assert!(
        failure.starts_with("the successor couldn't send"),
        "{failure}"
    );
}

#[test]
fn a_wait_fails_at_once_when_a_unit_that_never_restarts_loses_its_main_process() {
    let mut unit = unit(shell("echo no store >&2; exit 1"), RestartPolicy::Never);
    let failure = unit.wait_ready().expect_err("a failure");
    assert!(failure.contains("exited (Failure)"), "{failure}");
    assert!(failure.contains("no store"), "{failure}");
}

#[test]
fn a_refused_start_tells_its_exit_code_and_is_never_restarted() {
    let mut unit = unit(shell("exit 65"), RestartPolicy::OnFailure);
    let refused = RefusedStart {
        code: MainExitCode::new(65),
        notifications: Vec::new(),
    };
    assert_eq!(unit.wait_for_refused_start(), Ok(refused));
    assert_eq!(unit.restarts().get(), 0);
}

#[test]
fn a_wait_for_a_refused_start_fails_when_the_process_is_killed() {
    let mut unit = unit(shell("kill -KILL $$"), RestartPolicy::Never);
    let failure = unit.wait_for_refused_start().expect_err("a failure");
    assert!(
        failure.starts_with("the main process was killed"),
        "{failure}"
    );
}

/// The process then runs on, so a wait for its exit alone would hang.
#[test]
fn a_wait_for_a_refused_start_fails_at_once_when_the_service_is_ready() {
    let mut unit = unit(shell("while :; do sleep 3600; done"), RestartPolicy::Never);
    notify(&unit.notify_address(), "READY=1");
    let failure = unit.wait_for_refused_start().expect_err("a failure");
    assert!(failure.starts_with("the service started"), "{failure}");
}

/// The main process is gone by then, and only the end of its group is waited
/// for: a child that ends once the message is in.
#[test]
fn a_wait_for_a_refused_start_fails_when_the_service_is_ready_as_it_exits() {
    // Short sleeps, as a signal just before a `wait` would be slept through.
    let script = r#"
        trap 'exit 65' USR1
        sh -c "
            trap 'echo ending \$\$ >&2' TERM
            trap 'exit 0' USR1
            kill -USR1 \$PPID
            while :; do sleep 0.01; done
        " &
        while :; do sleep 0.01; done
    "#;
    let mut unit = unit(shell(script), RestartPolicy::Never);
    let (address, log) = (unit.notify_address(), unit.service_log());
    let ready_once_ending = std::thread::spawn(move || {
        let child = loop {
            let ending = log.find_since(LogCursor::START, |line| {
                line.strip_prefix("ending ")?.parse().ok()
            });
            if let Some((_, pid)) = ending {
                break Pid::from_raw(pid).expect("a pid");
            }
            std::thread::yield_now();
        };
        notify(&address, "READY=1");
        while !log.contains("supervisor: READY=1") {
            std::thread::yield_now();
        }
        kill_process(child, Signal::USR1).expect("a signalled child");
    });
    let failure = unit.wait_for_refused_start().expect_err("a failure");
    ready_once_ending.join().expect("the message sent");
    assert!(failure.starts_with("the service started"), "{failure}");
}

#[test]
fn a_unit_counts_the_takeovers_its_processes_logged() {
    let mut unit = unit(
        logs_on_reload(&[COLD_START_TOOK_OVER, SUCCESSOR_TOOK_OVER, "last"]),
        RestartPolicy::Never,
    );
    unit.wait_for_log(LogCursor::START, "up").expect("up");
    assert_eq!(unit.takeovers().get(), 0);
    unit.begin_reload().expect("a reload");
    unit.wait_for_log(LogCursor::START, "last").expect("last");
    assert_eq!(unit.takeovers().get(), 1);
}

#[test]
fn a_unit_whose_every_start_fails_stops_restarting() {
    let mut unit = unit(shell("exit 1"), RestartPolicy::OnFailure);
    let failure = unit.wait_ready().expect_err("a failure");
    assert!(
        failure.starts_with("the unit restarted too often"),
        "{failure}"
    );
}

#[test]
fn a_standalone_wait_fails_with_the_log_when_the_process_exits() {
    end_groups_once();
    let wake = TestWake::new().expect("a wake");
    let mut process =
        StandaloneProcess::spawn(&shell("echo no store >&2; exit 3"), wake).expect("a process");
    let failure = process.wait_until_running().expect_err("a failure");
    assert!(failure.contains("no store"), "{failure}");
}

#[test]
fn a_panic_in_the_log_fails_a_clean_stop() {
    let script = "trap 'exit 0' TERM; echo \"thread 'main' panicked at x\" >&2; while :; do sleep 3600 & wait; done";
    let mut unit = unit(shell(script), RestartPolicy::Never);
    unit.wait_for_log(LogCursor::START, "panicked").expect("up");
    let failure = unit.stop().expect_err("a failure");
    assert!(failure.contains("panicked"), "{failure}");
}

#[test]
fn every_crash_trial_has_a_name_of_its_own() {
    let trials = crash_trials();
    let names: BTreeSet<String> = trials.iter().map(CrashTrial::name).collect();
    assert_eq!(names.len(), trials.len());
}
