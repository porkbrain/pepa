//! End-to-end process test of the `counter` binary (`init`, `serve`, `add`,
//! `/metrics`, `SIGHUP` handoff and `SIGTERM` shutdown) without sleeps.

use std::path::{Path, PathBuf};
use std::process::Command;

use pepa_lifecycle::Handover;
use pepa_primitives::Freeze;
use pepa_process_harness::{
    ConfiguredService, MainExit, NotifySocket, RestartPolicy, ServiceCommand, TestWake, Unit,
    UnitArgs, end_groups_on_ending_signals, with_logs,
};

fn counter_binary() -> PathBuf {
    if let Some(path) = std::env::var_os("CARGO_BIN_EXE_counter") {
        return PathBuf::from(path);
    }
    let test_exe = std::env::current_exe().expect("current test executable");
    let deps_dir = test_exe.parent().expect("deps directory");
    let target_dir = deps_dir.parent().expect("profile directory");
    target_dir.join("counter")
}

fn run_counter_cli(binary: &Path, args: &[&str]) -> String {
    let output = Command::new(binary)
        .args(args)
        .output()
        .expect("spawned counter command");
    assert!(
        output.status.success(),
        "counter {args:?} failed ({:?}): {}",
        output.status.code(),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).expect("utf-8 stdout")
}

#[test]
fn counter_cli_initializes_serves_metrics_hands_over_and_stops_cleanly() {
    end_groups_on_ending_signals().expect("signal handlers installed");
    let binary = counter_binary();
    let dir = tempfile::TempDir::new_in("/dev/shm")
        .or_else(|_| tempfile::tempdir())
        .expect("scratch dir");
    let dir_arg = dir.path().to_str().expect("utf-8 path");

    let init_out = run_counter_cli(&binary, &["init", dir_arg]);
    assert!(init_out.contains("counter.toml"), "{init_out}");

    let config_path = dir.path().join("counter.toml");
    let store_path = dir.path().join("counter.sqlite");
    let wake = TestWake::new().expect("test wake");
    let mut unit = Unit::new(
        UnitArgs {
            handover: Handover::Log,
            restart: RestartPolicy::Never,
            crash_at: None,
            notify_socket: NotifySocket::Kept,
            wake,
        },
        |addresses| {
            let raw = std::fs::read_to_string(&config_path).map_err(|e| e.to_string())?;
            let mut doc: toml::Table = toml::from_str(&raw).map_err(|e| e.to_string())?;
            doc.insert(
                "listen".to_owned(),
                toml::Value::String(addresses.listen.to_string()),
            );
            if let Some(toml::Value::Table(telemetry)) = doc.get_mut("telemetry") {
                telemetry.insert(
                    "metrics".to_owned(),
                    toml::Value::String(addresses.metrics.to_string()),
                );
            }
            let updated = toml::to_string(&doc).map_err(|e| e.to_string())?;
            std::fs::write(&config_path, updated).map_err(|e| e.to_string())?;
            let config_str = config_path.to_str().ok_or("non-utf8 config path")?;
            Ok(ConfiguredService {
                store: store_path.clone(),
                serve: ServiceCommand::new(&binary).arg("serve").arg(config_str),
            })
        },
    )
    .expect("configured unit");

    let config_arg = config_path.to_str().expect("utf-8 config path");
    let result = (|| -> Result<(), String> {
        unit.start()?;
        unit.wait_ready()?;

        let first_add = run_counter_cli(&binary, &["add", config_arg, "7", "5"]);
        if !first_add.contains("\"Value\":5") {
            return Err(format!("expected Value:5 in output: {first_add}"));
        }

        let metrics = unit.scrape_until("counter_build_info served", |body| {
            body.contains("counter_build_info")
        })?;
        if !metrics.contains("counter_build_info") {
            return Err(format!("missing counter_build_info: {metrics}"));
        }

        unit.hand_off(Freeze::Unfrozen)?;

        let second_add = run_counter_cli(&binary, &["add", config_arg, "7", "3"]);
        if !second_add.contains("\"Value\":8") {
            return Err(format!("expected Value:8 after handoff: {second_add}"));
        }

        match unit.stop()? {
            MainExit::Success => Ok(()),
            MainExit::Failure => Err("counter exited non-zero on SIGTERM".to_owned()),
        }
    })();

    if let Err(message) = result {
        panic!("{}", with_logs(&message, &unit.logs()));
    }
}
