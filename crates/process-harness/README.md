# pepa-process-harness

Runs a real service binary under an in-process imitation of `systemd` (`Type=notify-reload`), for integration tests of handoffs, crash recovery and graceful stops.

- `Unit` (`unit.rs`) manages socket activation (`LISTEN_FDS`), `NOTIFY_SOCKET` barriers and `MAINPID=` tracking (`notifications.rs`), `SIGHUP` reloads, `SIGTERM` stops, `SO_REUSEPORT` `/metrics` scraping, and process-group teardown (`group.rs`).
- `StandaloneProcess` (`standalone.rs`) spawns the binary without `systemd` environment variables.
- `ChangeFeed` (`change_feed.rs`) serves long-polled outside-change pages (`after=<seq>&freeze=<state>`).

## Usage and waits

1. Pass `Unit::new` a `UnitArgs` matching the service's `Handover` mode and a closure that writes the configuration and initial store for `ReservedAddresses`, returning `ConfiguredService` (`ServiceCommand`).
2. Call `end_groups_on_ending_signals` once before starting processes so child process groups are killed if the test runner aborts a timed-out test.
3. Drive the lifecycle with `start`, `wait_ready`, `hand_off` (or `begin_reload` / `finish_hand_off`) and `stop`.

Every wait blocks on `TestWake` or `pidfd` readiness rather than fixed sleeps, attaching collected `stderr` and supervisor logs (`with_logs`) on failure.
The log matcher reads plain-text `tracing` output at `info` level (without ANSI colours or JSON formatting) and relies on the test runner's `slow-timeout` (configured in `.config/nextest.toml`) to bound deadlocks.

## Crash trials and build profile

`crash_trials` (`crash_trials.rs`) pairs every `pepa-lifecycle` transition in `Mode::ColdStart` and `Mode::Successor` with `run_recovery_scenario` (`RecoveringService`), documenting why unreachable edges are skipped.
To keep crash-point scenarios deterministic:

- Anchor log searches on the `LogCursor` returned by a prior `wait_for_log` or `wait_for_logs_unless_crashed` rather than sampling the log's current end, because pipe reads lag behind child writes.
- Wait explicitly for timed prerequisites (such as a periodic snapshot) before advancing to the next phase.
- Reproduce a suspected timing race by widening the racing interval rather than rerunning.

Because `pepa-runtime`'s crash points compile out without `cfg(debug_assertions)`, this crate exports its API only when `debug-assertions = true` is enabled on the test profile.
