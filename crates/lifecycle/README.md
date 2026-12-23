# pepa-lifecycle

Pure state machine for a service process's boot, handoff and shutdown.
A runtime feeds `Lifecycle::step` an `Input` and performs the returned `Effect` list in order.
`docs/generated/lifecycle.md` (diagram and transition table) is generated from `TRANSITIONS` by `just gen`.

## Paths

- **Cold start** (first boot, `systemctl restart`, crash recovery): restore the latest snapshot plus any command-log tail after it, then take over.
- **Handoff** (`systemctl reload`): the predecessor keeps serving while the successor prepares.
  When rules match (`PreparedToCatchUp`), the successor enters `Following` under `Settings::follow_timeout` (defaulting to `Timeouts::following`), catches up from the latest snapshot (`CatchUp` -> `CaughtUp`), verifies an early periodic snapshot's `SHA-256` digest (`AskFingerprint` -> `Fingerprint`, `CheckFingerprint` -> `FingerprintMatched`), announces `ReadyToSwitch`, continues polling (`FollowLog`) under `Timeouts::standby`, and replays up to `SwitchAt` once the predecessor drains.
  When rules differ, catch-up fails (`FollowFailed`), or following times out before `ReadyToSwitch`, the successor drops followed state (`DropFollowed`) and sends `Ready`, so the predecessor drains and writes a final snapshot (`SnapshotAt`) for the successor to restore.
  Open in-process rooms paused by `StopSimulation` (`RoomHandover`) ride inside `SwitchAt` or `SnapshotAt` into `StartSimulation` without entering `SQLite`, and unpause in place if the predecessor resumes.
  Either way, the successor takes over at the head the predecessor named, notifies `systemd` (`MAINPID=`, `READY=1`), sends `TookOver`, and lets the predecessor exit.
- Cold start and handoff share every state except `Standby` and `Following`, so every deploy exercises the recovery path.

## Ownership and failure

- **Single ownership commit (`TakeOver`):** an immediate `SQLite` transaction compare-and-sets `epoch` and `log_head` (`Claim`) and applies pending migrations; every cold start, successor and resuming predecessor competes through it.
- Every log append and snapshot write verifies `epoch` inside its transaction, treating a mismatch as `Fatal::EpochLost`, and pre-takeover failures leave persisted data and schema versions untouched.
- **`Failed` exits without writing a snapshot** (exit code `0` when `SIGTERM` triggered it, non-zero otherwise), covering boot errors, `Fatal::LogWriteFailed`, `Fatal::EpochLost`, drain or persist timeouts, and an unsent successor `MAINPID=`.
- Snapshot failures on shutdown exit non-zero through `Exiting` without losing acknowledged commands; during a handoff, snapshot or final-replay failure aborts the successor so the predecessor resumes, waiting first for any in-flight periodic snapshot write.
- A predecessor whose resume takeover conflicts waits in `Exiting` for the successor's `TookOver` (sent only after `MAINPID=` is confirmed) before exiting `0`, or exits non-zero on `SuccessorGone` or timeout so `systemd` restarts the unit.

## Signals, `systemd` and timers

- `SIGTERM` before takeover transitions to `Failed` with exit code `0` (sending `Abort` if a successor); during drain, persist or `AwaitingSuccessor` it is remembered so any fallback drains and exits instead of staying up.
- Only the main process notifies `systemd` (`Type=notify-reload`, `NotifyAccess=all`), using `sd_notify` barriers so `MAINPID=` lands before the predecessor exits and avoiding premature `STOPPING=1` if a successor already won.
- `Lifecycle` emits `StartTimer { id, .. }` and ignores `TimerFired(id)` for any stale `TimerId`; compiled-in `Timeouts` bound every waiting state, `Freeze` crosses handoffs through `Restored::freeze`, and at most one periodic snapshot write runs at a time.
