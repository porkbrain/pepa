# Logged changes from an outside service

## Problem

Bring state or outcomes from another process into an in-memory `pepa` service without blocking the simulation thread on network I/O or breaking deterministic replay.

## How to recognise it

- An in-memory service depends on decisions owned by another service over the network (such as account standing, bans or operator freezes).
- Replaying the command log from a snapshot must reach the exact same state without contacting the outside service again.
- The simulation must keep serving commands while the outside service is slow or unreachable.

## Pick

1. **Number outside events in an append-only change feed.**
   The outside service assigns each event a monotonic `ChangeSeq`.
   Because encoded changes live in the command log, enum variants are only appended and receivers deploy a new variant before the sender emits it.
2. **Poll off the simulation thread through `ChangePoller`.**
   A background `ChangePoller` fetches pages after the last applied `ChangeSeq` and delivers them through `ChangeSink`, backing off on errors while the simulation continues.
3. **Apply and persist changes like a command batch.**
   `Simulation` passes each batch to `Live::apply_changes` (`Envelope::apply_changes`), which skips any `ChangeSeq <= last_change`, settles up to `now`, updates `Freeze` (`App::freeze_of`, `App::on_freeze`) and state (`App::apply_change`), and appends `LogEntry` rows under `Origin::Change`.
   `Envelope::snapshot` records `last_change`, so recovery and handoff replay reproduce the exact interleaving offline.
4. **Gate newly minted tokens on `Standing`.**
   `Standing` mirrors the latest applied `ChangeSeq` and banned `CallerId` set for lock-free connection admission without round-tripping through the simulation thread.
   When an `Authenticated` token names `changes` ahead of `Standing`, `HTTP` admission waits up to `Gate::join_wait` for polling to catch up before rechecking ban status.

## Rejected

- **Not calling the outside service inside `App::apply`:** network latency stalls every command batch, and log replay either repeats external calls or diverges.
- **Not mutating memory from the poller without logging `Origin::Change`:** crash recovery and log-following handoffs lose the update or reorder it relative to commands.
- **Not unnumbered push webhooks:** dropped deliveries or retries across restarts lose or reorder events, whereas polling after `ChangeSeq` is resumable and idempotent.

## Example

- **Envelope and log storage:** `crates/runtime/src/envelope.rs` (`ChangeEntry`, `Envelope::apply_changes`, `App::apply_change`, `App::freeze_of`, `App::on_freeze`), `crates/runtime/src/live.rs` (`Live::apply_changes`) and `crates/store/src/lib.rs` (`Origin::Change`).
- **Background poller and admission gate:** `crates/server/src/threads.rs` (`ChangePoller`, `ChangeSink`, `Work::Changes`), `crates/server/src/standing.rs` (`Standing`, `StandingSource`) and `crates/server/src/clients/http.rs`.
- **Reference poller and feed:** `crates/process-harness/src/change_feed.rs` (`ChangeFeed`) and `crates/server/tests/process/service.rs` (`HttpChangePoller`).
- **Tests:**
  - `crates/runtime/src/envelope/tests.rs::freeze_refuses_waiting_commands_allows_exempt_and_triggers_on_freeze_only_on_flips`
  - `crates/runtime/src/envelope/tests.rs::stepped_back_clock_clamps_entries_and_noops_leave_envelope_unchanged`
  - `crates/server/src/threads/tests/changes.rs::changes_are_logged_once_and_told_to_the_clients_with_who_they_ban`
  - `crates/server/src/threads/tests/changes.rs::a_freeze_and_a_thaw_are_logged_then_told_to_the_lifecycle_and_the_clients`
  - `crates/server/src/clients/tests/admission.rs::an_upgrade_waits_for_the_change_its_token_names`
  - `crates/server/src/clients/tests/admission.rs::a_ban_closes_its_callers_connections_and_refuses_their_upgrades`
