# Facts and an inbox

## Problem

Keep per-caller history for the life of a service without holding it in `App` state, encoding it in every snapshot, or logging caller read marks as commands.

## How to recognise it

- Items accumulate for the whole life of the service and nothing in the simulation's rules reads them back.
- A caller's own marks (read, dismissed, starred) belong to that caller alone and never affect another caller or any app rule.
- Clients watch the newest items live on the `WebSocket` and fetch older pages on demand.

## Pick

1. **Emit facts from the simulation.**
   When an entry applies or settles, `App` records what happened as versioned `Fact` rows stored in `SQLite` alongside the `LogEntry` in the same transaction.
   When a quiet wake settles the live copy without logging an entry, it hands those pending facts to the inbox in memory until the next entry stores them under the same `FactNumber` numbers.
2. **Fold facts into `SQLite` on an inbox thread.**
   A dedicated `InboxThread` reads newly stored facts from `Store`, folds them into app-owned tables (each stored row naming its format version), and advances its folded `FactNumber` cursor.
   Inbox lag or halting on an unknown fact version never stops the simulation thread.
3. **Send caller marks straight to the inbox.**
   Marks arrive on their own `WebSocket` frame (`DecodedFrame::InboxMark`), bypass the command log, and keep working during a freeze.
   A mark naming a fact not yet folded waits in an app-owned waiting table, shows at once on live pushes and `HTTP` pages, and applies in the transaction that folds that fact.
4. **Push the newest slice and page older rows over `HTTP`.**
   The inbox pushes the newest slice and compact mark updates over the `WebSocket` without resending full bodies.
   Older pages read from `SQLite` on a read-only connection (`Readers`) using cursor pagination (`before` the last item id) and a server-capped limit.

## Rejected

- **Not keeping history in `App` behind a cap:** every snapshot encodes it, every replay carries it, callers lose items past the cap, and read marks bloat the command log.
- **Not querying older pages through the simulation thread:** queries contend with command batches and still require in-memory history.
- **Not offset pagination:** items arriving between page fetches shift offsets and duplicate or skip rows.

## Example

- **Emit and store facts:** `crates/runtime/src/envelope.rs` (`Facts`, `App::encode_fact`) and `crates/store/src/lib.rs` (`Fact`, `AppTables`, `Store::facts_after`, `Store::fold`, `Store::write_owned`).
- **Fold and push:** `crates/runtime/src/inbox.rs` (`Inbox`, `read_batch`, `write_batch`, `fold_once`), `crates/server/src/inbox.rs` (`ServedInbox`, `InboxThread`), `crates/server/src/inbox_slot.rs` (`InboxSlot`, `ServedInboxWiring`) and `examples/counter/src/inbox.rs` (`AdditionsInbox`, `TABLES`).
- **Read-only `HTTP` paging and full wiring:** `crates/server/src/routes.rs` (`Readers`), `crates/store/src/lib.rs` (`ReadOnlyStore`) and `crates/server/tests/process/service.rs` (`ServedAdditions`, `AdditionsRoute`).
- **Tests:**
  - `crates/store/tests/store/facts.rs::facts_are_numbered_on_across_appends_and_name_their_entry`
  - `crates/store/tests/store/facts.rs::a_fact_is_kept_until_the_slowest_inbox_has_folded_it`
  - `examples/counter/src/inbox.rs::unknown_fact_version_stops_after_writing_earlier_facts`
  - `crates/server/src/threads/tests/inbox.rs::the_simulation_runs_on_after_the_inbox_halts_at_a_fact_it_can_t_fold`
  - `crates/server/src/threads/tests/inbox.rs::facts_handed_over_pending_are_stored_by_the_next_entry_under_their_numbers_and_not_twice`
  - `crates/server/src/clients/tests/inbox_pushes.rs::a_marks_push_arrives_on_the_socket_before_the_marks_reply`
  - `crates/server/src/clients/tests/inbox_pushes.rs::a_mark_sent_while_the_service_is_frozen_is_taken_and_pushed`
  - `crates/server/src/routes/tests.rs::reads_past_the_service_limit_wait_their_turn_while_reads_are_held`
