# A push that keeps only the latest

## Problem

Show each connected caller the live state they watch as it changes, without queueing versions a slow connection will never need, and without rebuilding parts that did not change.

## How to recognise it

- State changes many times while a client watches it, and only its newest version matters.
- A slow or reconnecting client needs the latest state, not every intermediate value.
- Some parts are shared by every caller, while other parts belong to one caller alone.

## Pick

1. **Track changed parts with in-memory revisions.**
   Bump an in-memory revision on each state slice whenever an entry or settling alters it; keep revisions out of snapshots and equality checks.
2. **Project whole parts, and only the changed ones.**
   `Projections` compares each part's revision against the revision last pushed and rebuilds only changed parts.
   Replace each part whole rather than diffing fields; split any part that grows too large into smaller keyed parts (`ProjectionPartKey`).
3. **Keep only the latest value per key.**
   Shared broadcasts sit in single-slot `PushChannels::push_shared` channels (`SharedPushKey`), so slow connections skip superseded versions.
   Each online caller's outbox (`PushChannels::push_for_online`, scoped by `OutboxSeq`) replaces unsent older versions of a part in place, supports part withdrawals, and drops when the caller's last socket closes.
4. **Prime newcomers from the latest.**
   A newly admitted connection receives the latest value of each active shared and caller-specific part before following subsequent updates, and pending pushes flush before a command's own reply on the wire.

## Rejected

- **Not queueing every update per connection:** a slow socket's memory backlog grows with superseded values it will immediately overwrite.
- **Not field-level patches:** clients must hold the exact base state the server diffed against, and any skipped frame requires a full resync.
- **Not rebuilding every part on every batch:** projection cost would scale with total state size instead of what changed.

## Example

- **Projection trait and session scoping:** `crates/runtime/src/projections.rs` (`Projections`, `ProjectionArgs`, `OutboxSeq`).
- **Latest-only channels and per-caller outboxes:** `crates/server/src/pushes.rs` (`PushChannels`, `SharedPushKey`, `ProjectionPartKey`, `Projected`, `ToEveryone`, `Pushes`).
- **Minimal projection wiring:** `examples/counter/src/main.rs` (`ViewPart`, `Totals`).
- **Tests:**
  - `crates/server/src/clients/tests/pushes.rs::a_part_pushed_again_replaces_only_itself_for_a_connection_that_hasnt_written_it`
  - `crates/server/src/clients/tests/pushes.rs::a_second_connection_starts_with_the_latest_of_each_of_its_callers_parts`
  - `crates/server/src/clients/tests/pushes.rs::a_shared_push_made_again_reaches_every_caller_only_as_its_latest`
  - `crates/server/src/clients/tests/pushes.rs::pushes_waiting_when_a_command_is_answered_go_out_before_its_reply_in_wire_order`
  - `crates/server/src/clients/tests/pushes.rs::a_withdrawal_tells_open_connections_and_one_opened_later_gets_neither_it_nor_its_parts`
  - `crates/server/src/clients/tests/pushes.rs::a_callers_outbox_goes_with_their_last_connection`
