# The next due moment

## Problem

Make timed outcomes take effect when due and show them to watching callers even while no commands arrive, without spawning a timer per item or bloating the command log on quiet ticks.

## How to recognise it

- An outcome follows deterministically from time and current `App` state alone.
- Many in-memory items each carry their own deadline or completion timestamp.
- Connected callers must see the settled state at the due moment even when the service is otherwise idle.

## Pick

1. **Keep due timestamps inside `App` state.**
   `App::settles_by` and `Projections::next_due` compute the next deadline directly from state; nothing is scheduled in external timer queues.
2. **Settle deterministically across `SettleWindow`.**
   Before applying any command, connection hook or outside change at `now`, `Envelope` calls `App::settle` over `(settled_to, now]`, producing identical state and facts whether settled eagerly or during a later replay.
3. **Wake once at the earliest due projection on a cached `Live` copy.**
   `Simulation` sleeps until work arrives or `Projections::next_due` elapses, then settles `Live`'s cached copy in place (`Live::settled`) and pushes projections and pending inbox facts without writing a log entry.
   The next logged command, connection or outside change promotes that already-settled copy (`Live::apply_batch`, `Live::connected`, `Live::apply_changes`) instead of settling twice.
4. **Never let a stuck deadline starve work.**
   If `Projections::next_due` fails to advance past the wake timestamp, `Simulation` logs an error and suppresses further due wakes until real work arrives.

## Rejected

- **Not a timer task per item:** keeping external timers synchronized across restores and aborts is brittle, and timer firings would have to be logged for replay to match.
- **Not writing a command-log entry on every quiet wake:** the `SQLite` log would grow continuously with wall-clock time while nobody acts.

## Example

- **Envelope settling and live copy promotion:** `crates/runtime/src/envelope.rs` (`App::settles_by`, `App::settle`, `SettleWindow`, `Settling`) and `crates/runtime/src/live.rs` (`Live::settled`, `Live::apply_logged`).
- **Due wake loop:** `crates/runtime/src/projections.rs` (`Projections::next_due`) and `crates/server/src/threads.rs` (`Simulation`).
- **Reference deadline refund:** `examples/counter/src/counter.rs` (`Counter::next_due`, `Counter::settles_by`, `Counter::settle`, `Counter::on_connected`).
- **Tests:**
  - `crates/runtime/src/live/tests.rs::settled_copy_advances_in_place_and_promotes_with_pending_facts`
  - `crates/runtime/src/live/tests.rs::live_matches_direct_envelope_and_replay_across_interleaved_ops`
  - `crates/server/src/threads/tests/projections.rs::a_batch_connection_and_change_each_log_on_top_of_the_view_a_wake_settled`
  - `crates/server/src/threads/tests/projections.rs::projections_still_due_after_their_push_starve_neither_work_nor_the_stop`
  - `examples/counter/src/counter.rs::a_participant_connecting_after_the_deadline_logs_the_refund_once`
  - `examples/counter/src/counter.rs::a_refund_logged_by_a_connection_replays_to_the_same_counter`
