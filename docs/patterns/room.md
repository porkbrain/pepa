# A room

## Problem

Run short-lived interactive state shared by a few callers (such as a fixed-tick session) without writing every tick or move to the command log or `SQLite` snapshots, while keeping stakes safe across deploys and crashes.

## How to recognise it

- Only a small group of callers takes part, over seconds or minutes rather than the service's lifetime.
- Moves or ticks happen many times a second, often as compact binary frames, and only the opening stakes and final settlement matter after the room ends.
- The room could later run in its own process or on another machine without changing how the main service judges stakes or how clients connect.

## Pick

1. **Log only the opening message and the ending.**
   Opening a room is a normal logged command that deducts each participant's stake at once and records an opening message carrying all inputs the room needs: room id, participants, stake, deterministic seed, rules version and refund deadline.
2. **Talk only in messages.**
   The simulation delivers newly committed live log entries to `ServiceRooms::on_committed` (never during snapshot restore or log-following catch-up).
   A finished room submits its deterministic settlement command back through `CommandSink` under the room's id until confirmed, so a repeat changes nothing and neither side reads the other's state.
3. **Give each room its own binary-capable `WebSocket`.**
   Clients open a separate authenticated `WebSocket` routed by `RoomSockets`, exchanging binary or text frames with optional stateless `permessage-deflate` while `Clients` closes room sockets alongside main sockets on handoff, shutdown or caller ban.
4. **Refund past the deadline and on crash; hand over on planned deploys.**
   The main app's next-due settlement refunds locked stakes once `now >= deadline` and refuses any late result for that room.
   `ServiceRooms::pause` holds paused rooms in memory during a drain (so an aborted handoff resumes them intact) and passes their opaque `RoomHandover` bytes over the peer socket inside `FromPredecessor::SwitchAt` and `FromPredecessor::SnapshotAt`, whereas an unplanned crash cold-starts with no room handover and refunds at the deadline.

## Rejected

- **Not logging every room move or tick in the main command log:** high-rate tick input bloats `SQLite` WAL writes, snapshots and replay tail times with transient state nobody queries once the room settles.
- **Not sharing mutable state between the room task and `App`:** direct reads or writes break single-threaded determinism and block moving rooms out of process later.
- **Not persisting running rooms inside `SQLite` snapshots:** periodic snapshots would serialize ephemeral tick state on the hot path and couple durable schema migrations to short-lived room internals, when a deadline refund already makes crashes safe.

## Example

- **Lifecycle and peer handover:** `crates/lifecycle/src/lib.rs` (`RoomHandover`), `crates/lifecycle/src/input.rs` (`FromPredecessor`) and `crates/runtime/src/peer.rs` (compact hex `rooms` field on `SnapshotAt` and `SwitchAt`).
- **Server socket routing and settlement channel:** `crates/server/src/rooms.rs` (`RoomSockets`, `RoomUpgrade`, `ServiceRooms`, `CommandSink`, `NoRooms`), `crates/server/src/ws.rs` (`Incoming::Binary`, `BinaryMessage`, `pieces_of`), `crates/server/src/clients/connection.rs` and `crates/server/src/threads.rs` (`Simulation::with_rooms`).
- **Reference app and fixed-tick room:** `examples/counter/src/counter.rs` (`OpenRoom`, `SettleRoom`, `Counter::next_due`) and `crates/server/tests/process/rooms.rs` (`CounterRooms`).
- **Tests:**
  - `crates/server/src/ws/tests.rs::binary_message_lazily_deflates_once_and_fragments_with_binary_opcode`
  - `crates/server/src/ws/tests.rs::socket_receives_fragmented_non_utf8_binary_and_enforces_caps`
  - `crates/server/src/rooms/tests.rs::live_commits_pause_resume_and_command_sink_settlement_flow_through_simulation`
  - `crates/server/src/rooms/tests.rs::follower_replay_skips_room_notifications_and_successor_settles_handed_over_room`
  - `crates/runtime/src/peer/tests.rs::snapshot_and_switch_lines_encode_room_handover_as_compact_hex`
  - `examples/counter/src/simulation/steps/tests.rs::model_carries_active_rooms_across_log_and_snapshot_handoffs_resumes_and_wipes_on_crash`
