# pepa-example-counter

Reference `App` implementation (`Counter`), inbox (`AdditionsInbox`), standalone binary (`counter`) and deterministic multi-process simulation.
`pepa-server`'s live process suite runs the same app.

- **`Counter`** (`src/counter.rs`): maintains a saturating `CounterValue` per `CallerId`, emits versioned `CounterFact::Added` facts, and responds to `CounterChange` freeze flips.
- **Rooms** (`OpenRoom`, `SettleRoom`, `RoomRecord`): locks per-participant stakes on open, credits deterministic payouts idempotently on settle, refunds open rooms once `now >= deadline`, and logs `CounterCommand::CollectRefund` via `App::on_connected` when a participant reconnects past an unsettled deadline.
- **`AdditionsInbox`** (`src/inbox.rs`): folds `CounterFact` batches into the `additions` table declared by `TABLES`.
- **`counter` binary** (`src/main.rs`, `src/conf.rs`, `tests/cli.rs`): minimal `Service` pushing changed per-caller totals (`Totals`) without an inbox; `src/client.rs` implements the `add` test subcommand, which downstream services omit.

## Deterministic simulation

`src/simulation/` simulates `systemd` (`Restart=on-failure`, `KillMode=control-group`) and multiple concurrent service processes on one thread, each driving a real `pepa_runtime::Driver` and real `pepa_store::Store` connections without an async runtime so `proptest` shrinks failing schedules.
Random `Choice` values and scripted corner cases (`src/simulation/scripts.rs`) interleave step completions and pre-/post-commit failures, delayed takeover replies, timers, signals, periodic snapshots, inbox folds, duplicate commands, broken peer links, `SIGHUP` reloads, `SIGTERM` stops and outside epoch intruders:

- **Safety after every step** (`src/simulation/checks.rs`): at most one process holds the owning writer epoch, its `Counter` and applied `Seq` match `Reference`, `additions` matches `Reference` up to `facts_folded` (which never exceeds `fact_head` or regresses), `EpochLost` fold rounds write nothing, and active in-process rooms correspond to `RoomRecord::Open`.
- **Liveness once settled**: an active unit converges to a single main owner with an armed periodic snapshot timer, zero lost acknowledged commands, and per-caller folded deltas summing to each caller's `CounterValue`.
- **Two test tiers**: this synchronous simulation shrinks subtle state-machine and `SQLite` interleavings, while `pepa-server`'s `crates/server/tests/process/` suite crashes and hands over real child processes over live sockets.
  Not `madsim` or `turmoil`: reordering step completions and store faults needs no simulated network stack.
