# pepa-store

Epoch-fenced `SQLite` storage for a service's durable state: `epoch`, `command_log`, `facts`, `snapshots`, `inboxes` cursors and app-owned tables.
Commands, results, facts and snapshots are opaque bytes here, opened under `Durability::SyncAtCheckpoint` (`pepa_primitives::sqlite`) so process crashes lose nothing acknowledged while `WalCheckpoints` selects `SQLite` or `Litestream` checkpointing.

- **Epoch-checked writes:** `append`, `write_snapshot`, `fold` and `write_owned` each run in an `IMMEDIATE` transaction that checks `service.epoch` first.
- **Stored log head and atomic migration on takeover:** `take_over` compare-and-sets `service.epoch` and `service.log_head` (`Claim`) so log pruning never obscures the head, applying pending framework (`user_version`) and app (`service.app_schema`) migrations in the same transaction.
- **Open modes (`AppTables`):** `open` creates or migrates a store when needed without taking a write lock on an already-current file; `open_unmigrated` opens an existing store down to `oldest_schema` without migrating so pre-takeover failures leave the old binary's schema intact; `open_existing` requires the exact current framework and app schemas for post-takeover worker connections.
- **Atomic command batches and gap-free facts:** `append` writes a whole `LogEntry` slice and its numbered `Fact` rows in one transaction under `Origin::Caller` or `Origin::Change` (caller `0`).
- **Inbox folding (`Store::fold`):** verifies `epoch`, checks `after` against `inboxes.facts_folded` and `through <= fact_head`, advances the cursor and runs the app's write closure atomically; `unfolded_facts` measures lag from the slowest inbox.
- **Snapshots and bounded retention:** `write_snapshot` records snapshots at or behind `log_head` (updating differing bytes if rewritten at the same `Seq`), and `keep` prunes old snapshots, log entries and already-folded facts in short epoch-checked transactions while preserving recent snapshots and daily UTC checkpoints within the retention window.
- **Read-only snapshots and live copies:** `ReadOnlyStore` runs read closures inside a consistent `WAL` snapshot transaction (`is_healthy` reports poisoned handles), and `open_copy` creates a `VACUUM INTO` copy for offline checks.
