# A SQL service

## Problem

Serve relational records with secondary lookups, joins and uniqueness constraints across restarts without holding the dataset in memory or blocking concurrent reads behind writes.

## How to recognise it

- State consists of relational rows (accounts, sessions, registries, audit logs) rather than a single in-memory simulation loop.
- Writes are infrequent and must survive a power cut once answered, while concurrent reads outnumber writes.
- Deploys can drain in-flight `HTTP` requests over inherited `systemd` sockets without an in-memory state handoff.

## Pick

1. **Compose the foundational crates without `pepa-runtime` or `pepa-server`.**
   Build directly on `pepa-primitives` (`sqlite` feature), `pepa-listener`, `pepa-tls` and `pepa-telemetry`, calling `pepa_primitives::abort_on_panic()` at startup.
2. **Open one WAL database with `Durability::SyncEveryCommit` and append-only migrations.**
   Open the writer with `pepa_primitives::sqlite::open` (or `open_existing` for admin commands that must not migrate) using an append-only `migrations` slice tracked in `user_version` and `WalCheckpoints` matching whether Litestream replicates the WAL.
   Validate migrations before deploy on a `VACUUM INTO` snapshot via `pepa_primitives::sqlite::copy`.
3. **Isolate one writer and read-only snapshots off the async runtime.**
   Open read-only connections with `pepa_primitives::sqlite::open_read_only` after the writer initializes the WAL, and dispatch `rusqlite` closures through `tokio::task::spawn_blocking` so disk syncs never stall `tokio` worker threads.
4. **Serve `HTTPS` with bounded `Drainer` shutdown over `systemd` sockets.**
   Inherit sockets via `listenfd`, signal readiness with `pepa_listener::systemd::notify`, and serve connections through `pepa_listener::accept`, `pepa_listener::accept_tls` and `pepa_listener::drive_http` (`WaitForConnections::UntilClosed`) so `SIGTERM` finishes in-flight requests within grace before exit.

## Rejected

- **Not forcing relational records into an in-memory `App` and command log:** secondary indexes, joins, uniqueness constraints and foreign keys would have to be maintained manually in memory and serialized into snapshots.
- **Not pooling writers or routing reads through the writer:** multiple writers contend on `SQLite`'s single write lock, while routing reads through the writer queues queries behind commits that WAL already isolates.
- **Not running `rusqlite` directly on async tasks:** `Durability::SyncEveryCommit` `fsync`s and lock waits block `tokio` workers and stall unrelated connections.

## Example

- **`SQLite` open, migrations and copy checks:** `crates/primitives/src/sqlite.rs` (`open`, `open_existing`, `open_read_only`, `copy`, `Durability`, `WalCheckpoints`).
- **`TLS`, `systemd` notifications and `HTTP` drain loop:** `crates/tls/src/lib.rs` (`Tls::serve`), `crates/listener/src/systemd.rs` (`notify`, `notify_confirmed_at`), `crates/listener/src/drain.rs` (`Drainer`, `Drain`), `crates/listener/src/serve.rs` (`Accept`, `WaitForConnections`, `accept`, `accept_tls`, `drive_http`) and `crates/telemetry/src/lib.rs` (`Log`, `Metrics`).
- **Tests:**
  - `crates/primitives/src/sqlite.rs::each_durability_sets_how_often_sqlite_syncs`
  - `crates/primitives/src/sqlite.rs::a_file_at_this_builds_schema_opens_without_migrating_and_one_behind_it_is_refused`
  - `crates/primitives/src/sqlite.rs::a_copy_has_the_schema_and_rows_of_the_original`
  - `crates/store/tests/store/read_only.rs::a_snapshot_sees_one_commit_throughout_while_writes_go_on`
  - `crates/listener/src/tests.rs::accept_until_closed_waits_for_spawned_connections_on_drain`
  - `crates/listener/src/tests.rs::drive_http_drains_an_in_flight_first_request_within_grace`
  - `crates/listener/src/tests.rs::drive_http_drains_an_active_http2_connection`
