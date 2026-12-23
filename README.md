# pepa

[![CI](https://github.com/porkbrain/pepa/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/porkbrain/pepa/actions/workflows/ci.yml)

A Linux Rust framework for services that hold live state in memory over a `SQLite` command log and hand over to a new build without dropping a command, plus foundational crates for `SQLite`-backed `HTTPS` services.
The API evolves freely, so pin a commit.
Building and testing take `rustup`, `just`, `python3`, a C compiler, `sccache` (`just sccache-install`) and `cargo-nextest` (`just nextest-install`).

## Try the example

```sh
just example-counter init target/counter
just example-counter serve target/counter/counter.toml
just example-counter add target/counter/counter.toml 7 5   # in another terminal
kill -HUP $(pidof counter)                                 # hand over to a new process
kill $(pidof counter)                                      # drain and stop
```

See [examples/counter/README.md](examples/counter/README.md) for the minimal service binary, `Counter` app, `AdditionsInbox` and multi-process deterministic simulation.

## Shape

- **Single in-memory writer:** `Simulation` (`pepa-server`) runs `App` and `Projections` (`pepa-runtime`) on one thread; `tokio` connection tasks submit command batches and stream latest-only `Pushes`.
- **Apply, log, then reply:** batches apply in memory (`Envelope`, `Live`), append to one `SQLite` WAL file (`Store` in `pepa-store`), and only then answer callers, so a process crash loses nothing acknowledged.
- **Unbounded history out of memory:** entries emit versioned `Fact` rows in the same `SQLite` transaction; `InboxThread` folds them into app-owned tables and `Readers` serves `HTTP` pages over `ReadOnlyStore`.
- **Ephemeral sessions beside the log:** `ServiceRooms` routes high-rate room `WebSocket`s, carries open rooms across planned deploys (`RoomHandover`), and settles or refunds locked stakes at a deadline.
- **Socket-inheriting handoff:** on `SIGHUP`, the predecessor spawns `--successor` (`Lifecycle` in `pepa-lifecycle`, [docs/generated/lifecycle.md](docs/generated/lifecycle.md)), which catches up from the log and checks an early snapshot's `SHA-256` fingerprint when `RULES_VERSION` matches, or restores the predecessor's final snapshot otherwise.
- **Relational services:** services without an in-memory loop compose `pepa-primitives` (`sqlite`), `pepa-listener`, `pepa-tls` and `pepa-telemetry` directly.

## Crates

Each package is `pepa-<dir>`, and its `README.md` is its crate-level rustdoc (`#![doc = include_str!("../README.md")]`).

- [crates/primitives](crates/primitives/README.md): newtype IDs, log positions, byte/count limits, `Timestamp`, `Token`, `U53`, `abort_on_panic` and `SQLite` WAL helpers.
- [crates/lifecycle](crates/lifecycle/README.md): pure boot, handoff and shutdown state machine (`Lifecycle`, `Input`, `Effect`, `TRANSITIONS`).
- [crates/store](crates/store/README.md): epoch-fenced `SQLite` storage for the command log, snapshots, facts, inbox cursors and app tables.
- [crates/runtime](crates/runtime/README.md): synchronous `Driver`, `Ports`, `App`, `Envelope`, `Live`, `Projections`, `Inbox`, store steps, peer wire protocol and crash points.
- [crates/listener](crates/listener/README.md): `TCP` accept loop, `TLS` and first-request deadlines, `HTTP/1.1` and `HTTP/2` graceful drain, and `systemd` notify barriers.
- [crates/frames](crates/frames/README.md): app-agnostic `WebSocket` frames, error/close codes, wire limits and JSON Schema `ProtocolHash` digesting.
- [crates/tls](crates/tls/README.md): `[tls]` PEM loader, hot certificate swap and `rustls` `ALPN` server config.
- [crates/telemetry](crates/telemetry/README.md): `[telemetry]` stderr logging, Prometheus `/metrics` with metric-description enforcement, and optional `OTLP` tracing (`otlp` feature).
- [crates/server](crates/server/README.md): live process runner, threads, connection admission, latest-only pushes, `HTTP` routes, rooms and inbox worker.
- [crates/test-signals](crates/test-signals/README.md): deterministic test wakes, pass counters, paused-clock holders and metric recorders (test-only).
- [crates/process-harness](crates/process-harness/README.md): `systemd` `Type=notify-reload` unit simulator, standalone runner, long-poll `ChangeFeed` and lifecycle crash trials (test-only).

## Patterns and downstream use

- [docs/patterns/README.md](docs/patterns/README.md) indexes six recurring service patterns (`facts-and-inbox`, `room`, `latest-only-push`, `next-due-moment`, `outside-service`, `sql-service`), checked against paths and tests by `just patterns-check`.
- Pin every `pepa-*` git dependency to the same commit in the downstream workspace root manifest, match shared crate versions (especially `metrics`, where duplicate versions drop recordings), choose `pepa-telemetry`'s `otlp` feature at the workspace root, copy `clippy.toml` for determinism lints, and set `debug-assertions = true` on the test profile running `pepa-process-harness`.

## Determinism

- Simulation crates take time as a `Timestamp` input; `clippy.toml` bans `Instant::now`, `SystemTime::now` and `tokio::time` workspace-wide, with `pepa-listener` and `pepa-server` opting out for monotonic/`tokio` timers and `pepa-telemetry` opting out for wall time.
- `std` `HashMap` and `HashSet` are banned workspace-wide; use `BTreeMap`, `BTreeSet`, or `IndexMap` with a fixed hasher, and order by stable internal IDs.
- Ambient RNGs (`getrandom`, random `Uuid` constructors) are banned; derive draws from a logged seed and stable inputs.
- Persisted quantities are exact integers; floats are for display or trace sampling alone.

## Checks and troubleshooting

All tasks run through `just` (`just --list` for recipes, `just check` for the full pre-landing suite, `just cov-floors` for per-crate line coverage floors).
Operational quirks of `systemd` and `hyper` live in [TROUBLESHOOTING.md](TROUBLESHOOTING.md).
