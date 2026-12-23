# pepa-primitives

Shared newtypes, panic-abort setup and `SQLite` connection helpers across the framework and downstream services.

- **IDs, limits and wall time** (`lib.rs`): `Timestamp`, `CallerId`, `ChangeSeq`, `IdempotencyKey`, `Freeze`, `Limit`, `Bytes`, `BytesPerSecond` and the `kinds!` macro for exhaustive fieldless enums.
  Stored integers cap at `MAX_STORED` so `SQLite` round-trips them without overflow.
- **Command-log vocabulary**: `Epoch`, `Seq`, `Entries` and `Claim` (`log.rs`), `Rejection` (`lib.rs`), and the idempotency-key admission bounds `KEY_EXPIRY` and `KEY_AHEAD` (`conf.rs`).
  Keeping them here decouples `pepa-store` from `pepa-lifecycle` and `pepa-frames` from `pepa-store`; `pepa-lifecycle` and `pepa-runtime` re-export them.
- **Bearer tokens** (`token.rs`): `Token`, redacted in `Debug`.
- **Exact browser integers** (`u53.rs`): `U53`, an unsigned integer bounded by `U53::MAX` (`JavaScript`'s exact integer ceiling) and validated during `serde` deserialization.
  The `schemars` feature adds an inline `JsonSchema` implementation.
- **Process panics** (`panic_hook.rs`): `abort_on_panic` aborts the process on any thread or task panic so `systemd` restarts the unit cleanly.
- **`SQLite` storage** (`sqlite.rs`, `sqlite` feature): opens `WAL` files with `BUSY_TIMEOUT` (`open`, `open_existing`, `open_unmigrated`, `open_read_only`, `copy`, `migrate_in`) at a chosen `Durability` and `WalCheckpoints`, and implements `FromSql` and `ToSql` for `Timestamp`, `CallerId`, `ChangeSeq`, `Epoch`, `Seq`, `Freeze` and `IdempotencyKey`.
