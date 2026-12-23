# pepa-frames

The framework's `WebSocket` frames, close codes, limits and protocol-hash builder, free of any app types.
Enabling the `testing` feature adds `service_marked` for client tests.

- **Frames** (`lib.rs`): `Request<C>` from a client, and `Frame<R, W>` (`welcome`, `service`, `notice`, `heartbeat`, `reply`) from the server; `Push<R, W, P>` combines `Frame<R, W>` with an app's pushes `P` into one untagged wire union.
- **Replies and errors**: `Outcome<R>` pairs an app answer `R` with `ErrorCode` (`From<pepa_primitives::Rejection>` plus `InvalidKey`).
- **Limits and query parameters** (`conf.rs`, `lib.rs`): `MAX_MESSAGE`, `IN_FLIGHT`, `HEARTBEAT`, `SILENCE`, `KEY_AHEAD`, `KEY_EXPIRY` (re-exported from `pepa-primitives`), `PROTOCOL_PARAM` and `TOKEN_PARAM`.
- **Close codes** (`lib.rs`): `Close`, `Unauthorized` and `ReopenIn`, mapping `pepa_lifecycle::CloseReason` onto `WebSocket` codes.
- **Schemas and hash** (`lib.rs`): `sent_and_read` collects serialize and deserialize JSON Schemas and rejects mismatches; `hash_input` and `digest` hash the framework's limits, close codes and combined schemas together with an app's own inputs into one `ProtocolHash`.
