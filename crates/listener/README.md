# pepa-listener

What any `TCP` service needs whether or not it keeps a command log: accepting, `TLS`, driving `HTTP`, draining and telling `systemd`.
It runs on `tokio`'s timers, opting out of the workspace clock lints with its own `clippy.toml`, and records no metrics itself so each binary owns its metric namespace.

- **Draining** (`drain.rs`): `Drainer` starts its paired `Drain`, waking listeners, long-polls and open `HTTP` connections together.
- **Accept, `TLS` and `HTTP` driving** (`serve.rs`, retry in `conf.rs`): `accept` runs the `TCP` accept loop over an `Accept` policy with `ACCEPT_RETRY` backoff on transient descriptor exhaustion, stopping on `Drain` and either waiting for spawned connections (`WaitForConnections::UntilClosed`) or leaving them to a later close step (`WaitForConnections::Detached`).
  `accept_tls` disables Nagle's algorithm, bounds the `TLS` handshake against a deadline and an optional cancellation future, and reads the negotiated `Protocol` (`ALPN` `h2` or `http/1.1`).
  `drive_http` (`DriveHttpArgs`, `HttpConnection`) enforces the `first_request_timeout` deadline through `FirstRequest` before an idle `HTTP/2` preface or silent `HTTP/1.1` socket can hold a slot, then acts on `AfterFirstRequest` (`Serve`, `Close`, `Abort`, `Upgrade`) and drives `graceful_shutdown` within the configured grace period, reporting `HttpOutcome`.
- **`systemd` notifications** (`systemd.rs`): `notify_socket` resolves `NOTIFY_SOCKET` into `NotifySocket` (treating an empty value as unset), `notify` sends `Notice` without blocking, and `notify_confirmed_at` waits on a `BARRIER=1` pipe so `systemd` records `MAINPID=` before a predecessor exits.
- **Test deadlines** (`testing.rs`, `testing` feature): `TLS_DUE` and `FIRST_REQUESTS_DUE` expose the deadlines set by `accept_tls` and `drive_http` to paused-clock tests.
