# pepa-tls

`[tls]` PEM configuration and hot-swappable `rustls::ServerConfig` construction.

- `Tls::serve` (`lib.rs`) loads a full-chain PEM certificate and private key into `Served`, and `Served::reload` (`SIGUSR1`) swaps them without dropping open connections.
- Uses `rustls` with its `aws-lc-rs` crypto provider and safe protocol defaults.
- Negotiates `h2` and `http/1.1` over `ALPN`; `WebSocket` upgrades use `HTTP/1.1`.
