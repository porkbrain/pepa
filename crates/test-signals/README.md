# pepa-test-signals

Deterministic synchronization primitives for service tests and `pepa-telemetry`'s `testing` feature.
Tests wait on explicit code events rather than wall-clock sleeps; if a condition never arrives, `cargo-nextest` terminates the hung test and prints the active wait label.

- Production crates touch these primitives only from `#[cfg(test)]` or `testing`-gated hooks, keeping release builds free of them.
- Process-wide counters and a shared `wake_waiting_tests` notifier work safely because `cargo-nextest` isolates each test in its own process; `until` prints its description before parking.
- `PassCount` counts executions through a hook so a `PassMark` can wait for `Times(n)` passes.
- `Deadlines` records scheduled `Instant` deadlines so paused-clock tests step `tokio` straight to them with `advance_to`.
- `StalledFutureCount` tracks futures currently parked on `Poll::Pending`, such as backpressured socket writes.
- `WakingRecorder` wraps a `metrics::Recorder` (installed locally by `recording`) to wake waiting tests whenever a counter, gauge or histogram updates.
- `HeldClock` parks a blocking task so `tokio`'s paused clock advances only when the test calls `advance_to`, preventing background socket waits or yield loops from racing past silence timeouts.
