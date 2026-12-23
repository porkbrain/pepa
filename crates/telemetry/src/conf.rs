use std::time::Duration;

use crate::SampleRatio;

/// Default root-span sampling ratio for spans not listed in [`crate::Tracing::always`].
pub(crate) const SAMPLE: SampleRatio = SampleRatio(0.1);

/// Target that logs a warning on every IP-address TLS `ClientHello` from internet
/// scanners; filtered to `error` by default.
pub(crate) const SCANNED: &str = "rustls::msgs::handshake";

/// Framework crates whose `debug` spans are exported alongside the app's while
/// stderr logging stays at `info`.
pub(crate) const FRAMEWORK_CRATES: [&str; 4] = [
    "pepa_listener",
    "pepa_runtime",
    "pepa_server",
    "pepa_telemetry",
];

/// Histogram buckets for durations in seconds (0.5 ms to 10 min).
const SECONDS: &[f64] = &[
    0.000_5, 0.001, 0.002_5, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 20.0,
    30.0, 60.0, 120.0, 300.0, 600.0,
];

/// Histogram buckets for byte sizes (1 KiB to 64 MiB).
const BYTES: &[f64] = &[
    1_024.0,
    4_096.0,
    16_384.0,
    65_536.0,
    262_144.0,
    1_048_576.0,
    4_194_304.0,
    16_777_216.0,
    67_108_864.0,
];

/// Histogram buckets for item counts (1 to 1024).
const COUNTS: &[f64] = &[
    1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0, 512.0, 1_024.0,
];

/// Every histogram's name must end in one of these suffixes; otherwise the
/// exporter falls back to quantile summaries instead of buckets.
pub(crate) const HISTOGRAM_BUCKETS: &[(&str, &[f64])] = &[
    ("_seconds", SECONDS),
    ("_bytes", BYTES),
    ("_commands", COUNTS),
    ("_entries", COUNTS),
];

/// Interval at which histogram samples are drained into buckets when `/metrics`
/// is unscraped, keeping memory bounded.
pub(crate) const UPKEEP_EVERY: Duration = Duration::from_secs(5);

/// Backoff after failing to accept a metrics scrape connection (for example under `EMFILE`).
pub(crate) const ACCEPT_RETRY: Duration = Duration::from_secs(1);

/// Maximum duration of a single `/metrics` HTTP scrape connection.
pub(crate) const SCRAPE_TIMEOUT: Duration = Duration::from_secs(10);
