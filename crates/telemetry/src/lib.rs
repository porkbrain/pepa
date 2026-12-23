#![doc = include_str!("../README.md")]

use std::fmt;
use std::io::IsTerminal;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tracing_subscriber::filter::{LevelFilter, Targets};
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::layer::{Layer, SubscriberExt};
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, fmt as format};

use crate::conf::{FRAMEWORK_CRATES, SCANNED};
pub use crate::metrics::{BuildInfo, DescribedMetric, MetricKind, Metrics};
pub use crate::traces::{Traceparent, Tracing, continue_trace, traceparent};

mod conf;
mod metrics;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
mod traces;

/// Monotonic elapsed-time helper for binaries whose `clippy.toml` forbids
/// direct `Instant::now` calls.
#[derive(Debug, Clone, Copy)]
pub struct Stopwatch(Instant);

impl Stopwatch {
    #[must_use]
    pub fn start() -> Self {
        Self(Instant::now())
    }

    #[must_use]
    pub fn elapsed(self) -> Duration {
        self.0.elapsed()
    }
}

/// Build commit identifier from `BUILD_VERSION` (or `"dev"` when unset).
#[must_use]
pub(crate) fn version() -> &'static str {
    option_env!("BUILD_VERSION").unwrap_or("dev")
}

/// Process `[telemetry]` configuration section.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TelemetryConfig {
    /// Tracing filter directive, such as `info,pepa_runtime=debug`.
    #[serde(default)]
    pub log: LogFilter,
    /// Private-network address serving `GET /metrics`, or `None` to disable scraping.
    #[serde(default)]
    pub metrics: Option<SocketAddr>,
    /// Base OTLP HTTP endpoint for span export (such as `http://10.0.0.2:4318`),
    /// rejected when built without the `otlp` feature.
    #[serde(default)]
    pub traces: Option<OtlpEndpoint>,
    /// Root-span sampling ratio for spans not listed in [`Tracing::always`].
    #[serde(default)]
    pub sample: SampleRatio,
}

/// Root-span sampling ratio in `0.0..=1.0`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "f64", into = "f64")]
pub struct SampleRatio(pub(crate) f64);

impl SampleRatio {
    #[must_use]
    pub const fn get(self) -> f64 {
        self.0
    }
}

/// Validated against `0.0..=1.0`, so `NaN` is impossible.
impl Eq for SampleRatio {}

impl Default for SampleRatio {
    fn default() -> Self {
        conf::SAMPLE
    }
}

impl TryFrom<f64> for SampleRatio {
    type Error = SampleRatioOutOfRange;

    fn try_from(ratio: f64) -> Result<Self, SampleRatioOutOfRange> {
        if (0.0..=1.0).contains(&ratio) {
            Ok(Self(ratio))
        } else {
            Err(SampleRatioOutOfRange)
        }
    }
}

impl From<SampleRatio> for f64 {
    fn from(ratio: SampleRatio) -> Self {
        ratio.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("sample ratio must be in 0.0..=1.0")]
pub struct SampleRatioOutOfRange;

/// Base OTLP HTTP endpoint (`http` or `https` URL with a host, without query,
/// fragment or `/v1/traces` suffix).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct OtlpEndpoint(String);

impl OtlpEndpoint {
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for OtlpEndpoint {
    type Error = OtlpEndpointError;

    fn try_from(url: String) -> Result<Self, OtlpEndpointError> {
        let uri: hyper::Uri = url.parse().map_err(|_| OtlpEndpointError::NotAnEndpoint)?;
        let http = matches!(uri.scheme_str(), Some("http" | "https"));
        let has_query_or_fragment = url.contains('?') || url.contains('#');
        let trimmed_path = uri.path().trim_end_matches('/');
        if !http
            || uri.authority().is_none()
            || has_query_or_fragment
            || trimmed_path.ends_with("/v1/traces")
        {
            Err(OtlpEndpointError::NotAnEndpoint)
        } else if cfg!(feature = "otlp") {
            Ok(Self(url))
        } else {
            Err(OtlpEndpointError::NoTraceExport)
        }
    }
}

impl From<OtlpEndpoint> for String {
    fn from(endpoint: OtlpEndpoint) -> Self {
        endpoint.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum OtlpEndpointError {
    #[error(
        "OTLP endpoint must be an http or https base URL with a host (without query, fragment or /v1/traces)"
    )]
    NotAnEndpoint,
    #[error(
        "this build has no trace export: leave `traces` out, or build with `pepa-telemetry`'s `otlp` feature"
    )]
    NoTraceExport,
}

/// Event filter directive in `tracing_subscriber::EnvFilter` syntax.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct LogFilter(String);

impl LogFilter {
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn filter(&self) -> EnvFilter {
        EnvFilter::try_new(&self.0).expect("checked when read")
    }
}

impl Default for LogFilter {
    fn default() -> Self {
        Self(format!("info,{SCANNED}=error"))
    }
}

impl fmt::Debug for LogFilter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for LogFilter {
    type Error = String;

    fn try_from(text: String) -> Result<Self, String> {
        EnvFilter::try_new(&text).map_err(|e| format!("invalid log filter {text:?}: {e}"))?;
        Ok(Self(text))
    }
}

impl From<LogFilter> for String {
    fn from(filter: LogFilter) -> Self {
        filter.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AnsiColor {
    AutoStderr,
    #[cfg(all(test, feature = "otlp"))]
    Off,
}

/// Active process log and optional OTLP trace exporter.
pub struct Log {
    traces: Option<traces::Export>,
}

impl fmt::Debug for Log {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Log")
    }
}

impl Log {
    /// Installs the process-wide `tracing` subscriber writing to stderr and,
    /// when configured, exporting spans over OTLP.
    ///
    /// # Panics
    ///
    /// Panics if a global `tracing` subscriber is already installed.
    #[must_use]
    pub fn start(config: &TelemetryConfig, tracing: Tracing) -> Self {
        Self::start_writing_to(std::io::stderr, AnsiColor::AutoStderr, config, tracing)
    }

    pub(crate) fn start_writing_to<W>(
        writer: W,
        ansi: AnsiColor,
        config: &TelemetryConfig,
        tracing: Tracing,
    ) -> Self
    where
        W: for<'writer> MakeWriter<'writer> + Send + Sync + 'static,
    {
        let (export, failure) = match traces::start(config, tracing).transpose() {
            Ok(export) => (export, None),
            Err(e) => (None, Some(e)),
        };
        let (traces, layer) = export.unzip();
        // Separate per-layer filters so quieter stderr logging does not drop exported spans.
        let layer = layer.map(|layer| layer.with_filter(trace_targets(tracing.crates)));
        let use_ansi = ansi == AnsiColor::AutoStderr && std::io::stderr().is_terminal();
        tracing_subscriber::registry()
            .with(
                format::layer()
                    .with_ansi(use_ansi)
                    .with_writer(writer)
                    .with_filter(config.log.filter()),
            )
            .with(layer)
            .init();
        if let Some(e) = failure {
            tracing::warn!(%e, "exporting traces");
        }
        Self { traces }
    }

    /// Flushes any queued spans before clean shutdown.
    pub fn finish(self) {
        if let Some(traces) = self.traces {
            traces.finish();
        }
    }
}

fn trace_targets(crates: &[&str]) -> Targets {
    Targets::new()
        .with_default(LevelFilter::INFO)
        .with_targets(FRAMEWORK_CRATES.map(|c| (c, LevelFilter::DEBUG)))
        .with_targets(crates.iter().map(|&c| (c, LevelFilter::DEBUG)))
        .with_target(SCANNED, LevelFilter::ERROR)
}

#[cfg(test)]
mod tests;

/// Read at run time, so the test program holds no checkout's path and a new
/// worktree can reuse the main checkout's build.
#[cfg(test)]
fn package_directory() -> std::path::PathBuf {
    std::env::var_os("CARGO_MANIFEST_DIR")
        .expect("cargo or nextest runs the tests")
        .into()
}
