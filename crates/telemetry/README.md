# pepa-telemetry

Shared process observability: `[telemetry]` configuration, `stderr` logging, Prometheus `/metrics` and optional `OTLP` tracing.

- **`TelemetryConfig`** (`lib.rs`): `log` sets the `tracing` filter (`LogFilter`), `metrics` names the private `SocketAddr` for `GET /metrics`, `traces` sets the base `OtlpEndpoint`, and `sample` sets the root-span `SampleRatio`.
  Not environment variables: the configuration file specifies everything a process does.
- **Logging** (`lib.rs`): `Log::start` writes to `stderr` for `systemd`'s journal with ANSI colour only on a terminal, defaulting to `info` while quieting scanner noise on `SCANNED` (`conf.rs`).
- **Metrics** (`metrics.rs`): `Metrics::install` installs one Prometheus recorder per process (`BuildInfo`, `DescribedMetric`), sampling `procfs` CPU, memory and file-descriptor gauges on each scrape while a background upkeep thread drains histograms.
  Histogram names must end in a suffix from `HISTOGRAM_BUCKETS` (`conf.rs`).
  `testing` (`testing.rs`, `testing` feature) provides `assert_described` (every recorded metric has a `DescribedMetric` and histogram bucket suffix), `assert_monitored` (every `<binary>_*` metric named in alerts or dashboards is provided) and `MetricsEndpoint` to scrape `/metrics` in-process over `pepa-test-signals`.
  No metric label may hold a `CallerId`; caller IDs belong in spans and error logs so series cardinality stays bounded.
- **Traces** (`traces.rs`): `Tracing` names always-sampled root spans and app crate targets, while `SampleRatio` samples the rest at the root and children inherit their parent's decision.
  `traceparent` and `continue_trace` propagate trace context across process handoffs; spans never carry tokens, secrets or personal data.
- **`otlp` feature** (enabled by default): compiles `OpenTelemetry` span export; builds without `otlp` reject any config naming `traces` and make `traceparent` and `continue_trace` no-ops.
