use std::sync::{Arc, Mutex};

use serde::Deserialize;
use serde::de::value::{Error, F64Deserializer};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::layer::Context;

use super::*;

#[test]
fn stopwatch_measures_elapsed_duration() {
    let watch = Stopwatch::start();
    let _ = watch.elapsed();
}

#[test]
fn a_sample_ratio_is_between_zero_and_one() {
    for ratio in [0.0, 0.25, 1.0] {
        let parsed = SampleRatio::try_from(ratio).expect("valid ratio");
        assert!((parsed.get() - ratio).abs() < f64::EPSILON);
    }
    for ratio in [-0.1, 1.5, f64::NAN, f64::INFINITY] {
        assert_eq!(
            SampleRatio::try_from(ratio),
            Err(SampleRatioOutOfRange),
            "{ratio}"
        );
    }
}

#[test]
fn a_sample_ratio_is_checked_when_read() {
    let read = |ratio| SampleRatio::deserialize(F64Deserializer::<Error>::new(ratio));
    assert_eq!(read(0.5), Ok(SampleRatio(0.5)));
    let error = read(f64::NAN).expect_err("not a ratio");
    assert_eq!(error.to_string(), SampleRatioOutOfRange.to_string());
}

#[test]
fn an_otlp_endpoint_is_an_http_base_url_with_a_host() {
    for url in [
        "http://10.0.0.2:4318",
        "https://tempo.example/",
        "https://tempo.example/collector",
    ] {
        assert_ne!(
            OtlpEndpoint::try_from(url.to_owned()),
            Err(OtlpEndpointError::NotAnEndpoint),
            "{url}"
        );
    }
    for url in [
        "10.0.0.2:4318",
        "ftp://10.0.0.2",
        "/v1/traces",
        "http://10.0.0.2:4318/v1/traces",
        "http://10.0.0.2:4318/v1/traces/",
        "https://tempo.example?token=secret",
        "https://tempo.example#frag",
        "http://",
        "",
    ] {
        assert_eq!(
            OtlpEndpoint::try_from(url.to_owned()),
            Err(OtlpEndpointError::NotAnEndpoint),
            "{url}"
        );
    }
}

#[test]
fn telemetry_config_round_trips_through_toml() {
    let config = TelemetryConfig {
        log: LogFilter::try_from("info,pepa_runtime=debug".to_owned()).expect("filter"),
        metrics: Some("127.0.0.1:9100".parse().expect("addr")),
        traces: None,
        sample: SampleRatio::try_from(0.25).expect("ratio"),
    };
    assert_eq!(config.log.as_str(), "info,pepa_runtime=debug");
    let encoded = toml::to_string(&config).expect("serialize");
    let decoded: TelemetryConfig = toml::from_str(&encoded).expect("deserialize");
    assert_eq!(decoded, config);
}

#[cfg(not(feature = "otlp"))]
#[test]
fn a_config_naming_an_endpoint_is_refused_without_trace_export() {
    let read = toml::from_str::<TelemetryConfig>;
    let error = read("traces = \"http://10.0.0.2:4318\"").expect_err("no trace export");
    assert_eq!(
        error.message(),
        "this build has no trace export: leave `traces` out, or build with `pepa-telemetry`'s `otlp` feature"
    );
    assert_eq!(read("log = \"info\"").expect("a config").traces, None);
}

/// Starts the process's log, so it is the only test of this build that does.
#[cfg(not(feature = "otlp"))]
#[test]
fn a_log_without_trace_export_starts_and_finishes() {
    let log = Log::start(
        &TelemetryConfig::default(),
        Tracing {
            service: "test",
            always: &[],
            crates: &[],
        },
    );
    assert!(format!("{log:?}") == "Log" && log.traces.is_none());
    assert_eq!(traceparent(&tracing::info_span!("test_root")), None);
    log.finish();
}

/// Records each event's target and level.
struct Seen(Arc<Mutex<Vec<(String, Level)>>>);

impl<S: Subscriber> tracing_subscriber::Layer<S> for Seen {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let metadata = event.metadata();
        self.0
            .lock()
            .expect("not poisoned")
            .push((metadata.target().to_owned(), *metadata.level()));
    }
}

#[test]
fn the_default_log_keeps_warnings_but_not_scanners_hellos() {
    let seen = Arc::default();
    let subscriber = tracing_subscriber::registry()
        .with(Seen(Arc::clone(&seen)).with_filter(LogFilter::default().filter()));
    tracing::subscriber::with_default(subscriber, || {
        tracing::warn!(target: "rustls::msgs::handshake", "Illegal SNI extension");
        tracing::error!(target: "rustls::msgs::handshake", "a handshake that failed");
        tracing::warn!(target: "service::poll", "polling an outside service");
        tracing::debug!(target: "service", "a command");
    });
    assert_eq!(
        *seen.lock().expect("not poisoned"),
        [
            ("rustls::msgs::handshake".to_owned(), Level::ERROR),
            ("service::poll".to_owned(), Level::WARN),
        ]
    );
}

#[test]
fn a_filter_is_checked_when_read() {
    assert!(LogFilter::try_from("info,pepa_runtime=debug".to_owned()).is_ok());
    assert!(LogFilter::try_from("runtime=loud".to_owned()).is_err());
}

#[test]
fn trace_targets_keep_framework_and_configured_crates_at_debug() {
    let seen = Arc::default();
    let subscriber = tracing_subscriber::registry()
        .with(Seen(Arc::clone(&seen)).with_filter(trace_targets(&["app"])));
    tracing::subscriber::with_default(subscriber, || {
        tracing::debug!(target: "pepa_listener::serve", "framework debug");
        tracing::debug!(target: "pepa_runtime::steps", "framework debug");
        tracing::debug!(target: "pepa_server::ports", "framework debug");
        // No target given, so this crate's real module path is what must match.
        tracing::debug!("this crate's debug");
        tracing::debug!(target: "app::serve", "app debug");
        tracing::debug!(target: "other::lib", "unlisted debug");
        tracing::info!(target: "other::lib", "unlisted info");
        tracing::warn!(target: "rustls::msgs::handshake", "scanner warn");
    });
    assert_eq!(
        *seen.lock().expect("not poisoned"),
        [
            ("pepa_listener::serve".to_owned(), Level::DEBUG),
            ("pepa_runtime::steps".to_owned(), Level::DEBUG),
            ("pepa_server::ports".to_owned(), Level::DEBUG),
            (module_path!().to_owned(), Level::DEBUG),
            ("app::serve".to_owned(), Level::DEBUG),
            ("other::lib".to_owned(), Level::INFO),
        ]
    );
}

#[test]
fn spans_not_exported_have_no_traceparent() {
    tracing::subscriber::with_default(tracing_subscriber::registry(), || {
        assert_eq!(
            traceparent(&tracing::info_span!("handoff_predecessor")),
            None
        );
    });
}

mod metrics;
mod testing;
#[cfg(feature = "otlp")]
mod traces;
