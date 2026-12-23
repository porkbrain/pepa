use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::mpsc;

use opentelemetry::propagation::{Extractor, Injector};
use opentelemetry::trace::{SpanKind, TraceId, TracerProvider};
use opentelemetry_sdk::trace::{Sampler, SamplingDecision, SdkTracerProvider, ShouldSample};
use tracing_subscriber::layer::SubscriberExt;

use crate::traces::otlp::{Roots, TraceparentCarrier, traces_url};
use crate::{
    AnsiColor, Log, OtlpEndpoint, SampleRatio, TelemetryConfig, Traceparent, Tracing,
    continue_trace, traceparent,
};

/// The trace id of a W3C `traceparent`: `00-<trace id>-<span id>-<flags>`.
fn trace_id(traceparent: &Traceparent) -> &str {
    traceparent.as_str().split('-').nth(1).expect("a trace id")
}

#[test]
fn a_trace_continues_in_another_process() {
    let provider = SdkTracerProvider::builder().build();
    let layer = tracing_opentelemetry::layer().with_tracer(provider.tracer("test"));
    let subscriber = tracing_subscriber::registry().with(layer);
    tracing::subscriber::with_default(subscriber, || {
        let predecessor = tracing::info_span!("handoff_predecessor");
        let passed = traceparent(&predecessor).expect("exported");
        assert_eq!(passed.to_string(), passed.as_str());
        assert_eq!(AsRef::<str>::as_ref(&passed), passed.as_str());
        assert_eq!(
            AsRef::<std::ffi::OsStr>::as_ref(&passed),
            std::ffi::OsStr::new(passed.as_str())
        );
        let successor = tracing::info_span!(parent: None, "handoff_successor");
        continue_trace(&successor, &passed);
        let continued = traceparent(&successor).expect("exported");
        assert_eq!(trace_id(&continued), trace_id(&passed));
        assert_ne!(continued, passed, "a span of its own");
    });
}

#[test]
fn a_trace_continued_from_nonsense_starts_afresh() {
    let provider = SdkTracerProvider::builder().build();
    let layer = tracing_opentelemetry::layer().with_tracer(provider.tracer("test"));
    let subscriber = tracing_subscriber::registry().with(layer);
    tracing::subscriber::with_default(subscriber, || {
        let other = traceparent(&tracing::info_span!("handoff_predecessor")).expect("exported");
        let unrelated = tracing::info_span!(parent: None, "cold_start");
        continue_trace(&unrelated, &Traceparent::new("not a traceparent"));
        let fresh = traceparent(&unrelated).expect("exported");
        assert_ne!(trace_id(&fresh), trace_id(&other));
    });
}

#[test]
fn only_the_traceparent_is_carried() {
    let mut carrier = TraceparentCarrier(None);
    carrier.set("tracestate", "a=b".to_owned());
    assert_eq!(carrier.0, None);
    carrier.set("traceparent", "00-1-2-01".to_owned());
    assert_eq!(carrier.get("traceparent"), Some("00-1-2-01"));
    assert_eq!(carrier.get("tracestate"), None);
    assert_eq!(carrier.keys(), ["traceparent"]);
}

fn decide(roots: &Roots, name: &str) -> SamplingDecision {
    roots
        .should_sample(None, TraceId::from(7), name, &SpanKind::Internal, &[], &[])
        .decision
}

#[test]
fn a_root_named_always_is_kept_whatever_the_ratio() {
    let roots = Roots {
        always: &["snapshot"],
        ratio: Sampler::TraceIdRatioBased(0.0),
    };
    assert_eq!(
        decide(&roots, "snapshot"),
        SamplingDecision::RecordAndSample
    );
    assert_eq!(decide(&roots, "command"), SamplingDecision::Drop);
    let all = Roots {
        ratio: Sampler::TraceIdRatioBased(1.0),
        ..roots
    };
    assert_eq!(decide(&all, "command"), SamplingDecision::RecordAndSample);
}

#[test]
fn spans_are_posted_under_the_endpoint() {
    for url in ["http://10.0.0.2:4318", "http://10.0.0.2:4318/"] {
        let endpoint = OtlpEndpoint::try_from(url.to_owned()).expect("an endpoint");
        assert_eq!(traces_url(&endpoint), "http://10.0.0.2:4318/v1/traces");
    }
}

/// Reports one request's line and body, then answers it.
fn answer_one_request(listener: &TcpListener, received: &mpsc::Sender<(String, Vec<u8>)>) {
    let (stream, _) = listener.accept().expect("a connection");
    let mut reader = BufReader::new(stream);
    let mut request_line = String::new();
    reader.read_line(&mut request_line).expect("a request line");
    let mut body_length = 0;
    loop {
        let mut header = String::new();
        reader.read_line(&mut header).expect("a header");
        let Some((name, value)) = header.split_once(':') else {
            break;
        };
        if name.eq_ignore_ascii_case("content-length") {
            body_length = value.trim().parse().expect("a length");
        }
    }
    let mut body = vec![0; body_length];
    reader.read_exact(&mut body).expect("a body");
    received.send((request_line, body)).expect("a test");
    reader
        .get_mut()
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
        .expect("an answer");
}

/// Starts the process's log, which nextest allows by running each test in a
/// process of its own.
#[test]
fn a_log_with_an_endpoint_exports_spans_until_it_finishes() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let address = listener.local_addr().expect("an address");
    let (received, exports) = mpsc::channel();
    let collector = std::thread::spawn(move || answer_one_request(&listener, &received));
    let endpoint = OtlpEndpoint::try_from(format!("http://{address}")).expect("an endpoint");
    assert_eq!(endpoint.as_str(), format!("http://{address}"));
    let config = TelemetryConfig {
        traces: Some(endpoint),
        sample: SampleRatio::try_from(1.0).expect("ratio"),
        ..TelemetryConfig::default()
    };
    let log = Log::start(
        &config,
        Tracing {
            service: "test",
            always: &[],
            crates: &[],
        },
    );
    assert!(format!("{log:?}") == "Log" && log.traces.is_some());
    let span = tracing::info_span!("test_root");
    assert!(traceparent(&span).is_some());
    drop(span);
    log.finish();
    // Reported before the answer that lets `finish` return, so already here;
    // left alone, the exporter would only send it some seconds later.
    let (request_line, body) = exports.try_recv().expect("exported by finish");
    collector.join().expect("answered");
    assert_eq!(request_line, "POST /v1/traces HTTP/1.1\r\n");
    let exported = String::from_utf8_lossy(&body);
    assert!(exported.contains("test_root"), "{exported}");
}

/// Starts the process's log, as the test above does.
#[test]
fn a_log_says_that_its_traces_cannot_be_exported() {
    // As long as a URL may be, so too long once the traces' path is added.
    let longest = format!("{:a<65534}", "http://10.0.0.2:4318/");
    let config = TelemetryConfig {
        traces: Some(OtlpEndpoint::try_from(longest).expect("an endpoint")),
        ..TelemetryConfig::default()
    };
    let file = tempfile::NamedTempFile::new().expect("a file");
    let log = Log::start_writing_to(
        file.reopen().expect("the file"),
        AnsiColor::Off,
        &config,
        Tracing {
            service: "test",
            always: &[],
            crates: &[],
        },
    );
    assert!(log.traces.is_none());
    log.finish();
    let written = std::fs::read_to_string(file.path()).expect("the log");
    assert!(written.contains("exporting traces"), "{written}");
    assert!(
        !written.contains("\u{1b}["),
        "unexpected ANSI codes in file: {written}"
    );
}
