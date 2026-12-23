use std::sync::mpsc;
use std::time::Duration;

use metrics_exporter_prometheus::PrometheusRecorder;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::metrics::{recorder, run_upkeep_loop};
use crate::{BuildInfo, DescribedMetric, MetricKind, Metrics};

const BUILD: BuildInfo<'static> = BuildInfo {
    binary: "test",
    labels: &[("protocol", "abc")],
};

const DESCRIBED: &[DescribedMetric] = &[
    DescribedMetric {
        name: "test_things_total",
        kind: MetricKind::Counter,
        help: "Things, by kind.",
    },
    DescribedMetric {
        name: "test_open_slots",
        kind: MetricKind::Gauge,
        help: "Open slots.",
    },
    DescribedMetric {
        name: "test_wait_seconds",
        kind: MetricKind::Histogram,
        help: "Wait duration.",
    },
];

/// Metrics recorded into a recorder of their own, not the process's.
fn local() -> (PrometheusRecorder, Metrics) {
    let recorder = recorder();
    let metrics = ::metrics::with_local_recorder(&recorder, || {
        Metrics::start(recorder.handle(), &BUILD, DESCRIBED)
    });
    (recorder, metrics)
}

#[test]
fn metrics_render_for_prometheus_with_buckets_by_unit() {
    let (recorder, metrics) = local();
    let text = ::metrics::with_local_recorder(&recorder, || {
        ::metrics::counter!("test_things_total", "kind" => "a").increment(2);
        ::metrics::histogram!("test_wait_seconds").record(0.003);
        ::metrics::histogram!("test_payload_bytes").record(2_048.0);
        ::metrics::histogram!("test_batch_commands").record(3.0);
        ::metrics::histogram!("test_replay_entries").record(5.0);
        metrics.render()
    });
    for line in [
        r#"test_build_info{version="dev",protocol="abc"} 1"#,
        "# HELP test_build_info Always 1",
        "# HELP test_things_total Things, by kind.",
        r#"test_things_total{kind="a"} 2"#,
        r#"test_wait_seconds_bucket{le="0.005"} 1"#,
        r#"test_payload_bytes_bucket{le="4096"} 1"#,
        r#"test_batch_commands_bucket{le="4"} 1"#,
        r#"test_replay_entries_bucket{le="8"} 1"#,
        "process_resident_memory_bytes",
    ] {
        assert!(text.contains(line), "{line} in {text}");
    }
}

#[test]
#[should_panic(expected = "histogram `test_latency` lacks a bucket suffix")]
fn histogram_without_bucket_suffix_panics_on_start() {
    let recorder = recorder();
    let bad = [DescribedMetric {
        name: "test_latency",
        kind: MetricKind::Histogram,
        help: "Missing a unit suffix.",
    }];
    ::metrics::with_local_recorder(&recorder, || {
        let _ = Metrics::start(recorder.handle(), &BUILD, &bad);
    });
}

#[test]
fn upkeep_loop_calls_upkeep_repeatedly_and_stops_when_signalled() {
    let (stop_tx, stop_rx) = mpsc::channel();
    let (called_tx, called_rx) = mpsc::channel();
    let thread = std::thread::spawn(move || {
        run_upkeep_loop(Duration::ZERO, &stop_rx, || {
            let _ = called_tx.send(());
        });
    });
    for _ in 0..2 {
        called_rx.recv().expect("upkeep ran");
    }
    stop_tx.send(()).expect("stop sent");
    thread.join().expect("upkeep stopped");
}

/// Sends `request` to a server of `metrics`, and reads the whole answer.
async fn ask(metrics: Metrics, request: &str) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let address = listener.local_addr().expect("an address");
    tokio::spawn(metrics.serve(listener));
    let mut stream = tokio::net::TcpStream::connect(address)
        .await
        .expect("connect");
    stream.write_all(request.as_bytes()).await.expect("write");
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.expect("read");
    answer
}

#[test]
#[should_panic(expected = "BuildInfo.labels must not repeat `version`")]
fn duplicate_version_label_panics_on_start() {
    let recorder = recorder();
    let bad_build = BuildInfo {
        binary: "test",
        labels: &[("version", "custom")],
    };
    ::metrics::with_local_recorder(&recorder, || {
        let _ = Metrics::start(recorder.handle(), &bad_build, DESCRIBED);
    });
}

#[tokio::test]
async fn only_get_metrics_is_answered() {
    let (_recorder, metrics) = local();
    assert_eq!(format!("{metrics:?}"), "Metrics");
    let scrape = ask(metrics.clone(), "GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n").await;
    assert!(scrape.starts_with("HTTP/1.1 200"), "{scrape}");
    assert!(scrape.contains("connection: close"), "{scrape}");
    assert!(scrape.contains("test_build_info"), "{scrape}");
    let other = ask(metrics.clone(), "GET /other HTTP/1.1\r\nHost: x\r\n\r\n").await;
    assert!(other.starts_with("HTTP/1.1 404"), "{other}");
    assert!(other.contains("connection: close"), "{other}");
    let malformed = ask(metrics, "NOT_HTTP\r\n\r\n").await;
    assert!(
        malformed.is_empty() || malformed.starts_with("HTTP/1.1 400"),
        "{malformed}"
    );
}
