//! Process Prometheus metrics recorder and `/metrics` HTTP endpoint.

use std::convert::Infallible;
use std::sync::Arc;

use bytes::Bytes;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::header::{CONNECTION, CONTENT_TYPE};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use metrics_exporter_prometheus::{
    Matcher, PrometheusBuilder, PrometheusHandle, PrometheusRecorder,
};
use tokio::net::TcpListener;

use crate::conf::{ACCEPT_RETRY, HISTOGRAM_BUCKETS, SCRAPE_TIMEOUT, UPKEEP_EVERY};

/// What every metric of the process is recorded into.
#[derive(Clone)]
pub struct Metrics {
    handle: PrometheusHandle,
    process: Arc<metrics_process::Collector>,
}

impl std::fmt::Debug for Metrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Metrics")
    }
}

impl Metrics {
    /// Installs the global Prometheus recorder with unit-based histogram
    /// buckets, registers `described` and `<binary>_build_info`, and starts the
    /// background upkeep thread.
    ///
    /// # Panics
    ///
    /// Panics if a global recorder is already installed, if `build.labels`
    /// repeats `"version"`, or if any described histogram lacks a configured
    /// unit suffix.
    #[must_use]
    pub fn install(build: &BuildInfo<'_>, described: &[DescribedMetric]) -> Self {
        assert_histogram_suffixes(described);
        assert_no_version_label(build);
        let recorder = recorder();
        let handle = recorder.handle();
        metrics::set_global_recorder(recorder).expect("the first recorder");
        let metrics = Self::start(handle.clone(), build, described);
        start_upkeep(handle);
        metrics
    }

    /// Registers metric descriptions, process collector descriptions and the
    /// `<binary>_build_info` gauge in the active recorder.
    pub(crate) fn start(
        handle: PrometheusHandle,
        build: &BuildInfo<'_>,
        described: &[DescribedMetric],
    ) -> Self {
        assert_histogram_suffixes(described);
        assert_no_version_label(build);
        described.iter().for_each(DescribedMetric::describe);
        let process = metrics_process::Collector::default();
        process.describe();
        let labels: Vec<(String, String)> =
            std::iter::once(("version".to_owned(), crate::version().to_owned()))
                .chain(
                    build
                        .labels
                        .iter()
                        .map(|&(k, v)| (k.to_owned(), v.to_owned())),
                )
                .collect();
        let build_info = format!("{}_build_info", build.binary);
        metrics::describe_gauge!(
            build_info.clone(),
            "Always 1, labelled with the running build: version is the commit it was built \
             from, with -dirty for uncommitted changes, or dev; any other label names a format \
             it speaks or stores."
        );
        metrics::gauge!(build_info, &labels).set(1.0);
        Self {
            handle,
            process: Arc::new(process),
        }
    }

    /// The text Prometheus scrapes, with the process's own figures read now.
    #[must_use]
    pub(crate) fn render(&self) -> String {
        self.process.collect();
        self.handle.render()
    }

    /// Answers `GET /metrics` on the listener until the task is dropped.
    pub async fn serve(self, listener: TcpListener) {
        loop {
            let stream = match listener.accept().await {
                Ok((stream, _)) => stream,
                // Out of file descriptors, the connection stays queued, so
                // trying again at once would spin.
                Err(e) => {
                    tracing::warn!(%e, "accepting a metrics scrape");
                    tokio::time::sleep(ACCEPT_RETRY).await;
                    continue;
                }
            };
            let metrics = self.clone();
            tokio::spawn(async move {
                let service = service_fn(move |request| {
                    let metrics = metrics.clone();
                    async move { Ok::<_, Infallible>(answer(&metrics, &request)) }
                });
                let served = tokio::time::timeout(
                    SCRAPE_TIMEOUT,
                    http1::Builder::new()
                        .keep_alive(false)
                        .serve_connection(TokioIo::new(stream), service),
                )
                .await;
                match served {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => tracing::debug!(%e, "serving a metrics scrape"),
                    Err(_) => tracing::debug!("metrics scrape timed out"),
                }
            });
        }
    }
}

/// A recorder with buckets by the name's unit.
pub(crate) fn recorder() -> PrometheusRecorder {
    HISTOGRAM_BUCKETS
        .iter()
        .try_fold(PrometheusBuilder::new(), |builder, &(suffix, buckets)| {
            builder.set_buckets_for_metric(Matcher::Suffix(suffix.to_owned()), buckets)
        })
        .expect("the buckets aren't empty")
        .build_recorder()
}

/// Whether `name` ends in one of the suffixes [`recorder`] configures
/// buckets for.
pub(crate) fn has_bucket_suffix(name: &str) -> bool {
    HISTOGRAM_BUCKETS
        .iter()
        .any(|&(suffix, _)| name.ends_with(suffix))
}

/// The allowed histogram suffixes, formatted for an assertion message.
pub(crate) fn bucket_suffixes() -> String {
    HISTOGRAM_BUCKETS
        .iter()
        .map(|&(suffix, _)| suffix)
        .collect::<Vec<_>>()
        .join(", ")
}

fn assert_no_version_label(build: &BuildInfo<'_>) {
    assert!(
        !build.labels.iter().any(|&(key, _)| key == "version"),
        "BuildInfo.labels must not repeat `version`",
    );
}

fn assert_histogram_suffixes(described: &[DescribedMetric]) {
    for metric in described {
        if metric.kind == MetricKind::Histogram {
            assert!(
                has_bucket_suffix(metric.name),
                "histogram `{}` lacks a bucket suffix ({})",
                metric.name,
                bucket_suffixes(),
            );
        }
    }
}

/// Spawns the process-lifetime thread that drains histogram samples into
/// their buckets, matching the global recorder's lifetime.
fn start_upkeep(handle: PrometheusHandle) {
    let (keep_alive, stop) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .name("metrics-upkeep".to_owned())
        .spawn(move || {
            run_upkeep_loop(UPKEEP_EVERY, &stop, || handle.run_upkeep());
            // Keep the sender alive for the thread's lifetime so `recv_timeout`
            // never returns `Disconnected` while the process runs.
            drop(keep_alive);
        })
        .expect("spawning the metrics upkeep thread");
}

/// Calls `upkeep` every `interval` until `stop` receives or disconnects.
pub(crate) fn run_upkeep_loop(
    interval: std::time::Duration,
    stop: &std::sync::mpsc::Receiver<()>,
    mut upkeep: impl FnMut(),
) {
    while matches!(
        stop.recv_timeout(interval),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    ) {
        upkeep();
    }
}

/// A metric a binary records, with the text Prometheus shows as its help:
/// what it counts or measures, and what its labels tell apart.
#[derive(Debug, Clone, Copy)]
pub struct DescribedMetric {
    pub name: &'static str,
    pub kind: MetricKind,
    pub help: &'static str,
}

impl DescribedMetric {
    fn describe(&self) {
        match self.kind {
            MetricKind::Counter => metrics::describe_counter!(self.name, self.help),
            MetricKind::Gauge => metrics::describe_gauge!(self.name, self.help),
            MetricKind::Histogram => metrics::describe_histogram!(self.name, self.help),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum MetricKind {
    Counter,
    Gauge,
    Histogram,
}

/// `<binary>_build_info`, always 1, labelled with the version and these.
#[derive(Debug, Clone, Copy)]
pub struct BuildInfo<'a> {
    pub binary: &'a str,
    pub labels: &'a [(&'a str, &'a str)],
}

fn answer(metrics: &Metrics, request: &Request<Incoming>) -> Response<Full<Bytes>> {
    if request.method() != Method::GET || request.uri().path() != "/metrics" {
        return Response::builder()
            .status(StatusCode::NOT_FOUND)
            .header(CONNECTION, "close")
            .body(Full::default())
            .expect("a valid response");
    }
    // Close after each scrape so stopping a process immediately stops answering
    // existing connections too.
    Response::builder()
        .header(CONTENT_TYPE, "text/plain; version=0.0.4")
        .header(CONNECTION, "close")
        .body(Full::new(Bytes::from(metrics.render())))
        .expect("a valid response")
}
