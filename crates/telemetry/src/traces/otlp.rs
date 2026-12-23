//! Spans, exported over OTLP and sampled at their root.

use opentelemetry::propagation::{Extractor, Injector, TextMapPropagator};
use opentelemetry::trace::{Link, SpanKind, TraceContextExt, TraceId, TracerProvider};
use opentelemetry::{Context, KeyValue};
use opentelemetry_otlp::{RetryPolicy, SpanExporter, WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::{
    Sampler, SamplingDecision, SamplingResult, SdkTracerProvider, ShouldSample, Tracer,
};
use tracing::Subscriber;
use tracing_opentelemetry::{OpenTelemetryLayer, OpenTelemetrySpanExt};
use tracing_subscriber::registry::LookupSpan;

use crate::traces::Started;
use crate::{OtlpEndpoint, SampleRatio, TelemetryConfig, Traceparent, Tracing};

/// Keeps a root span named in `always`, and `ratio` of the others by their
/// trace id. A child follows its parent.
#[derive(Debug, Clone)]
pub(crate) struct Roots {
    pub(crate) always: &'static [&'static str],
    pub(crate) ratio: Sampler,
}

impl ShouldSample for Roots {
    fn should_sample(
        &self,
        parent: Option<&Context>,
        trace_id: TraceId,
        name: &str,
        kind: &SpanKind,
        attributes: &[KeyValue],
        links: &[Link],
    ) -> SamplingResult {
        if self.always.contains(&name) {
            return SamplingResult {
                decision: SamplingDecision::RecordAndSample,
                attributes: Vec::new(),
                trace_state: parent
                    .map_or_default(|parent| parent.span().span_context().trace_state().clone()),
            };
        }
        self.ratio
            .should_sample(parent, trace_id, name, kind, attributes, links)
    }
}

/// Sends the process's spans on until it is finished.
pub(crate) struct Export(SdkTracerProvider);

impl Export {
    /// Sends the spans still waiting.
    pub(crate) fn finish(self) {
        if let Err(e) = self.0.shutdown() {
            tracing::warn!(%e, "sending the last spans");
        }
    }
}

/// `None` when the config names no endpoint.
pub(crate) fn start<S>(
    config: &TelemetryConfig,
    tracing: Tracing,
) -> Option<Started<OpenTelemetryLayer<S, Tracer>>>
where
    S: Subscriber + for<'span> LookupSpan<'span>,
{
    let endpoint = config.traces.as_ref()?;
    Some(export_to(endpoint, config.sample, tracing))
}

fn export_to<S>(
    endpoint: &OtlpEndpoint,
    sample: SampleRatio,
    tracing: Tracing,
) -> Started<OpenTelemetryLayer<S, Tracer>>
where
    S: Subscriber + for<'span> LookupSpan<'span>,
{
    let exporter = SpanExporter::builder()
        .with_http()
        .with_endpoint(traces_url(endpoint))
        // A retry's backoff would hold up a service's shutdown while Tempo is down;
        // a lost batch of spans costs less.
        .with_retry_policy(RetryPolicy::disabled())
        .build()?;
    let sampler = Sampler::ParentBased(Box::new(Roots {
        always: tracing.always,
        ratio: Sampler::TraceIdRatioBased(sample.get()),
    }));
    let provider = SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_sampler(sampler)
        .with_resource(
            Resource::builder()
                .with_attribute(KeyValue::new("service.name", tracing.service))
                .with_attribute(KeyValue::new("service.version", crate::version()))
                .build(),
        )
        .build();
    let tracer = provider.tracer(tracing.service);
    let layer = tracing_opentelemetry::layer().with_tracer(tracer);
    Ok((Export(provider), layer))
}

/// Where spans are posted.
pub(crate) fn traces_url(endpoint: &OtlpEndpoint) -> String {
    format!("{}/v1/traces", endpoint.as_str().trim_end_matches('/'))
}

pub(crate) fn traceparent(span: &tracing::Span) -> Option<Traceparent> {
    let mut carrier = TraceparentCarrier(None);
    TraceContextPropagator::new().inject_context(&span.context(), &mut carrier);
    carrier.0.map(Traceparent::new)
}

pub(crate) fn continue_trace(span: &tracing::Span, traceparent: &Traceparent) {
    let parent = TraceContextPropagator::new()
        .extract(&TraceparentCarrier(Some(traceparent.as_str().to_owned())));
    if let Err(e) = span.set_parent(parent) {
        tracing::debug!(%e, "continuing a trace");
    }
}

const TRACEPARENT: &str = "traceparent";

/// Carries only the `traceparent` header; `tracestate` is left empty.
pub(crate) struct TraceparentCarrier(pub(crate) Option<String>);

impl Injector for TraceparentCarrier {
    fn set(&mut self, key: &str, value: String) {
        if key == TRACEPARENT {
            self.0 = Some(value);
        }
    }
}

impl Extractor for TraceparentCarrier {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.as_deref().filter(|_| key == TRACEPARENT)
    }

    fn keys(&self) -> Vec<&str> {
        vec![TRACEPARENT]
    }
}
