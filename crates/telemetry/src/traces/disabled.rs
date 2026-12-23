//! Stands in for the export in a build without `otlp`, whose config can't name
//! an endpoint.

use tracing_subscriber::layer::Identity;

use crate::traces::Started;
use crate::{TelemetryConfig, Traceparent, Tracing};

/// Never instantiated when `otlp` is disabled.
pub(crate) enum Export {}

impl Export {
    pub(crate) fn finish(self) {
        match self {}
    }
}

pub(crate) fn start(_: &TelemetryConfig, _: Tracing) -> Option<Started<Identity>> {
    None
}

pub(crate) fn traceparent(_: &tracing::Span) -> Option<Traceparent> {
    None
}

pub(crate) fn continue_trace(_: &tracing::Span, _: &Traceparent) {}
