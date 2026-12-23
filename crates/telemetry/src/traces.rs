//! Root-sampled OTLP span export (or a no-op stub when built without `otlp`).

use std::error::Error;
use std::ffi::OsStr;
use std::fmt;

#[cfg(not(feature = "otlp"))]
use disabled as export;
pub(crate) use export::{Export, start};
#[cfg(feature = "otlp")]
use otlp as export;

#[cfg(not(feature = "otlp"))]
pub(crate) mod disabled;
#[cfg(feature = "otlp")]
pub(crate) mod otlp;

/// The export and the layer that feeds it, or why spans can't be exported.
pub(crate) type Started<L> = Result<(Export, L), Box<dyn Error>>;

/// Service identity and sampling targets for exported spans.
#[derive(Debug, Clone, Copy)]
pub struct Tracing {
    /// Service name attached to exported spans.
    pub service: &'static str,
    /// Root span names always sampled regardless of `sample` (such as lifecycle
    /// phases and snapshots).
    pub always: &'static [&'static str],
    /// App crate targets whose `debug` spans are exported alongside the
    /// framework's.
    pub crates: &'static [&'static str],
}

/// W3C `traceparent` header value propagated across process boundaries.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Traceparent(String);

impl Traceparent {
    #[must_use]
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Traceparent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for Traceparent {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl AsRef<OsStr> for Traceparent {
    fn as_ref(&self) -> &OsStr {
        self.0.as_ref()
    }
}

/// Extracts `span`'s W3C `traceparent` for cross-process continuation with
/// [`continue_trace`], or `None` when spans are not exported.
#[must_use]
pub fn traceparent(span: &tracing::Span) -> Option<Traceparent> {
    export::traceparent(span)
}

/// Links `span` as a child of `traceparent` from another process (must be
/// called before `span` is first entered; no-op when spans are not exported).
pub fn continue_trace(span: &tracing::Span, traceparent: &Traceparent) {
    export::continue_trace(span, traceparent);
}
