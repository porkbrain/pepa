use std::time::Duration;

/// Maximum time a SQLite statement waits on another connection's lock (such as
/// a draining predecessor's during handoff).
#[cfg(feature = "sqlite")]
pub const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// Prepared statements cached per SQLite connection so write bursts do not
/// evict read queries.
#[cfg(feature = "sqlite")]
pub(crate) const CACHED_STATEMENTS: crate::Limit = crate::Limit::new(64);

/// Maximum age of an idempotency key's timestamp when a command arrives.
/// Deployed key retention must exceed the previous deploy's window.
pub const KEY_EXPIRY: Duration = Duration::from_mins(5);

/// Maximum skew by which an idempotency key's timestamp may lead the service
/// clock.
pub const KEY_AHEAD: Duration = Duration::from_mins(1);
