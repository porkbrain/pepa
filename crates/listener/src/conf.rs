//! Fixed retry intervals shared across services.

use std::time::Duration;

/// Wait before accepting again after `TcpListener::accept` fails, as when file
/// descriptors run out transiently.
pub(crate) const ACCEPT_RETRY: Duration = Duration::from_millis(100);
