//! Deadlines recorded so paused-clock tests can advance straight to them.

use pepa_test_signals::Deadlines;

/// When [`accept_tls`](crate::accept_tls) handshakes time out.
pub static TLS_DUE: Deadlines = Deadlines::new();

/// When [`drive_http`](crate::drive_http) connections time out waiting for
/// their first request.
pub static FIRST_REQUESTS_DUE: Deadlines = Deadlines::new();
