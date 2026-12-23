//! Deterministic deadlines, pass counters and stalled-future probes for
//! paused-clock connection and port tests.

use std::sync::Mutex;

use hyper::StatusCode;
use pepa_test_signals::{Deadlines, PassCount, StalledFutureCount};

/// Upgrades checking applied outside-change sequences while waiting.
pub(crate) static CHANGE_CHECKS: PassCount = PassCount::new();

/// Handshake slot acquisitions finding all slots taken with none evictable yet.
pub(crate) static SLOT_WAITS: PassCount = PassCount::new();

/// Deadlines armed for outgoing `WebSocket` heartbeats.
pub(crate) static HEARTBEATS_DUE: Deadlines = Deadlines::new();

/// Outgoing `WebSocket` piece writes currently awaiting kernel buffer space.
pub(crate) static STALLED_WRITES: StalledFutureCount = StalledFutureCount::new();

/// Deadlines armed for outgoing `WebSocket` piece writes.
pub(crate) static WRITES_DUE: Deadlines = Deadlines::new();

/// Idle checks evaluated on authenticated `HTTP` connections.
pub(crate) static IDLE_CHECKS: PassCount = PassCount::new();

/// Every `HTTP` status answered, in completion order.
pub(crate) static STATUSES_ANSWERED: Mutex<Vec<StatusCode>> = Mutex::new(Vec::new());

/// `HTTP` requests whose heads have started being answered.
pub static ANSWERS_STARTED: PassCount = PassCount::new();

/// Ban checks evaluated on open `HTTP` connections that kept the connection.
pub(crate) static BANS_CHECKED: PassCount = PassCount::new();

/// Authenticated `HTTP` connections closed due to idling out.
pub(crate) static IDLE_BREAKS: PassCount = PassCount::new();

/// `HTTP` responses whose bodies finished streaming or dropped.
pub(crate) static ANSWERS_FINISHED: PassCount = PassCount::new();

/// Store file-size and unfolded-fact measurement sweeps completed.
pub static STORE_MEASURED: PassCount = PassCount::new();

/// On tmpfs where there is one, as these tests aren't about power loss.
#[cfg(test)]
pub(crate) fn scratch() -> tempfile::TempDir {
    tempfile::TempDir::new_in("/dev/shm")
        .or_else(|_| tempfile::TempDir::new())
        .expect("temp dir")
}
