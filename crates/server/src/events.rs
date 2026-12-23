//! Lifecycle event queue and shared configuration types across ports, links and
//! the simulation thread.

use pepa_lifecycle::{FromSuccessor, Handover, Input, PeerEvent};
use pepa_primitives::Limit;
use serde::Deserialize;
use tokio::sync::mpsc;

/// Root spans always kept by tracing, as each marks a deploy, crash or snapshot.
pub const ALWAYS_TRACED: &[&str] = &[
    "cold_start",
    "handoff_predecessor",
    "handoff_successor",
    "shutdown",
    "snapshot",
];

/// Counts the successors this process has spawned so events from an earlier
/// attempt can be ignored.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SuccessorAttempt(u64);

impl SuccessorAttempt {
    pub const ZERO: Self = Self(0);

    #[must_use]
    pub const fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

/// Events fed into the process's lifecycle driver loop.
#[derive(Debug)]
pub enum Event {
    Input(Input),
    /// A deterministic store or restore failure, with the reason to report to
    /// `systemd` (`STATUS=`) before exiting unrecoverably.
    PermanentFailure(String),
    /// Tagged so that events from an earlier successor attempt are dropped.
    Successor {
        attempt: SuccessorAttempt,
        event: PeerEvent<FromSuccessor>,
    },
}

/// Sender side of the lifecycle driver's event channel.
#[derive(Debug, Clone)]
pub struct Queue(pub(crate) mpsc::Sender<Event>);

impl Queue {
    #[must_use]
    pub fn new(sender: mpsc::Sender<Event>) -> Self {
        Self(sender)
    }

    pub async fn send(&self, event: Event) {
        let _ = self.0.send(event).await;
    }

    /// Only from threads outside `tokio`.
    pub fn send_blocking(&self, input: Input) {
        let _ = self.0.blocking_send(Event::Input(input));
    }

    /// Only from threads outside `tokio`.
    pub fn send_permanent_failure(&self, reason: String) {
        let _ = self.0.blocking_send(Event::PermanentFailure(reason));
    }
}

/// Version of deterministic application rules used to decide whether a
/// successor may catch up from the predecessor's command log in parallel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RulesVersion(u32);

impl RulesVersion {
    #[must_use]
    pub const fn new(version: u32) -> Self {
        Self(version)
    }

    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}

/// How a successor takes the service over from its predecessor.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HandoverBy {
    /// Catches up from the log while the predecessor runs when both builds
    /// share a [`RulesVersion`], falling back to a snapshot otherwise.
    #[default]
    Log,
    /// Always waits for the predecessor's final snapshot.
    Snapshot,
}

impl From<HandoverBy> for Handover {
    fn from(configured: HandoverBy) -> Self {
        match configured {
            HandoverBy::Log => Self::Log,
            HandoverBy::Snapshot => Self::Snapshot,
        }
    }
}

/// Connection and handshake slot capacities for accepted clients.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ClientLimits {
    /// Authenticated client `WebSocket` connections allowed at once.
    pub max_connections: Limit,
    /// Connections not yet past authentication (`TLS` through first request or
    /// socket registration).
    pub max_handshakes: Limit,
}

impl Default for ClientLimits {
    fn default() -> Self {
        Self {
            max_connections: crate::conf::MAX_CONNECTIONS,
            max_handshakes: crate::conf::MAX_HANDSHAKES,
        }
    }
}
