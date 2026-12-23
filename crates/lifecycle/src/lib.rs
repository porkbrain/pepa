#![doc = include_str!("../README.md")]

mod conf;
mod diagram;
mod effect;
mod input;
mod machine;
mod state;
mod table;

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use pepa_primitives::Freeze;
pub use pepa_primitives::{Claim, Entries, Epoch, Seq};
use serde::{Deserialize, Serialize};

pub use diagram::generated_doc;
pub use effect::{ClientNotice, CloseReason, Effect, Intake, SystemdNotify};
pub use input::{
    Fatal, FollowError, FromPredecessor, FromSuccessor, Input, InputKind, PeerEvent, Restored,
    StepFailure,
};
pub use machine::Lifecycle;
pub(crate) use state::PeriodicWrite;
pub use state::{
    Drain, DrainPlan, ExitCode, ExitWait, FailReason, FallbackReason, FollowStage, Handoff,
    Handover, HeardFromSuccessor, LifecycleState, Owner, Periodic, RestoreSource, Sigterm,
    StateKind, Successor, TakeoverOrigin, Transition,
};
pub use table::{Edge, TRANSITIONS, is_listed};

/// SHA-256 digest of an encoded snapshot, compared before a log-following
/// successor tells its predecessor it is ready to switch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SnapshotHash([u8; 32]);

impl SnapshotHash {
    #[must_use]
    pub const fn new(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Display for SnapshotHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl Serialize for SnapshotHash {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

fn decode_hex_nibble<E: serde::de::Error>(byte: u8) -> Result<u8, E> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        _ => Err(E::custom("expected lowercase hex characters")),
    }
}

impl<'de> Deserialize<'de> for SnapshotHash {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct HexVisitor;

        impl serde::de::Visitor<'_> for HexVisitor {
            type Value = SnapshotHash;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a 64-character lowercase hex SHA-256 digest")
            }

            fn visit_str<E: serde::de::Error>(self, text: &str) -> Result<SnapshotHash, E> {
                let raw = text.as_bytes();
                if raw.len() != 64 {
                    return Err(E::custom("expected 64 lowercase hex characters"));
                }
                let mut bytes = [0_u8; 32];
                let (pairs, _) = raw.as_chunks::<2>();
                for (out, &[hi, lo]) in bytes.iter_mut().zip(pairs) {
                    *out = (decode_hex_nibble(hi)? << 4) | decode_hex_nibble(lo)?;
                }
                Ok(SnapshotHash(bytes))
            }
        }

        deserializer.deserialize_str(HexVisitor)
    }
}

/// Opaque running-room state handed from a draining predecessor to its
/// successor over the peer socket without touching durable snapshots.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RoomHandover(Arc<[u8]>);

impl RoomHandover {
    #[must_use]
    pub fn new(bytes: impl Into<Arc<[u8]>>) -> Self {
        Self(bytes.into())
    }

    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Display for RoomHandover {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for &byte in self.0.iter() {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl Serialize for RoomHandover {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for RoomHandover {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct HexBytesVisitor;

        impl serde::de::Visitor<'_> for HexBytesVisitor {
            type Value = RoomHandover;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an even-length lowercase hex byte string")
            }

            fn visit_str<E: serde::de::Error>(self, text: &str) -> Result<RoomHandover, E> {
                let raw = text.as_bytes();
                if !raw.len().is_multiple_of(2) {
                    return Err(E::custom("expected an even number of hex characters"));
                }
                let mut bytes = Vec::with_capacity(raw.len() / 2);
                let (pairs, _) = raw.as_chunks::<2>();
                for &[hi, lo] in pairs {
                    bytes.push((decode_hex_nibble(hi)? << 4) | decode_hex_nibble(lo)?);
                }
                Ok(RoomHandover::new(bytes))
            }
        }

        deserializer.deserialize_str(HexBytesVisitor)
    }
}

/// Monotonic timer identifier allocated by [`Lifecycle`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TimerId(u64);

impl TimerId {
    fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    ColdStart,
    Successor,
}

/// How long each waiting state waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timeouts {
    pub successor_ready: Duration,
    pub following: Duration,
    pub standby: Duration,
    pub draining: Duration,
    pub persisting: Duration,
    pub awaiting_successor: Duration,
    pub exiting: Duration,
}

impl Default for Timeouts {
    fn default() -> Self {
        conf::TIMEOUTS
    }
}

/// What the lifecycle reads from the configuration file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Settings {
    pub snapshot_every: Duration,
    /// Overrides [`Timeouts::following`] when set in the configuration file.
    pub follow_timeout: Option<Duration>,
}

impl Default for Settings {
    fn default() -> Self {
        conf::SETTINGS
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TimerKind {
    SuccessorReady,
    Following,
    Standby,
    Draining,
    Persisting,
    AwaitingSuccessor,
    Exiting,
    /// Asks for the next periodic snapshot. Not a timeout.
    Snapshot,
}

#[cfg(test)]
mod tests;

/// Read at run time, so the test program holds no checkout's path and a new
/// worktree can reuse the main checkout's build.
#[cfg(test)]
fn package_directory() -> std::path::PathBuf {
    std::env::var_os("CARGO_MANIFEST_DIR")
        .expect("cargo or nextest runs the tests")
        .into()
}
