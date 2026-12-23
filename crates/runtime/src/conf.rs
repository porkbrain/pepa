//! Limits the runtime's handoff peer and command idempotency window are held to.

use std::time::Duration;

use pepa_primitives::Limit;
pub use pepa_primitives::{KEY_AHEAD, KEY_EXPIRY};

use crate::peer::LineBytes;

/// Maximum newline-delimited peer message length on the local parent-child
/// socket, leaving headroom for running-room handover payloads while bounding
/// memory against a broken peer.
pub(crate) const MAX_LINE: LineBytes = LineBytes::new(4 * 1024 * 1024);

/// How long a key is remembered after it was created: a minute longer than
/// [`KEY_EXPIRY`], so its command is never applied twice.
pub const REMEMBERED: Duration = Duration::from_mins(6);
const _: () = assert!(
    REMEMBERED.as_millis() > KEY_EXPIRY.as_millis(),
    "a key is remembered past its expiry"
);

/// The most commands of one caller remembered at once within [`REMEMBERED`]:
/// a backstop behind the command rate limit so a snapshot never grows without
/// bound.
pub const MAX_RECENT_PER_CALLER: Limit = Limit::new(512);

/// Command log entries read per short `SQLite` read transaction while catching
/// up, following, checking a fingerprint or replaying to the switch head.
pub const FOLLOW_ENTRIES_PER_READ: Limit = Limit::new(256);
