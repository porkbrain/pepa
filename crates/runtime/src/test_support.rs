//! The clock, keys and changes the tests' apps share.

use std::time::Duration;

use pepa_primitives::{ChangeSeq, Freeze, IdempotencyKey, Timestamp};

use crate::{ChangeEntry, SettleWindow};

/// How often an unfrozen test app ticks, counted from the Unix epoch.
const TICK: Duration = Duration::from_mins(10);

pub(crate) fn at(minutes: u64) -> Timestamp {
    Timestamp::since_unix_epoch(Duration::from_hours(500_000) + Duration::from_mins(minutes))
}

pub(crate) fn key(created: Timestamp, salt: u64) -> IdempotencyKey {
    let mut random = [0; 10];
    random[2..].copy_from_slice(&salt.to_be_bytes());
    IdempotencyKey::v7(created, random)
}

pub(crate) fn numbered<C>(seq: u64, change: C) -> ChangeEntry<C> {
    ChangeEntry {
        seq: ChangeSeq::new(seq).expect("small"),
        change,
    }
}

/// When each tick due after `window.from`, through `window.to`, comes. None
/// while frozen or before the first entry. A tick has its own time, so past the
/// first entry `a..b` then `b..c` bring the ticks of `a..c`, as
/// [`crate::App::settle`] asks.
pub(crate) fn ticks_due(window: SettleWindow) -> impl Iterator<Item = Timestamp> {
    let slot = |at: Timestamp| {
        u32::try_from(at.as_since_unix_epoch().as_millis() / TICK.as_millis()).expect("small")
    };
    let slots = if window.freeze == Freeze::Frozen || window.from == Timestamp::MIN {
        0..0
    } else {
        slot(window.from) + 1..slot(window.to) + 1
    };
    slots.map(|slot| Timestamp::since_unix_epoch(TICK * slot))
}
