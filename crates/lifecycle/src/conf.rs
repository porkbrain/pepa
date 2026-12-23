//! The timeouts, compiled in because the driver needs them before the
//! configuration file is read, and the settings' defaults.

use std::time::Duration;

use crate::{Settings, Timeouts};

/// `awaiting_successor` must cover the successor's restore and takeover.
pub(crate) const TIMEOUTS: Timeouts = Timeouts {
    successor_ready: Duration::from_secs(60),
    following: Duration::from_secs(30),
    standby: Duration::from_secs(90),
    draining: Duration::from_secs(10),
    persisting: Duration::from_secs(60),
    awaiting_successor: Duration::from_secs(120),
    exiting: Duration::from_secs(5),
};

const _: () = assert!(
    TIMEOUTS.following.as_millis() < TIMEOUTS.successor_ready.as_millis(),
    "following must leave room before successor_ready for a snapshot fallback"
);

const _: () = assert!(
    TIMEOUTS.standby.as_millis() > TIMEOUTS.draining.as_millis() + TIMEOUTS.persisting.as_millis(),
    "standby must cover the predecessor's drain and persist"
);

pub(crate) const SETTINGS: Settings = Settings {
    snapshot_every: Duration::from_hours(1),
    follow_timeout: None,
};
