//! Default addresses, protocol tag and snapshot retention for the `counter`
//! binary.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

pub(crate) const USAGE: &str =
    "counter init <dir> | serve <config> | add <config> <caller> <delta>";

pub(crate) const DEFAULT_LISTEN: SocketAddr =
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8443);

const METRICS_PORT: u16 = 9464;

#[must_use]
pub(crate) const fn default_metrics(ip: IpAddr) -> SocketAddr {
    SocketAddr::new(ip, METRICS_PORT)
}

/// Bumped when the wire frames change, turning away clients of an older build.
pub(crate) const PROTOCOL: &str = "counter-1";

/// Bounds how much of the command log a cold start replays.
pub(crate) const SNAPSHOT_EVERY: Duration = Duration::from_mins(1);

pub(crate) const KEEP_LOG: Duration = Duration::from_hours(24);
