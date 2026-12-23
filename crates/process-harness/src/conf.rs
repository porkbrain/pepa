use std::time::Duration;

use crate::unit::RestartCount;

/// What is left of a group gets this long after SIGTERM, then SIGKILL, as
/// `systemd`'s `TimeoutStopSec`.
pub(crate) const KILL_TIMEOUT: Duration = Duration::from_secs(5);
/// The harness's own cap, where `systemd` restarts however often: a broken
/// binary fails the test rather than hanging it.
pub(crate) const MAX_RESTARTS: RestartCount = RestartCount::new(5);
/// How long a poll that has nothing to answer is held. Short, so a service
/// stopped mid-poll leaves no thread waiting for long.
pub(crate) const POLL_HOLD: Duration = Duration::from_millis(50);
/// Socket read/write timeout when scraping `/metrics` from a test process.
pub(crate) const METRICS_IO_TIMEOUT: Duration = Duration::from_secs(2);
