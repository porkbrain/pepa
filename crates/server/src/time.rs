//! The time commands apply at and clients are told.
//!
//! Two clocks. The deterministic state keeps a **logged clock**, the latest
//! time it logged a command at, which only a batch that logs something moves,
//! so state stays a function of its log. The process keeps a **service clock**
//! ([`ServiceClock`]): batches apply at it, the welcome tells a client it, so a
//! client keys its commands by the time they are judged by, and snapshots are
//! stamped by it, so log retention compares them with the log on one clock. A
//! restore advances it to the logged clock via [`ServiceClock::reach`], so a
//! retried command expires instead of applying twice, also after a restart on a
//! machine whose wall clock is behind. Credentials issued by an outside auth
//! service are still checked against the wall clock.
//!
//! Not keying commands by the logged clock: while the wall clock is behind,
//! the logged clock stands still, so keys run past the minute ahead and expire.

#[cfg(any(test, feature = "testing"))]
use std::sync::Arc;
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use pepa_primitives::Timestamp;

#[cfg(any(test, feature = "testing"))]
pub mod held;

#[cfg(any(test, feature = "testing"))]
use held::HeldWall;

/// What [`ServiceClock`] reads and the simulation waits on: the system's wall
/// clock, or in a test of the simulation thread one that stands still until the
/// test moves it.
#[derive(Debug)]
pub enum WallClock {
    System,
    #[cfg(any(test, feature = "testing"))]
    Held(Arc<HeldWall>),
}

impl WallClock {
    /// Full duration since [`UNIX_EPOCH`] paired with a monotonic instant.
    fn read_exact(&self) -> (Duration, Instant) {
        match self {
            #[expect(
                clippy::disallowed_methods,
                reason = "WallClock::System is the service clock's sole wall-clock read"
            )]
            Self::System => {
                let wall = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default();
                (wall, Instant::now())
            }
            #[cfg(any(test, feature = "testing"))]
            Self::Held(wall) => {
                let (at, instant) = wall.read();
                (at.as_since_unix_epoch(), instant)
            }
        }
    }

    /// The next message on `receiver`, unless `wait` passes on this clock
    /// first.
    fn recv_within<T>(
        &self,
        receiver: &Receiver<T>,
        wait: Duration,
    ) -> Result<T, RecvTimeoutError> {
        match self {
            Self::System => receiver.recv_timeout(wait),
            #[cfg(any(test, feature = "testing"))]
            Self::Held(wall) => wall.recv_within(receiver, wait),
        }
    }
}

/// The wall clock, except that it never steps back and never runs slower than
/// real time. A wall clock stepped back would otherwise stop the service's time
/// until it catches up, and expire every key a client makes meanwhile.
#[derive(Debug)]
pub struct ServiceClock {
    wall: WallClock,
    /// Full sub-millisecond reading since [`UNIX_EPOCH`] and when it was taken.
    /// Moves only when the wall clock is strictly ahead of it, so rounding
    /// [`Timestamp`]s to whole milliseconds never accumulates drift.
    anchor: Mutex<(Duration, Instant)>,
}

impl ServiceClock {
    #[must_use]
    pub fn new(wall: WallClock) -> Self {
        let (at, instant) = wall.read_exact();
        Self {
            wall,
            anchor: Mutex::new((at, instant)),
        }
    }

    #[cfg(test)]
    fn starting_at(wall: WallClock, at: Timestamp, instant: Instant) -> Self {
        Self {
            wall,
            anchor: Mutex::new((at.as_since_unix_epoch(), instant)),
        }
    }

    #[must_use]
    pub fn now(&self) -> Timestamp {
        let (wall, instant) = self.wall.read_exact();
        Timestamp::since_unix_epoch(self.read_duration(wall, instant))
    }

    /// Reads the raw wall clock without applying [`ServiceClock::reach`], for
    /// verifying credentials signed by an outside authentication service.
    #[must_use]
    pub fn wall_now(&self) -> Timestamp {
        Timestamp::since_unix_epoch(self.wall.read_exact().0)
    }

    /// The next message on `receiver`, unless this clock reaches `due` first.
    /// Once it has, returns `Err(RecvTimeoutError::Timeout)` immediately even
    /// with messages waiting.
    ///
    /// # Errors
    ///
    /// Returns [`RecvTimeoutError::Timeout`] when `due` is reached before a
    /// message arrives, or [`RecvTimeoutError::Disconnected`] when every sender
    /// has dropped.
    pub fn recv_until<T>(
        &self,
        receiver: &Receiver<T>,
        due: Timestamp,
    ) -> Result<T, RecvTimeoutError> {
        let (wall, instant) = self.wall.read_exact();
        let now = self.read_duration(wall, instant);
        let wait = due.as_since_unix_epoch().saturating_sub(now);
        if wait.is_zero() {
            return Err(RecvTimeoutError::Timeout);
        }
        self.wall.recv_within(receiver, wait)
    }

    fn read_duration(&self, wall: Duration, instant: Instant) -> Duration {
        let mut anchor = self.anchor.lock().unwrap_or_else(PoisonError::into_inner);
        let (at, then) = *anchor;
        let kept = at.saturating_add(instant.saturating_duration_since(then));
        if wall > kept {
            *anchor = (wall, instant);
            wall
        } else {
            kept
        }
    }

    #[cfg(test)]
    fn read(&self, wall: Timestamp, instant: Instant) -> Timestamp {
        Timestamp::since_unix_epoch(self.read_duration(wall.as_since_unix_epoch(), instant))
    }

    /// Never earlier than `at` from now on, such as the logged clock of a
    /// restored service.
    pub fn reach(&self, at: Timestamp) {
        let (_, instant) = self.wall.read_exact();
        self.reach_at(at, instant);
    }

    fn reach_at(&self, at: Timestamp, instant: Instant) {
        let target = at.as_since_unix_epoch();
        let mut anchor = self.anchor.lock().unwrap_or_else(PoisonError::into_inner);
        let (was, then) = *anchor;
        if target > was.saturating_add(instant.saturating_duration_since(then)) {
            *anchor = (target, instant);
        }
    }
}

#[cfg(test)]
mod tests;
