//! A wall clock that moves only when a test moves it, so a test of the
//! simulation thread never waits on real time.

use std::sync::mpsc::{Receiver, RecvTimeoutError, SendError, Sender, TryRecvError, channel};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use pepa_primitives::Timestamp;

/// A deterministic wall clock controlled manually in tests.
#[derive(Debug)]
pub struct HeldWall {
    started_at_wall: Timestamp,
    started_instant: Instant,
    state: Mutex<HeldState>,
    /// Told whenever the clock moves, a message is sent through a
    /// [`WakingSender`], a thread starts waiting on the clock, or its
    /// [`Waiter`] is gone.
    changed: Condvar,
}

#[derive(Debug)]
struct HeldState {
    now: Timestamp,
    /// When the thread waiting on this clock now waits until, if one does.
    waiting_until: Option<Timestamp>,
    waiter: WaiterState,
}

/// Whether the thread that waits on the clock may still wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaiterState {
    Running,
    Gone,
}

impl HeldWall {
    #[must_use]
    pub fn starting_at(at: Timestamp) -> Arc<Self> {
        Arc::new(Self {
            started_at_wall: at,
            started_instant: Instant::now(),
            state: Mutex::new(HeldState {
                now: at,
                waiting_until: None,
                waiter: WaiterState::Running,
            }),
            changed: Condvar::new(),
        })
    }

    #[must_use]
    pub fn now(&self) -> Timestamp {
        self.lock().now
    }

    /// Moves the clock on to `at`, waking whatever waits on it.
    ///
    /// # Panics
    ///
    /// If `at` is behind the clock: a test that wants a wall clock stepped
    /// back reads one in [`super::ServiceClock`] directly.
    pub fn move_to(&self, at: Timestamp) {
        let mut state = self.lock();
        assert!(at >= state.now, "the held wall never steps back");
        state.now = at;
        state.waiting_until = None;
        self.changed.notify_all();
    }

    /// Waits until a thread waits on this clock, and says until when.
    /// Says `what` it waits for on stderr, unless it needn't wait.
    ///
    /// # Panics
    ///
    /// Once the thread's [`Waiter`] is gone, as it then never waits.
    #[must_use]
    pub fn waited_on(&self, what: &str) -> Timestamp {
        let mut state = self.lock();
        if state.waiting_until.is_none() {
            eprintln!("waiting until {what}");
        }
        loop {
            if let Some(due) = state.waiting_until {
                return due;
            }
            assert!(
                state.waiter == WaiterState::Running,
                "the thread ended before {what}"
            );
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Held by the thread that waits on this clock, and dropped as it ends,
    /// so a test waiting for it to wait fails at once.
    #[must_use]
    pub fn waiter(self: &Arc<Self>) -> Waiter {
        Waiter(Arc::clone(self))
    }

    /// A channel whose sends wake a receiver waiting on this clock.
    #[must_use]
    pub fn channel<T>(self: &Arc<Self>) -> (WakingSender<T>, Receiver<T>) {
        let (sender, receiver) = channel();
        let sender = WakingSender {
            sender: Some(sender),
            wall: Arc::clone(self),
        };
        (sender, receiver)
    }

    /// The instant moves with the held time, as the service's clock keeps pace
    /// with it.
    pub(super) fn read(&self) -> (Timestamp, Instant) {
        let now = self.now();
        let since = now
            .as_since_unix_epoch()
            .saturating_sub(self.started_at_wall.as_since_unix_epoch());
        (now, self.started_instant + since)
    }

    /// Only a send through a [`WakingSender`] wakes it before the test moves
    /// the clock past `wait`.
    pub(super) fn recv_within<T>(
        &self,
        receiver: &Receiver<T>,
        wait: Duration,
    ) -> Result<T, RecvTimeoutError> {
        let mut state = self.lock();
        let due = state.now.saturating_add(wait);
        loop {
            // Under the lock a sender wakes it with, so no send is missed.
            match receiver.try_recv() {
                Ok(message) => return Ok(message),
                Err(TryRecvError::Disconnected) => return Err(RecvTimeoutError::Disconnected),
                Err(TryRecvError::Empty) => {}
            }
            if state.now >= due {
                return Err(RecvTimeoutError::Timeout);
            }
            state.waiting_until = Some(due);
            self.changed.notify_all();
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
            state.waiting_until = None;
        }
    }

    /// The waiting thread looks again, so its wait is no longer the one
    /// [`HeldWall::waited_on`] reports.
    fn wake(&self) {
        self.lock().waiting_until = None;
        self.changed.notify_all();
    }

    fn lock(&self) -> MutexGuard<'_, HeldState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The thread that waits on a [`HeldWall`], until dropped.
#[derive(Debug)]
pub struct Waiter(Arc<HeldWall>);

impl Drop for Waiter {
    fn drop(&mut self) {
        let mut state = self.0.lock();
        state.waiter = WaiterState::Gone;
        state.waiting_until = None;
        self.0.changed.notify_all();
    }
}

/// Sends to a receiver that may wait on a [`HeldWall`], and wakes it, also
/// when dropped.
#[derive(Debug)]
pub struct WakingSender<T> {
    sender: Option<Sender<T>>,
    wall: Arc<HeldWall>,
}

impl<T> WakingSender<T> {
    /// Sends `message` and wakes any receiver waiting on the paired [`HeldWall`].
    ///
    /// # Errors
    ///
    /// Returns [`SendError`] if the receiver has dropped.
    pub fn send(&self, message: T) -> Result<(), SendError<T>> {
        match &self.sender {
            Some(sender) => sender.send(message)?,
            None => return Err(SendError(message)),
        }
        self.wall.wake();
        Ok(())
    }
}

impl<T> Drop for WakingSender<T> {
    fn drop(&mut self) {
        drop(self.sender.take());
        self.wall.wake();
    }
}
