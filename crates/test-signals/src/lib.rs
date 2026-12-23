#![doc = include_str!("../README.md")]

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, mpsc};
use std::task::{Context, Poll};

use metrics::{
    Counter, CounterFn, Gauge, GaugeFn, Histogram, HistogramFn, Key, KeyName, LocalRecorderGuard,
    Metadata, Recorder, SharedString, Unit,
};
use metrics_util::debugging::{DebuggingRecorder, Snapshotter};
use tokio::sync::Notify;
use tokio::time::Instant;

/// Wakes all tasks parked in [`until`].
static CHANGED: Notify = Notify::const_new();

/// Wakes all tasks parked in [`until`] to re-check their predicates.
pub fn wake_waiting_tests() {
    CHANGED.notify_waiters();
}

/// Polls `done` on each [`wake_waiting_tests`] notification until `true`,
/// printing `what` to stderr before the first wait.
pub async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let mut said = false;
    loop {
        let changed = CHANGED.notified();
        let mut changed = std::pin::pin!(changed);
        // Registered before the read, so a change in between still wakes it.
        changed.as_mut().enable();
        if done() {
            return;
        }
        if !said {
            eprintln!("waiting until {what}");
            said = true;
        }
        changed.await;
    }
}

/// How many times something happened.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Times(pub usize);

/// How often the code passed a point.
#[derive(Debug)]
pub struct PassCount {
    passes: AtomicUsize,
}

impl PassCount {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            passes: AtomicUsize::new(0),
        }
    }

    pub fn record(&self) {
        self.passes.fetch_add(1, Ordering::SeqCst);
        wake_waiting_tests();
    }

    #[must_use]
    pub fn mark(&self) -> PassMark<'_> {
        PassMark {
            count: self,
            at: self.passes.load(Ordering::SeqCst),
        }
    }
}

impl Default for PassCount {
    fn default() -> Self {
        Self::new()
    }
}

/// The passes through a point since the mark was taken.
#[derive(Debug, Clone, Copy)]
pub struct PassMark<'a> {
    count: &'a PassCount,
    at: usize,
}

impl PassMark<'_> {
    #[must_use]
    pub fn since(&self) -> Times {
        Times(self.count.passes.load(Ordering::SeqCst) - self.at)
    }

    /// Waits until the code passed the point `times` more since the mark.
    pub async fn passed(&self, times: Times, what: &str) {
        until(what, || self.since() >= times).await;
    }
}

/// The deadlines the code set at a point, in tokio's time, so a test can
/// move the clock to one.
#[derive(Debug)]
pub struct Deadlines {
    set: Mutex<Vec<Instant>>,
}

impl Deadlines {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            set: Mutex::new(Vec::new()),
        }
    }

    pub fn record(&self, due: Instant) {
        self.lock().push(due);
        wake_waiting_tests();
    }

    #[must_use]
    pub fn mark(&self) -> DeadlineMark<'_> {
        let len = self.lock().len();
        DeadlineMark {
            deadlines: self,
            at: len,
            next: len,
        }
    }

    fn lock(&self) -> MutexGuard<'_, Vec<Instant>> {
        self.set.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Default for Deadlines {
    fn default() -> Self {
        Self::new()
    }
}

/// Deadlines recorded on [`Deadlines`] since the mark was taken.
#[derive(Debug)]
pub struct DeadlineMark<'a> {
    deadlines: &'a Deadlines,
    at: usize,
    next: usize,
}

impl DeadlineMark<'_> {
    /// Waits for the next unread deadline and advances the read cursor past it.
    pub async fn next(&mut self, what: &str) -> Instant {
        let next = self.next;
        until(what, || self.deadlines.lock().len() > next).await;
        self.next += 1;
        self.deadlines.lock()[next]
    }

    /// Total deadlines recorded since [`Deadlines::mark`], whether read or not.
    #[must_use]
    pub fn since(&self) -> Times {
        Times(self.deadlines.lock().len() - self.at)
    }

    /// Waits until at least `times` deadlines have been recorded since
    /// [`Deadlines::mark`], without advancing the read cursor.
    pub async fn passed(&self, times: Times, what: &str) {
        until(what, || self.since() >= times).await;
    }

    /// Advances the read cursor past all recorded deadlines and returns the
    /// most recent one.
    #[must_use]
    pub fn latest(&mut self) -> Option<Instant> {
        let set = self.deadlines.lock();
        self.next = set.len();
        set.last().copied()
    }
}

/// Moves tokio's paused clock on to `due`.
pub async fn advance_to(due: Instant) {
    #[expect(
        clippy::disallowed_methods,
        reason = "drives tokio's paused test clock"
    )]
    let remaining = due.saturating_duration_since(Instant::now());
    tokio::time::advance(remaining).await;
}

/// How many futures wait now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct WaitingFutures(pub usize);

/// How many of the futures handed to [`StalledFutureCount::watch`] wait
/// now, so a test can tell when one is stuck.
#[derive(Debug)]
pub struct StalledFutureCount {
    waiting: AtomicUsize,
}

impl StalledFutureCount {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            waiting: AtomicUsize::new(0),
        }
    }

    #[must_use]
    pub fn waiting_now(&self) -> WaitingFutures {
        WaitingFutures(self.waiting.load(Ordering::SeqCst))
    }

    /// Counts `future` from its first `Poll::Pending` until completion or drop.
    pub fn watch<F: Future>(&'static self, future: F) -> StallCountedFuture<F> {
        StallCountedFuture {
            future: Box::pin(future),
            count: self,
            state: Waiting::Done,
        }
    }

    fn change(&self, to: Waiting) {
        match to {
            Waiting::Pending => self.waiting.fetch_add(1, Ordering::SeqCst),
            Waiting::Done => self.waiting.fetch_sub(1, Ordering::SeqCst),
        };
        wake_waiting_tests();
    }
}

impl Default for StalledFutureCount {
    fn default() -> Self {
        Self::new()
    }
}

/// Whether a counted future waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Waiting {
    Pending,
    Done,
}

/// A future [`StalledFutureCount`] counts while it waits.
#[derive(Debug)]
pub struct StallCountedFuture<F> {
    future: Pin<Box<F>>,
    count: &'static StalledFutureCount,
    state: Waiting,
}

impl<F: Future> Future for StallCountedFuture<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<F::Output> {
        let polled = self.future.as_mut().poll(context);
        let state = if polled.is_pending() {
            Waiting::Pending
        } else {
            Waiting::Done
        };
        if state != self.state {
            self.state = state;
            self.count.change(state);
        }
        polled
    }
}

impl<F> Drop for StallCountedFuture<F> {
    fn drop(&mut self) {
        if self.state == Waiting::Pending {
            self.count.change(Waiting::Done);
        }
    }
}

/// Suppresses `tokio`'s automatic advancement of a paused clock while tasks
/// wait on external I/O, for the life of the test runtime.
#[derive(Debug)]
pub struct HeldClock {
    _release: mpsc::Sender<()>,
}

impl HeldClock {
    /// Holds the clock of the runtime it is called on.
    ///
    /// # Panics
    ///
    /// Outside a tokio runtime.
    #[must_use]
    pub fn hold() -> Self {
        let (release, released) = mpsc::channel::<()>();
        tokio::task::spawn_blocking(move || {
            let _ = released.recv();
        });
        Self { _release: release }
    }
}

/// A recorder that wakes waiting tests whenever a metric moves, so a test
/// can wait on what the code counts.
#[derive(Debug)]
pub struct WakingRecorder<R>(pub R);

impl<R: Recorder> Recorder for WakingRecorder<R> {
    fn describe_counter(&self, key: KeyName, unit: Option<Unit>, description: SharedString) {
        self.0.describe_counter(key, unit, description);
    }

    fn describe_gauge(&self, key: KeyName, unit: Option<Unit>, description: SharedString) {
        self.0.describe_gauge(key, unit, description);
    }

    fn describe_histogram(&self, key: KeyName, unit: Option<Unit>, description: SharedString) {
        self.0.describe_histogram(key, unit, description);
    }

    fn register_counter(&self, key: &Key, metadata: &Metadata<'_>) -> Counter {
        Counter::from_arc(Arc::new(MetricThatWakes(
            self.0.register_counter(key, metadata),
        )))
    }

    fn register_gauge(&self, key: &Key, metadata: &Metadata<'_>) -> Gauge {
        Gauge::from_arc(Arc::new(MetricThatWakes(
            self.0.register_gauge(key, metadata),
        )))
    }

    fn register_histogram(&self, key: &Key, metadata: &Metadata<'_>) -> Histogram {
        Histogram::from_arc(Arc::new(MetricThatWakes(
            self.0.register_histogram(key, metadata),
        )))
    }
}

/// Installs a thread-local `DebuggingRecorder` wrapped in [`WakingRecorder`]
/// until the returned guard is dropped.
#[must_use]
pub fn recording() -> (Snapshotter, LocalRecorderGuard<'static>) {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let recorder = Box::leak(Box::new(WakingRecorder(recorder)));
    (snapshotter, metrics::set_default_local_recorder(recorder))
}

struct MetricThatWakes<M>(M);

impl CounterFn for MetricThatWakes<Counter> {
    fn increment(&self, value: u64) {
        self.0.increment(value);
        wake_waiting_tests();
    }

    fn absolute(&self, value: u64) {
        self.0.absolute(value);
        wake_waiting_tests();
    }
}

impl GaugeFn for MetricThatWakes<Gauge> {
    fn increment(&self, value: f64) {
        self.0.increment(value);
        wake_waiting_tests();
    }

    fn decrement(&self, value: f64) {
        self.0.decrement(value);
        wake_waiting_tests();
    }

    fn set(&self, value: f64) {
        self.0.set(value);
        wake_waiting_tests();
    }
}

impl HistogramFn for MetricThatWakes<Histogram> {
    fn record(&self, value: f64) {
        self.0.record(value);
        wake_waiting_tests();
    }
}

#[cfg(test)]
mod tests;
