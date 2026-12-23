//! Per-caller and service-wide `HTTP` connection slot limiters and shutdown
//! signaling for open `HTTP` connections.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::{Arc, Mutex, PoisonError};

use pepa_listener::{Drain, Drainer};
use pepa_primitives::{CallerId, Limit};

/// Count of open authenticated `HTTP` connection slots.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SlotCount(usize);

impl SlotCount {
    #[cfg(test)]
    pub const ZERO: Self = Self(0);

    #[must_use]
    pub(crate) const fn new(count: usize) -> Self {
        Self(count)
    }

    #[must_use]
    pub const fn get(self) -> usize {
        self.0
    }
}

/// Why a caller's `HTTP` connection gets no slot from [`HttpSlots`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NoSlot {
    /// Either the caller or the service holds every configured slot.
    Full,
    /// Every connection is closing.
    Closing,
}

/// Per-caller and optional service-wide caps on open authenticated `HTTP`
/// connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HttpSlotLimits {
    pub(crate) per_caller: Limit,
    pub(crate) total: Option<Limit>,
}

impl HttpSlotLimits {
    #[must_use]
    pub(crate) const fn per_caller(per_caller: Limit) -> Self {
        Self {
            per_caller,
            total: None,
        }
    }
}

/// Hooks notified when an [`HttpSlots`] table grants or releases a slot, so
/// each binary updates its own gauges and drain waiters without metric names
/// in [`HttpSlots`].
pub(crate) trait HttpSlotsObserver: Send + Sync + 'static {
    fn on_acquired(&self, _caller: CallerId) {}
    fn on_released(&self, _caller: CallerId) {}
}

impl HttpSlotsObserver for () {}

#[derive(Debug, Default)]
struct Inner {
    slots: BTreeMap<CallerId, usize>,
    total: usize,
}

/// Counts each caller's open `HTTP` connections against [`HttpSlotLimits`] and
/// signals open connections when the service closes all connections.
#[derive(Debug)]
pub(crate) struct HttpSlots<O: HttpSlotsObserver = ()> {
    limits: HttpSlotLimits,
    inner: Mutex<Inner>,
    drainer: Drainer,
    drain: Drain,
    observer: O,
}

#[cfg(test)]
impl HttpSlots<()> {
    #[must_use]
    pub(crate) fn new(limits: HttpSlotLimits) -> Arc<Self> {
        Self::with_observer(limits, ())
    }
}

impl<O: HttpSlotsObserver> HttpSlots<O> {
    #[must_use]
    pub(crate) fn with_observer(limits: HttpSlotLimits, observer: O) -> Arc<Self> {
        let (drainer, drain) = Drain::new();
        Arc::new(Self {
            limits,
            inner: Mutex::new(Inner::default()),
            drainer,
            drain,
            observer,
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn limits(&self) -> HttpSlotLimits {
        self.limits
    }

    #[must_use]
    pub(crate) fn is_closing(&self) -> bool {
        let _inner = self.lock();
        self.drain.is_started()
    }

    /// Acquires one slot for `caller`, returning a guard that releases it on
    /// drop.
    ///
    /// # Errors
    ///
    /// Returns [`NoSlot::Closing`] once [`Self::close`] has started draining,
    /// or [`NoSlot::Full`] when `caller` or the service is at capacity.
    pub(crate) fn acquire(self: &Arc<Self>, caller: CallerId) -> Result<HttpSlot<O>, NoSlot> {
        let mut inner = self.lock();
        if self.drain.is_started() {
            return Err(NoSlot::Closing);
        }
        if let Some(max_total) = self.limits.total
            && inner.total >= max_total.get()
        {
            return Err(NoSlot::Full);
        }
        if inner.slots.get(&caller).copied().unwrap_or(0) >= self.limits.per_caller.get() {
            return Err(NoSlot::Full);
        }
        *inner.slots.entry(caller).or_default() += 1;
        inner.total += 1;
        drop(inner);
        self.observer.on_acquired(caller);
        #[cfg(any(test, feature = "testing"))]
        pepa_test_signals::wake_waiting_tests();
        Ok(HttpSlot {
            slots: Arc::clone(self),
            caller,
        })
    }

    fn release(&self, caller: CallerId) {
        let mut inner = self.lock();
        let released = if let Entry::Occupied(mut theirs) = inner.slots.entry(caller) {
            *theirs.get_mut() -= 1;
            if *theirs.get() == 0 {
                theirs.remove();
            }
            true
        } else {
            false
        };
        if released {
            inner.total -= 1;
        }
        drop(inner);
        if released {
            self.observer.on_released(caller);
            #[cfg(any(test, feature = "testing"))]
            pepa_test_signals::wake_waiting_tests();
        }
    }

    pub(crate) fn close(&self) {
        let _inner = self.lock();
        self.drainer.start();
    }

    #[must_use]
    pub(crate) fn is_empty(&self) -> bool {
        self.lock().total == 0
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub(crate) fn count(&self) -> SlotCount {
        SlotCount::new(self.lock().total)
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn caller_count(&self, caller: CallerId) -> SlotCount {
        SlotCount::new(self.lock().slots.get(&caller).copied().unwrap_or(0))
    }

    /// Starts draining once [`Self::close`] has been called.
    #[must_use]
    pub(crate) fn stopping(&self) -> Drain {
        self.drain.clone()
    }
}

/// One of a caller's open `HTTP` connections, counted until dropped.
#[derive(Debug)]
pub(crate) struct HttpSlot<O: HttpSlotsObserver = ()> {
    slots: Arc<HttpSlots<O>>,
    caller: CallerId,
}

impl<O: HttpSlotsObserver> HttpSlot<O> {
    #[must_use]
    pub(crate) fn caller(&self) -> CallerId {
        self.caller
    }
}

impl<O: HttpSlotsObserver> Drop for HttpSlot<O> {
    fn drop(&mut self) {
        self.slots.release(self.caller);
    }
}

#[cfg(test)]
mod tests;
