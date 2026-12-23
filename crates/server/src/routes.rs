//! Bounded read-only `SQLite` connection pool for custom `HTTP` routes.
//!
//! Runs each route query on `tokio`'s blocking pool inside a read snapshot so
//! queries wait neither on the simulation thread nor on an in-flight write,
//! capping total concurrent reads across the service and queued reads per
//! caller.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use pepa_primitives::{CallerId, Limit};
use pepa_store::{AppTables, ReadOnlyStore, Store};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinError;

use crate::conf::{STORE_READS_AT_ONCE, STORE_READS_PER_CALLER};
#[cfg(any(test, feature = "testing"))]
use crate::http_slots::SlotCount;

/// Service-wide and per-caller concurrency caps for [`Readers`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReaderLimits {
    pub at_once: Limit,
    pub per_caller: Limit,
}

impl Default for ReaderLimits {
    fn default() -> Self {
        Self {
            at_once: STORE_READS_AT_ONCE,
            per_caller: STORE_READS_PER_CALLER,
        }
    }
}

/// Why a [`Readers::read`] query did not run to completion.
#[derive(Debug)]
pub enum NotRead {
    /// The caller already has `per_caller` reads under way or waiting.
    TooMany,
    /// The blocking read closure panicked.
    Panicked(JoinError),
}

/// Pool of read-only [`Store`] connections shared by custom `HTTP` routes.
#[derive(Debug)]
pub struct Readers {
    path: PathBuf,
    tables: AppTables,
    limits: ReaderLimits,
    idle: Mutex<Vec<ReadOnlyStore>>,
    at_once: Arc<Semaphore>,
    by_caller: Mutex<BTreeMap<CallerId, usize>>,
}

impl Readers {
    #[must_use]
    pub fn new(path: PathBuf, tables: AppTables) -> Arc<Self> {
        Self::with_limits(path, tables, ReaderLimits::default())
    }

    #[must_use]
    pub fn with_limits(path: PathBuf, tables: AppTables, limits: ReaderLimits) -> Arc<Self> {
        Arc::new(Self {
            path,
            tables,
            limits,
            idle: Mutex::new(Vec::new()),
            at_once: Arc::new(Semaphore::new(limits.at_once.get())),
            by_caller: Mutex::new(BTreeMap::new()),
        })
    }

    /// Runs `work` for `caller` inside one read transaction on a blocking
    /// thread. Opens a fresh [`ReadOnlyStore`] when none is idle, and retains
    /// connections that remain healthy after `work` (including route domain
    /// errors).
    ///
    /// # Errors
    ///
    /// Returns [`NotRead::TooMany`] when `caller` exceeds `limits.per_caller`,
    /// or [`NotRead::Panicked`] if `work` panics.
    pub async fn read<T, E>(
        self: &Arc<Self>,
        caller: CallerId,
        work: impl FnOnce(&Store) -> Result<T, E> + Send + 'static,
    ) -> Result<Result<T, E>, NotRead>
    where
        T: Send + 'static,
        E: From<pepa_store::Error> + Send + 'static,
    {
        let mut permit = self.admit(caller).ok_or(NotRead::TooMany)?;
        let Ok(turn) = Arc::clone(&self.at_once).acquire_owned().await else {
            return Err(NotRead::TooMany);
        };
        permit.turn = Some(turn);
        let readers = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let reader = match readers.take() {
                Some(reader) => reader,
                None => ReadOnlyStore::open(&readers.path, readers.tables)?,
            };
            let read = reader.snapshot(work);
            if read.is_ok() || reader.is_healthy() {
                readers.keep(reader);
            }
            read
        })
        .await
        .map_err(NotRead::Panicked)
    }

    fn admit(self: &Arc<Self>, caller: CallerId) -> Option<ReadPermit> {
        let mut by_caller = self
            .by_caller
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let reads = by_caller.entry(caller).or_default();
        if *reads >= self.limits.per_caller.get() {
            return None;
        }
        *reads += 1;
        Some(ReadPermit {
            readers: Arc::clone(self),
            caller,
            turn: None,
        })
    }

    fn take(&self) -> Option<ReadOnlyStore> {
        self.idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop()
    }

    fn keep(&self, reader: ReadOnlyStore) {
        let mut idle = self.idle.lock().unwrap_or_else(PoisonError::into_inner);
        if idle.len() < self.limits.at_once.get() {
            idle.push(reader);
        }
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn idle_count(&self) -> SlotCount {
        SlotCount::new(
            self.idle
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len(),
        )
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn caller_reads(&self, caller: CallerId) -> SlotCount {
        SlotCount::new(
            self.by_caller
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&caller)
                .copied()
                .unwrap_or_default(),
        )
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn free_turns(&self) -> SlotCount {
        SlotCount::new(self.at_once.available_permits())
    }
}

#[derive(Debug)]
struct ReadPermit {
    readers: Arc<Readers>,
    caller: CallerId,
    turn: Option<OwnedSemaphorePermit>,
}

impl Drop for ReadPermit {
    fn drop(&mut self) {
        drop(self.turn.take());
        let mut by_caller = self
            .readers
            .by_caller
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(reads) = by_caller.get_mut(&self.caller) {
            *reads -= 1;
            if *reads == 0 {
                by_caller.remove(&self.caller);
            }
        }
        drop(by_caller);
        #[cfg(any(test, feature = "testing"))]
        pepa_test_signals::wake_waiting_tests();
    }
}

#[cfg(test)]
mod tests;
