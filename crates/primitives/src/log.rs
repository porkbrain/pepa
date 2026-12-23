//! Command-log fencing epochs and sequence positions.

use std::fmt;

use serde::{Deserialize, Serialize};

/// Monotonic fencing token incremented on takeover so a stale process cannot
/// write to the store.
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct Epoch(u64);

impl Epoch {
    pub const ZERO: Self = Self(0);

    #[must_use]
    pub const fn new(epoch: u64) -> Self {
        Self(epoch)
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// # Panics
    ///
    /// Panics if `self` is `u64::MAX`.
    #[must_use]
    pub fn next(self) -> Self {
        Self(self.0.checked_add(1).expect("epoch overflow"))
    }
}

impl From<Epoch> for u64 {
    fn from(epoch: Epoch) -> Self {
        epoch.0
    }
}

impl fmt::Display for Epoch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// A command log sequence number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Seq(u64);

impl Seq {
    /// Before the first entry.
    pub const ZERO: Self = Self(0);

    #[must_use]
    pub const fn new(seq: u64) -> Self {
        Self(seq)
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// # Panics
    ///
    /// Panics if `self` is `u64::MAX`.
    #[must_use]
    pub fn next(self) -> Self {
        Self(self.0.checked_add(1).expect("seq overflow"))
    }

    /// # Panics
    ///
    /// Panics on `u64` overflow.
    #[must_use]
    pub fn advance(self, entries: Entries) -> Self {
        Self(self.0.checked_add(entries.0).expect("seq overflow"))
    }

    /// Entries between `earlier` and `self`, or zero if `self <= earlier`.
    #[must_use]
    pub const fn since(self, earlier: Self) -> Entries {
        Entries(self.0.saturating_sub(earlier.0))
    }
}

impl From<Seq> for u64 {
    fn from(seq: Seq) -> Self {
        seq.0
    }
}

impl fmt::Display for Seq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// A number of command log entries, between two [`Seq`]s.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Entries(u64);

impl Entries {
    #[must_use]
    pub const fn new(entries: u64) -> Self {
        Self(entries)
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// What a takeover compare-and-set expects to find in the database. Checking
/// the log head as well as the epoch guarantees the new owner has every
/// logged command in memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Claim {
    pub epoch: Epoch,
    pub log_head: Seq,
}
