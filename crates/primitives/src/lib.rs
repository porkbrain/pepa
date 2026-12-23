#![doc = include_str!("../README.md")]

use std::fmt;
use std::num::{NonZeroU64, NonZeroUsize};
use std::str::FromStr;
use std::time::{Duration, SystemTime};

use serde::{Deserialize, Serialize};

mod conf;
mod log;
mod panic_hook;
#[cfg(feature = "sqlite")]
pub mod sqlite;
mod token;
mod u53;

pub use conf::{KEY_AHEAD, KEY_EXPIRY};
pub use log::{Claim, Entries, Epoch, Seq};
pub use panic_hook::abort_on_panic;
pub use token::Token;
pub use u53::{TooLarge, U53};

/// Declares a fieldless enum with `ALL` (every variant in declaration order)
/// and `const fn name` (each variant's identifier).
#[macro_export]
macro_rules! kinds {
    (
        $(#[$meta:meta])*
        $vis:vis enum $name:ident { $($(#[$variant_meta:meta])* $variant:ident,)* }
    ) => {
        $(#[$meta])*
        $vis enum $name { $($(#[$variant_meta])* $variant,)* }

        impl $name {
            $vis const ALL: [Self; [$(stringify!($variant)),*].len()] = [$(Self::$variant,)*];

            #[must_use]
            $vis const fn name(self) -> &'static str {
                match self {
                    $(Self::$variant => stringify!($variant),)*
                }
            }
        }
    };
}

/// SQLite integers are signed 64-bit values, so stored unsigned IDs cap at `i64::MAX`.
pub(crate) const MAX_STORED: u64 = i64::MAX as u64;

/// A moment in wall-clock time, to the millisecond.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "u64", into = "u64")]
pub struct Timestamp(u64);

impl Timestamp {
    pub const MIN: Self = Self(0);
    pub const MAX: Self = Self(MAX_STORED);

    /// Saturates at [`Timestamp::MAX`].
    #[must_use]
    pub fn since_unix_epoch(after: Duration) -> Self {
        Self(u64::try_from(after.as_millis()).map_or(MAX_STORED, |millis| millis.min(MAX_STORED)))
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    #[must_use]
    pub const fn as_since_unix_epoch(self) -> Duration {
        Duration::from_millis(self.0)
    }

    #[must_use]
    pub fn saturating_add(self, duration: Duration) -> Self {
        Self::since_unix_epoch(self.as_since_unix_epoch().saturating_add(duration))
    }

    #[must_use]
    pub fn saturating_sub(self, duration: Duration) -> Self {
        Self::since_unix_epoch(self.as_since_unix_epoch().saturating_sub(duration))
    }
}

impl From<SystemTime> for Timestamp {
    fn from(time: SystemTime) -> Self {
        Self::since_unix_epoch(
            time.duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or_default(),
        )
    }
}

impl TryFrom<u64> for Timestamp {
    type Error = OutOfRange;

    fn try_from(millis: u64) -> Result<Self, OutOfRange> {
        if millis <= MAX_STORED {
            Ok(Self(millis))
        } else {
            Err(OutOfRange)
        }
    }
}

impl From<Timestamp> for u64 {
    fn from(at: Timestamp) -> Self {
        at.0
    }
}

/// A service's id of an authenticated caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "u64", into = "u64")]
pub struct CallerId(u64);

impl CallerId {
    pub const MAX: Self = Self(MAX_STORED);

    /// `None` above [`CallerId::MAX`].
    #[must_use]
    pub const fn new(id: u64) -> Option<Self> {
        if id <= MAX_STORED {
            Some(Self(id))
        } else {
            None
        }
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl From<u32> for CallerId {
    fn from(id: u32) -> Self {
        Self(id.into())
    }
}

impl TryFrom<u64> for CallerId {
    type Error = OutOfRange;

    fn try_from(id: u64) -> Result<Self, OutOfRange> {
        Self::new(id).ok_or(OutOfRange)
    }
}

impl From<CallerId> for u64 {
    fn from(id: CallerId) -> Self {
        id.0
    }
}

impl fmt::Display for CallerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Parses canonical decimal digits only (no sign, whitespace or leading zeros).
impl FromStr for CallerId {
    type Err = OutOfRange;

    fn from_str(text: &str) -> Result<Self, OutOfRange> {
        let id: Self = text.parse::<u64>().map_err(|_| OutOfRange)?.try_into()?;
        if id.to_string() == text {
            Ok(id)
        } else {
            Err(OutOfRange)
        }
    }
}

/// A position in an outside service's change log; each consumer remembers the
/// last one it applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "u64", into = "u64")]
pub struct ChangeSeq(u64);

impl ChangeSeq {
    /// Before the first change.
    pub const ZERO: Self = Self(0);
    pub const MAX: Self = Self(MAX_STORED);

    /// `None` above [`ChangeSeq::MAX`].
    #[must_use]
    pub const fn new(seq: u64) -> Option<Self> {
        if seq <= MAX_STORED {
            Some(Self(seq))
        } else {
            None
        }
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl TryFrom<u64> for ChangeSeq {
    type Error = OutOfRange;

    fn try_from(seq: u64) -> Result<Self, OutOfRange> {
        Self::new(seq).ok_or(OutOfRange)
    }
}

impl From<ChangeSeq> for u64 {
    fn from(seq: ChangeSeq) -> Self {
        seq.0
    }
}

impl fmt::Display for ChangeSeq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// How many of something may exist at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct Limit(NonZeroUsize);

impl Limit {
    /// # Panics
    ///
    /// Panics if `limit` is zero.
    #[must_use]
    pub const fn new(limit: usize) -> Self {
        match NonZeroUsize::new(limit) {
            Some(limit) => Self(limit),
            None => panic!("a limit of zero"),
        }
    }

    #[must_use]
    pub const fn get(self) -> usize {
        self.0.get()
    }
}

/// A size in bytes (`+` and `+=` saturate at `u64::MAX`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Bytes(u64);

impl Bytes {
    pub const ZERO: Self = Self(0);

    #[must_use]
    pub const fn new(bytes: u64) -> Self {
        Self(bytes)
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    #[must_use]
    pub const fn saturating_add(self, other: Self) -> Self {
        Self(self.0.saturating_add(other.0))
    }

    #[must_use]
    pub const fn saturating_sub(self, other: Self) -> Self {
        Self(self.0.saturating_sub(other.0))
    }

    /// Saturates where `usize` is narrower than 64 bits.
    #[must_use]
    pub fn as_usize(self) -> usize {
        usize::try_from(self.0).unwrap_or(usize::MAX)
    }
}

impl std::ops::Add for Bytes {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        self.saturating_add(other)
    }
}

impl std::ops::AddAssign for Bytes {
    fn add_assign(&mut self, other: Self) {
        *self = self.saturating_add(other);
    }
}

impl std::iter::Sum for Bytes {
    fn sum<I: Iterator<Item = Self>>(sizes: I) -> Self {
        sizes.fold(Self::default(), |sum, size| sum + size)
    }
}

/// Formats as megabytes to one decimal place.
impl fmt::Display for Bytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        #[expect(clippy::cast_precision_loss, reason = "shown to a tenth of a megabyte")]
        let mb = self.0 as f64 / 1e6;
        write!(f, "{mb:.1} MB")
    }
}

/// A rate of reading or writing, in bytes per second.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BytesPerSecond(NonZeroU64);

impl BytesPerSecond {
    /// # Panics
    ///
    /// Panics if `bytes` is zero.
    #[must_use]
    pub const fn new(bytes: u64) -> Self {
        match NonZeroU64::new(bytes) {
            Some(bytes) => Self(bytes),
            None => panic!("a rate of zero bytes a second"),
        }
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0.get()
    }

    /// Whole milliseconds needed to transfer `bytes` at this rate.
    #[must_use]
    pub const fn time_for(self, bytes: Bytes) -> Duration {
        let millis = (bytes.0 as u128 * 1000) / (self.0.get() as u128);
        #[expect(
            clippy::cast_possible_truncation,
            reason = "clamped to u64::MAX before narrowing"
        )]
        let millis = if millis > u64::MAX as u128 {
            u64::MAX
        } else {
            millis as u64
        };
        Duration::from_millis(millis)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutOfRange;

impl fmt::Display for OutOfRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("out of range")
    }
}

impl std::error::Error for OutOfRange {}

/// Client-generated, a UUID version 7.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "[u8; 16]", into = "[u8; 16]")]
pub struct IdempotencyKey([u8; 16]);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NotV7;

impl fmt::Display for NotV7 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("not a version 7 UUID")
    }
}

impl std::error::Error for NotV7 {}

impl TryFrom<[u8; 16]> for IdempotencyKey {
    type Error = NotV7;

    fn try_from(bytes: [u8; 16]) -> Result<Self, NotV7> {
        if bytes[6] >> 4 == 7 && bytes[8] >> 6 == 0b10 {
            Ok(Self(bytes))
        } else {
            Err(NotV7)
        }
    }
}

impl From<IdempotencyKey> for [u8; 16] {
    fn from(key: IdempotencyKey) -> Self {
        key.0
    }
}

impl IdempotencyKey {
    /// The latest time a key holds in its 48 bits, in the year 10889.
    pub(crate) const LATEST: Timestamp = Timestamp((1 << 48) - 1);

    /// A version 7 key created at `created`, saturating at the latest time
    /// its 48 bits hold, the rest filled from `random`.
    #[must_use]
    pub fn v7(created: Timestamp, random: [u8; 10]) -> Self {
        let mut key = [0; 16];
        let created = created.min(Self::LATEST);
        key[..6].copy_from_slice(&created.0.to_be_bytes()[2..]);
        key[6..].copy_from_slice(&random);
        key[6] = 0x70 | (key[6] & 0x0f);
        key[8] = 0x80 | (key[8] & 0x3f);
        Self(key)
    }

    /// When the client created it, by the time in its first 48 bits.
    #[must_use]
    pub fn created(self) -> Timestamp {
        let mut time = [0; 8];
        time[2..].copy_from_slice(&self.0[..6]);
        Timestamp(u64::from_be_bytes(time))
    }
}

/// Whether an operator froze the service's simulation. Kept in snapshots, sent
/// to clients and reported to outside services, so variants are only ever added
/// at the end.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum Freeze {
    Unfrozen,
    Frozen,
}

impl Freeze {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unfrozen => "unfrozen",
            Self::Frozen => "frozen",
        }
    }
}

/// Why a command was not applied. Never logged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Rejection {
    Frozen,
    /// The service is not running commands now; send it again after
    /// reconnecting.
    Retry,
    Expired,
    /// The caller sent too many commands at once or reached the
    /// recent-commands cap.
    TooFast,
}

#[cfg(test)]
mod tests;
