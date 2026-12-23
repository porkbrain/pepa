use std::fmt;

use serde::{Deserialize, Serialize};

/// An unsigned integer a browser reads exactly: JavaScript's numbers are
/// exact only up to 2⁵³ − 1. A wire type uses it for every number that may
/// exceed `u32`.
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(try_from = "u64", into = "u64")]
pub struct U53(u64);

impl U53 {
    pub const ZERO: Self = Self(0);
    pub const MAX: Self = Self((1 << 53) - 1);

    #[must_use]
    pub const fn new(n: u64) -> Option<Self> {
        if n <= Self::MAX.0 {
            Some(Self(n))
        } else {
            None
        }
    }

    /// At most [`U53::MAX`].
    #[must_use]
    pub const fn saturating(n: u64) -> Self {
        match Self::new(n) {
            Some(n) => n,
            None => Self::MAX,
        }
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    #[must_use]
    pub fn saturating_add(self, other: Self) -> Self {
        Self(self.0.saturating_add(other.0).min(Self::MAX.0))
    }
}

impl From<u32> for U53 {
    fn from(n: u32) -> Self {
        Self(n.into())
    }
}

impl From<U53> for u64 {
    fn from(n: U53) -> Self {
        n.0
    }
}

/// A number above [`U53::MAX`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TooLarge;

impl fmt::Display for TooLarge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("larger than 2^53 - 1")
    }
}

impl std::error::Error for TooLarge {}

impl TryFrom<u64> for U53 {
    type Error = TooLarge;

    fn try_from(n: u64) -> Result<Self, TooLarge> {
        Self::new(n).ok_or(TooLarge)
    }
}

impl TryFrom<usize> for U53 {
    type Error = TooLarge;

    fn try_from(n: usize) -> Result<Self, TooLarge> {
        u64::try_from(n).map_err(|_| TooLarge)?.try_into()
    }
}

#[cfg(feature = "schemars")]
impl schemars::JsonSchema for U53 {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "U53".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({ "type": "integer", "minimum": 0, "maximum": Self::MAX.0 })
    }
}
