//! Idempotency window ([`RecentCommands`]) indexed by key and creation time
//! so retries receive stored answers and expired keys drop in order.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};

use pepa_primitives::{CallerId, IdempotencyKey, Timestamp};
use serde::ser::SerializeSeq;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::conf::{KEY_AHEAD, KEY_EXPIRY, MAX_RECENT_PER_CALLER, REMEMBERED};

/// Whether a submitted command may be applied at the current clock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Admission<R> {
    New,
    /// Applied before, with this answer.
    Retry(R),
    Expired,
    /// The caller already holds [`MAX_RECENT_PER_CALLER`] remembered commands
    /// within [`REMEMBERED`].
    TooFast,
}

/// The answers of the commands applied in the last [`REMEMBERED`], so a late
/// retry of an applied command gets its answer rather than `expired`.
/// Part of the envelope: snapshots carry it and replay rebuilds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecentCommands<R> {
    by_caller: BTreeMap<CallerId, BTreeMap<IdempotencyKey, Remembered<R>>>,
    /// The same keys, oldest first, so forgetting touches only what it
    /// forgets.
    by_created: BTreeSet<(Timestamp, CallerId, IdempotencyKey)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Remembered<R> {
    caller: CallerId,
    key: IdempotencyKey,
    created: Timestamp,
    result: R,
}

impl<R> Default for RecentCommands<R> {
    fn default() -> Self {
        Self {
            by_caller: BTreeMap::new(),
            by_created: BTreeSet::new(),
        }
    }
}

impl<R> RecentCommands<R> {
    #[must_use]
    pub fn len(&self) -> usize {
        self.by_created.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.by_created.is_empty()
    }

    pub fn keys(&self) -> impl Iterator<Item = (CallerId, IdempotencyKey)> + '_ {
        self.by_created
            .iter()
            .map(|&(_, caller, key)| (caller, key))
    }

    pub(crate) fn remember(&mut self, caller: CallerId, key: IdempotencyKey, result: R) {
        let remembered = Remembered {
            caller,
            key,
            created: key.created(),
            result,
        };
        let theirs = self.by_caller.entry(caller).or_default();
        if let Some(old) = theirs.insert(key, remembered) {
            self.by_created.remove(&(old.created, caller, key));
        }
        self.by_created.insert((key.created(), caller, key));
    }

    /// Drops the keys created longer than [`REMEMBERED`] before `now`.
    pub(crate) fn forget(&mut self, now: Timestamp) {
        let since = now.saturating_sub(REMEMBERED);
        while let Some(&(created, caller, key)) = self.by_created.first()
            && created < since
        {
            self.by_created.pop_first();
            if let Entry::Occupied(mut theirs) = self.by_caller.entry(caller) {
                theirs.get_mut().remove(&key);
                if theirs.get().is_empty() {
                    theirs.remove();
                }
            }
        }
    }
}

impl<R: Clone> RecentCommands<R> {
    /// Whether a command with `key` may be applied at `now`.
    #[must_use]
    pub(crate) fn admit(
        &self,
        caller: CallerId,
        key: IdempotencyKey,
        now: Timestamp,
    ) -> Admission<R> {
        let since = now.saturating_sub(REMEMBERED);
        let theirs = self.by_caller.get(&caller);
        if let Some(remembered) = theirs
            .and_then(|keys| keys.get(&key))
            .filter(|r| r.created >= since)
        {
            return Admission::Retry(remembered.result.clone());
        }
        let created = key.created();
        if created.saturating_add(KEY_EXPIRY) < now || created > now.saturating_add(KEY_AHEAD) {
            return Admission::Expired;
        }
        // Count only keys still within REMEMBERED, so a capped caller in an
        // idle service unblocks once REMEMBERED passes with no log entry to run
        // forget().
        let active = theirs.map_or(0, |keys| {
            if keys.len() < MAX_RECENT_PER_CALLER.get() {
                keys.len()
            } else {
                keys.values().filter(|r| r.created >= since).count()
            }
        });
        if active >= MAX_RECENT_PER_CALLER.get() {
            Admission::TooFast
        } else {
            Admission::New
        }
    }
}

/// A list, because JSON maps need string keys.
impl<R: Serialize> Serialize for RecentCommands<R> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(self.by_created.len()))?;
        for remembered in self.by_caller.values().flat_map(BTreeMap::values) {
            seq.serialize_element(remembered)?;
        }
        seq.end()
    }
}

impl<'de, R: Deserialize<'de>> Deserialize<'de> for RecentCommands<R> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let list = Vec::<Remembered<R>>::deserialize(deserializer)?;
        let mut recent = Self::default();
        for r in list {
            recent.remember(r.caller, r.key, r.result);
        }
        Ok(recent)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn a_key_remembered_again_is_remembered_once_with_its_later_result() {
        let mut recent = RecentCommands::default();
        assert!(recent.is_empty());
        let now = Timestamp::since_unix_epoch(Duration::from_hours(500_000));
        let caller = CallerId::from(1);
        let key = IdempotencyKey::v7(now, [1; 10]);
        recent.remember(caller, key, "first");
        recent.remember(caller, key, "second");
        assert_eq!(recent.len(), 1);
        assert!(!recent.is_empty());
        assert_eq!(recent.admit(caller, key, now), Admission::Retry("second"));
        assert_eq!(recent.keys().collect::<Vec<_>>(), [(caller, key)]);

        // Without running forget(), an idle service still expires keys past REMEMBERED.
        let at_edge = now.saturating_add(REMEMBERED);
        assert_eq!(
            recent.admit(caller, key, at_edge),
            Admission::Retry("second")
        );
        let past_edge = at_edge.saturating_add(Duration::from_millis(1));
        assert_eq!(recent.admit(caller, key, past_edge), Admission::Expired);
    }
}
