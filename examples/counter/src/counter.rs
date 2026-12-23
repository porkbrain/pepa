//! The example [`App`]: a counter per caller, and rooms that stake from it.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use pepa_primitives::{CallerId, Freeze, Timestamp};
use pepa_runtime::{
    App, EnvelopeError, Facts, SettleWindow, Settling, SnapshotVersion, decode_body, encode_into,
};
use serde::{Deserialize, Serialize};

/// A signed step added to a caller's counter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CounterDelta(i64);

impl CounterDelta {
    #[must_use]
    pub const fn new(delta: i64) -> Self {
        Self(delta)
    }

    #[must_use]
    pub const fn get(self) -> i64 {
        self.0
    }
}

/// A caller's counter total.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CounterValue(i64);

impl CounterValue {
    #[must_use]
    pub const fn new(value: i64) -> Self {
        Self(value)
    }

    #[must_use]
    pub const fn get(self) -> i64 {
        self.0
    }

    #[must_use]
    pub const fn add(self, delta: CounterDelta) -> Self {
        Self(self.0.saturating_add(delta.0))
    }
}

/// Identifier of a short-lived room opened and settled through [`Counter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RoomId(u64);

impl RoomId {
    #[must_use]
    pub const fn new(id: u64) -> Self {
        Self(id)
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for RoomId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Deterministic PRNG seed passed to a room in its opening message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RoomSeed(u64);

impl RoomSeed {
    #[must_use]
    pub const fn new(seed: u64) -> Self {
        Self(seed)
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Room rules version recorded in a room's opening message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RoomRulesVersion(u32);

impl RoomRulesVersion {
    #[must_use]
    pub const fn new(version: u32) -> Self {
        Self(version)
    }

    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}

/// Per-participant stake locked when a room opens.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RoomStake(u32);

impl RoomStake {
    #[must_use]
    pub const fn new(stake: u32) -> Self {
        Self(stake)
    }

    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}

/// Amount credited to one participant when a room settles.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RoomPayout(u64);

impl RoomPayout {
    #[must_use]
    pub const fn new(payout: u64) -> Self {
        Self(payout)
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Complete opening message for a room: participants, stake, deterministic
/// seed, rules version and refund deadline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenRoom {
    pub room: RoomId,
    pub participants: BTreeSet<CallerId>,
    pub stake: RoomStake,
    pub seed: RoomSeed,
    pub rules_version: RoomRulesVersion,
    pub deadline: Timestamp,
}

/// Deterministic settlement message submitted under [`RoomId`] until confirmed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SettleRoom {
    pub room: RoomId,
    pub payouts: BTreeMap<CallerId, RoomPayout>,
}

/// Durable record of a room tracked by [`Counter`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RoomRecord {
    Open(OpenRoom),
    Settled(BTreeMap<CallerId, RoomPayout>),
    Refunded,
}

/// Commands accepted by [`Counter`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CounterCommand {
    Add(CounterDelta),
    Read,
    OpenRoom(OpenRoom),
    SettleRoom(SettleRoom),
    /// Logged when a participant connects after their room's deadline, before
    /// a wake settled the refund, so it is stored without waiting for the next
    /// command.
    CollectRefund,
}

/// Answer returned by [`Counter`] for one command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CounterAnswer {
    Value(CounterValue),
    RoomOpened(OpenRoom),
    RoomSettled(RoomId),
    RoomClosed(RoomId),
    RoomExists(RoomId),
    RoomUnknown(RoomId),
    RoomConflict(RoomId),
    InvalidRoom(RoomId),
    InvalidSettlement(RoomId),
    ShortBalance {
        caller: CallerId,
        have: CounterValue,
        need: RoomStake,
    },
}

/// Outside changes accepted by [`Counter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CounterChange {
    Frozen,
    Unfrozen,
}

/// Facts reported by [`Counter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CounterFact {
    Added(CounterDelta),
}

const FACT_VERSION: u8 = 1;

/// Version prefix byte carried on encoded [`CounterFact`] rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CounterFactVersion(u8);

impl CounterFactVersion {
    #[must_use]
    pub const fn get(self) -> u8 {
        self.0
    }
}

impl std::fmt::Display for CounterFactVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// Errors returned by [`decode_fact`].
#[derive(Debug, thiserror::Error)]
pub enum CounterFactError {
    #[error("empty counter fact")]
    Empty,
    #[error("unknown counter fact version {0}")]
    UnknownVersion(CounterFactVersion),
    #[error("corrupt counter fact: {0}")]
    Corrupt(#[source] EnvelopeError),
}

/// Decodes a stored [`CounterFact`] byte slice written by [`Counter::encode_fact`].
///
/// # Errors
///
/// Returns [`CounterFactError`] if `data` is empty, starts with an unknown
/// version byte, or has a corrupt body.
pub fn decode_fact(data: &[u8]) -> Result<CounterFact, CounterFactError> {
    let Some((&version, body)) = data.split_first() else {
        return Err(CounterFactError::Empty);
    };
    if version != FACT_VERSION {
        return Err(CounterFactError::UnknownVersion(CounterFactVersion(
            version,
        )));
    }
    decode_body(body).map_err(CounterFactError::Corrupt)
}

/// Snapshot version error for [`Counter`].
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("unknown counter snapshot version {0}")]
pub struct CounterSnapshotError(SnapshotVersion);

/// A total per caller, and the rooms holding stakes from them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Counter {
    counts: BTreeMap<CallerId, CounterValue>,
    #[serde(default)]
    rooms: BTreeMap<RoomId, RoomRecord>,
}

impl Counter {
    #[must_use]
    pub fn value(&self, caller: CallerId) -> CounterValue {
        self.counts.get(&caller).copied().unwrap_or_default()
    }

    #[must_use]
    pub fn room(&self, room: RoomId) -> Option<&RoomRecord> {
        self.rooms.get(&room)
    }

    /// Earliest open-room refund deadline, if any room is still open.
    #[must_use]
    pub fn next_due(&self) -> Option<Timestamp> {
        self.open_rooms().map(|open| open.deadline).min()
    }

    fn open_rooms(&self) -> impl Iterator<Item = &OpenRoom> {
        self.rooms.values().filter_map(|record| match record {
            RoomRecord::Open(open) => Some(open),
            RoomRecord::Settled(_) | RoomRecord::Refunded => None,
        })
    }

    #[cfg(test)]
    pub(crate) fn callers(&self) -> impl Iterator<Item = CallerId> + '_ {
        self.counts.keys().copied()
    }

    fn change_balance(
        &mut self,
        caller: CallerId,
        delta: CounterDelta,
        facts: &mut Facts<'_, Self>,
    ) -> CounterValue {
        let entry = self.counts.entry(caller).or_default();
        *entry = entry.add(delta);
        let updated = *entry;
        facts.report(caller, &CounterFact::Added(delta));
        updated
    }

    fn open_room(
        &mut self,
        at: Timestamp,
        open: &OpenRoom,
        facts: &mut Facts<'_, Self>,
    ) -> CounterAnswer {
        if self.rooms.contains_key(&open.room) {
            return CounterAnswer::RoomExists(open.room);
        }
        if open.participants.is_empty() || open.deadline <= at {
            return CounterAnswer::InvalidRoom(open.room);
        }
        let stake_value = i64::from(open.stake.get());
        for &participant in &open.participants {
            let have = self.value(participant);
            if have.get() < stake_value {
                return CounterAnswer::ShortBalance {
                    caller: participant,
                    have,
                    need: open.stake,
                };
            }
        }
        if stake_value > 0 {
            let deduction = CounterDelta::new(-stake_value);
            for &participant in &open.participants {
                let _ = self.change_balance(participant, deduction, facts);
            }
        }
        self.rooms.insert(open.room, RoomRecord::Open(open.clone()));
        CounterAnswer::RoomOpened(open.clone())
    }

    fn settle_room(&mut self, settle: &SettleRoom, facts: &mut Facts<'_, Self>) -> CounterAnswer {
        let open = match self.rooms.get(&settle.room) {
            None => return CounterAnswer::RoomUnknown(settle.room),
            Some(RoomRecord::Refunded) => return CounterAnswer::RoomClosed(settle.room),
            Some(RoomRecord::Settled(existing)) => {
                return if *existing == settle.payouts {
                    CounterAnswer::RoomSettled(settle.room)
                } else {
                    CounterAnswer::RoomConflict(settle.room)
                };
            }
            Some(RoomRecord::Open(open)) => open.clone(),
        };
        let valid_recipients = settle
            .payouts
            .keys()
            .all(|caller| open.participants.contains(caller));
        let valid_amounts = settle
            .payouts
            .values()
            .all(|payout| i64::try_from(payout.get()).is_ok());
        let pot = (open.participants.len() as u64).saturating_mul(u64::from(open.stake.get()));
        let sum = settle
            .payouts
            .values()
            .try_fold(0_u64, |acc, payout| acc.checked_add(payout.get()));
        if !valid_recipients || !valid_amounts || sum != Some(pot) {
            return CounterAnswer::InvalidSettlement(settle.room);
        }
        for (&recipient, &payout) in &settle.payouts {
            if let Ok(amount) = i64::try_from(payout.get())
                && amount > 0
            {
                let _ = self.change_balance(recipient, CounterDelta::new(amount), facts);
            }
        }
        self.rooms
            .insert(settle.room, RoomRecord::Settled(settle.payouts.clone()));
        CounterAnswer::RoomSettled(settle.room)
    }
}

impl App for Counter {
    type Command = CounterCommand;
    type Answer = CounterAnswer;
    type Change = CounterChange;
    type ChangeNote = ();
    type Fact = CounterFact;
    type SnapshotError = CounterSnapshotError;

    const SNAPSHOT_VERSION: SnapshotVersion = SnapshotVersion::new(1);

    fn apply(
        &mut self,
        at: Timestamp,
        caller: CallerId,
        command: &Self::Command,
        facts: &mut Facts<'_, Self>,
    ) -> Self::Answer {
        match command {
            CounterCommand::Add(delta) => {
                CounterAnswer::Value(self.change_balance(caller, *delta, facts))
            }
            CounterCommand::Read | CounterCommand::CollectRefund => {
                CounterAnswer::Value(self.value(caller))
            }
            CounterCommand::OpenRoom(open) => self.open_room(at, open, facts),
            CounterCommand::SettleRoom(settle) => self.settle_room(settle, facts),
        }
    }

    fn apply_change(
        &mut self,
        _at: Timestamp,
        _change: &Self::Change,
        _facts: &mut Facts<'_, Self>,
    ) {
    }

    fn encode_fact(fact: &Self::Fact) -> Vec<u8> {
        encode_into(fact, vec![FACT_VERSION])
    }

    fn encode_snapshot(&self, out: Vec<u8>) -> Vec<u8> {
        encode_into(self, out)
    }

    fn check_snapshot_version(version: SnapshotVersion) -> Result<(), Self::SnapshotError> {
        if version == Self::SNAPSHOT_VERSION {
            Ok(())
        } else {
            Err(CounterSnapshotError(version))
        }
    }

    fn decode_snapshot(
        _version: SnapshotVersion,
        body: &[u8],
        _clock: Timestamp,
    ) -> Result<Self, EnvelopeError<Self::SnapshotError>> {
        decode_body(body)
    }

    fn waits_out_a_freeze(command: &Self::Command) -> bool {
        !matches!(command, CounterCommand::SettleRoom(_))
    }

    fn remember_command(command: &Self::Command) -> bool {
        !matches!(command, CounterCommand::CollectRefund)
    }

    fn on_connected(&self, at: Timestamp, caller: CallerId) -> Option<Self::Command> {
        self.open_rooms()
            .any(|open| open.deadline <= at && open.participants.contains(&caller))
            .then_some(CounterCommand::CollectRefund)
    }

    fn freeze_of(change: &Self::Change) -> Option<Freeze> {
        match change {
            CounterChange::Frozen => Some(Freeze::Frozen),
            CounterChange::Unfrozen => Some(Freeze::Unfrozen),
        }
    }

    fn settles_by(&self, window: SettleWindow) -> bool {
        self.next_due().is_some_and(|due| due <= window.to)
    }

    fn settle(&mut self, window: SettleWindow, _settling: Settling, facts: &mut Facts<'_, Self>) {
        let mut due: Vec<(Timestamp, RoomId)> = self
            .rooms
            .iter()
            .filter_map(|(&id, record)| match record {
                RoomRecord::Open(open) if open.deadline <= window.to => Some((open.deadline, id)),
                _ => None,
            })
            .collect();
        due.sort_unstable();
        for (_, id) in due {
            let Some(RoomRecord::Open(open)) = self.rooms.insert(id, RoomRecord::Refunded) else {
                continue;
            };
            let refund = i64::from(open.stake.get());
            if refund > 0 {
                let delta = CounterDelta::new(refund);
                for participant in open.participants {
                    let _ = self.change_balance(participant, delta, facts);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use pepa_primitives::IdempotencyKey;
    use pepa_runtime::{Envelope, Submission};
    use pepa_store::LogEntry;

    use super::*;

    /// Caller 1 in room 1, refunded an hour after it opened.
    struct OneRoom {
        opened_at: Timestamp,
        deadline: Timestamp,
        counter: Envelope<Counter>,
        entries: Vec<LogEntry>,
    }

    const PARTICIPANT: CallerId = CallerId::new(1).expect("small");
    const ROOM: RoomId = RoomId::new(1);

    fn one_room() -> OneRoom {
        let opened_at = Timestamp::since_unix_epoch(Duration::from_hours(500_000));
        let deadline = opened_at.saturating_add(Duration::from_hours(1));
        let commands = [
            CounterCommand::Add(CounterDelta::new(5)),
            CounterCommand::OpenRoom(OpenRoom {
                room: ROOM,
                participants: BTreeSet::from([PARTICIPANT]),
                stake: RoomStake::new(4),
                seed: RoomSeed::new(1),
                rules_version: RoomRulesVersion::new(1),
                deadline,
            }),
        ];
        let submissions: Vec<_> = (0..)
            .zip(commands)
            .map(|(tag, command)| Submission {
                caller: PARTICIPANT,
                key: IdempotencyKey::v7(opened_at, [tag; 10]),
                command,
            })
            .collect();
        let mut counter = Envelope::<Counter>::default();
        let entries = counter.apply_batch(opened_at, &submissions).entries;
        assert_eq!(entries.len(), 2);
        OneRoom {
            opened_at,
            deadline,
            counter,
            entries,
        }
    }

    #[test]
    fn a_participant_connecting_after_the_deadline_logs_the_refund_once() {
        let OneRoom {
            opened_at,
            deadline,
            mut counter,
            ..
        } = one_room();
        assert_eq!(counter.connected(opened_at, PARTICIPANT), None);
        assert_eq!(counter.connected(deadline, CallerId::from(2)), None);
        let logged = counter.connected(deadline, PARTICIPANT).expect("logged");
        assert_eq!(logged.facts.len(), 1);
        assert_eq!(counter.app().room(ROOM), Some(&RoomRecord::Refunded));
        assert_eq!(counter.app().value(PARTICIPANT), CounterValue::new(5));
        assert_eq!(counter.connected(deadline, PARTICIPANT), None);
    }

    #[test]
    fn a_refund_logged_by_a_connection_replays_to_the_same_counter() {
        let OneRoom {
            deadline,
            mut counter,
            mut entries,
            ..
        } = one_room();
        entries.push(counter.connected(deadline, PARTICIPANT).expect("logged"));
        let empty = Envelope::<Counter>::default().snapshot();
        let mut replayed = Envelope::<Counter>::default();
        replayed
            .restore(empty.at, &empty.data, &entries)
            .expect("restored");
        assert_eq!(replayed, counter);
    }
}
