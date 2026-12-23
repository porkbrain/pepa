use std::collections::BTreeMap;
use std::time::Duration;

use pepa_lifecycle::Seq;
use pepa_primitives::{CallerId, Freeze, Timestamp};
use proptest::prelude::*;
use serde::{Deserialize, Serialize};

use crate::test_support::{at, key, numbered, ticks_due};
use crate::{
    App, Envelope, EnvelopeError, Facts, Live, Rejection, SettleWindow, SettledCopy, Settling,
    SnapshotVersion, Submission, decode_body, encode, encode_into,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum TickerCommand {
    Add(u64),
    Seen,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum TickerChange {
    Frozen,
    Unfrozen,
    Bump,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct TickerApp {
    ticks: u64,
    commands: u64,
    bumps: u64,
    seen: BTreeMap<CallerId, Timestamp>,
}

impl App for TickerApp {
    type Command = TickerCommand;
    type Answer = u64;
    type Change = TickerChange;
    type ChangeNote = ();
    type Fact = u64;
    type SnapshotError = std::convert::Infallible;

    const SNAPSHOT_VERSION: SnapshotVersion = SnapshotVersion::new(1);

    fn apply(
        &mut self,
        at: Timestamp,
        caller: CallerId,
        command: &Self::Command,
        facts: &mut Facts<'_, Self>,
    ) -> Self::Answer {
        match *command {
            TickerCommand::Add(by) => {
                self.commands += by;
                facts.report(caller, &self.commands);
                self.commands
            }
            TickerCommand::Seen => {
                self.seen.insert(caller, at);
                0
            }
        }
    }

    fn apply_change(&mut self, _at: Timestamp, change: &Self::Change, facts: &mut Facts<'_, Self>) {
        if *change == TickerChange::Bump {
            self.bumps += 1;
            facts.report(CallerId::from(0), &self.bumps);
        }
    }

    fn encode_fact(fact: &Self::Fact) -> Vec<u8> {
        encode(fact)
    }

    fn encode_snapshot(&self, out: Vec<u8>) -> Vec<u8> {
        encode_into(self, out)
    }

    fn check_snapshot_version(version: SnapshotVersion) -> Result<(), Self::SnapshotError> {
        assert_eq!(version, Self::SNAPSHOT_VERSION);
        Ok(())
    }

    fn decode_snapshot(
        _version: SnapshotVersion,
        body: &[u8],
        _clock: Timestamp,
    ) -> Result<Self, EnvelopeError<Self::SnapshotError>> {
        decode_body(body)
    }

    fn remember_command(command: &Self::Command) -> bool {
        !matches!(command, TickerCommand::Seen)
    }

    fn freeze_of(change: &Self::Change) -> Option<Freeze> {
        match change {
            TickerChange::Frozen => Some(Freeze::Frozen),
            TickerChange::Unfrozen => Some(Freeze::Unfrozen),
            TickerChange::Bump => None,
        }
    }

    fn on_connected(&self, at: Timestamp, caller: CallerId) -> Option<Self::Command> {
        let should_log = self
            .seen
            .get(&caller)
            .is_none_or(|&prev| at >= prev.saturating_add(Duration::from_hours(1)));
        should_log.then_some(TickerCommand::Seen)
    }

    fn settles_by(&self, window: SettleWindow) -> bool {
        ticks_due(window).next().is_some()
    }

    fn settle(&mut self, window: SettleWindow, _settling: Settling, facts: &mut Facts<'_, Self>) {
        for _ in ticks_due(window) {
            self.ticks += 1;
            facts.report(CallerId::from(0), &self.ticks);
        }
    }
}

fn add(created: Timestamp, salt: u64, by: u64) -> Submission<TickerCommand> {
    Submission {
        caller: CallerId::from(1),
        key: key(created, salt),
        command: TickerCommand::Add(by),
    }
}

#[test]
fn settled_copy_advances_in_place_and_promotes_with_pending_facts() {
    let mut live = Live::<TickerApp>::default();
    let _ = live.apply_batch(at(0), &[add(at(0), 1, 1)]);

    // Nothing due at at(5): borrows logged without making a copy.
    assert_eq!(live.settled(at(5)).app().ticks, 0);
    assert!(live.cached_settled().is_none());
    assert_eq!(live.pending_facts().copy, SettledCopy::nth(0));
    assert_eq!(live.pending_facts().facts, []);

    // Due at at(10): creates settled copy 1 with 1 pending fact.
    assert_eq!(live.settled(at(10)).app().ticks, 1);
    assert!(live.cached_settled().is_some());
    assert_eq!(live.pending_facts().copy, SettledCopy::nth(1));
    assert_eq!(live.pending_facts().facts.len(), 1);
    assert_eq!(live.logged().app().ticks, 0);

    // Advancing the copy to at(20) keeps the same copy id and appends a second pending fact.
    assert_eq!(live.settled(at(20)).app().ticks, 2);
    assert_eq!(live.cached_settled().map(Envelope::clock), Some(at(20)));
    assert_eq!(live.pending_facts().copy, SettledCopy::nth(1));
    assert_eq!(live.pending_facts().facts.len(), 2);

    // A rejected batch logs nothing and keeps the settled copy and its pending facts intact.
    let expired = live.apply_batch(at(20), &[add(at(0), 99, 1)]);
    assert_eq!(expired.replies, vec![Err(Rejection::Expired)]);
    assert!(live.cached_settled().is_some());
    assert_eq!(live.pending_facts().facts.len(), 2);

    // A logged batch at at(20) promotes the settled copy and stores its pending facts + own fact.
    let promoted = live.apply_batch(at(20), &[add(at(20), 2, 2)]);
    assert_eq!(promoted.entries.len(), 1);
    assert_eq!(promoted.entries[0].facts.len(), 3);
    assert!(live.cached_settled().is_none());
    assert_eq!(live.logged().app().ticks, 2);
    assert_eq!(live.logged().clock(), at(20));
    assert_eq!(live.logged().applied(), Seq::new(2));
    assert_eq!(live.pending_facts().facts, []);

    // Settling again after promotion creates copy 2.
    assert_eq!(live.settled(at(30)).app().ticks, 3);
    assert_eq!(live.pending_facts().copy, SettledCopy::nth(2));
}

#[test]
fn entry_behind_settled_copy_drops_copy_only_when_logging() {
    let mut live = Live::<TickerApp>::default();
    let _ = live.apply_batch(at(0), &[add(at(0), 1, 1)]);

    // Settle a copy ahead to at(30).
    assert_eq!(live.settled(at(30)).app().ticks, 3);
    assert_eq!(live.pending_facts().copy, SettledCopy::nth(1));
    assert_eq!(live.pending_facts().facts.len(), 3);

    // Behind-clock rejected batch logs nothing and keeps the settled copy intact.
    let noop = live.apply_batch(at(10), &[add(at(0), 99, 1)]);
    assert_eq!(noop.replies, vec![Err(Rejection::Expired)]);
    assert!(live.cached_settled().is_some());
    assert_eq!(live.pending_facts().facts.len(), 3);

    // Behind-clock logged batch applies to logged directly and drops the stale copy.
    let applied = live.apply_batch(at(10), &[add(at(10), 2, 5)]);
    assert_eq!(applied.entries.len(), 1);
    assert!(live.cached_settled().is_none());
    assert_eq!(live.logged().app().ticks, 1);
    assert_eq!(live.logged().clock(), at(10));
    assert_eq!(applied.entries[0].facts.len(), 2);

    // Next settled copy gets id 2.
    assert_eq!(live.settled(at(20)).app().ticks, 2);
    assert_eq!(live.pending_facts().copy, SettledCopy::nth(2));
}

#[test]
fn changes_and_connected_promote_preserve_or_drop_settled_copy() {
    let mut live = Live::<TickerApp>::default();
    let _ = live.apply_batch(at(0), &[add(at(0), 1, 1)]);

    // Settle copy 1 to at(20), then no-op change (seq 0) preserves it.
    let _ = live.settled(at(20));
    assert!(live.cached_settled().is_some());
    let noop_change = live.apply_changes(at(20), &[numbered(0, TickerChange::Bump)]);
    assert_eq!(noop_change.entries, [] as [pepa_store::LogEntry; 0]);
    assert!(live.cached_settled().is_some());

    // Logged change at at(20) promotes copy 1 with its 2 tick facts + 1 bump fact.
    let promoted = live.apply_changes(at(20), &[numbered(1, TickerChange::Bump)]);
    assert_eq!(promoted.entries.len(), 1);
    assert_eq!(promoted.entries[0].facts.len(), 3);
    assert!(live.cached_settled().is_none());
    assert_eq!(live.logged().app().ticks, 2);

    // Settle copy 2 to at(40), then connected at at(40) promotes it.
    let _ = live.settled(at(40));
    assert_eq!(live.pending_facts().copy, SettledCopy::nth(2));
    let conn = live
        .connected(at(40), CallerId::from(2))
        .expect("first connect logs");
    assert_eq!(conn.facts.len(), 2);
    assert!(live.cached_settled().is_none());
    assert_eq!(live.logged().app().ticks, 4);

    // Settle copy 3 to at(60), then no-op connected (within 1h) preserves copy 3.
    let _ = live.settled(at(60));
    assert_eq!(live.pending_facts().copy, SettledCopy::nth(3));
    assert!(live.connected(at(60), CallerId::from(2)).is_none());
    assert!(live.cached_settled().is_some());

    // Behind-clock logged change at at(50) drops copy 3 and settles 40..50 (1 tick + 1 bump).
    let behind = live.apply_changes(at(50), &[numbered(2, TickerChange::Bump)]);
    assert_eq!(behind.entries[0].facts.len(), 2);
    assert!(live.cached_settled().is_none());
    assert_eq!(live.logged().app().ticks, 5);
}

#[test]
fn restore_clears_cached_settled_copy_and_next_copy_advances_id() {
    let mut live = Live::<TickerApp>::default();
    let snap = live.logged().snapshot();
    let _ = live.apply_batch(at(0), &[add(at(0), 1, 1)]);
    let _ = live.settled(at(20));
    assert_eq!(live.pending_facts().copy, SettledCopy::nth(1));
    assert!(live.cached_settled().is_some());

    let freeze = live.restore(snap.at, &snap.data, &[]).expect("restore");
    assert_eq!(freeze, Freeze::Unfrozen);
    assert!(live.cached_settled().is_none());
    assert_eq!(live.logged().applied(), Seq::ZERO);
    assert_eq!(live.pending_facts().facts, []);

    let _ = live.apply_batch(at(0), &[add(at(0), 2, 1)]);
    let _ = live.settled(at(10));
    assert_eq!(live.pending_facts().copy, SettledCopy::nth(2));
}

#[derive(Debug, Clone)]
enum Op {
    Settle,
    Command {
        /// How long before now its key was created, negative if ahead of now.
        age_mins: i64,
        by: u64,
    },
    /// Sends the `nth_last` command again.
    Retry {
        nth_last: usize,
    },
    Change(TickerChange),
    Connected {
        caller: u32,
    },
    SnapshotRestore,
}

fn op_strategy() -> impl Strategy<Value = Op> {
    // Keys are admitted from 5 minutes old to 1 minute ahead.
    let age_mins = prop_oneof![
        8 => -1i64..=5,
        1 => 6i64..=9,
        1 => -4i64..=-2,
    ];
    let change = prop_oneof![
        1 => Just(TickerChange::Frozen),
        3 => Just(TickerChange::Unfrozen),
        2 => Just(TickerChange::Bump),
    ];
    prop_oneof![
        3 => Just(Op::Settle),
        3 => (age_mins, 1u64..5).prop_map(|(age_mins, by)| Op::Command { age_mins, by }),
        1 => (0usize..3).prop_map(|nth_last| Op::Retry { nth_last }),
        1 => change.prop_map(Op::Change),
        1 => (1u32..4).prop_map(|caller| Op::Connected { caller }),
        1 => Just(Op::SnapshotRestore),
    ]
}

/// How far the wall clock moves before an op, now and then backward.
fn step_mins_strategy() -> impl Strategy<Value = i64> {
    prop_oneof![
        5 => 0i64..=3,
        3 => 4i64..=15,
        1 => -8i64..=-1,
    ]
}

proptest! {
    #[test]
    fn live_matches_direct_envelope_and_replay_across_interleaved_ops(
        ops in proptest::collection::vec((step_mins_strategy(), op_strategy()), 1..40)
    ) {
        let mut live = Live::<TickerApp>::default();
        let mut direct = Envelope::<TickerApp>::default();
        let mut now_mins = 60u64;
        let mut sent = Vec::new();
        let mut next_change = 1u64;
        let mut log = Vec::new();
        let genesis = direct.snapshot();

        for (step_mins, op) in ops {
            now_mins = now_mins.saturating_add_signed(step_mins);
            let now = at(now_mins);
            match op {
                Op::Settle => {
                    // A copy already settled past now stays ahead of it.
                    let is_ahead = live.cached_settled().is_some_and(|copy| copy.clock() > now);
                    let settled = live.settled(now);
                    // A copy's clock stays put while nothing more comes due, so
                    // it may trail now while holding the same state.
                    let at_own_clock = direct.settled_by(settled.clock());
                    prop_assert_eq!(settled, at_own_clock.as_ref());
                    if !is_ahead {
                        let expected = direct.settled_by(now);
                        prop_assert_eq!(settled.app(), expected.app());
                        prop_assert_eq!(settled.pending_facts(), expected.pending_facts());
                    }
                }
                Op::Command { age_mins, by } => {
                    let created = at(now_mins.saturating_add_signed(-age_mins));
                    let salt = u64::try_from(sent.len()).expect("fits");
                    let sub = add(created, salt, by);
                    sent.push(sub);
                    let a = live.apply_batch(now, &[sub]);
                    let b = direct.apply_batch(now, &[sub]);
                    prop_assert_eq!(&a, &b);
                    log.extend(b.entries);
                }
                Op::Retry { nth_last } => {
                    let Some(&sub) = sent.iter().rev().nth(nth_last) else {
                        continue;
                    };
                    let a = live.apply_batch(now, &[sub]);
                    let b = direct.apply_batch(now, &[sub]);
                    prop_assert_eq!(&a, &b);
                    log.extend(b.entries);
                }
                Op::Change(change) => {
                    let entry = numbered(next_change, change);
                    next_change += 1;
                    let a = live.apply_changes(now, std::slice::from_ref(&entry));
                    let b = direct.apply_changes(now, &[entry]);
                    prop_assert_eq!(&a, &b);
                    log.extend(b.entries);
                }
                Op::Connected { caller } => {
                    let a = live.connected(now, CallerId::from(caller));
                    let b = direct.connected(now, CallerId::from(caller));
                    prop_assert_eq!(&a, &b);
                    if let Some(entry) = b {
                        log.push(entry);
                    }
                }
                Op::SnapshotRestore => {
                    let snap = live.logged().snapshot();
                    let freeze = live.restore(snap.at, &snap.data, &[]).expect("restore");
                    prop_assert_eq!(freeze, direct.freeze());
                }
            }
            prop_assert_eq!(live.logged(), &direct);
        }

        // Replaying the full log from genesis reproduces the exact final envelope.
        let mut replayed = Envelope::<TickerApp>::default();
        let freeze = replayed.restore(genesis.at, &genesis.data, &log).expect("replay");
        prop_assert_eq!(freeze, direct.freeze());
        prop_assert_eq!(replayed, direct);
    }
}

#[test]
fn live_constructors_debug_and_projection_args_format_cleanly() {
    let mut live = Live::<TickerApp>::default();
    assert!(live.cached_settled().is_none());
    let _ = live.connected(at(0), CallerId::from(1));
    let _ = live.settled(at(10));
    assert!(live.cached_settled().is_some());
    let cloned = live.clone();
    assert_eq!(cloned.cached_settled().map(Envelope::clock), Some(at(10)));
    let from_env = Live::from(Envelope::<TickerApp>::default());
    assert!(format!("{from_env:?}").contains("Live"));

    let online = BTreeMap::from([(CallerId::from(1), crate::OutboxSeq::FIRST)]);
    let args = crate::ProjectionArgs {
        state: &mut live,
        online: &online,
        now: at(10),
    };
    assert!(format!("{args:?}").contains("ProjectionArgs"));
}
