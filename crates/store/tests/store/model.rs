use std::collections::BTreeMap;

use pepa_store::{Restore, Takeover};
use proptest::prelude::*;

use super::*;

/// What the store should contain, kept in memory.
#[derive(Debug, Default)]
struct Reference {
    epoch: u64,
    /// As read back, without their facts.
    log: Vec<LogEntry>,
    /// Those not dropped yet.
    facts: Vec<StoredFact>,
    /// How many facts were ever stored.
    stored_facts: u64,
    folded: u64,
    folded_facts: Vec<u64>,
    /// The data, and when the snapshot was taken.
    snapshots: BTreeMap<u64, (Vec<u8>, Timestamp)>,
    written: u64,
    /// How many of the oldest log entries were dropped.
    dropped: usize,
}

impl Reference {
    fn head(&self) -> u64 {
        self.log.len() as u64
    }

    fn log_all(&mut self, entries: Vec<LogEntry>) {
        for mut entry in entries {
            let seq = Seq::new(self.head() + 1);
            for fact in std::mem::take(&mut entry.facts) {
                self.stored_facts += 1;
                self.facts.push(StoredFact {
                    number: FactNumber::new(self.stored_facts),
                    seq,
                    fact,
                });
            }
            self.log.push(entry);
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum Op {
    TakeOver { stale_epoch: bool, stale_head: bool },
    Append { stale: bool, len: u8 },
    Snapshot(SnapshotOp),
    Fold { stale: bool, at_most: u8 },
    Restore { at: Option<u8> },
    Reopen,
}

#[derive(Debug, Clone, Copy)]
struct SnapshotOp {
    stale: bool,
    /// From the log head.
    offset: i8,
    /// Half the time the log window starts among the entries, which are all
    /// applied early on day 0, and half the time somewhere in days 0 to 3.
    keep_from: u8,
    day: u8,
}

fn op() -> impl Strategy<Value = (bool, Op)> {
    let op = prop_oneof![
        1 => (any::<bool>(), any::<bool>())
            .prop_map(|(stale_epoch, stale_head)| Op::TakeOver { stale_epoch, stale_head }),
        3 => (any::<bool>(), 0..4u8).prop_map(|(stale, len)| Op::Append { stale, len }),
        2 => (any::<bool>(), -2..=1i8, any::<u8>(), 0..4u8).prop_map(
            |(stale, offset, keep_from, day)| Op::Snapshot(SnapshotOp { stale, offset, keep_from, day })
        ),
        3 => (any::<bool>(), 1..6u8).prop_map(|(stale, at_most)| Op::Fold { stale, at_most }),
        1 => proptest::option::of(0..20u8).prop_map(|at| Op::Restore { at }),
        1 => Just(Op::Reopen),
    ];
    (any::<bool>(), op)
}

fn apply(stores: &mut [Store; 2], path: &Path, reference: &mut Reference, which: bool, op: Op) {
    let store = &mut stores[usize::from(which)];
    let current = reference.epoch;
    let other = current.checked_sub(1).unwrap_or(current + 1);
    let stale = |yes: bool| Epoch::new(if yes { other } else { current });
    match op {
        Op::TakeOver {
            stale_epoch,
            stale_head,
        } => {
            let head = reference.head() + u64::from(stale_head);
            let won = store
                .take_over(Claim {
                    epoch: stale(stale_epoch),
                    log_head: Seq::new(head),
                })
                .expect("cas")
                == Takeover::Won;
            assert_eq!(won, !stale_epoch && !stale_head);
            if won {
                reference.epoch += 1;
            }
        }
        Op::Append {
            stale: is_stale,
            len,
        } => {
            let entries: Vec<LogEntry> = (0..u64::from(len))
                .map(|i| reference.written + i)
                .map(|n| reporting(n, u32::try_from(n % 4).expect("small")))
                .collect();
            match store.append(stale(is_stale), &entries) {
                Ok(head) => {
                    assert!(!is_stale);
                    reference.written += u64::from(len);
                    reference.log_all(entries);
                    assert_eq!(head, Seq::new(reference.head()));
                }
                Err(Error::EpochLost) => assert!(is_stale),
                Err(e) => panic!("{e}"),
            }
        }
        Op::Snapshot(op) => snapshot_op(store, reference, stale(op.stale), op),
        Op::Fold {
            stale: is_stale,
            at_most,
        } => {
            let folded = fold_op(
                store,
                reference,
                stale(is_stale),
                Limit::new(at_most.into()),
            );
            assert_eq!(folded, !is_stale);
        }
        Op::Restore { at } => {
            let at = at.map(u64::from);
            let expected = match at {
                Some(at) => reference.snapshots.get_key_value(&at),
                None => reference.snapshots.last_key_value(),
            };
            match (store.restore(at.map(Seq::new)), expected) {
                (Ok(restore), Some((&seq, (data, _)))) => {
                    let skip = usize::try_from(seq).expect("fits");
                    assert_eq!(
                        restore,
                        Restore {
                            epoch: Epoch::new(current),
                            snapshot: Seq::new(seq),
                            data: data.clone(),
                            tail: reference.log[skip..].to_vec(),
                        }
                    );
                }
                (Err(Error::NoSnapshot(_)), None) => {}
                (actual, expected) => panic!("restore {at:?}: {actual:?}, expected {expected:?}"),
            }
        }
        Op::Reopen => {
            *store = open(path);
        }
    }
    assert_eq!(
        store.head().expect("head"),
        claim(reference.epoch, reference.head())
    );
    let entries = logged(store);
    let expected: Vec<(Seq, LogEntry)> = (reference.dropped..)
        .zip(&reference.log[reference.dropped..])
        .map(|(i, e)| (Seq::new(i as u64 + 1), e.clone()))
        .collect();
    assert_eq!(entries, expected);
    assert_eq!(facts(store), reference.facts);
    assert_eq!(
        store.facts_folded(TEST_INBOX).expect("folded"),
        FactNumber::new(reference.folded)
    );
    assert_eq!(folded_rows(store), reference.folded_facts);
}

/// Folds the next facts into `folded`, and whether the store took them.
fn fold_op(store: &mut Store, reference: &mut Reference, epoch: Epoch, at_most: Limit) -> bool {
    let after = store.facts_folded(TEST_INBOX).expect("folded");
    assert_eq!(after, FactNumber::new(reference.folded));
    let told = store.facts_after(after, at_most).expect("facts");
    let next: Vec<StoredFact> = reference
        .facts
        .iter()
        .filter(|fact| fact.number > after)
        .take(at_most.get())
        .cloned()
        .collect();
    assert_eq!(told, next, "none was dropped before it was folded");
    let through = told.last().map_or(after, |fact| fact.number);
    match fold_through(store, epoch, through) {
        Ok(()) => {}
        Err(Error::EpochLost) => return false,
        Err(e) => panic!("{e}"),
    }
    reference
        .folded_facts
        .extend((after.get() + 1)..=through.get());
    reference.folded = through.get();
    true
}

fn snapshot_op(store: &mut Store, reference: &mut Reference, epoch: Epoch, op: SnapshotOp) {
    let SnapshotOp {
        stale: is_stale,
        offset,
        keep_from,
        day: taken_on,
    } = op;
    let head = reference.head();
    let at = head.saturating_add_signed(offset.into());
    let data = format!("{head}").into_bytes();
    let keep_from = if keep_from < 128 {
        millis(1_000 + u64::from(keep_from) / 4)
    } else {
        day(0).saturating_add(DAY * u32::from(keep_from - 128) / 32)
    };
    let taken_at = day(taken_on.into()).saturating_add(Duration::from_millis(head));
    match store.write_snapshot(WriteSnapshotArgs {
        epoch,
        taken_at,
        keep_log_from: keep_from,
        ..snapshot(at, &data)
    }) {
        Ok(()) => {
            assert!(!is_stale && at <= head);
            assert!(
                reference
                    .snapshots
                    .last_key_value()
                    .is_none_or(|(&n, _)| at >= n)
            );
            reference
                .snapshots
                .entry(at)
                .and_modify(|stored| {
                    if stored.0 != data {
                        *stored = (data.clone(), taken_at);
                    }
                })
                .or_insert((data, taken_at));
            retain(&mut reference.snapshots, keep_from);
            let oldest = *reference.snapshots.first_key_value().expect("one").0;
            let covered = usize::try_from(oldest).expect("fits");
            let old = reference.log[reference.dropped..]
                .iter()
                .take_while(|e| e.applied_at < keep_from)
                .count();
            reference.dropped = covered.min(reference.dropped + old).max(reference.dropped);
            let (dropped, folded) = (reference.dropped as u64, reference.folded);
            reference
                .facts
                .retain(|fact| fact.seq.get() > dropped || fact.number.get() > folded);
        }
        Err(Error::EpochLost) => assert!(is_stale),
        Err(Error::AheadOfLog { .. }) => assert!(!is_stale && at > head),
        Err(Error::BehindSnapshot { .. }) => {
            assert!(!is_stale && at <= head);
            assert!(
                reference
                    .snapshots
                    .last_key_value()
                    .is_some_and(|(&n, _)| at < n)
            );
        }
        Err(e) => panic!("{e}"),
    }
}

/// The newest three, and the first of each day since `keep_from`.
fn retain(snapshots: &mut BTreeMap<u64, (Vec<u8>, Timestamp)>, keep_from: Timestamp) {
    let newest: Vec<u64> = snapshots.keys().rev().take(3).copied().collect();
    let mut first_of_day = BTreeMap::new();
    for (&seq, &(_, taken_at)) in &*snapshots {
        if taken_at >= keep_from {
            let day = taken_at.as_since_unix_epoch().as_millis() / DAY.as_millis();
            first_of_day.entry(day).or_insert(seq);
        }
    }
    snapshots.retain(|seq, _| newest.contains(seq) || first_of_day.values().any(|s| s == seq));
}

proptest! {
    #[test]
    fn two_connections_behave_like_the_reference(ops in proptest::collection::vec(op(), 0..60)) {
        let dir = scratch();
        let path = service_file(&dir);
        let mut stores = [open(&path), open(&path)];
        let mut reference = Reference::default();
        for (which, op) in ops {
            apply(&mut stores, &path, &mut reference, which, op);
        }
    }
}
