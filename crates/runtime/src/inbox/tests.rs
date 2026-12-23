use std::time::Duration;

use pepa_lifecycle::{Claim, Epoch, Seq};
use pepa_primitives::{CallerId, ChangeSeq, Limit, Timestamp};
use pepa_store::rusqlite::{self, Transaction, params};
use pepa_store::{
    AppSchemaVersion, AppTables, Error as StoreError, Fact, FactNumber, InboxName, LogEntry,
    Origin, SchemaVersion, Store, StoredFact, Takeover, WalCheckpoints,
};
use tempfile::TempDir;

use super::*;

const TEST_INBOX: InboxName = InboxName::new("rows");
const TEST_TABLES: AppTables = AppTables {
    migrations: &[
        "CREATE TABLE rows (fact INTEGER PRIMARY KEY, caller_id INTEGER NOT NULL) STRICT;",
    ],
    inboxes: &[TEST_INBOX],
};

/// How [`RowInbox`] behaves on a test case.
#[derive(Debug)]
struct RowInbox {
    per_write: Limit,
    fold_error: Option<fn() -> StoreError>,
    write_error: Option<fn() -> InboxWriteError>,
}

impl Default for RowInbox {
    fn default() -> Self {
        Self {
            per_write: Limit::new(usize::MAX),
            fold_error: None,
            write_error: None,
        }
    }
}

impl Inbox for RowInbox {
    const NAME: InboxName = TEST_INBOX;
    type Batch = Vec<(FactNumber, CallerId)>;

    fn fold(&self, _store: &Store, after: FactNumber, facts: &[StoredFact]) -> Folded<Self::Batch> {
        let mut through = after;
        let mut batch = Vec::new();
        for (index, stored) in facts.iter().enumerate() {
            if stored.fact.data.first() == Some(&0xff) {
                return Folded {
                    through,
                    batch,
                    ended: FoldEnded::Unreadable(Unreadable {
                        number: stored.number,
                        seq: stored.seq,
                        why: "unreadable test fact".to_owned(),
                    }),
                };
            }
            if stored.fact.data.first() == Some(&0xfe)
                && let Some(make_error) = self.fold_error
            {
                return Folded {
                    through,
                    batch,
                    ended: FoldEnded::Store(make_error()),
                };
            }
            batch.push((stored.number, stored.fact.caller_id));
            through = stored.number;
            if batch.len() == self.per_write.get() && index + 1 < facts.len() {
                return Folded {
                    through,
                    batch,
                    ended: FoldEnded::Short,
                };
            }
        }
        Folded {
            through,
            batch,
            ended: FoldEnded::Whole,
        }
    }

    fn write(
        &self,
        tx: &Transaction<'_>,
        _through: FactNumber,
        batch: &Self::Batch,
    ) -> Result<(), InboxWriteError> {
        if let Some(make_error) = self.write_error {
            return Err(make_error());
        }
        let mut insert = tx.prepare_cached("INSERT INTO rows (fact, caller_id) VALUES (?1, ?2)")?;
        for &(fact, caller_id) in batch {
            insert.execute(params![fact.get(), caller_id])?;
        }
        Ok(())
    }
}

fn opened() -> (TempDir, Store) {
    let dir = TempDir::new_in("/dev/shm")
        .or_else(|_| TempDir::new())
        .expect("temp dir");
    let store = Store::open(
        &dir.path().join("service.sqlite"),
        WalCheckpoints::Sqlite,
        TEST_TABLES,
    )
    .expect("open");
    (dir, store)
}

fn append_facts(store: &mut Store, epoch: Epoch, change: u64, facts: Vec<(u32, Vec<u8>)>) {
    let entry = LogEntry {
        applied_at: Timestamp::since_unix_epoch(Duration::from_secs(change)),
        origin: Origin::Change(ChangeSeq::new(change).expect("non-zero")),
        command: Vec::new(),
        result: Vec::new(),
        facts: facts
            .into_iter()
            .map(|(caller, data)| Fact {
                caller_id: CallerId::from(caller),
                data,
            })
            .collect(),
    };
    store.append(epoch, &[entry]).expect("append");
}

/// One round at the genesis epoch, reading at most `facts_per_read` facts.
fn fold<I: Inbox>(store: &mut Store, inbox: &I, facts_per_read: usize) -> FoldRound<I::Batch> {
    let args = ReadBatchArgs {
        epoch: Epoch::ZERO,
        facts_per_read: Limit::new(facts_per_read),
    };
    fold_once(store, inbox, args)
}

fn folded(store: &Store) -> FactNumber {
    store.facts_folded(TEST_INBOX).expect("folded")
}

/// The facts a round wrote: after the first, through the second.
fn written_range<B>(round: &FoldRound<B>) -> Option<(FactNumber, FactNumber)> {
    round.written.as_ref().map(|w| (w.after, w.through))
}

fn stored_rows(store: &Store) -> Vec<(u64, u32)> {
    store
        .connection()
        .prepare("SELECT fact, caller_id FROM rows ORDER BY fact")
        .expect("prepare")
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .expect("query")
        .collect::<rusqlite::Result<_>>()
        .expect("rows")
}

#[test]
fn a_round_writes_its_batch_and_moves_the_position_together() {
    let (_dir, mut store) = opened();
    append_facts(
        &mut store,
        Epoch::ZERO,
        1,
        vec![(1, vec![1]), (2, vec![2]), (1, vec![3])],
    );
    let inbox = RowInbox::default();
    let round = fold(&mut store, &inbox, 10);
    assert_eq!(
        round.written,
        Some(Written {
            after: FactNumber::ZERO,
            through: FactNumber::new(3),
            batch: vec![
                (FactNumber::new(1), CallerId::from(1)),
                (FactNumber::new(2), CallerId::from(2)),
                (FactNumber::new(3), CallerId::from(1)),
            ],
        })
    );
    assert!(matches!(round.next, FoldNext::CaughtUp(n) if n == FactNumber::new(3)));
    assert_eq!(folded(&store), FactNumber::new(3));
    assert_eq!(stored_rows(&store), [(1, 1), (2, 2), (3, 1)]);
}

#[test]
fn a_short_batch_asks_for_more_and_a_whole_one_is_caught_up() {
    let (_dir, mut store) = opened();
    append_facts(
        &mut store,
        Epoch::ZERO,
        1,
        vec![(1, vec![1]), (1, vec![2]), (1, vec![3])],
    );
    let inbox = RowInbox {
        per_write: Limit::new(2),
        ..RowInbox::default()
    };
    let first = fold(&mut store, &inbox, 10);
    assert!(matches!(first.next, FoldNext::More));
    assert_eq!(
        written_range(&first),
        Some((FactNumber::ZERO, FactNumber::new(2)))
    );

    let second = fold(&mut store, &inbox, 10);
    assert!(matches!(second.next, FoldNext::CaughtUp(n) if n == FactNumber::new(3)));
    assert_eq!(
        written_range(&second),
        Some((FactNumber::new(2), FactNumber::new(3)))
    );
    assert_eq!(stored_rows(&store), [(1, 1), (2, 1), (3, 1)]);

    // A full page asks for more even when every fact in the page was folded.
    append_facts(&mut store, Epoch::ZERO, 2, vec![(2, vec![4]), (2, vec![5])]);
    let full = fold(&mut store, &RowInbox::default(), 2);
    assert!(matches!(full.next, FoldNext::More));
    let empty = fold(&mut store, &RowInbox::default(), 2);
    assert!(empty.written.is_none());
    assert!(matches!(empty.next, FoldNext::CaughtUp(n) if n == FactNumber::new(5)));
}

#[test]
fn an_unreadable_fact_stops_after_writing_the_facts_before_it() {
    let (_dir, mut store) = opened();
    append_facts(
        &mut store,
        Epoch::ZERO,
        1,
        vec![(1, vec![1]), (2, vec![2]), (1, vec![0xff]), (1, vec![4])],
    );
    let inbox = RowInbox::default();
    let round = fold(&mut store, &inbox, 10);
    assert_eq!(
        written_range(&round),
        Some((FactNumber::ZERO, FactNumber::new(2)))
    );
    assert!(matches!(round.next, FoldNext::Stopped(n) if n == FactNumber::new(3)));
    assert_eq!(folded(&store), FactNumber::new(2));
    assert_eq!(stored_rows(&store), [(1, 1), (2, 2)]);
}

#[test]
fn a_lost_epoch_writes_nothing_and_says_so() {
    let (_dir, mut store) = opened();
    append_facts(&mut store, Epoch::ZERO, 1, vec![(1, vec![1])]);
    let inbox = RowInbox::default();
    // Stale during read_batch.
    assert_eq!(
        store
            .take_over(Claim {
                epoch: Epoch::ZERO,
                log_head: Seq::new(1),
            })
            .expect("takeover"),
        Takeover::Won
    );
    let stale_read = fold(&mut store, &inbox, 10);
    assert!(stale_read.written.is_none());
    assert!(matches!(stale_read.next, FoldNext::EpochLost));
    assert_eq!(folded(&store), FactNumber::ZERO);
    assert_eq!(stored_rows(&store), []);

    // Stale between read_batch and write_batch.
    let read = read_batch(
        &store,
        &inbox,
        ReadBatchArgs {
            epoch: Epoch::new(1),
            facts_per_read: Limit::new(10),
        },
    )
    .expect("read under epoch 1");
    assert_eq!(
        store
            .take_over(Claim {
                epoch: Epoch::new(1),
                log_head: Seq::new(1),
            })
            .expect("takeover to 2"),
        Takeover::Won
    );
    let stale_write = write_batch(&mut store, &inbox, Epoch::new(1), read);
    assert!(stale_write.written.is_none());
    assert!(matches!(stale_write.next, FoldNext::EpochLost));
    assert_eq!(folded(&store), FactNumber::ZERO);
    assert_eq!(stored_rows(&store), []);
}

#[test]
fn a_write_the_inbox_stops_on_or_a_schema_error_stops_at_its_first_fact() {
    let write_errors: [fn() -> InboxWriteError; 2] = [
        || InboxWriteError::Stop("cannot replace missing row".to_owned()),
        || InboxWriteError::Store(StoreError::UnknownAppSchema(AppSchemaVersion::new(99))),
    ];
    for write_error in write_errors {
        let (_dir, mut store) = opened();
        append_facts(
            &mut store,
            Epoch::ZERO,
            1,
            vec![(1, vec![1]), (1, vec![2]), (1, vec![3])],
        );
        let one_at_a_time = RowInbox {
            per_write: Limit::new(1),
            ..RowInbox::default()
        };
        let ok = fold(&mut store, &one_at_a_time, 10);
        assert!(matches!(ok.next, FoldNext::More));

        let stopping = RowInbox {
            write_error: Some(write_error),
            ..RowInbox::default()
        };
        let stopped = fold(&mut store, &stopping, 10);
        assert!(stopped.written.is_none(), "{:?}", write_error());
        assert!(
            matches!(stopped.next, FoldNext::Stopped(n) if n == FactNumber::new(2)),
            "{:?}",
            write_error()
        );
        assert_eq!(folded(&store), FactNumber::new(1), "{:?}", write_error());
        assert_eq!(stored_rows(&store), [(1, 1)], "{:?}", write_error());
    }
}

#[test]
fn a_store_error_while_folding_is_retried() {
    struct UnregisteredInbox;
    impl Inbox for UnregisteredInbox {
        const NAME: InboxName = InboxName::new("unregistered");
        type Batch = ();
        fn fold(&self, _store: &Store, after: FactNumber, _facts: &[StoredFact]) -> Folded<()> {
            Folded {
                through: after,
                batch: (),
                ended: FoldEnded::Whole,
            }
        }
        fn write(
            &self,
            _tx: &Transaction<'_>,
            _through: FactNumber,
            _batch: &(),
        ) -> Result<(), InboxWriteError> {
            Ok(())
        }
    }

    let (_dir, mut store) = opened();
    append_facts(
        &mut store,
        Epoch::ZERO,
        1,
        vec![(1, vec![1]), (2, vec![0xfe])],
    );
    let inbox = RowInbox {
        fold_error: Some(|| StoreError::UnknownInbox(InboxName::new("missing"))),
        ..RowInbox::default()
    };
    let round = fold(&mut store, &inbox, 10);
    assert_eq!(
        written_range(&round),
        Some((FactNumber::ZERO, FactNumber::new(1)))
    );
    assert!(matches!(
        round.next,
        FoldNext::Retry(StoreError::UnknownInbox(_))
    ));
    assert_eq!(folded(&store), FactNumber::new(1));
    assert_eq!(stored_rows(&store), [(1, 1)]);

    // A store error returned directly from `read_batch` is retried too.
    let missing = fold(&mut store, &UnregisteredInbox, 10);
    assert!(missing.written.is_none());
    assert!(matches!(
        missing.next,
        FoldNext::Retry(StoreError::UnknownInbox(name)) if name == UnregisteredInbox::NAME
    ));
}

#[test]
fn a_schema_error_while_reading_is_retried() {
    let (_dir, mut store) = opened();
    append_facts(&mut store, Epoch::ZERO, 1, vec![(1, vec![0xfe])]);
    let inbox = RowInbox {
        fold_error: Some(|| StoreError::UnknownSchema(SchemaVersion::new(99))),
        ..RowInbox::default()
    };
    let retried = fold(&mut store, &inbox, 10);
    assert!(retried.written.is_none());
    assert!(matches!(
        retried.next,
        FoldNext::Retry(StoreError::UnknownSchema(v)) if v == SchemaVersion::new(99)
    ));
}
