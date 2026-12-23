//! The [`Counter`](crate::Counter) app's inbox, which folds [`CounterFact`]s
//! into the `additions` table.

use pepa_primitives::{CallerId, Limit};
use pepa_runtime::{FoldEnded, Folded, Inbox, InboxWriteError, Unreadable};
use pepa_store::rusqlite::{Transaction, params};
use pepa_store::{AppTables, FactNumber, InboxName, Store, StoredFact};

use crate::CounterDelta;
use crate::counter::{CounterFact, decode_fact};

pub const ADDITIONS_INBOX: InboxName = InboxName::new("additions");

pub const TABLES: AppTables = AppTables {
    migrations: &[include_str!("../migrations/0001-additions.sql")],
    inboxes: &[ADDITIONS_INBOX],
};

/// One row of the `additions` inbox table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Addition {
    pub fact: FactNumber,
    pub caller_id: CallerId,
    pub delta: CounterDelta,
}

/// Folds [`CounterFact`]s into `additions` up to `additions_per_write` per
/// transaction.
#[derive(Debug, Clone, Copy)]
pub struct AdditionsInbox {
    pub additions_per_write: Limit,
}

impl Inbox for AdditionsInbox {
    const NAME: InboxName = ADDITIONS_INBOX;
    type Batch = Vec<Addition>;

    fn fold(&self, _store: &Store, after: FactNumber, facts: &[StoredFact]) -> Folded<Self::Batch> {
        let mut through = after;
        let mut batch = Vec::new();
        for (index, stored) in facts.iter().enumerate() {
            let CounterFact::Added(delta) = match decode_fact(&stored.fact.data) {
                Ok(fact) => fact,
                Err(err) => {
                    return Folded {
                        through,
                        batch,
                        ended: FoldEnded::Unreadable(Unreadable {
                            number: stored.number,
                            seq: stored.seq,
                            why: err.to_string(),
                        }),
                    };
                }
            };
            batch.push(Addition {
                fact: stored.number,
                caller_id: stored.fact.caller_id,
                delta,
            });
            through = stored.number;
            if batch.len() == self.additions_per_write.get() && index + 1 < facts.len() {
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
        let mut insert = tx
            .prepare_cached("INSERT INTO additions (fact, caller_id, delta) VALUES (?1, ?2, ?3)")?;
        for addition in batch {
            insert.execute(params![
                addition.fact.get(),
                addition.caller_id,
                addition.delta.get(),
            ])?;
        }
        Ok(())
    }
}

/// Every row of the `additions` table, in the facts' order.
///
/// # Errors
///
/// If the store can't be read.
pub fn stored_additions(store: &Store) -> pepa_store::Result<Vec<Addition>> {
    Ok(store
        .connection()
        .prepare_cached("SELECT fact, caller_id, delta FROM additions ORDER BY fact")?
        .query_map([], |row| {
            Ok(Addition {
                fact: FactNumber::new(row.get(0)?),
                caller_id: row.get(1)?,
                delta: CounterDelta::new(row.get(2)?),
            })
        })?
        .collect::<pepa_store::rusqlite::Result<_>>()?)
}

#[cfg(test)]
mod tests {
    use pepa_lifecycle::Epoch;
    use pepa_primitives::ChangeSeq;
    use pepa_runtime::{App, FoldNext, ReadBatchArgs, fold_once};
    use pepa_store::{Fact, LogEntry, Origin, WalCheckpoints};

    use super::*;
    use crate::Counter;
    use crate::simulation::{scratch, time};

    #[test]
    fn unknown_fact_version_stops_after_writing_earlier_facts() {
        let dir = scratch();
        let mut store = Store::open(
            &dir.path().join("service.sqlite"),
            WalCheckpoints::Sqlite,
            TABLES,
        )
        .expect("open");
        let entry = LogEntry {
            applied_at: time(1),
            origin: Origin::Change(ChangeSeq::new(1).expect("small")),
            command: Vec::new(),
            result: Vec::new(),
            facts: vec![
                Fact {
                    caller_id: CallerId::from(1),
                    data: Counter::encode_fact(&CounterFact::Added(CounterDelta::new(3))),
                },
                Fact {
                    caller_id: CallerId::from(2),
                    data: vec![99, 0],
                },
                Fact {
                    caller_id: CallerId::from(1),
                    data: Counter::encode_fact(&CounterFact::Added(CounterDelta::new(4))),
                },
            ],
        };
        store.append(Epoch::ZERO, &[entry]).expect("append");

        let round = fold_once(
            &mut store,
            &AdditionsInbox {
                additions_per_write: Limit::new(10),
            },
            ReadBatchArgs {
                epoch: Epoch::ZERO,
                facts_per_read: Limit::new(10),
            },
        );
        assert!(matches!(
            round.next,
            FoldNext::Stopped(at) if at == FactNumber::new(2)
        ));
        assert_eq!(
            store.facts_folded(ADDITIONS_INBOX).expect("folded"),
            FactNumber::new(1)
        );
        assert_eq!(
            stored_additions(&store).expect("stored"),
            vec![Addition {
                fact: FactNumber::new(1),
                caller_id: CallerId::from(1),
                delta: CounterDelta::new(3),
            }]
        );
    }
}
