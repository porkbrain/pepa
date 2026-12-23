//! The facts a quiet simulation reported since its last entry, which the
//! simulation thread hands the inbox's thread, as no entry stored them yet.

use std::sync::Arc;

use pepa_lifecycle::Seq;
use pepa_primitives::CallerId;
use pepa_runtime::{PendingFactsAt, SettledCopy};
#[cfg(any(test, feature = "testing"))]
use pepa_store::FactCount;
use pepa_store::{FactNumber, Heads};

/// All the facts pending when they were handed over, with the entry they
/// follow.
#[derive(Debug, Clone)]
pub(super) struct PendingFacts {
    follows: Seq,
    /// In order. While one settled copy reports more, each handover adds a
    /// chunk of the new ones and shares those before, so it copies only them.
    chunks: Vec<Arc<[pepa_store::Fact]>>,
}

impl Default for PendingFacts {
    fn default() -> Self {
        Self {
            follows: Seq::ZERO,
            chunks: Vec::new(),
        }
    }
}

impl PendingFacts {
    /// How many there are.
    #[cfg(any(test, feature = "testing"))]
    pub(super) fn count(&self) -> FactCount {
        let count = self.chunks.iter().map(|chunk| chunk.len() as u64).sum();
        FactCount::new(count)
    }

    /// The callers with facts in this handover.
    pub(super) fn callers(&self) -> impl Iterator<Item = CallerId> + '_ {
        self.chunks
            .iter()
            .flat_map(|chunk| chunk.iter().map(|fact| fact.caller_id))
    }

    /// Each with the number it is stored under, while the entry they follow
    /// is the log's head; none once a later entry stored or dropped them.
    /// `heads` must come from the read that uses them, so an entry stored
    /// since shows its facts as stored and not again as pending.
    pub(super) fn numbered(
        &self,
        heads: Heads,
    ) -> Option<impl Iterator<Item = (FactNumber, &pepa_store::Fact)>> {
        (heads.log == self.follows).then(|| {
            (heads.facts.get() + 1..)
                .map(FactNumber::new)
                .zip(self.chunks.iter().flat_map(|chunk| chunk.iter()))
        })
    }
}

/// What the simulation thread last handed over, so it hands over again only
/// when the pending facts change.
#[derive(Debug, Default)]
pub(super) struct Handed {
    copy: SettledCopy,
    count: usize,
    facts: PendingFacts,
}

impl Handed {
    /// The facts to hand over, if they changed since the last handover.
    pub(super) fn changed(&mut self, now: PendingFactsAt<'_>) -> Option<PendingFacts> {
        let grows = now.follows == self.facts.follows
            && now.copy == self.copy
            && now.facts.len() >= self.count;
        if grows {
            let added = &now.facts[self.count..];
            if added.is_empty() {
                return None;
            }
            self.facts.chunks.push(Arc::from(added));
        } else {
            let was_empty = self.count == 0;
            self.copy = now.copy;
            self.facts = PendingFacts {
                follows: now.follows,
                chunks: Vec::new(),
            };
            if now.facts.is_empty() {
                // None pending after an entry is as none pending before it.
                if was_empty {
                    return None;
                }
            } else {
                self.facts.chunks.push(Arc::from(now.facts));
            }
        }
        self.count = now.facts.len();
        Some(self.facts.clone())
    }
}

#[cfg(test)]
mod tests;
