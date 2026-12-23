//! The outside changes the `Counter` service's [`pepa_server::ChangePoller`]
//! implementation polls from a [`ChangeFeed`].

use pepa_example_counter::CounterChange;
use pepa_primitives::{ChangeSeq, Freeze};
use pepa_process_harness::{ChangeFeed, SentChanges};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct WireChangeEntry {
    pub(crate) seq: ChangeSeq,
    pub(crate) change: CounterChange,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct WireChangePage {
    pub(crate) changes: Vec<WireChangeEntry>,
}

pub(crate) fn send(feed: &ChangeFeed<CounterChange>, change: CounterChange) -> SentChanges {
    let freeze_after = match change {
        CounterChange::Frozen => Freeze::Frozen,
        CounterChange::Unfrozen => Freeze::Unfrozen,
    };
    feed.send([change], Some(freeze_after))
}

pub(crate) fn encode_page(changes: Vec<(ChangeSeq, CounterChange)>) -> Result<String, String> {
    let page = WireChangePage {
        changes: changes
            .into_iter()
            .map(|(seq, change)| WireChangeEntry { seq, change })
            .collect(),
    };
    serde_json::to_string(&page).map_err(|e| e.to_string())
}
