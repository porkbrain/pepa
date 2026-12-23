//! What a choice decides besides the action, decoded once from its bits.

use pepa_lifecycle::Handover;

use crate::CounterChange;

#[derive(Debug, Clone)]
pub(super) struct Variation {
    pub(super) step_fails: FailsAt,
    pub(super) write_fails: FailsAt,
    /// Picks the pending timer that fires.
    pub(super) timer: usize,
    /// Whether a write logs a command batch or a freeze change.
    pub(super) write: Write,
    /// Whether a successor catches up from the log or waits for a snapshot.
    pub(super) handover: Handover,
}

/// What a write action submits.
#[derive(Debug, Clone)]
pub(super) enum Write {
    /// One to three commands, each new or retried.
    Commands { batch: usize, picks: [Pick; 3] },
    /// A freeze or unfreeze change from outside.
    Change(CounterChange),
}

/// Where a failing step or write fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FailsAt {
    /// Before it touches the store.
    Before,
    /// Once it committed, reporting failure all the same.
    AfterCommit,
}

/// One command of a batch.
#[derive(Debug, Clone, Copy)]
pub(super) struct Pick {
    /// Sends one of the last few commands again, picked by this, once any
    /// was sent.
    pub(super) again: Option<usize>,
}

impl From<u16> for Variation {
    fn from(bits: u16) -> Self {
        let fails_at = |mask: u16| {
            if bits & mask == 0 {
                FailsAt::Before
            } else {
                FailsAt::AfterCommit
            }
        };
        let pick = |i: u16| {
            let slice = bits >> (6 + 3 * i);
            Pick {
                again: (slice & 1 == 1).then_some(usize::from((slice >> 1) & 0b11)),
            }
        };
        let write = match (bits >> 2) & 0b11 {
            0 => Write::Change(CounterChange::Frozen),
            1 => Write::Change(CounterChange::Unfrozen),
            _ => Write::Commands {
                batch: 1 + usize::from((bits >> 4) & 0b11) % 3,
                picks: [pick(0), pick(1), pick(2)],
            },
        };
        Self {
            step_fails: fails_at(1),
            write_fails: fails_at(2),
            timer: usize::from(bits),
            write,
            handover: if bits & (1 << 15) == 0 {
                Handover::Snapshot
            } else {
                Handover::Log
            },
        }
    }
}
