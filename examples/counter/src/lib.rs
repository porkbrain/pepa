#![doc = include_str!("../README.md")]

mod counter;
mod inbox;
#[cfg(test)]
mod simulation;

pub use counter::{
    Counter, CounterAnswer, CounterChange, CounterCommand, CounterDelta, CounterFact,
    CounterFactError, CounterFactVersion, CounterSnapshotError, CounterValue, OpenRoom, RoomId,
    RoomPayout, RoomRecord, RoomRulesVersion, RoomSeed, RoomStake, SettleRoom, decode_fact,
};
pub use inbox::{ADDITIONS_INBOX, Addition, AdditionsInbox, TABLES, stored_additions};
