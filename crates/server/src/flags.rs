//! Process flags shared across simulation, lifecycle ports, outside polls and
//! sockets: command intake and freeze state.

use std::sync::atomic::{AtomicU8, Ordering};

use pepa_lifecycle::Intake;
use pepa_primitives::Freeze;

/// Lock-free flags read on hot paths (every incoming command and outside
/// service polls) without waiting behind connection-table or push locks.
#[derive(Debug)]
pub(crate) struct IntakeFlags {
    intake: AtomicU8,
    freeze: AtomicU8,
}

impl Default for IntakeFlags {
    fn default() -> Self {
        Self::new()
    }
}

impl IntakeFlags {
    #[must_use]
    pub(crate) fn new() -> Self {
        Self {
            intake: AtomicU8::new(encode_intake(Intake::RejectRetry)),
            freeze: AtomicU8::new(encode_freeze(Freeze::Unfrozen)),
        }
    }

    #[must_use]
    pub(crate) fn intake(&self) -> Intake {
        decode_intake(self.intake.load(Ordering::Acquire))
    }

    pub(crate) fn set_intake(&self, intake: Intake) {
        self.intake.store(encode_intake(intake), Ordering::Release);
    }

    #[must_use]
    pub(crate) fn freeze(&self) -> Freeze {
        decode_freeze(self.freeze.load(Ordering::Acquire))
    }

    pub(crate) fn set_freeze(&self, freeze: Freeze) {
        self.freeze.store(encode_freeze(freeze), Ordering::Release);
    }
}

fn encode_intake(intake: Intake) -> u8 {
    match intake {
        Intake::Accept => 0,
        Intake::RejectFrozen => 1,
        Intake::RejectRetry => 2,
    }
}

fn decode_intake(raw: u8) -> Intake {
    match raw {
        0 => Intake::Accept,
        1 => Intake::RejectFrozen,
        _ => Intake::RejectRetry,
    }
}

fn encode_freeze(freeze: Freeze) -> u8 {
    match freeze {
        Freeze::Unfrozen => 0,
        Freeze::Frozen => 1,
    }
}

fn decode_freeze(raw: u8) -> Freeze {
    match raw {
        0 => Freeze::Unfrozen,
        _ => Freeze::Frozen,
    }
}

#[cfg(test)]
mod tests;
