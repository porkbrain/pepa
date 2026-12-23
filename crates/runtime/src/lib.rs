#![doc = include_str!("../README.md")]

pub mod conf;
#[cfg(debug_assertions)]
pub mod crash;
mod envelope;
mod inbox;
mod live;
pub mod peer;
mod projections;
mod recent;
mod steps;
#[cfg(test)]
mod test_support;

use pepa_lifecycle::{
    Effect, ExitCode, FallbackReason, Input, Lifecycle, LifecycleState, Mode, StateKind, Timeouts,
    Transition,
};

pub use envelope::{
    App, AppliedBatch, AppliedChanges, ChangeEntry, Decoded, DecodedEntry, Envelope, EnvelopeError,
    Facts, Reply, SettleWindow, Settling, Snapshot, SnapshotVersion, Submission, decode_body,
    encode, encode_into,
};
pub use inbox::{
    FoldEnded, FoldNext, FoldRound, Folded, Inbox, InboxWriteError, PageRead, ReadBatch,
    ReadBatchArgs, Unreadable, Written, fold_once, read_batch, write_batch,
};
pub use live::{Live, PendingFactsAt, SettledCopy};
pub use pepa_primitives::Rejection;
pub use projections::{ConnectionLogged, OutboxSeq, ProjectionArgs, Projections};
pub use recent::RecentCommands;
pub use steps::{
    Abort, CatchUpProgress, CatchUpSnapshotStep, CheckFingerprintArgs, FingerprintNeed,
    FollowBatchArgs, FollowBatchStep, ReplayToArgs, RestoreStep, append, catch_up_snapshot,
    check_fingerprint, follow_batch, hash_snapshot, replay_to, restore, take_over, write_snapshot,
};

pub trait Ports {
    /// Starts the effect and returns without waiting for it; a step effect
    /// reports its result later as an [`Input`]. [`Effect::Exit`] never
    /// reaches the ports.
    fn perform(&mut self, effect: Effect);
}

#[derive(Debug)]
pub struct Driver<P> {
    lifecycle: Lifecycle,
    ports: P,
    exit: Option<ExitCode>,
    #[cfg(debug_assertions)]
    crash: crash::Armed,
}

/// What one input did.
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fed {
    /// `None` when the input changed nothing.
    pub transition: Option<Transition>,
    /// The process should now exit with this code.
    pub exit: Option<ExitCode>,
}

impl<P: Ports> Driver<P> {
    pub fn new(mode: Mode, timeouts: Timeouts, ports: P) -> Self {
        let (lifecycle, effects) = Lifecycle::new(mode, timeouts);
        let mut driver = Self {
            lifecycle,
            ports,
            exit: None,
            #[cfg(debug_assertions)]
            crash: crash::Armed::from_env(mode),
        };
        driver.perform(effects);
        driver
    }

    /// Steps the lifecycle and performs its effects in order.
    pub fn feed(&mut self, input: Input) -> Fed {
        let previous_state = self.lifecycle.state().clone();
        let previous_kind = previous_state.kind();
        let input_kind = input.kind();
        let fallback_reason = fallback_reason_of(&input);
        let effects = self.lifecycle.step(input);
        let current = self.lifecycle.state();
        let current_kind = current.kind();
        let transition =
            (*current != previous_state || !effects.is_empty()).then_some(Transition {
                from: previous_kind,
                input: input_kind,
                to: current_kind,
            });
        if let Some(t) = transition {
            tracing::info!(before = ?t.from, input = ?t.input, after = ?t.to, "lifecycle");
            if t.from == StateKind::Following
                && t.to == StateKind::Standby
                && let Some(reason) = fallback_reason
            {
                tracing::warn!(
                    reason = %reason,
                    "falling back to a snapshot handoff"
                );
            }
            if let LifecycleState::Failed { reason } = *current
                && *current != previous_state
            {
                tracing::error!(?reason, "the service failed");
            }
            #[cfg(debug_assertions)]
            self.crash.check(t);
        }
        self.perform(effects);
        Fed {
            transition,
            exit: self.exit,
        }
    }

    fn perform(&mut self, effects: Vec<Effect>) {
        for effect in effects {
            tracing::debug!(?effect, "perform");
            match effect {
                Effect::Exit(code) => self.exit = Some(code),
                _ => self.ports.perform(effect),
            }
        }
    }

    #[must_use]
    pub fn state(&self) -> &LifecycleState {
        self.lifecycle.state()
    }

    #[must_use]
    pub fn ports(&self) -> &P {
        &self.ports
    }

    pub fn ports_mut(&mut self) -> &mut P {
        &mut self.ports
    }
}

fn fallback_reason_of(input: &Input) -> Option<FallbackReason> {
    match *input {
        Input::FollowFailed(error) => Some(FallbackReason::from(error)),
        Input::TimerFired(_) => Some(FallbackReason::FollowTimeout),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use pepa_lifecycle::{
        Epoch, FailReason, FollowError, Restored, Seq, Settings, StepFailure, TimerKind,
    };
    use pepa_primitives::Freeze;

    use super::*;

    #[derive(Debug, Default)]
    struct RecordedPorts {
        effects: Vec<Effect>,
    }

    impl Ports for RecordedPorts {
        fn perform(&mut self, effect: Effect) {
            self.effects.push(effect);
        }
    }

    #[test]
    fn driver_feeds_transitions_performs_effects_and_captures_exit() {
        let mut driver = Driver::new(
            Mode::ColdStart,
            Timeouts::default(),
            RecordedPorts::default(),
        );
        assert_eq!(driver.ports().effects, [Effect::LoadConfig]);
        driver.ports_mut().effects.clear();

        assert_eq!(
            driver.feed(Input::ConnectionsClosed),
            Fed {
                transition: None,
                exit: None,
            }
        );

        let loaded = driver.feed(Input::ConfigLoaded(Settings::default()));
        assert!(loaded.transition.is_some());
        assert_eq!(loaded.exit, None);
        assert_eq!(driver.ports().effects, [Effect::Prepare]);

        let failed = driver.feed(Input::StepFailed(StepFailure::Permanent));
        assert_eq!(failed.exit, Some(ExitCode::Unrecoverable));
        assert_eq!(
            *driver.state(),
            LifecycleState::Failed {
                reason: FailReason::IncompatibleStore
            }
        );
    }

    #[test]
    fn driver_records_follow_fallback_and_clean_shutdown_exit() {
        let mut successor = Driver::new(
            Mode::Successor,
            Timeouts::default(),
            RecordedPorts::default(),
        );
        let _ = successor.feed(Input::ConfigLoaded(Settings::default()));
        let _ = successor.feed(Input::PreparedToCatchUp);
        let fell_back = successor.feed(Input::FollowFailed(FollowError::FingerprintMismatch));
        assert_eq!(
            fell_back.transition.map(|t| (t.from, t.to)),
            Some((StateKind::Following, StateKind::Standby))
        );

        let mut timed_out = Driver::new(
            Mode::Successor,
            Timeouts::default(),
            RecordedPorts::default(),
        );
        let _ = timed_out.feed(Input::ConfigLoaded(Settings::default()));
        let _ = timed_out.feed(Input::PreparedToCatchUp);
        let timer = timed_out
            .ports()
            .effects
            .iter()
            .find_map(|fx| match *fx {
                Effect::StartTimer {
                    id,
                    kind: TimerKind::Following,
                    ..
                } => Some(id),
                _ => None,
            })
            .expect("PreparedToCatchUp starts TimerKind::Following");
        let fell_back = timed_out.feed(Input::TimerFired(timer));
        assert_eq!(
            fell_back.transition.map(|t| (t.from, t.to)),
            Some((StateKind::Following, StateKind::Standby))
        );

        let mut owner = Driver::new(
            Mode::ColdStart,
            Timeouts::default(),
            RecordedPorts::default(),
        );
        for input in [
            Input::ConfigLoaded(Settings::default()),
            Input::Prepared,
            Input::Restored(Restored {
                snapshot: Seq::ZERO,
                epoch: Epoch::ZERO,
                freeze: Freeze::Unfrozen,
                log_head: Seq::ZERO,
            }),
            Input::TakeoverSucceeded,
            Input::Terminate,
            Input::SimulationStopped {
                head: Seq::ZERO,
                rooms: None,
            },
            Input::SnapshotWritten {
                seq: Seq::ZERO,
                sha256: None,
            },
        ] {
            assert_eq!(owner.feed(input).exit, None);
        }
        assert_eq!(
            owner.feed(Input::ConnectionsClosed).exit,
            Some(ExitCode::Success)
        );
    }
}
