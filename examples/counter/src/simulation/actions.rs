use pepa_lifecycle::{ExitCode, Handoff, Input, LifecycleState, PeerEvent, Sigterm, Transition};
use pepa_store::Takeover;
use proptest::prelude::*;

use crate::simulation::conf::{FAULTS_EVERY, SNAPSHOT_DUE_BELOW};
use crate::simulation::steps::fold_epoch;
use crate::simulation::{Action, FollowPoll, Model, Outcome, Stop, Timers, Unit, len};

/// One random decision. Fields are independent, so proptest shrinks each,
/// and each shrinks towards fewer faults.
#[derive(Debug, Clone, Copy)]
pub(super) struct Choice {
    action: u32,
    /// Offers faults and due snapshots: see [`FAULTS_EVERY`] and
    /// [`SNAPSHOT_DUE_BELOW`].
    rare: u8,
    bits: u16,
}

impl Choice {
    /// Splits 64 random bits into the fields.
    #[must_use]
    #[expect(clippy::cast_possible_truncation, reason = "slicing random bits")]
    pub(super) fn from_random(random: [u8; 8]) -> Self {
        let random = u64::from_le_bytes(random);
        Self {
            action: random as u32,
            rare: (random >> 32) as u8,
            bits: (random >> 48) as u16,
        }
    }

    pub(super) fn pick(self, actions: usize) -> usize {
        usize::try_from(self.action).expect("fits") % actions
    }

    pub(super) fn bits(self) -> u16 {
        self.bits
    }
}

pub(super) fn choice() -> impl Strategy<Value = Choice> {
    (any::<u32>(), any::<u8>(), any::<u16>()).prop_map(|(action, rare, bits)| Choice {
        action,
        rare,
        bits,
    })
}

impl Action {
    /// After one, a stop may exit non-zero. Only live timers are pending,
    /// so firing one is always a timeout.
    pub(super) fn is_fault(self) -> bool {
        matches!(
            self,
            Action::Fail(_)
                | Action::FailSnapshot(_)
                | Action::WriteFails(_)
                | Action::Crash(_)
                | Action::BreakLink(_)
                | Action::FireTimer(_)
                | Action::Terminate(_)
        )
    }

    /// Whether it may decide that the main process exits non-zero, even when
    /// a stop's SIGTERM follows: a failed step, a successor gone or an
    /// outside writer. A timeout fails at once or leaves an exit wait that
    /// the stop checks. Every action is named, so a new one decides.
    fn may_decide_failure(self) -> bool {
        match self {
            Action::Fail(_)
            | Action::FailSnapshot(_)
            | Action::WriteFails(_)
            | Action::Crash(_)
            | Action::BreakLink(_)
            | Action::Intruder => true,
            Action::Complete(_)
            | Action::DeliverTakeoverReply(_)
            | Action::CompleteSnapshot(_)
            | Action::SnapshotDue(_)
            | Action::Follow(_)
            | Action::Fold(_)
            | Action::FromPredecessor(_)
            | Action::FromSuccessor(_)
            | Action::Signal(_)
            | Action::FireTimer(_)
            | Action::Write(_)
            | Action::Kill(_)
            | Action::Terminate(_)
            | Action::IntruderWrite
            | Action::Reload
            | Action::Stop => false,
        }
    }

    /// Whether it may write to the store, or move the reference. Every
    /// action is named, so a new one decides whether the store is checked
    /// after it.
    fn touches_store(self) -> bool {
        match self {
            Action::Complete(_)
            | Action::Fail(_)
            | Action::CompleteSnapshot(_)
            | Action::FailSnapshot(_)
            | Action::Fold(_)
            | Action::Write(_)
            | Action::WriteFails(_)
            | Action::Intruder
            | Action::IntruderWrite => true,
            Action::DeliverTakeoverReply(_)
            | Action::SnapshotDue(_)
            | Action::Follow(_)
            | Action::FromPredecessor(_)
            | Action::FromSuccessor(_)
            | Action::Signal(_)
            | Action::FireTimer(_)
            | Action::Crash(_)
            | Action::BreakLink(_)
            | Action::Kill(_)
            | Action::Terminate(_)
            | Action::Reload
            | Action::Stop => false,
        }
    }

    /// Whether some random choice would offer it in `model`'s state.
    pub(super) fn is_offered(self, model: &Model) -> bool {
        (0..=u8::MAX).any(|rare| {
            model
                .actions(Choice {
                    action: 0,
                    rare,
                    bits: 0,
                })
                .contains(&self)
        })
    }
}

impl Model {
    pub(super) fn actions(&self, choice: Choice) -> Vec<Action> {
        let rare = choice.rare != 0 && choice.rare.is_multiple_of(FAULTS_EVERY);
        let mut actions = Vec::new();
        for (&pid, process) in &self.processes {
            if let Some(op) = process.op {
                actions.push(Action::Complete(pid));
                if op.can_fail() && rare {
                    actions.push(Action::Fail(pid));
                }
            }
            if process.takeover_reply.is_some() {
                actions.push(Action::DeliverTakeoverReply(pid));
            }
            if process.writing.is_some() {
                actions.push(Action::CompleteSnapshot(pid));
                if rare {
                    actions.push(Action::FailSnapshot(pid));
                }
            }
            if !process.snapshot_timers.is_empty() && choice.rare < SNAPSHOT_DUE_BELOW {
                actions.push(Action::SnapshotDue(pid));
            }
            if process.follow_poll == FollowPoll::Active
                && len(process.state.applied()) < self.reference.log.len()
            {
                actions.push(Action::Follow(pid));
            }
            if fold_epoch(&process.state()).is_some() {
                actions.push(Action::Fold(pid));
            }
            if !process.from_predecessor.is_empty() {
                actions.push(Action::FromPredecessor(pid));
            }
            if !process.from_successor.is_empty() {
                actions.push(Action::FromSuccessor(pid));
            }
            if !process.signals.is_empty() {
                actions.push(Action::Signal(pid));
            }
            // Closing connections rarely takes the exit's whole timeout, and
            // a timeout that comes first hides what the exit waits for.
            let exiting = matches!(process.state(), LifecycleState::Exiting { .. });
            if !process.timers.is_empty() && (!exiting || rare) {
                actions.push(Action::FireTimer(pid));
            }
            if self.can_write(pid) {
                actions.push(Action::Write(pid));
                if rare {
                    actions.push(Action::WriteFails(pid));
                }
            }
            // A SIGTERM during a handoff meets the most interleavings.
            let handing_off = match process.state() {
                LifecycleState::Draining(drain) | LifecycleState::Persisting(drain) => {
                    matches!(drain.plan.handoff, Handoff::Pending(_))
                }
                LifecycleState::AwaitingSuccessor { .. } => true,
                _ => false,
            };
            if choice.rare == 3 || (rare && handing_off) {
                actions.push(Action::Terminate(pid));
            }
            if rare {
                actions.push(Action::Crash(pid));
                if process.predecessor.is_some() && !self.broken_links.contains(&pid) {
                    actions.push(Action::BreakLink(pid));
                }
            }
        }
        for &pid in &self.pending_kills {
            actions.push(Action::Kill(pid));
        }
        if self.unit == Unit::Active {
            actions.push(Action::Reload);
            if choice.rare == 1 {
                actions.push(Action::Intruder);
            }
            if self.intruder.is_some() {
                actions.push(Action::IntruderWrite);
            }
            if choice.rare == 2 {
                actions.push(Action::Stop);
            }
        }
        actions
    }

    pub(super) fn act(&mut self, action: Action) {
        if action.may_decide_failure() {
            self.stop_now = Stop::Faulted;
        }
        let _ = self.perform_action(action);
        if self.main_owns_the_service() {
            self.stop_now = Stop::Clean;
        }
        self.check();
        if action.touches_store() {
            self.check_store();
        }
    }

    /// The main process owns the service and no outside writer is in, so no
    /// earlier fault can still decide its exit. A successor wins the service
    /// only from the snapshot the owner sends after it drains, and anything
    /// else that may still reach the owner, a peer's message or SIGTERM,
    /// ends in exit 0 unless a new fault comes.
    fn main_owns_the_service(&self) -> bool {
        self.intruder.is_none()
            && self
                .main
                .and_then(|main| self.processes.get(&main))
                .is_some_and(|main| {
                    matches!(
                        main.state(),
                        LifecycleState::Running(_) | LifecycleState::Frozen(_)
                    )
                })
    }

    /// `None` when nothing in a process changed.
    fn perform_action(&mut self, action: Action) -> Option<Transition> {
        match action {
            Action::Complete(pid) => self.complete(pid, Outcome::Succeeds),
            Action::Fail(pid) => self.complete(pid, Outcome::Fails),
            Action::DeliverTakeoverReply(pid) => self.deliver_takeover_reply(pid),
            Action::CompleteSnapshot(pid) => self.complete_snapshot(pid, Outcome::Succeeds),
            Action::FailSnapshot(pid) => self.complete_snapshot(pid, Outcome::Fails),
            Action::SnapshotDue(pid) => self.fire_timer(pid, Timers::Snapshot),
            Action::Follow(pid) => self.follow_once(pid),
            Action::Fold(pid) => self.fold(pid),
            Action::FireTimer(pid) => self.fire_timer(pid, Timers::Timeouts),
            Action::FromPredecessor(pid) => {
                let event = self.processes.get_mut(&pid)?.from_predecessor.pop_front()?;
                self.feed(pid, Input::Predecessor(event))
            }
            Action::FromSuccessor(pid) => {
                let event = self.processes.get_mut(&pid)?.from_successor.pop_front()?;
                self.feed(pid, Input::Successor(event))
            }
            Action::Signal(pid) => {
                let process = self.processes.get_mut(&pid)?;
                let signal = process.signals.pop_front()?;
                process.sigterm = Sigterm::Received;
                self.feed(pid, signal)
            }
            Action::Crash(pid) | Action::Kill(pid) => {
                self.remove(pid, None);
                None
            }
            Action::Terminate(pid) => {
                self.processes
                    .get_mut(&pid)?
                    .signals
                    .push_back(Input::Terminate);
                None
            }
            Action::BreakLink(pid) => {
                self.broken_links.insert(pid);
                let successor = self.processes.get_mut(&pid)?;
                let predecessor = successor.predecessor;
                successor.from_predecessor.clear();
                successor.from_predecessor.push_back(PeerEvent::Gone);
                if let Some(predecessor) = predecessor.and_then(|p| self.processes.get_mut(&p))
                    && predecessor.successor == Some(pid)
                {
                    predecessor.from_successor.clear();
                    predecessor.from_successor.push_back(PeerEvent::Gone);
                }
                None
            }
            Action::Write(pid) => self.write(pid, Outcome::Succeeds),
            Action::WriteFails(pid) => self.write(pid, Outcome::Fails),
            Action::Intruder => {
                let head = self.observer.head().expect("head");
                assert_eq!(self.observer.take_over(head).expect("store"), Takeover::Won);
                self.intruder.get_or_insert(self.reference.epoch);
                self.reference.epoch = self.reference.epoch.next();
                None
            }
            Action::IntruderWrite => {
                self.intruder_write();
                None
            }
            Action::Reload => {
                let main = self.main?;
                self.feed(main, Input::HandoffRequested)
            }
            Action::Stop => {
                // A timeout may already have decided the exit.
                let failing = self
                    .main
                    .and_then(|main| self.processes.get(&main))
                    .is_some_and(|main| {
                        matches!(
                            main.state(),
                            LifecycleState::Exiting { wait, .. }
                                if wait.timeout_code() == ExitCode::Failure
                        )
                    });
                self.unit = Unit::Stopping(if failing {
                    Stop::Faulted
                } else {
                    self.stop_now
                });
                for process in self.processes.values_mut() {
                    process.signals.push_back(Input::Terminate);
                }
                None
            }
        }
    }
}
