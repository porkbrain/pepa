use std::collections::{BTreeMap, BTreeSet};

use pepa_lifecycle::{Fatal, Input, LifecycleState, Periodic, Successor};
use pepa_primitives::CallerId;
use pepa_runtime::{FoldNext, ReadBatchArgs};
use pepa_store::FactNumber;

use crate::inbox::stored_additions;
use crate::simulation::conf::{ADDITIONS_PER_WRITE, FACTS_PER_READ, SETTLE_ACTIONS};
use crate::simulation::variation::Variation;
use crate::simulation::{Action, LastFold, Model, Pid, Process, Unit, len};
use crate::{ADDITIONS_INBOX, AdditionsInbox, CounterValue, RoomRecord};

impl Model {
    /// The safety invariants, after every action.
    pub(super) fn check(&self) {
        let writers: Vec<Pid> = self
            .processes
            .iter()
            .filter(|(_, p)| p.state().writer_epoch().is_some())
            .map(|(pid, _)| *pid)
            .collect();
        assert!(writers.len() <= 1, "several writers: {writers:?}");
        for pid in writers {
            let process = &self.processes[&pid];
            if process.state().writer_epoch() == Some(self.reference.epoch) {
                assert_eq!(
                    len(process.state.applied()),
                    self.reference.log.len(),
                    "the owner {pid} is missing logged commands"
                );
                assert_eq!(
                    process.state.app(),
                    &self.reference.counter,
                    "the owner {pid}'s counter differs from the reference"
                );
            }
        }
        for (pid, process) in &self.processes {
            assert!(
                !(self.stopping
                    && matches!(
                        process.state(),
                        LifecycleState::Running(_) | LifecycleState::Frozen(_)
                    )),
                "{pid} owns the service after STOPPING=1"
            );
            if let Some(freeze) = process.state().freeze() {
                assert_eq!(
                    freeze,
                    process.state.freeze(),
                    "{pid} disagrees about the freeze"
                );
            }
            if process.simulation_running {
                for &room in process.active_rooms.keys() {
                    assert!(
                        matches!(process.state.app().room(room), Some(RoomRecord::Open(_))),
                        "{pid} keeps non-open room {room} active"
                    );
                }
            }
        }
    }

    /// Only actions that touch the store change it or the reference.
    pub(super) fn check_store(&mut self) {
        assert_eq!(
            self.observer.head().expect("head"),
            self.reference.head(),
            "the store differs from the reference"
        );
        let heads = self.observer.heads().expect("heads");
        let expected_facts =
            FactNumber::new(u64::try_from(self.reference.additions.len()).expect("fits"));
        assert_eq!(
            heads.facts, expected_facts,
            "fact_head differs from the reference"
        );
        let folded = self
            .observer
            .facts_folded(ADDITIONS_INBOX)
            .expect("facts folded");
        assert!(
            folded <= heads.facts,
            "additions folded {folded:?} past fact_head {:?}",
            heads.facts
        );
        assert!(
            folded >= self.folded,
            "additions fold position moved back from {:?} to {folded:?}",
            self.folded
        );
        if std::mem::take(&mut self.last_fold) == LastFold::EpochLost {
            assert_eq!(
                folded, self.folded,
                "a fold that answered EpochLost moved the inbox position"
            );
        }
        self.folded = folded;
        let folded_len = usize::try_from(folded.get()).expect("fits");
        assert_eq!(
            stored_additions(&self.observer).expect("stored additions"),
            self.reference.additions[..folded_len],
            "stored additions differ from the reference"
        );
    }

    /// Complete, deliver and fire everything, with no failures, until
    /// nothing is pending.
    pub(super) fn settle(&mut self) {
        self.variation = Variation::from(0);
        for _ in 0..SETTLE_ACTIONS {
            let next = self
                .pending_kills
                .first()
                .map(|&pid| Action::Kill(pid))
                .or_else(|| self.first(|p| p.op.is_some(), Action::Complete))
                .or_else(|| {
                    self.first(|p| p.takeover_reply.is_some(), Action::DeliverTakeoverReply)
                })
                .or_else(|| self.first(|p| p.writing.is_some(), Action::CompleteSnapshot))
                .or_else(|| self.first(|p| !p.signals.is_empty(), Action::Signal))
                .or_else(|| self.first(|p| !p.from_predecessor.is_empty(), Action::FromPredecessor))
                .or_else(|| self.first(|p| !p.from_successor.is_empty(), Action::FromSuccessor))
                .or_else(|| self.first(|p| !p.timers.is_empty(), Action::FireTimer));
            if let Some(action) = next {
                self.act(action);
                continue;
            }
            // A fenced owner notices on its next write.
            let epoch = self.reference.epoch;
            let stale = self.first(
                |p| p.state().writer_epoch().is_some_and(|e| e != epoch),
                |pid| pid,
            );
            let Some(pid) = stale else { return };
            let _ = self.feed(pid, Input::Fatal(Fatal::EpochLost));
            self.check();
        }
        panic!("the model did not settle");
    }

    fn first<T>(&self, pending: impl Fn(&Process) -> bool, make: impl Fn(Pid) -> T) -> Option<T> {
        self.processes
            .iter()
            .find(|(_, p)| pending(p))
            .map(|(&pid, _)| make(pid))
    }

    /// The liveness invariants, once nothing is pending.
    pub(super) fn check_settled(&mut self) {
        self.check();
        self.check_store();
        if self.unit != Unit::Active {
            assert!(
                self.processes.is_empty(),
                "processes left after the unit stopped: {:?}",
                self.processes.keys()
            );
            return;
        }
        assert!(!self.reloading, "RELOADING=1 never finished");
        assert_eq!(self.processes.len(), 1, "expected exactly one process");
        let (&pid, process) = self.processes.iter().next().expect("one process");
        assert_eq!(self.main, Some(pid), "the survivor is not the main process");
        assert!(
            matches!(
                process.state(),
                LifecycleState::Running(owner) | LifecycleState::Frozen(owner)
                    if owner.successor == Successor::Absent
                        && owner.epoch == self.reference.epoch
            ),
            "the survivor does not own the service: {:?}",
            process.state()
        );
        assert!(
            matches!(
                process.state(),
                LifecycleState::Running(owner) | LifecycleState::Frozen(owner)
                    if matches!(owner.snapshot, Periodic::Waiting(timer)
                        if process.snapshot_timers.contains(&timer))
            ),
            "the survivor's periodic snapshot is not armed: {:?}, timers {:?}",
            process.state(),
            process.snapshot_timers
        );
        assert_eq!(
            len(process.state.applied()),
            self.reference.log.len(),
            "commands were lost"
        );
        assert_eq!(
            process.state.app(),
            &self.reference.counter,
            "the survivor's counter differs from the reference"
        );
        self.check_settled_inbox(pid);
    }

    fn check_settled_inbox(&mut self, pid: Pid) {
        let epoch = self.reference.epoch;
        if self.processes[&pid].inbox_store.is_none() {
            let store = self
                .open_process_store(pid)
                .expect("the survivor opens its inbox store");
            self.processes
                .get_mut(&pid)
                .expect("one process")
                .inbox_store = Some(store);
        }
        let inbox = AdditionsInbox {
            additions_per_write: ADDITIONS_PER_WRITE,
        };
        let store = self
            .processes
            .get_mut(&pid)
            .expect("one process")
            .inbox_store
            .as_mut()
            .expect("opened");
        let expected_head =
            FactNumber::new(u64::try_from(self.reference.additions.len()).expect("fits"));
        loop {
            let round = pepa_runtime::fold_once(
                store,
                &inbox,
                ReadBatchArgs {
                    epoch,
                    facts_per_read: FACTS_PER_READ,
                },
            );
            match round.next {
                FoldNext::More => {}
                FoldNext::CaughtUp(through) => {
                    assert_eq!(
                        through, expected_head,
                        "inbox caught up at {through:?}, expected {expected_head:?}"
                    );
                    break;
                }
                other => panic!("settled owner {pid} failed to catch up inbox: {other:?}"),
            }
        }
        self.check_store();
        let additions = stored_additions(&self.observer).expect("stored additions");
        assert_eq!(
            additions, self.reference.additions,
            "caught-up additions differ from the reference"
        );
        let mut sums: BTreeMap<CallerId, CounterValue> = BTreeMap::new();
        for addition in &additions {
            let total = sums.entry(addition.caller_id).or_default();
            *total = total.add(addition.delta);
        }
        let callers: BTreeSet<CallerId> = sums
            .keys()
            .copied()
            .chain(self.reference.counter.callers())
            .collect();
        for caller in callers {
            assert_eq!(
                sums.get(&caller).copied().unwrap_or_default(),
                self.reference.counter.value(caller),
                "sum of folded deltas for {caller:?} differs from counter"
            );
        }
    }
}
