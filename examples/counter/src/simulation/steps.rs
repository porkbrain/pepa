use std::collections::BTreeSet;

use pepa_lifecycle::{
    Epoch, Fatal, FollowError, Handover, Input, LifecycleState, RoomHandover, Seq, Settings,
    SnapshotHash, StepFailure, Transition,
};
use pepa_primitives::{CallerId, ChangeSeq};
use pepa_runtime::{
    AppliedBatch, CatchUpProgress, ChangeEntry, CheckFingerprintArgs, Decoded, Envelope,
    EnvelopeError, FoldNext, FollowBatchArgs, ReadBatchArgs, ReplayToArgs, catch_up_snapshot,
    check_fingerprint, encode, follow_batch, hash_snapshot,
};
use pepa_store::{FactNumber, WriteSnapshotArgs};

use crate::simulation::conf::{
    ADDITIONS_PER_WRITE, FACTS_PER_READ, FOLLOW_BATCH, LOG_KEPT_COMMANDS,
};
use crate::simulation::variation::{FailsAt, Pick, Write};
use crate::simulation::{
    FollowPoll, LastFold, Model, Op, Outcome, Pid, RoomTicks, Submission, Timers, command, key,
    len, time,
};
use crate::{
    AdditionsInbox, Counter, CounterAnswer, CounterChange, CounterCommand, CounterFact, OpenRoom,
    RoomId, RoomRecord, RoomRulesVersion, RoomSeed, RoomStake,
};

pub(super) fn fold_epoch(state: &LifecycleState) -> Option<Epoch> {
    match state {
        LifecycleState::NotifyingMainPid { epoch, .. } => Some(*epoch),
        other => other.writer_epoch(),
    }
}

impl Model {
    /// A failed step either fails before touching the store or commits and
    /// then reports failure; a `MAINPID=` that fails never reaches systemd.
    /// A takeover's result waits for [`Self::deliver_takeover_reply`].
    pub(super) fn complete(&mut self, pid: Pid, outcome: Outcome) -> Option<Transition> {
        let op = self.processes.get_mut(&pid)?.op.take()?;
        let fails = outcome == Outcome::Fails && op.can_fail();
        let input = match (fails, op, self.variation.step_fails) {
            (false, Op::CatchUpSnapshot, _) => self.catch_up_snapshot(pid)?,
            (false, Op::CatchUpBatch, _) => self.catch_up_batch(pid)?,
            (false, ..) => self.run_op(pid, op),
            (true, Op::NotifyMainPid, _) => Input::MainPidUnsent,
            (true, Op::CatchUpSnapshot | Op::CatchUpBatch, FailsAt::Before)
            | (true, Op::CheckFingerprint { .. }, FailsAt::AfterCommit) => {
                Input::FollowFailed(FollowError::ReplayFailed)
            }
            (true, Op::CatchUpSnapshot | Op::CatchUpBatch, FailsAt::AfterCommit) => {
                Input::FollowFailed(FollowError::FellBehind)
            }
            (true, Op::CheckFingerprint { .. }, FailsAt::Before) => {
                Input::FollowFailed(FollowError::FingerprintMismatch)
            }
            (true, _, FailsAt::Before) => Input::StepFailed(StepFailure::Transient),
            (true, _, FailsAt::AfterCommit) => {
                let _ = self.run_op(pid, op);
                Input::StepFailed(StepFailure::Transient)
            }
        };
        if let Op::TakeOver(_) = op {
            self.processes.get_mut(&pid)?.takeover_reply = Some(input);
            return None;
        }
        self.feed(pid, input)
    }

    pub(super) fn deliver_takeover_reply(&mut self, pid: Pid) -> Option<Transition> {
        let input = self.processes.get_mut(&pid)?.takeover_reply.take()?;
        self.feed(pid, input)
    }

    /// Fails like the other steps.
    pub(super) fn complete_snapshot(&mut self, pid: Pid, outcome: Outcome) -> Option<Transition> {
        let job = self.processes.get_mut(&pid)?.writing.take()?;
        let epoch = job.epoch;
        if outcome == Outcome::Fails && self.variation.step_fails == FailsAt::Before {
            return self.feed(pid, Input::SnapshotFailed);
        }
        let args = WriteSnapshotArgs {
            epoch,
            at: job.at,
            data: &job.data,
            taken_at: time(self.next_key),
            keep_log_from: time(self.next_key.saturating_sub(LOG_KEPT_COMMANDS)),
        };
        let store = self
            .processes
            .get_mut(&pid)
            .expect("alive")
            .store
            .as_mut()
            .expect("prepared");
        let input = pepa_runtime::write_snapshot(store, args, job.fingerprint)
            .unwrap_or_else(|abort| panic!("{pid} wrote a snapshot ahead of the log: {abort:?}"));
        if let Input::SnapshotWritten { seq: at, .. } = input {
            assert_eq!(epoch, self.reference.epoch, "fenced {pid} wrote a snapshot");
            assert_eq!(
                job.freeze,
                self.reference.freeze_after(len(at)),
                "snapshot by {pid} doesn't match the log"
            );
            assert_eq!(
                job.counter,
                self.reference.counter_after(len(at)),
                "snapshot counter by {pid} doesn't match the log"
            );
        }
        self.feed(
            pid,
            match outcome {
                Outcome::Succeeds => input,
                Outcome::Fails => Input::SnapshotFailed,
            },
        )
    }

    pub(super) fn fire_timer(&mut self, pid: Pid, which: Timers) -> Option<Transition> {
        let process = self.processes.get_mut(&pid)?;
        let timers = match which {
            Timers::Snapshot => &mut process.snapshot_timers,
            Timers::Timeouts => &mut process.timers,
        };
        let timer = timers.remove(self.variation.timer % timers.len());
        self.feed(pid, Input::TimerFired(timer))
    }

    pub(super) fn fold(&mut self, pid: Pid) -> Option<Transition> {
        let epoch = fold_epoch(&self.processes.get(&pid)?.state())?;
        if self.processes[&pid].inbox_store.is_none() {
            let store = self
                .open_process_store(pid)
                .expect("a process with an epoch opens its inbox store");
            self.processes.get_mut(&pid).expect("alive").inbox_store = Some(store);
        }
        let inbox = AdditionsInbox {
            additions_per_write: ADDITIONS_PER_WRITE,
        };
        let store = self
            .processes
            .get_mut(&pid)
            .expect("alive")
            .inbox_store
            .as_mut()
            .expect("opened");
        let round = pepa_runtime::fold_once(
            store,
            &inbox,
            ReadBatchArgs {
                epoch,
                facts_per_read: FACTS_PER_READ,
            },
        );
        match round.next {
            FoldNext::More => {
                assert_eq!(epoch, self.reference.epoch, "fenced {pid} folded facts");
            }
            FoldNext::CaughtUp(through) => {
                assert_eq!(epoch, self.reference.epoch, "fenced {pid} folded facts");
                let expected_head =
                    FactNumber::new(u64::try_from(self.reference.additions.len()).expect("fits"));
                assert_eq!(
                    through, expected_head,
                    "{pid} said it caught up with facts still waiting"
                );
            }
            FoldNext::EpochLost => {
                assert!(
                    round.written.is_none(),
                    "{pid} wrote an inbox batch while losing the epoch"
                );
                assert_ne!(
                    epoch, self.reference.epoch,
                    "{pid} got EpochLost for the owning epoch"
                );
                self.last_fold = LastFold::EpochLost;
            }
            FoldNext::Retry(err) => panic!("{pid} hit an unexpected inbox retry: {err}"),
            FoldNext::Stopped(at) => panic!("{pid} stopped folding at {at:?}"),
        }
        None
    }

    pub(super) fn intruder_write(&mut self) {
        let n = self.next_key;
        self.next_key += 1;
        let at = time(n);
        let submission = Submission {
            caller: CallerId::from(0),
            key: key(n),
            command: command(n),
        };
        let facts_before = self.reference.additions.len();
        let result = self
            .reference
            .push(at, &submission, &mut self.reference_clock);
        let mut entry = submission.entry(self.reference_clock, &result);
        for addition in &self.reference.additions[facts_before..] {
            pepa_runtime::Facts::<Counter>::new(&mut entry.facts)
                .report(addition.caller_id, &CounterFact::Added(addition.delta));
        }
        self.observer
            .append(self.reference.epoch, &[entry])
            .expect("append");
    }

    fn run_op(&mut self, pid: Pid, op: Op) -> Input {
        match op {
            Op::LoadConfig => Input::ConfigLoaded(Settings::default()),
            Op::Prepare => match self.open_process_store(pid) {
                Ok(store) => {
                    let process = self.processes.get_mut(&pid).expect("alive");
                    process.store = Some(store);
                    match (process.predecessor, self.variation.handover) {
                        (Some(_), Handover::Log) => Input::PreparedToCatchUp,
                        _ => Input::Prepared,
                    }
                }
                Err(
                    pepa_store::Error::UnknownSchema(_)
                    | pepa_store::Error::BehindSchema { .. }
                    | pepa_store::Error::UnknownAppSchema(_),
                ) => Input::StepFailed(StepFailure::Permanent),
                Err(_) => Input::StepFailed(StepFailure::Transient),
            },
            Op::Restore(at) => self.restore(pid, at),
            Op::CatchUpSnapshot | Op::CatchUpBatch => unreachable!("handled in complete"),
            Op::CheckFingerprint { seq, sha256 } => self.check_fingerprint(pid, seq, sha256),
            Op::ReplayTo(to) => self.replay_to(pid, to),
            Op::TakeOver(claim) => {
                let process = self.processes.get_mut(&pid).expect("alive");
                let store = process.store.as_mut().expect("prepared");
                let input = pepa_runtime::take_over(store, claim);
                if input == Input::TakeoverSucceeded {
                    self.reference.epoch = self.reference.epoch.next();
                    self.intruder = None;
                }
                input
            }
            Op::StopSimulation => {
                let process = self.processes.get_mut(&pid).expect("alive");
                process.simulation_running = false;
                let rooms = (!process.active_rooms.is_empty())
                    .then(|| RoomHandover::new(encode(&process.active_rooms)));
                process.paused_rooms = Some(process.active_rooms.clone());
                Input::SimulationStopped {
                    head: process.state.applied(),
                    rooms,
                }
            }
            Op::CloseConnections => Input::ConnectionsClosed,
            Op::NotifyMainPid => self.notify_main_pid(pid),
        }
    }

    fn restore(&mut self, pid: Pid, at: Option<Seq>) -> Input {
        let process = self.processes.get_mut(&pid).expect("alive");
        let store = process.store.as_ref().expect("prepared");
        let input = pepa_runtime::restore(store, at, |snapshot, data, tail| {
            process.state.restore(snapshot, data, tail)
        })
        .input;
        if matches!(input, Input::StepFailed(_)) {
            assert!(
                matches!(store.restore(at), Err(pepa_store::Error::NoSnapshot(_))),
                "{pid} failed to restore an existing snapshot"
            );
        }
        if let Input::Restored(restored) = input {
            process.restored_from = restored.snapshot;
            assert_eq!(restored.epoch, self.reference.epoch);
            assert_eq!(
                len(restored.log_head),
                self.reference.log.len(),
                "the store head doesn't cover the log"
            );
            let applied = len(process.state.applied());
            if let Some(expected) = at {
                assert_eq!(
                    process.state.applied(),
                    expected,
                    "handoff restore replayed past its snapshot"
                );
            } else {
                assert_eq!(
                    process.state.applied(),
                    restored.log_head,
                    "the restored state doesn't cover the log"
                );
            }
            assert_eq!(
                process.state.freeze(),
                self.reference.freeze_after(applied),
                "the restored state differs from the log"
            );
            assert_eq!(
                *process.state.app(),
                self.reference.counter_after(applied),
                "the restored counter differs from the reference"
            );
        }
        input
    }

    /// Only an outside writer appends past the head the predecessor stopped
    /// at, so the state must match the log up to it.
    fn replay_to(&mut self, pid: Pid, to: Seq) -> Input {
        let process = self.processes.get_mut(&pid).expect("alive");
        if std::mem::replace(&mut process.follow_poll, FollowPoll::Idle) == FollowPoll::Poisoned {
            return Input::StepFailed(StepFailure::Transient);
        }
        let store = process.store.as_ref().expect("prepared");
        let args = ReplayToArgs {
            snapshot: process.restored_from,
            applied: process.state.applied(),
            freeze: process.state.freeze(),
            through: to,
            at_most: pepa_runtime::conf::FOLLOW_ENTRIES_PER_READ,
        };
        let state = &mut process.state;
        let input = pepa_runtime::replay_to(store, args, |entry| {
            state.replay(entry)?;
            Ok::<_, EnvelopeError<_>>(state.freeze())
        })
        .input;
        if let Input::Restored(restored) = input {
            let replayed = len(restored.log_head);
            assert_eq!(restored.log_head, process.state.applied());
            assert_eq!(
                process.state.freeze(),
                self.reference.freeze_after(replayed),
                "the replayed state differs from the log"
            );
            assert_eq!(
                *process.state.app(),
                self.reference.counter_after(replayed),
                "the replayed counter differs from the reference"
            );
        }
        input
    }

    fn catch_up_snapshot(&mut self, pid: Pid) -> Option<Input> {
        let process = self.processes.get_mut(&pid).expect("alive");
        let store = process.store.as_ref().expect("prepared");
        let state = &mut process.state;
        let step = catch_up_snapshot(store, |snapshot, data| state.restore(snapshot, data, &[]));
        match step {
            Ok(done) => {
                process.restored_from = done.snapshot;
                self.assert_followed_matches_reference(pid);
                match done.progress {
                    CatchUpProgress::Behind => {
                        self.processes.get_mut(&pid).expect("alive").op = Some(Op::CatchUpBatch);
                        None
                    }
                    CatchUpProgress::CaughtUp => Some(Input::CaughtUp),
                }
            }
            Err(err) => Some(Input::FollowFailed(err)),
        }
    }

    fn catch_up_batch(&mut self, pid: Pid) -> Option<Input> {
        let process = self.processes.get_mut(&pid).expect("alive");
        let store = process.store.as_ref().expect("prepared");
        let args = FollowBatchArgs {
            applied: process.state.applied(),
            freeze: process.state.freeze(),
            at_most: FOLLOW_BATCH,
        };
        let state = &mut process.state;
        let step = follow_batch(store, args, |entry| {
            state.replay(entry)?;
            Ok::<_, EnvelopeError<_>>(state.freeze())
        });
        match step {
            Ok(done) => {
                self.assert_followed_matches_reference(pid);
                match done.progress {
                    CatchUpProgress::Behind => {
                        self.processes.get_mut(&pid).expect("alive").op = Some(Op::CatchUpBatch);
                        None
                    }
                    CatchUpProgress::CaughtUp => Some(Input::CaughtUp),
                }
            }
            Err(err) => Some(Input::FollowFailed(err)),
        }
    }

    fn check_fingerprint(&mut self, pid: Pid, seq: Seq, sha256: SnapshotHash) -> Input {
        let process = self.processes.get_mut(&pid).expect("alive");
        let store = process.store.as_ref().expect("prepared");
        let args = CheckFingerprintArgs {
            applied: process.state.applied(),
            seq,
            expected: sha256,
            at_most: FOLLOW_BATCH,
        };
        let mut replay_state = std::mem::take(&mut process.state);
        let input = check_fingerprint(
            store,
            &mut replay_state,
            args,
            |state, entry| {
                state.replay(entry)?;
                Ok::<_, EnvelopeError<_>>(state.freeze())
            },
            |state| hash_snapshot(&state.snapshot().data),
        );
        if input == Input::FingerprintMatched {
            process.state = replay_state;
            self.assert_followed_matches_reference(pid);
        }
        input
    }

    pub(super) fn follow_once(&mut self, pid: Pid) -> Option<Transition> {
        let process = self.processes.get_mut(&pid)?;
        if process.follow_poll != FollowPoll::Active {
            return None;
        }
        let store = process.store.as_ref().expect("prepared");
        let args = FollowBatchArgs {
            applied: process.state.applied(),
            freeze: process.state.freeze(),
            at_most: FOLLOW_BATCH,
        };
        let state = &mut process.state;
        if follow_batch(store, args, |entry| {
            state.replay(entry)?;
            Ok::<_, EnvelopeError<_>>(state.freeze())
        })
        .is_ok()
        {
            self.assert_followed_matches_reference(pid);
        } else {
            let process = self.processes.get_mut(&pid).expect("alive");
            process.state = Envelope::default();
            process.follow_poll = FollowPoll::Poisoned;
        }
        None
    }

    fn assert_followed_matches_reference(&self, pid: Pid) {
        let process = &self.processes[&pid];
        let at = len(process.state.applied());
        assert_eq!(
            process.state.freeze(),
            self.reference.freeze_after(at),
            "followed freeze by {pid} differs from the log"
        );
        assert_eq!(
            *process.state.app(),
            self.reference.counter_after(at),
            "followed counter by {pid} differs from the log"
        );
    }

    pub(super) fn can_write(&self, pid: Pid) -> bool {
        let process = &self.processes[&pid];
        process.simulation_running
            && matches!(
                process.state(),
                LifecycleState::Running(_)
                    | LifecycleState::Frozen(_)
                    | LifecycleState::Draining(_)
            )
    }

    /// A batch of commands or a freeze change, as the variation picks.
    /// A failed write either fails before commit or commits and then reports
    /// failure. Either way memory is applied first, as the simulation does.
    pub(super) fn write(&mut self, pid: Pid, outcome: Outcome) -> Option<Transition> {
        match self.variation.write.clone() {
            Write::Commands { batch, picks } => self.write_batch(pid, batch, &picks, outcome),
            Write::Change(change) => self.apply_change(pid, change, outcome),
        }
    }

    fn write_batch(
        &mut self,
        pid: Pid,
        batch_len: usize,
        picks: &[Pick; 3],
        outcome: Outcome,
    ) -> Option<Transition> {
        let batch = self.batch(batch_len, picks);
        let fails = outcome == Outcome::Fails;
        let before_commit = self.variation.write_fails == FailsAt::Before;
        let now = time(self.next_key);
        let process = self.processes.get_mut(&pid).expect("alive");
        let AppliedBatch { replies, entries } = process.state.apply_batch(now, &batch);
        let epoch = process.state().writer_epoch().expect("a writer");
        if fails && before_commit {
            return self.feed(pid, Input::Fatal(Fatal::LogWriteFailed));
        }
        let store = process.store.as_mut().expect("prepared");
        match pepa_runtime::append(store, epoch, &entries) {
            Ok(head) => {
                assert_eq!(epoch, self.reference.epoch, "fenced {pid} appended");
                assert_eq!(
                    head,
                    process.state.applied(),
                    "{pid} writes out of step with the log: two writers"
                );
            }
            Err(Fatal::EpochLost) => return self.feed(pid, Input::Fatal(Fatal::EpochLost)),
            Err(fatal) => panic!("append by {pid}: {fatal:?}, a retry applied twice?"),
        }
        let mut entries = entries.iter();
        let mut opened_rooms = Vec::new();
        for (submission, reply) in batch.iter().zip(replies) {
            match (self.reference.result_of(submission), reply) {
                (Some(logged), reply) => {
                    assert_eq!(reply, Ok(logged), "{pid} answered a retry differently");
                }
                (None, Ok(result)) => {
                    let entry = entries.next().expect("logged");
                    let Ok(Decoded::Command { result: logged, .. }) =
                        Envelope::<Counter>::decode_entry(entry)
                    else {
                        panic!("{pid} logged something other than a command");
                    };
                    assert_eq!(logged, result);
                    assert_eq!(
                        self.reference
                            .push(now, submission, &mut self.reference_clock),
                        result
                    );
                    if let CounterAnswer::RoomOpened(open) = &result {
                        opened_rooms.push(open.room);
                    }
                }
                (None, Err(_)) => {}
            }
        }
        assert!(
            entries.next().is_none(),
            "{pid} logged more than it applied"
        );
        {
            let process = self.processes.get_mut(&pid).expect("alive");
            process.active_rooms.retain(|&room, _| {
                matches!(process.state.app().room(room), Some(RoomRecord::Open(_)))
            });
            for tick in process.active_rooms.values_mut() {
                tick.advance();
            }
            for room in opened_rooms {
                if matches!(process.state.app().room(room), Some(RoomRecord::Open(_))) {
                    process.active_rooms.insert(room, RoomTicks::ONE);
                }
            }
        }
        if fails {
            return self.feed(pid, Input::Fatal(Fatal::LogWriteFailed));
        }
        None
    }

    fn apply_change(
        &mut self,
        pid: Pid,
        change: CounterChange,
        outcome: Outcome,
    ) -> Option<Transition> {
        let fails = outcome == Outcome::Fails;
        let before_commit = self.variation.write_fails == FailsAt::Before;
        let now = time(self.next_key);
        self.next_key += 1;
        let process = self.processes.get_mut(&pid).expect("alive");
        let was = process.state.freeze();
        let seq = ChangeSeq::new(process.state.last_change().get() + 1).expect("small");
        let applied = process
            .state
            .apply_changes(now, &[ChangeEntry { seq, change }]);
        let freeze = process.state.freeze();
        let epoch = process.state().writer_epoch().expect("a writer");
        if fails && before_commit {
            return self.feed(pid, Input::Fatal(Fatal::LogWriteFailed));
        }
        let store = process.store.as_mut().expect("prepared");
        match pepa_runtime::append(store, epoch, &applied.entries) {
            Ok(head) => {
                assert_eq!(epoch, self.reference.epoch, "fenced {pid} appended");
                assert_eq!(
                    head,
                    process.state.applied(),
                    "{pid} writes out of step with the log: two writers"
                );
            }
            Err(Fatal::EpochLost) => return self.feed(pid, Input::Fatal(Fatal::EpochLost)),
            Err(fatal) => panic!("append by {pid}: {fatal:?}"),
        }
        assert_eq!(applied.entries.len(), 1);
        self.reference
            .push_change(now, change, &mut self.reference_clock);
        {
            let process = self.processes.get_mut(&pid).expect("alive");
            process.active_rooms.retain(|&room, _| {
                matches!(process.state.app().room(room), Some(RoomRecord::Open(_)))
            });
        }
        if fails {
            return self.feed(pid, Input::Fatal(Fatal::LogWriteFailed));
        }
        match (was, freeze) {
            (pepa_primitives::Freeze::Unfrozen, pepa_primitives::Freeze::Frozen) => {
                self.feed(pid, Input::FreezeApplied)
            }
            (pepa_primitives::Freeze::Frozen, pepa_primitives::Freeze::Unfrozen) => {
                self.feed(pid, Input::UnfreezeApplied)
            }
            _ => None,
        }
    }

    /// One to three commands, each new or sent before.
    fn batch(&mut self, batch_len: usize, picks: &[Pick; 3]) -> Vec<Submission> {
        picks[..batch_len]
            .iter()
            .map(|pick| {
                if let Some(again) = pick.again
                    && !self.submitted.is_empty()
                {
                    let back = again % self.submitted.len().min(4);
                    return self.submitted[self.submitted.len() - 1 - back].clone();
                }
                let n = self.next_key;
                self.next_key += 1;
                let cmd = if n.is_multiple_of(9) {
                    let room = RoomId::new(self.next_room);
                    self.next_room += 1;
                    let stake = u32::try_from((n / 9) % 3).expect("small");
                    CounterCommand::OpenRoom(OpenRoom {
                        room,
                        participants: BTreeSet::from([CallerId::from(0), CallerId::from(1)]),
                        stake: RoomStake::new(stake),
                        seed: RoomSeed::new(n),
                        rules_version: RoomRulesVersion::new(1),
                        deadline: time(n + 12),
                    })
                } else {
                    command(n)
                };
                let submission = Submission {
                    caller: CallerId::new(n % 3).expect("small"),
                    key: key(n),
                    command: cmd,
                };
                self.submitted.push(submission.clone());
                submission
            })
            .collect()
    }
}

mod tests;
