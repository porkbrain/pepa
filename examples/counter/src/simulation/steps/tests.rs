use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use pepa_lifecycle::{Epoch, Handover};
use pepa_primitives::{CallerId, ChangeSeq, Limit};
use pepa_runtime::{
    ChangeEntry, Envelope, FoldNext, ReadBatchArgs, fold_once, read_batch, write_batch,
};
use pepa_store::{FactNumber, LogEntry, Store, Takeover, WalCheckpoints};
use tempfile::TempDir;

use crate::inbox::stored_additions;
use crate::simulation::conf::{ADDITIONS_PER_WRITE, FACTS_PER_READ};
use crate::simulation::variation::{FailsAt, Variation, Write};
use crate::simulation::{
    Action, Choice, Model, Pid, RoomTicks, Stop, Submission, Unit, key, scratch, time,
};
use crate::{
    ADDITIONS_INBOX, Addition, AdditionsInbox, Counter, CounterAnswer, CounterChange,
    CounterCommand, CounterDelta, CounterValue, OpenRoom, RoomId, RoomPayout, RoomRecord,
    RoomRulesVersion, RoomSeed, RoomStake, SettleRoom, TABLES,
};

#[test]
fn variations_pick_freeze_unfreeze_and_command_batches() {
    let mut froze = [false; 2];
    let mut unfroze = [false; 2];
    let mut commands = [false; 2];
    let mut lengths = [false; 3];
    let mut retried = false;
    for bits in 0..=u16::MAX {
        let variation = Variation::from(bits);
        let fail_idx = usize::from(variation.write_fails == FailsAt::AfterCommit);
        match variation.write {
            Write::Change(CounterChange::Frozen) => froze[fail_idx] = true,
            Write::Change(CounterChange::Unfrozen) => unfroze[fail_idx] = true,
            Write::Commands { batch, picks } => {
                commands[fail_idx] = true;
                lengths[batch - 1] = true;
                if picks[..batch].iter().any(|pick| pick.again.is_some()) {
                    retried = true;
                }
            }
        }
    }
    assert_eq!(froze, [true, true], "Freeze missing a FailsAt");
    assert_eq!(unfroze, [true, true], "Unfreeze missing a FailsAt");
    assert_eq!(commands, [true, true], "Commands missing a FailsAt");
    assert!(
        lengths.iter().all(|&seen| seen),
        "missing batch length: {lengths:?}"
    );
    assert!(retried, "never picked a retry");
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CrashPlan {
    Never,
    BeforeWrite(usize),
    AfterWrite(usize),
    AfterEveryRound,
}

struct FixedHistory {
    entries: Vec<LogEntry>,
    additions: Vec<Addition>,
    counter: Counter,
    callers: Vec<CallerId>,
}

fn fixed_history() -> FixedHistory {
    let c1 = CallerId::from(1);
    let c2 = CallerId::from(2);
    let c3 = CallerId::from(3);
    let mut state = Envelope::<Counter>::default();
    let mut entries = Vec::new();
    let mut additions = Vec::new();
    let mut next_id = 1u64;

    let add = |d| CounterCommand::Add(CounterDelta::new(d));
    let first: &[(CallerId, CounterCommand)] =
        &[(c1, add(1)), (c2, add(5)), (c1, CounterCommand::Read)];
    let second: &[(CallerId, CounterCommand)] = &[(c1, add(-2)), (c3, add(3))];
    let third: &[(CallerId, CounterCommand)] = &[
        (c2, add(4)),
        (c3, CounterCommand::Read),
        (c1, add(7)),
        (c3, add(-1)),
    ];
    let fourth: &[(CallerId, CounterCommand)] = &[(c2, add(6)), (c1, add(2))];

    for (index, steps) in [first, second, third, fourth].into_iter().enumerate() {
        if index == 2 {
            let freeze_changes = [
                ChangeEntry {
                    seq: ChangeSeq::new(1).expect("small"),
                    change: CounterChange::Frozen,
                },
                ChangeEntry {
                    seq: ChangeSeq::new(2).expect("small"),
                    change: CounterChange::Unfrozen,
                },
            ];
            entries.extend(state.apply_changes(time(next_id), &freeze_changes).entries);
        }
        let mut submissions = Vec::with_capacity(steps.len());
        for (caller, command) in steps {
            let n = next_id;
            next_id += 1;
            submissions.push(Submission {
                caller: *caller,
                key: key(n),
                command: command.clone(),
            });
            if let CounterCommand::Add(delta) = *command {
                let fact = FactNumber::new(u64::try_from(additions.len() + 1).expect("fits"));
                additions.push(Addition {
                    fact,
                    caller_id: *caller,
                    delta,
                });
            }
        }
        let applied = state.apply_batch(time(next_id), &submissions);
        assert!(applied.replies.iter().all(Result::is_ok));
        entries.extend(applied.entries);
    }

    assert_eq!(additions.len(), 9);
    FixedHistory {
        entries,
        additions,
        counter: state.into_app(),
        callers: vec![c1, c2, c3],
    }
}

fn crash_and_reopen(
    path: &Path,
    store: &mut Store,
    inbox: AdditionsInbox,
    facts_per_read: Limit,
    epoch: &mut Epoch,
) {
    let head = store.head().expect("head");
    let folded_before = store.facts_folded(ADDITIONS_INBOX).expect("folded");
    *store = Store::open(path, WalCheckpoints::Sqlite, TABLES).expect("reopen");
    assert_eq!(store.take_over(head).expect("take over"), Takeover::Won);
    let stale = *epoch;
    *epoch = epoch.next();
    let stale_round = fold_once(
        store,
        &inbox,
        ReadBatchArgs {
            epoch: stale,
            facts_per_read,
        },
    );
    assert!(stale_round.written.is_none());
    assert!(matches!(stale_round.next, FoldNext::EpochLost));
    assert_eq!(
        store.facts_folded(ADDITIONS_INBOX).expect("folded"),
        folded_before
    );
}

fn run_folding_with_crashes(
    entries: &[LogEntry],
    facts_per_read: Limit,
    additions_per_write: Limit,
    mut plan: CrashPlan,
) -> (TempDir, Store, usize) {
    let dir = scratch();
    let path = dir.path().join("service.sqlite");
    let mut store = Store::open(&path, WalCheckpoints::Sqlite, TABLES).expect("open");
    let mut epoch = Epoch::ZERO;
    store.append(epoch, entries).expect("append");
    let inbox = AdditionsInbox {
        additions_per_write,
    };
    let mut rounds = 0usize;

    loop {
        let read = read_batch(
            &store,
            &inbox,
            ReadBatchArgs {
                epoch,
                facts_per_read,
            },
        )
        .expect("read batch");

        if plan == CrashPlan::BeforeWrite(rounds) {
            plan = CrashPlan::Never;
            let stale = epoch;
            let folded_before = store.facts_folded(ADDITIONS_INBOX).expect("folded");
            let has_batch = read.folded.through > read.after;
            crash_and_reopen(&path, &mut store, inbox, facts_per_read, &mut epoch);
            let stale_write = write_batch(&mut store, &inbox, stale, read);
            assert!(stale_write.written.is_none());
            if has_batch {
                assert!(matches!(stale_write.next, FoldNext::EpochLost));
            } else {
                assert!(matches!(
                    stale_write.next,
                    FoldNext::CaughtUp(at) if at == folded_before
                ));
            }
            assert_eq!(
                store.facts_folded(ADDITIONS_INBOX).expect("folded"),
                folded_before
            );
            continue;
        }

        let round = write_batch(&mut store, &inbox, epoch, read);
        let round_index = rounds;
        rounds += 1;

        match plan {
            CrashPlan::AfterWrite(target) if target == round_index => {
                plan = CrashPlan::Never;
                crash_and_reopen(&path, &mut store, inbox, facts_per_read, &mut epoch);
            }
            CrashPlan::AfterEveryRound => {
                crash_and_reopen(&path, &mut store, inbox, facts_per_read, &mut epoch);
            }
            CrashPlan::Never | CrashPlan::BeforeWrite(_) | CrashPlan::AfterWrite(_) => {}
        }

        match round.next {
            FoldNext::More => {}
            FoldNext::CaughtUp(_) => return (dir, store, rounds),
            other => panic!("unexpected fold outcome: {other:?}"),
        }
    }
}

#[test]
fn a_crash_between_any_two_rounds_leaves_each_addition_folded_once() {
    let history = fixed_history();
    let expected_head = FactNumber::new(u64::try_from(history.additions.len()).expect("fits"));
    let mut sums: BTreeMap<CallerId, CounterValue> = BTreeMap::new();
    for addition in &history.additions {
        let total = sums.entry(addition.caller_id).or_default();
        *total = total.add(addition.delta);
    }
    for &caller in &history.callers {
        assert_eq!(
            sums.get(&caller).copied().unwrap_or_default(),
            history.counter.value(caller),
            "the history's additions miss the counter of {caller:?}"
        );
    }

    for (facts_per_read, additions_per_write) in [
        (FACTS_PER_READ, ADDITIONS_PER_WRITE),
        (Limit::new(2), Limit::new(2)),
        (Limit::new(1), Limit::new(1)),
    ] {
        let (_dir, baseline, total_rounds) = run_folding_with_crashes(
            &history.entries,
            facts_per_read,
            additions_per_write,
            CrashPlan::Never,
        );
        assert_eq!(
            baseline.facts_folded(ADDITIONS_INBOX).expect("folded"),
            expected_head
        );
        assert_eq!(
            stored_additions(&baseline).expect("stored additions"),
            history.additions
        );

        let mut plans = vec![CrashPlan::AfterEveryRound];
        for round in 0..total_rounds {
            plans.push(CrashPlan::BeforeWrite(round));
            plans.push(CrashPlan::AfterWrite(round));
        }

        for plan in plans {
            let (_dir, store, _) = run_folding_with_crashes(
                &history.entries,
                facts_per_read,
                additions_per_write,
                plan,
            );
            assert_eq!(
                store.facts_folded(ADDITIONS_INBOX).expect("folded"),
                expected_head,
                "fold position mismatch for plan {plan:?}"
            );
            assert_eq!(
                stored_additions(&store).expect("stored additions"),
                history.additions,
                "stored additions mismatch for plan {plan:?}"
            );
        }
    }
}

fn splitmix(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

#[test]
fn random_histories_fold_facts_during_play() {
    let mut seed = 1u64;
    let mut fold_actions = 0usize;
    let mut folded_before_settle = false;
    for _ in 0..40 {
        let mut model = Model::new();
        for _ in 0..120 {
            let choice = Choice::from_random(splitmix(&mut seed).to_le_bytes());
            let actions = model.actions(choice);
            if actions.is_empty() {
                break;
            }
            model.variation = Variation::from(choice.bits());
            let action = actions[choice.pick(actions.len())];
            if matches!(action, Action::Fold(_)) {
                fold_actions += 1;
            }
            if action.is_fault()
                && let Unit::Stopping(stop) = &mut model.unit
            {
                *stop = Stop::Faulted;
            }
            model.act(action);
        }
        if model.folded > FactNumber::ZERO {
            folded_before_settle = true;
        }
        model.settle();
        model.check_settled();
    }
    assert!(
        fold_actions > 0,
        "random histories never picked Action::Fold"
    );
    assert!(
        folded_before_settle,
        "random histories never folded an addition before settling"
    );
}

/// A counter that gives each command it applies a key of its own.
#[derive(Debug, Default)]
struct SubmittingCounter {
    state: Envelope<Counter>,
    submitted: u64,
}

impl SubmittingCounter {
    fn apply(
        &mut self,
        at_ms: u64,
        caller: CallerId,
        command: CounterCommand,
    ) -> pepa_runtime::Reply<CounterAnswer> {
        self.submitted += 1;
        let submission = Submission {
            caller,
            key: key(self.submitted),
            command,
        };
        let applied = self.state.apply_batch(time(at_ms), &[submission]);
        applied.replies.into_iter().next().expect("one reply")
    }
}

#[test]
fn counter_rooms_lock_stakes_and_settle_idempotently() {
    let c1 = CallerId::from(1);
    let c2 = CallerId::from(2);
    let mut counter = SubmittingCounter::default();

    assert_eq!(
        counter.apply(1, c1, CounterCommand::Add(CounterDelta::new(20))),
        Ok(CounterAnswer::Value(CounterValue::new(20)))
    );
    assert_eq!(
        counter.apply(2, c2, CounterCommand::Add(CounterDelta::new(20))),
        Ok(CounterAnswer::Value(CounterValue::new(20)))
    );

    let too_expensive = OpenRoom {
        room: RoomId::new(99),
        participants: BTreeSet::from([c1, c2]),
        stake: RoomStake::new(25),
        seed: RoomSeed::new(7),
        rules_version: RoomRulesVersion::new(1),
        deadline: time(50),
    };
    assert_eq!(
        counter.apply(3, c1, CounterCommand::OpenRoom(too_expensive)),
        Ok(CounterAnswer::ShortBalance {
            caller: c1,
            have: CounterValue::new(20),
            need: RoomStake::new(25),
        })
    );
    assert_eq!(counter.state.app().value(c1), CounterValue::new(20));

    let open_1 = OpenRoom {
        room: RoomId::new(1),
        participants: BTreeSet::from([c1, c2]),
        stake: RoomStake::new(5),
        seed: RoomSeed::new(11),
        rules_version: RoomRulesVersion::new(1),
        deadline: time(100),
    };
    assert_eq!(
        counter.apply(4, c1, CounterCommand::OpenRoom(open_1.clone())),
        Ok(CounterAnswer::RoomOpened(open_1))
    );
    assert_eq!(counter.state.app().value(c1), CounterValue::new(15));
    assert_eq!(counter.state.app().value(c2), CounterValue::new(15));

    let settle_1 = SettleRoom {
        room: RoomId::new(1),
        payouts: BTreeMap::from([(c1, RoomPayout::new(8)), (c2, RoomPayout::new(2))]),
    };
    assert_eq!(
        counter.apply(10, c1, CounterCommand::SettleRoom(settle_1.clone())),
        Ok(CounterAnswer::RoomSettled(RoomId::new(1)))
    );
    assert_eq!(counter.state.app().value(c1), CounterValue::new(23));
    assert_eq!(counter.state.app().value(c2), CounterValue::new(17));
    assert_eq!(
        counter.apply(11, c2, CounterCommand::SettleRoom(settle_1)),
        Ok(CounterAnswer::RoomSettled(RoomId::new(1)))
    );
    assert_eq!(counter.state.app().value(c1), CounterValue::new(23));
    assert_eq!(counter.state.app().value(c2), CounterValue::new(17));
}

#[test]
fn counter_rooms_refund_in_due_order_across_split_windows_and_refuse_late_results() {
    let c1 = CallerId::from(1);
    let c2 = CallerId::from(2);
    let mut counter = SubmittingCounter::default();

    let _ = counter.apply(1, c1, CounterCommand::Add(CounterDelta::new(20)));
    let _ = counter.apply(2, c2, CounterCommand::Add(CounterDelta::new(20)));

    let open_2 = OpenRoom {
        room: RoomId::new(2),
        participants: BTreeSet::from([c1, c2]),
        stake: RoomStake::new(4),
        seed: RoomSeed::new(22),
        rules_version: RoomRulesVersion::new(1),
        deadline: time(60),
    };
    let open_3 = OpenRoom {
        room: RoomId::new(3),
        participants: BTreeSet::from([c1, c2]),
        stake: RoomStake::new(3),
        seed: RoomSeed::new(33),
        rules_version: RoomRulesVersion::new(1),
        deadline: time(40),
    };
    assert!(matches!(
        counter.apply(12, c1, CounterCommand::OpenRoom(open_2)),
        Ok(CounterAnswer::RoomOpened(_))
    ));
    assert!(matches!(
        counter.apply(13, c1, CounterCommand::OpenRoom(open_3)),
        Ok(CounterAnswer::RoomOpened(_))
    ));
    assert_eq!(counter.state.app().value(c1), CounterValue::new(13));
    assert_eq!(counter.state.app().value(c2), CounterValue::new(13));

    let mut split_live = pepa_runtime::Live::from_envelope(counter.state.clone());
    let _ = split_live.settled(time(50));
    let split_copy = split_live.settled(time(70)).clone();

    let mut direct_live = pepa_runtime::Live::from_envelope(counter.state.clone());
    let direct_copy = direct_live.settled(time(70)).clone();

    assert_eq!(split_copy, direct_copy);
    assert_eq!(direct_copy.app().value(c1), CounterValue::new(20));
    assert_eq!(direct_copy.app().value(c2), CounterValue::new(20));
    assert_eq!(
        direct_copy.app().room(RoomId::new(2)),
        Some(&RoomRecord::Refunded)
    );
    assert_eq!(
        direct_copy.app().room(RoomId::new(3)),
        Some(&RoomRecord::Refunded)
    );

    let late = SettleRoom {
        room: RoomId::new(3),
        payouts: BTreeMap::from([(c1, RoomPayout::new(6))]),
    };
    assert_eq!(
        counter.apply(75, c1, CounterCommand::SettleRoom(late)),
        Ok(CounterAnswer::RoomClosed(RoomId::new(3)))
    );
    assert_eq!(counter.state.app().value(c1), CounterValue::new(20));
    assert_eq!(counter.state.app().value(c2), CounterValue::new(20));
}

#[test]
fn model_carries_active_rooms_across_log_and_snapshot_handoffs_resumes_and_wipes_on_crash() {
    use pepa_lifecycle::{FollowStage, InputKind, LifecycleState};

    for handover in [Handover::Log, Handover::Snapshot] {
        let mut model = Model::new();
        model.settle();
        let old = model.main.expect("running main");

        // Advance until `Write` opens an active room (`n % 9 == 0`) and ticks it.
        while model.processes[&old].active_rooms.is_empty() {
            model.variation = Variation::from(0b1000);
            model.act(Action::Write(old));
        }
        model.variation = Variation::from(0b1000);
        model.act(Action::Write(old));
        let mut expected_rooms = model.processes[&old].active_rooms.clone();
        assert!(!expected_rooms.is_empty());
        assert!(
            expected_rooms
                .values()
                .all(|&tick| tick >= RoomTicks::new(2))
        );

        // Step the successor through `Prepare` with `handover` before `settle()`
        // resets `model.variation` to `Variation::from(0)` (`Handover::Snapshot`).
        model.act(Action::Reload);
        let new_pid = Pid(1);
        model.act(Action::Complete(new_pid)); // LoadConfig
        model.variation.handover = handover;
        model.act(Action::Complete(new_pid)); // Prepare
        match handover {
            Handover::Log => {
                assert!(matches!(
                    model.processes[&new_pid].state(),
                    LifecycleState::Following { .. }
                ));
                // Drive follower catch-up and fingerprint verification to `ReadyToSwitch`,
                // then open a second room in `(followed..=at]` right before `StopSimulation`.
                while !matches!(
                    model.processes[&new_pid].state(),
                    LifecycleState::Following {
                        stage: FollowStage::ReadyToSwitch,
                        ..
                    }
                ) {
                    if model.processes[&new_pid].op.is_some() {
                        model.act(Action::Complete(new_pid));
                    } else if !model.processes[&old].from_successor.is_empty() {
                        model.act(Action::FromSuccessor(old));
                    } else if model.processes[&old].writing.is_some() {
                        model.act(Action::CompleteSnapshot(old));
                    } else if !model.processes[&new_pid].from_predecessor.is_empty() {
                        model.act(Action::FromPredecessor(new_pid));
                    } else {
                        panic!("follower stalled before ReadyToSwitch");
                    }
                }
                let initial_count = model.processes[&old].active_rooms.len();
                while model.processes[&old].active_rooms.len() <= initial_count {
                    model.variation = Variation::from(0b1000);
                    model.act(Action::Write(old));
                }
                expected_rooms = model.processes[&old].active_rooms.clone();
                assert!(expected_rooms.len() >= 2);
            }
            Handover::Snapshot => {
                assert!(matches!(
                    model.processes[&new_pid].state(),
                    LifecycleState::Standby { .. }
                ));
            }
        }
        model.settle();
        let successor = model.main.expect("successor main");
        assert_eq!(successor, new_pid);
        assert_eq!(model.processes[&successor].active_rooms, expected_rooms);
        let expected_input = match handover {
            Handover::Log => InputKind::PredecessorSwitchAt,
            Handover::Snapshot => InputKind::PredecessorSnapshotAt,
        };
        assert!(
            model.edges.iter().any(|t| t.input == expected_input),
            "expected {expected_input:?} edge for {handover:?}"
        );
    }

    // Aborted handoff where successor breaks link after predecessor drained:
    // predecessor resumes and unpauses its in-memory rooms intact.
    let mut model = Model::new();
    model.settle();
    let old = model.main.expect("running main");
    while model.processes[&old].active_rooms.is_empty() {
        model.variation = Variation::from(0b1000);
        model.act(Action::Write(old));
    }
    let before_resume = model.processes[&old].active_rooms.clone();
    model.variation.handover = Handover::Snapshot;
    model.act(Action::Reload);
    let new_pid = Pid(1);
    model.act(Action::Complete(new_pid)); // LoadConfig
    model.act(Action::Complete(new_pid)); // Prepare -> Ready
    model.act(Action::FromSuccessor(old)); // Draining
    model.act(Action::Complete(old)); // StopSimulation (pauses rooms)
    model.act(Action::BreakLink(new_pid)); // Successor disappears
    model.settle();
    assert_eq!(model.main, Some(old));
    assert_eq!(model.processes[&old].active_rooms, before_resume);

    // Crash (`SIGKILL`) wipes active in-memory rooms on cold start.
    model.act(Action::Crash(old));
    model.settle();
    let restarted = model.main.expect("restarted main");
    assert_ne!(restarted, old);
    assert_eq!(model.processes[&restarted].active_rooms, BTreeMap::new());
}
