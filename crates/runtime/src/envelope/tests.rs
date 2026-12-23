use std::borrow::Cow;
use std::collections::BTreeMap;
use std::time::Duration;

use pepa_lifecycle::Seq;
use pepa_primitives::{CallerId, ChangeSeq, Freeze, Timestamp};
use pepa_store::{LogEntry, Origin};
use serde::{Deserialize, Serialize};

use crate::conf::{KEY_AHEAD, KEY_EXPIRY, MAX_RECENT_PER_CALLER, REMEMBERED};
use crate::test_support::{at, key, numbered, ticks_due};
use crate::{
    App, Envelope, EnvelopeError, Facts, Rejection, SettleWindow, Settling, SnapshotVersion,
    Submission, decode_body, encode, encode_into,
};

const MS: Duration = Duration::from_millis(1);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum TestCommand {
    Add { by: i64, label: String },
    Ping,
    Seen,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum TestChange {
    Frozen,
    Unfrozen,
    Note(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct TestFact {
    at: Timestamp,
    kind: String,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
enum TestSnapshotError {
    #[error("unsupported snapshot version {0}")]
    UnsupportedVersion(SnapshotVersion),
    #[error("wrong instance {got}, expected {expected}")]
    WrongInstance { got: String, expected: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct TestApp {
    instance: String,
    totals: BTreeMap<CallerId, i64>,
    seen: BTreeMap<CallerId, Timestamp>,
    ticks: u64,
    freeze_transitions: Vec<(Timestamp, Freeze)>,
    #[serde(skip)]
    last_settling: Option<Settling>,
    #[serde(skip)]
    decoded_clock: Option<Timestamp>,
}

impl Default for TestApp {
    fn default() -> Self {
        Self::new("alpha")
    }
}

impl TestApp {
    fn new(instance: &str) -> Self {
        Self {
            instance: instance.to_owned(),
            totals: BTreeMap::new(),
            seen: BTreeMap::new(),
            ticks: 0,
            freeze_transitions: Vec::new(),
            last_settling: None,
            decoded_clock: None,
        }
    }
}

impl App for TestApp {
    type Command = TestCommand;
    type Answer = String;
    type Change = TestChange;
    type ChangeNote = Option<String>;
    type Fact = TestFact;
    type SnapshotError = TestSnapshotError;

    const SNAPSHOT_VERSION: SnapshotVersion = SnapshotVersion::new(1);

    fn apply(
        &mut self,
        at: Timestamp,
        caller: CallerId,
        command: &Self::Command,
        facts: &mut Facts<'_, Self>,
    ) -> Self::Answer {
        match command {
            TestCommand::Add { by, label } => {
                let total = self.totals.entry(caller).or_insert(0);
                *total += *by;
                facts.report(
                    caller,
                    &TestFact {
                        at,
                        kind: format!("add:{label}:{total}"),
                    },
                );
                format!("{label}={total}")
            }
            TestCommand::Ping => "pong".to_owned(),
            TestCommand::Seen => {
                self.seen.insert(caller, at);
                "seen".to_owned()
            }
        }
    }

    fn apply_change(
        &mut self,
        _at: Timestamp,
        change: &Self::Change,
        _facts: &mut Facts<'_, Self>,
    ) -> Self::ChangeNote {
        match change {
            TestChange::Frozen | TestChange::Unfrozen => None,
            TestChange::Note(note) => Some(note.clone()),
        }
    }

    fn encode_fact(fact: &Self::Fact) -> Vec<u8> {
        encode(fact)
    }

    fn encode_snapshot(&self, out: Vec<u8>) -> Vec<u8> {
        encode_into(self, out)
    }

    fn check_snapshot_version(version: SnapshotVersion) -> Result<(), Self::SnapshotError> {
        if version == Self::SNAPSHOT_VERSION {
            Ok(())
        } else {
            Err(TestSnapshotError::UnsupportedVersion(version))
        }
    }

    fn decode_snapshot(
        _version: SnapshotVersion,
        body: &[u8],
        clock: Timestamp,
    ) -> Result<Self, EnvelopeError<Self::SnapshotError>> {
        let mut app: Self = decode_body(body)?;
        app.decoded_clock = Some(clock);
        Ok(app)
    }

    fn check_restored(&self, restored: &Self) -> Result<(), Self::SnapshotError> {
        if restored.instance == self.instance {
            Ok(())
        } else {
            Err(TestSnapshotError::WrongInstance {
                got: restored.instance.clone(),
                expected: self.instance.clone(),
            })
        }
    }

    fn waits_out_a_freeze(command: &Self::Command) -> bool {
        !matches!(command, TestCommand::Ping | TestCommand::Seen)
    }

    fn remember_command(command: &Self::Command) -> bool {
        !matches!(command, TestCommand::Seen)
    }

    fn freeze_of(change: &Self::Change) -> Option<Freeze> {
        match change {
            TestChange::Frozen => Some(Freeze::Frozen),
            TestChange::Unfrozen => Some(Freeze::Unfrozen),
            TestChange::Note(_) => None,
        }
    }

    fn on_freeze(&mut self, at: Timestamp, freeze: Freeze, facts: &mut Facts<'_, Self>) {
        self.freeze_transitions.push((at, freeze));
        facts.report(
            CallerId::from(0),
            &TestFact {
                at,
                kind: format!("freeze:{freeze:?}"),
            },
        );
    }

    fn on_connected(&self, at: Timestamp, caller: CallerId) -> Option<Self::Command> {
        let should_log = self
            .seen
            .get(&caller)
            .is_none_or(|&prev| at >= prev.saturating_add(Duration::from_hours(1)));
        should_log.then_some(TestCommand::Seen)
    }

    fn settles_by(&self, window: SettleWindow) -> bool {
        ticks_due(window).next().is_some()
    }

    fn settle(&mut self, window: SettleWindow, settling: Settling, facts: &mut Facts<'_, Self>) {
        self.last_settling = Some(settling);
        for due in ticks_due(window) {
            self.ticks += 1;
            facts.report(
                CallerId::from(0),
                &TestFact {
                    at: due,
                    kind: format!("tick:{}", self.ticks),
                },
            );
        }
    }
}

fn add(by: i64, label: &str) -> TestCommand {
    TestCommand::Add {
        by,
        label: label.to_owned(),
    }
}

fn submit(
    caller: u32,
    created: Timestamp,
    salt: u64,
    command: TestCommand,
) -> Submission<TestCommand> {
    Submission {
        caller: CallerId::from(caller),
        key: key(created, salt),
        command,
    }
}

#[test]
fn retry_returns_cloned_answer_without_reapplying_or_logging() {
    let mut env = Envelope::<TestApp>::default();
    let first = submit(1, at(0), 1, add(3, "a"));
    let second = submit(1, at(0), 2, add(5, "b"));

    let batch = env.apply_batch(at(0), &[first.clone(), second, first]);
    assert_eq!(
        batch.replies,
        vec![Ok("a=3".into()), Ok("b=8".into()), Ok("a=3".into())]
    );
    assert_eq!(batch.entries.len(), 2);
    assert_eq!(env.applied(), Seq::new(2));
    assert_eq!(env.app().totals.get(&CallerId::from(1)), Some(&8));
    assert_eq!(batch.entries[0].facts.len(), 1);
    assert_eq!(batch.entries[1].facts.len(), 1);
    assert_eq!(env.pending_facts(), []);
}

#[test]
fn expiry_ahead_remembered_and_per_caller_cap_match_window() {
    let mut env = Envelope::<TestApp>::default();
    let now = at(10);
    let batch = env.apply_batch(
        now,
        &[
            submit(1, now.saturating_sub(KEY_EXPIRY + MS), 1, TestCommand::Ping),
            submit(2, now.saturating_sub(KEY_EXPIRY), 2, TestCommand::Ping),
            submit(3, now.saturating_add(KEY_AHEAD), 3, TestCommand::Ping),
            submit(4, now.saturating_add(KEY_AHEAD + MS), 4, TestCommand::Ping),
        ],
    );
    assert_eq!(
        batch.replies,
        vec![
            Err(Rejection::Expired),
            Ok("pong".into()),
            Ok("pong".into()),
            Err(Rejection::Expired),
        ]
    );
    assert_eq!(batch.entries.len(), 2);

    // Fill caller 9 up to MAX_RECENT_PER_CALLER.
    let cap = MAX_RECENT_PER_CALLER.get();
    let fill: Vec<_> = (0..cap)
        .map(|i| submit(9, now, i as u64, TestCommand::Ping))
        .collect();
    let filled = env.apply_batch(now, &fill);
    assert_eq!(filled.entries.len(), cap);

    let extra = submit(9, now, cap as u64, TestCommand::Ping);
    assert_eq!(
        env.apply_batch(now, std::slice::from_ref(&extra)).replies,
        vec![Err(Rejection::TooFast)]
    );

    // At the exact REMEMBERED boundary with no intervening entries, caller 9 is still capped.
    let at_edge = now.saturating_add(REMEMBERED);
    let edge_cmd = submit(9, at_edge, cap as u64 + 1, TestCommand::Ping);
    assert_eq!(
        env.apply_batch(at_edge, &[edge_cmd]).replies,
        vec![Err(Rejection::TooFast)]
    );

    // Past REMEMBERED in an idle service, caller 9 unblocks and forgets the old keys;
    // only caller 3's key (created at `now + KEY_AHEAD`) and caller 9's new key remain.
    let past_edge = at_edge.saturating_add(MS);
    let unblocked = submit(9, past_edge, cap as u64 + 2, TestCommand::Ping);
    let result = env.apply_batch(past_edge, &[unblocked]);
    assert_eq!(result.replies, vec![Ok("pong".into())]);
    assert_eq!(env.recent().len(), 2);
}

#[test]
fn freeze_refuses_waiting_commands_allows_exempt_and_triggers_on_freeze_only_on_flips() {
    let mut env = Envelope::<TestApp>::default();
    let _ = env.apply_batch(at(0), &[submit(1, at(0), 1, TestCommand::Ping)]);

    // Freeze at at(20): settles 2 unfrozen ticks BEFORE freezing, then fires on_freeze once.
    let applied = env.apply_changes(
        at(20),
        &[
            numbered(1, TestChange::Frozen),
            // Duplicate freeze does not fire on_freeze a second time.
            numbered(2, TestChange::Frozen),
        ],
    );
    assert_eq!(applied.entries.len(), 2);
    assert_eq!(env.freeze(), Freeze::Frozen);
    assert_eq!(env.app().ticks, 2);
    assert_eq!(env.app().freeze_transitions, vec![(at(20), Freeze::Frozen)]);
    // Entry 1 holds both ticks' facts and the freeze transition fact.
    assert_eq!(applied.entries[0].facts.len(), 3);
    assert_eq!(applied.entries[1].facts, [] as [pepa_store::Fact; 0]);

    // While frozen, Add is refused with Frozen, Ping is allowed, and no ticks accrue.
    let during_freeze = env.apply_batch(
        at(40),
        &[
            submit(1, at(40), 2, add(1, "x")),
            submit(1, at(40), 3, TestCommand::Ping),
        ],
    );
    assert_eq!(
        during_freeze.replies,
        vec![Err(Rejection::Frozen), Ok("pong".into())]
    );
    assert_eq!(during_freeze.entries.len(), 1);
    assert_eq!(env.app().ticks, 2);

    // Already-applied change seqs are skipped; unfreezing flips back.
    let resumed = env.apply_changes(
        at(60),
        &[
            numbered(2, TestChange::Note("old".into())),
            numbered(3, TestChange::Unfrozen),
            numbered(4, TestChange::Note("hello".into())),
        ],
    );
    assert_eq!(resumed.entries.len(), 2);
    assert_eq!(resumed.notes, vec![None, Some("hello".into())]);
    assert_eq!(env.freeze(), Freeze::Unfrozen);
    assert_eq!(env.last_change(), ChangeSeq::new(4).expect("non-zero"));
    // Still 2 ticks: settling to at(60) ran under Freeze::Frozen.
    assert_eq!(env.app().ticks, 2);
    assert_eq!(
        env.app().freeze_transitions,
        vec![(at(20), Freeze::Frozen), (at(60), Freeze::Unfrozen)]
    );
}

#[test]
fn connected_logs_when_the_app_asks_and_never_fills_recent_commands() {
    let near_epoch = Timestamp::since_unix_epoch(Duration::from_secs(1));
    let caller = CallerId::from(7);
    let mut env = Envelope::<TestApp>::default();
    assert!(env.connected(near_epoch, caller).is_some());
    assert_eq!(env.applied(), Seq::new(1));
    // Within REMEMBERED of Timestamp::MIN nothing is forgotten, so `recent`
    // is empty only because nothing was remembered.
    assert!(env.recent().is_empty());
    assert_eq!(env.app().seen.get(&caller), Some(&near_epoch));

    // Within one hour, app returns None and nothing logs.
    let half_an_hour_later = near_epoch.saturating_add(Duration::from_mins(30));
    assert!(env.connected(half_an_hour_later, caller).is_none());
    assert_eq!(env.applied(), Seq::new(1));

    // After one hour, logs again.
    let an_hour_later = near_epoch.saturating_add(Duration::from_hours(1));
    assert!(env.connected(an_hour_later, caller).is_some());
    assert_eq!(env.applied(), Seq::new(2));

    // Even if an app clears `seen` and logs two connections for the same caller
    // at the same timestamp, their synthetic keys differ by `Seq` and both
    // append cleanly to `Store`.
    env.app_mut().seen.clear();
    let first_same_ms = env.connected(an_hour_later, caller).expect("first");
    env.app_mut().seen.clear();
    let second_same_ms = env.connected(an_hour_later, caller).expect("second");
    assert_ne!(first_same_ms.origin, second_same_ms.origin);
    let dir = tempfile::TempDir::new().expect("temp dir");
    let mut store = pepa_store::Store::open(
        &dir.path().join("service.sqlite"),
        pepa_store::WalCheckpoints::Sqlite,
        pepa_store::AppTables::NONE,
    )
    .expect("open");
    assert_eq!(
        crate::append(
            &mut store,
            pepa_lifecycle::Epoch::ZERO,
            &[first_same_ms, second_same_ms]
        ),
        Ok(Seq::new(2))
    );
}

#[test]
fn a_retry_after_the_clock_steps_back_expires_also_after_a_restart() {
    let dir = tempfile::TempDir::new().expect("temp dir");
    let mut store = pepa_store::Store::open(
        &dir.path().join("service.sqlite"),
        pepa_store::WalCheckpoints::Sqlite,
        pepa_store::AppTables::NONE,
    )
    .expect("open");
    let mut state = Envelope::<TestApp>::default();
    let genesis = state.snapshot();
    store
        .write_snapshot(pepa_store::WriteSnapshotArgs {
            epoch: pepa_lifecycle::Epoch::ZERO,
            at: genesis.at,
            data: &genesis.data,
            taken_at: Timestamp::MIN,
            keep_log_from: Timestamp::MIN,
        })
        .expect("genesis");

    let t0 = at(0);
    let first = submit(1, t0, 1, add(1, "a"));
    let forgotten = t0.saturating_add(REMEMBERED + Duration::from_mins(1));
    for (now, sub) in [
        (t0, first.clone()),
        (forgotten, submit(1, forgotten, 2, add(1, "b"))),
    ] {
        let batch = state.apply_batch(now, &[sub]);
        crate::append(&mut store, pepa_lifecycle::Epoch::ZERO, &batch.entries).expect("append");
    }
    let stepped_back = t0.saturating_add(Duration::from_mins(3));
    let retry = state.apply_batch(stepped_back, std::slice::from_ref(&first));
    assert_eq!(retry.replies, [Err(Rejection::Expired)]);
    assert_eq!(retry.entries, [] as [LogEntry; 0]);

    let mut restarted = Envelope::<TestApp>::default();
    let pepa_lifecycle::Input::Restored(restored) =
        crate::restore(&store, None, |snapshot, data, tail| {
            restarted.restore(snapshot, data, tail)
        })
        .input
    else {
        panic!("the log restores");
    };
    assert_eq!(restored.log_head, Seq::new(2));
    restarted.app_mut().decoded_clock = None;
    restarted.app_mut().last_settling = state.app().last_settling;
    assert_eq!(restarted, state);
    assert_eq!(
        restarted
            .apply_batch(stepped_back, std::slice::from_ref(&first))
            .replies,
        [Err(Rejection::Expired)]
    );
}

#[test]
fn a_submitted_command_the_app_does_not_remember_never_fills_recent_commands() {
    let mut env = Envelope::<TestApp>::default();
    let batch = env.apply_batch(at(0), &[submit(7, at(0), 1, TestCommand::Seen)]);
    assert_eq!(batch.replies, vec![Ok("seen".into())]);
    assert!(env.recent().is_empty());
}

#[test]
fn snapshot_restore_checks_version_instance_seq_and_replays_tail() {
    let mut env = Envelope::<TestApp>::default();
    let batch1 = env.apply_batch(at(0), &[submit(1, at(0), 1, add(4, "first"))]);
    let snap = env.snapshot();
    assert_eq!(snap.at, Seq::new(1));

    let batch2 = env.apply_batch(at(10), &[submit(1, at(10), 2, add(6, "second"))]);
    let changes = env.apply_changes(at(20), &[numbered(1, TestChange::Frozen)]);
    let mut tail = Vec::new();
    tail.extend(batch2.entries);
    tail.extend(changes.entries);

    let mut restored = Envelope::<TestApp>::default();
    let freeze = restored
        .restore(snap.at, &snap.data, &tail)
        .expect("restore succeeds");
    assert_eq!(freeze, Freeze::Frozen);
    assert_eq!(restored.app().decoded_clock, Some(at(0)));
    assert_eq!(restored.applied(), env.applied());
    assert_eq!(restored.clock(), env.clock());
    assert_eq!(restored.recent(), env.recent());
    assert_eq!(restored.app().totals, env.app().totals);
    assert_eq!(restored.app().ticks, env.app().ticks);
    assert_eq!(restored.pending_facts(), []);

    // Wrong instance fails check_restored.
    let mut other = Envelope::new(TestApp::new("beta"));
    assert!(matches!(
        other.restore(snap.at, &snap.data, &[]),
        Err(EnvelopeError::App(TestSnapshotError::WrongInstance { .. }))
    ));

    // Wrong snapshot seq fails Mislabelled.
    let mut mislabelled = Envelope::<TestApp>::default();
    assert!(matches!(
        mislabelled.restore(Seq::new(9), &snap.data, &[]),
        Err(EnvelopeError::Mislabelled { .. })
    ));

    // Wrong snapshot version fails check_snapshot_version before decoding.
    let bad_version = encode(&SnapshotVersion::new(99));
    assert!(matches!(
        Envelope::<TestApp>::decode(&bad_version),
        Err(EnvelopeError::App(TestSnapshotError::UnsupportedVersion(v))) if v == SnapshotVersion::new(99)
    ));

    // Corrupted result in tail fails Diverged.
    let mut tampered = batch1.entries[0].clone();
    tampered.result = encode(&"wrong".to_owned());
    let genesis = Envelope::<TestApp>::default().snapshot();
    let mut diverged = Envelope::<TestApp>::default();
    assert!(matches!(
        diverged.restore(genesis.at, &genesis.data, &[tampered]),
        Err(EnvelopeError::Diverged(seq)) if seq == Seq::new(1)
    ));
}

#[test]
fn retries_succeed_while_frozen_within_remembered_and_at_caller_cap() {
    let mut env = Envelope::<TestApp>::default();
    let first = submit(1, at(0), 1, add(3, "a"));
    let applied = env.apply_batch(at(0), std::slice::from_ref(&first));
    assert_eq!(applied.replies, vec![Ok("a=3".into())]);

    // Freeze: retry of a freezing command still returns its stored answer.
    let _ = env.apply_changes(at(1), &[numbered(1, TestChange::Frozen)]);
    let frozen_retry = env.apply_batch(at(2), std::slice::from_ref(&first));
    assert_eq!(frozen_retry.replies, vec![Ok("a=3".into())]);
    assert_eq!(frozen_retry.entries, [] as [LogEntry; 0]);

    // Unfreeze; past KEY_EXPIRY but within REMEMBERED, retry still returns stored answer.
    let _ = env.apply_changes(at(3), &[numbered(2, TestChange::Unfrozen)]);
    let between = at(0).saturating_add(KEY_EXPIRY + MS);
    let late_retry = env.apply_batch(between, std::slice::from_ref(&first));
    assert_eq!(late_retry.replies, vec![Ok("a=3".into())]);
    assert_eq!(late_retry.entries, [] as [LogEntry; 0]);

    // Snapshot & restore preserve RecentCommands, which then forgets past REMEMBERED.
    let snap = env.snapshot();
    let mut restored = Envelope::<TestApp>::default();
    let _ = restored.restore(snap.at, &snap.data, &[]).expect("restore");
    assert_eq!(
        restored
            .apply_batch(between, std::slice::from_ref(&first))
            .replies,
        vec![Ok("a=3".into())]
    );
    let past_remembered = at(0).saturating_add(REMEMBERED + MS);
    let _ = restored.apply_batch(
        past_remembered,
        &[submit(2, past_remembered, 10, TestCommand::Ping)],
    );
    assert_eq!(
        restored
            .apply_batch(past_remembered, std::slice::from_ref(&first))
            .replies,
        vec![Err(Rejection::Expired)]
    );

    // At MAX_RECENT_PER_CALLER, new keys get TooFast while retries still get Ok.
    let cap = MAX_RECENT_PER_CALLER.get();
    let fill: Vec<_> = (0..cap)
        .map(|i| submit(5, past_remembered, i as u64, TestCommand::Ping))
        .collect();
    let _ = restored.apply_batch(past_remembered, &fill);
    let capped = restored.apply_batch(
        past_remembered,
        &[
            submit(5, past_remembered, cap as u64 + 1, TestCommand::Ping),
            fill[0].clone(),
        ],
    );
    assert_eq!(
        capped.replies,
        vec![Err(Rejection::TooFast), Ok("pong".into())]
    );
    assert_eq!(capped.entries, [] as [LogEntry; 0]);
}

#[test]
fn stepped_back_clock_clamps_entries_and_noops_leave_envelope_unchanged() {
    let mut env = Envelope::<TestApp>::default();
    let _ = env.apply_batch(at(20), &[submit(1, at(20), 1, TestCommand::Ping)]);
    let before_noop = env.clone();

    // All-rejected batch leaves clock, applied, recent, and app untouched.
    let rejected = env.apply_batch(at(50), &[submit(1, at(0), 2, TestCommand::Ping)]);
    assert_eq!(rejected.replies, vec![Err(Rejection::Expired)]);
    assert_eq!(rejected.entries, [] as [LogEntry; 0]);
    assert_eq!(env, before_noop);

    // Stepped-back clock clamps applied_at to env.clock() across all entry kinds.
    let batch = env.apply_batch(at(10), &[submit(1, at(20), 3, TestCommand::Ping)]);
    assert_eq!(batch.entries[0].applied_at, at(20));

    let change = env.apply_changes(at(10), &[numbered(1, TestChange::Note("hi".into()))]);
    assert_eq!(change.entries[0].applied_at, at(20));

    let before_dup_change = env.clone();
    let dup = env.apply_changes(at(50), &[numbered(1, TestChange::Note("dup".into()))]);
    assert_eq!(dup.entries, [] as [LogEntry; 0]);
    assert_eq!(dup.notes, [] as [Option<String>; 0]);
    assert_eq!(env, before_dup_change);

    let conn = env.connected(at(10), CallerId::from(4)).expect("logged");
    assert_eq!(conn.applied_at, at(20));

    // settled_by behind clock borrows without cloning or moving backwards.
    assert!(matches!(env.settled_by(at(10)), Cow::Borrowed(_)));
}

#[test]
fn decode_errors_report_corrupt_command_result_change_and_snapshot() {
    let decode_entry = |origin, command: &[u8], result: &[u8]| {
        Envelope::<TestApp>::decode_entry(&LogEntry {
            applied_at: at(0),
            origin,
            command: command.to_vec(),
            result: result.to_vec(),
            facts: Vec::new(),
        })
    };
    let by_caller = |salt| Origin::Caller {
        caller: CallerId::from(1),
        key: key(at(0), salt),
    };
    let corrupt = [0xff, 0xff];
    assert!(matches!(
        decode_entry(by_caller(1), &corrupt, &encode(&"pong".to_owned())),
        Err(EnvelopeError::CorruptCommand(_))
    ));
    assert!(matches!(
        decode_entry(by_caller(2), &encode(&TestCommand::Ping), &corrupt),
        Err(EnvelopeError::CorruptResult(_))
    ));
    let change = Origin::Change(ChangeSeq::new(1).expect("small"));
    assert!(matches!(
        decode_entry(change, &corrupt, &[]),
        Err(EnvelopeError::CorruptChange(_))
    ));
    assert!(matches!(
        Envelope::<TestApp>::decode(&[0xff]),
        Err(EnvelopeError::CorruptSnapshot(_))
    ));
}

#[test]
fn replay_returns_facts_and_settled_by_marks_copy_vs_entry() {
    let mut env = Envelope::<TestApp>::default();
    let conn_entry = env.connected(at(0), CallerId::from(1)).expect("connected");
    assert_eq!(env.app().last_settling, Some(Settling::Entry));

    // Nothing due at at(5) -> Cow::Borrowed.
    assert!(matches!(env.settled_by(at(5)), Cow::Borrowed(_)));

    // Due at at(10) -> Cow::Owned with Settling::Copy.
    let copy = env.settled_by(at(10));
    let Cow::Owned(copy) = copy else {
        panic!("expected owned settled copy");
    };
    assert_eq!(copy.app().last_settling, Some(Settling::Copy));
    assert_eq!(copy.app().ticks, 1);

    let batch = env.apply_batch(at(10), &[submit(1, at(10), 1, add(7, "k"))]);
    assert_eq!(env.app().last_settling, Some(Settling::Entry));

    // Replaying both entries from genesis returns the exact facts each entry stored.
    let mut replayed = Envelope::<TestApp>::default();
    let conn_facts = replayed.replay(&conn_entry).expect("replay connected");
    assert_eq!(conn_facts, conn_entry.facts);
    let batch_facts = replayed.replay(&batch.entries[0]).expect("replay batch");
    assert_eq!(batch_facts, batch.entries[0].facts);
    assert_eq!(batch_facts.len(), 2);
    assert_eq!(replayed, env);
}

/// Two commands remembered, then a freeze.
fn stored_example() -> Envelope<TestApp> {
    let mut env = Envelope::<TestApp>::default();
    let commands = [
        submit(1, at(9), 1, add(3, "a")),
        submit(300, at(9), 2, TestCommand::Ping),
    ];
    let _ = env.apply_batch(at(9), &commands);
    let _ = env.apply_changes(at(10), &[numbered(7, TestChange::Frozen)]);
    env
}

#[test]
fn stored_snapshots_keep_their_bytes_and_still_restore() {
    // A deliberate format change needs a new snapshot version or an upgrade path,
    // not a new literal.
    let stored = [
        &b"\x01"[..],                        // snapshot version
        b"\x03",                             // applied
        b"\x01",                             // freeze
        b"\xc0\xef\x95\xc3\xb1\x34",         // clock
        b"\x02",                             // count of remembered answers
        b"\x01",                             // first caller
        b"\x01\xa3\x18\x64\x8d\x60\x70\x00", // key, its time
        b"\x80\x00\x00\x00\x00\x00\x00\x01", // key, its random part
        b"\xe0\x9a\x92\xc3\xb1\x34",         // created
        b"\x03a=3",                          // answer
        b"\xac\x02",                         // second caller
        b"\x01\xa3\x18\x64\x8d\x60\x70\x00", // key, its time
        b"\x80\x00\x00\x00\x00\x00\x00\x02", // key, its random part
        b"\xe0\x9a\x92\xc3\xb1\x34",         // created
        b"\x04pong",                         // answer
        b"\x07",                             // last change
        b"\x05alpha",                        // app: instance
        b"\x01\x01\x06",                     // app: totals
        b"\x00",                             // app: seen
        b"\x01",                             // app: ticks
        b"\x01\xc0\xef\x95\xc3\xb1\x34\x01", // app: freeze transitions
    ]
    .concat();
    let env = stored_example();
    assert_eq!(env.snapshot().data, stored);

    let mut restored = Envelope::<TestApp>::default();
    let _ = restored
        .restore(env.applied(), &stored, &[])
        .expect("restores");
    // The app notes these two for the tests, outside its snapshot.
    let mut expected = env;
    expected.app_mut().last_settling = None;
    expected.app_mut().decoded_clock = Some(at(10));
    assert_eq!(restored, expected);
}

#[test]
fn a_restore_that_fails_leaves_the_envelope_as_it_was() {
    let other = stored_example();
    let good = other.snapshot();
    let version_only = encode(&TestApp::SNAPSHOT_VERSION);
    let unknown_version = [encode(&SnapshotVersion::new(99)), good.data[1..].to_vec()].concat();
    let other_instance = Envelope::new(TestApp::new("beta")).snapshot();
    let undecodable = LogEntry {
        applied_at: at(20),
        origin: Origin::Change(ChangeSeq::new(8).expect("small")),
        command: vec![0xff],
        result: Vec::new(),
        facts: Vec::new(),
    };
    let replayable = LogEntry {
        command: encode(&TestChange::Unfrozen),
        ..undecodable.clone()
    };
    let diverging = LogEntry {
        origin: Origin::Caller {
            caller: CallerId::from(1),
            key: key(at(20), 3),
        },
        command: encode(&TestCommand::Ping),
        result: encode(&"wrong".to_owned()),
        ..undecodable.clone()
    };

    let mut env = Envelope::<TestApp>::default();
    let _ = env.apply_batch(at(5), &[submit(2, at(5), 9, add(1, "kept"))]);
    let before = env.clone();
    let cut_short = &good.data[..good.data.len() - 1];
    let undecodable_tail = [replayable, undecodable];
    for (case, refusal, snapshot, data, tail) in [
        (
            "nothing after the version",
            "corrupt snapshot",
            good.at,
            &version_only[..],
            &[][..],
        ),
        ("cut short", "corrupt snapshot", good.at, cut_short, &[]),
        (
            "unknown version",
            "unsupported snapshot version 99",
            good.at,
            &unknown_version,
            &[],
        ),
        (
            "another instance",
            "wrong instance beta",
            other_instance.at,
            &other_instance.data,
            &[],
        ),
        ("mislabelled", "snapshot at", Seq::new(9), &good.data, &[]),
        (
            "undecodable tail",
            "corrupt change",
            good.at,
            &good.data,
            &undecodable_tail,
        ),
        (
            "diverging tail",
            "replaying entry",
            good.at,
            &good.data,
            &[diverging],
        ),
    ] {
        let error = env.restore(snapshot, data, tail).expect_err(case);
        assert!(error.to_string().starts_with(refusal), "{case}: {error}");
        assert_eq!(env, before, "{case}");
    }
}
