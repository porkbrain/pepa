use pepa_lifecycle::LifecycleState;
use pepa_store::{FactNumber, SchemaVersion};

use super::{NEW, OLD, SUCCESSOR_RESTORED, Start, play};
use crate::simulation::{Action, InstalledBuild, Model, Pid};

const EXTRA_MIGRATION: &str = "CREATE TABLE extra_notes (id INTEGER PRIMARY KEY);";

#[test]
fn fold_after_an_intruder_answers_epoch_lost_without_moving_the_inbox() {
    let actions = [
        Action::Intruder,
        Action::IntruderWrite,
        Action::Complete(OLD),
        Action::Complete(OLD),
        Action::Complete(OLD),
        Action::Complete(OLD),
        Action::DeliverTakeoverReply(OLD),
        Action::Fold(OLD),
        Action::Intruder,
        Action::IntruderWrite,
        Action::Fold(OLD),
    ];
    let mut model = play(Start::Booting, actions);
    assert_eq!(model.folded, FactNumber::new(1));
    assert!(matches!(
        model.processes[&OLD].state(),
        LifecycleState::Running(_)
    ));
    model.settle();
    model.check_settled();
}

#[test]
fn a_successor_fenced_before_its_mainpid_still_sends_it() {
    let extra = [
        Action::Intruder,
        Action::DeliverTakeoverReply(NEW),
        Action::Complete(NEW),
    ];
    let mut model = play(Start::ResumePending, extra);
    assert_eq!(model.main, Some(NEW));
    let owner = model.processes[&NEW].state().writer_epoch();
    assert!(
        owner.is_some_and(|epoch| epoch < model.reference.epoch),
        "{owner:?}"
    );
    model.settle();
    model.check_settled();
    assert!(
        !model.processes.contains_key(&NEW),
        "the fenced successor survived"
    );
}

#[test]
fn a_failed_handoff_to_a_build_with_an_extra_migration_lets_the_old_build_cold_start() {
    let mut model = Model::new();
    model.settle();
    model.act(Action::Write(OLD));
    assert_eq!(model.persisted_schema(), pepa_store::schema());

    model.install(InstalledBuild::ExtraMigration(EXTRA_MIGRATION));
    for action in [Action::Reload, Action::Complete(NEW), Action::Complete(NEW)] {
        model.act(action);
    }
    assert!(matches!(
        model.processes[&NEW].state(),
        LifecycleState::Standby { .. }
    ));
    assert_eq!(model.persisted_schema(), pepa_store::schema());

    // Fail the successor in Standby, put the old binary back as a service's install
    // does, then cold-start the old build from the store on disk.
    model.act(Action::FireTimer(NEW));
    assert!(!model.processes.contains_key(&NEW));
    assert_eq!(model.persisted_schema(), pepa_store::schema());
    model.install(InstalledBuild::Current);
    model.settle();

    let restarted = Pid(2);
    model.act(Action::Crash(OLD));
    assert_eq!(model.main, Some(restarted));
    model.settle();
    model.check_settled();
    assert_eq!(model.main, Some(restarted));
    model.act(Action::Write(restarted));
    assert_eq!(model.persisted_schema(), pepa_store::schema());
}

#[test]
fn a_handoff_with_an_extra_migration_migrates_at_takeover_and_fences_the_old_build() {
    let mut model = Model::new();
    model.settle();
    model.act(Action::Write(OLD));

    model.install(InstalledBuild::ExtraMigration(EXTRA_MIGRATION));
    for &action in SUCCESSOR_RESTORED {
        model.act(action);
    }
    assert!(matches!(
        model.processes[&NEW].state(),
        LifecycleState::TakingOver { .. }
    ));
    assert_eq!(
        model.persisted_schema(),
        pepa_store::schema(),
        "restoring before takeover must not migrate the store"
    );

    model.act(Action::Complete(NEW));
    let migrated = SchemaVersion::new(pepa_store::schema().get() + 1);
    assert_eq!(model.persisted_schema(), migrated);

    model.settle();
    model.check_settled();
    assert_eq!(model.main, Some(NEW));
    model.act(Action::Write(NEW));
    model.act(Action::SnapshotDue(NEW));
    model.act(Action::CompleteSnapshot(NEW));

    // Once takeover committed the migration, an old binary cannot prepare it.
    model.install(InstalledBuild::Current);
    let old_cold_start = Pid(2);
    model.act(Action::Crash(NEW));
    assert_eq!(model.main, Some(old_cold_start));
    model.act(Action::Complete(old_cold_start));
    assert!(matches!(
        model.processes[&old_cold_start].state(),
        LifecycleState::Preparing { .. }
    ));
    model.act(Action::Complete(old_cold_start));
    assert_eq!(
        model.main, None,
        "old build must fail Prepare with UnknownSchema and not restart once migrated"
    );
}

#[test]
fn a_snapshot_handoff_aborts_when_an_intruder_appends_past_the_snapshot() {
    let actions = [
        Action::Reload,
        Action::Complete(NEW),
        Action::Complete(NEW),
        Action::FromSuccessor(OLD),
        Action::Complete(OLD),
        Action::CompleteSnapshot(OLD),
        Action::FromPredecessor(NEW),
        Action::Intruder,
        Action::IntruderWrite,
        Action::Complete(NEW),
    ];
    let mut model = play(Start::Running, actions);
    assert!(
        !model.processes.contains_key(&NEW),
        "successor must abort on inconsistent handoff when log advances past snapshot"
    );
    model.settle();
    model.check_settled();
}
