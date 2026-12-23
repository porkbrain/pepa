//! Interleavings random runs seldom reach, each played as written.

use pepa_lifecycle::{Handover, InputKind, StateKind, Transition};

use crate::simulation::{Action, Model, Pid};

/// A scripted history, and the edge it is written for.
#[derive(Debug)]
pub(super) struct ScriptedRun {
    pub(super) edge: Transition,
    pub(super) model: Model,
}

const OLD: Pid = Pid(0);
const NEW: Pid = Pid(1);

/// What a script is played after.
#[derive(Debug, Clone, Copy)]
enum Start {
    /// A cold start, none of its steps done.
    Booting,
    /// A settled cold start, running and accepting commands.
    Running,
    /// [`Start::Running`], its successors catching up from the log.
    RunningFollowing,
    /// [`SUCCESSOR_RESTORED`], then the successor commits its takeover
    /// after the old process timed out waiting and resumed, the old
    /// process's takeover pending and the successor's reply not yet
    /// delivered.
    ResumePending,
    /// [`SUCCESSOR_RESTORED`], then the successor commits its takeover, its
    /// reply not yet delivered.
    SuccessorCommitted,
}

/// From a settled cold start: a handoff whose successor restored and asked
/// for its takeover while the old process awaits it.
const SUCCESSOR_RESTORED: &[Action] = &[
    Action::Reload,
    Action::Complete(NEW),
    Action::Complete(NEW),
    Action::FromSuccessor(OLD),
    Action::Complete(OLD),
    Action::CompleteSnapshot(OLD),
    Action::FromPredecessor(NEW),
    Action::Complete(NEW),
];

/// A stop while the successor tells systemd it is the main process.
const STOP_DURING_MAIN_PID: &[Action] = &[
    Action::DeliverTakeoverReply(NEW),
    Action::Stop,
    Action::Signal(NEW),
    Action::Complete(NEW),
];

const fn edge(from: StateKind, input: InputKind, to: StateKind) -> Transition {
    Transition { from, input, to }
}

const fn exiting(input: InputKind, to: StateKind) -> Transition {
    edge(StateKind::Exiting, input, to)
}

const fn notifying_main_pid(input: InputKind, to: StateKind) -> Transition {
    edge(StateKind::NotifyingMainPid, input, to)
}

const fn persisting(input: InputKind, to: StateKind) -> Transition {
    edge(StateKind::Persisting, input, to)
}

const RESUME_CONFLICT: Transition = edge(
    StateKind::TakingOver,
    InputKind::TakeoverConflict,
    StateKind::Exiting,
);

/// Each script, the edge it is written for and what it is played after.
const SCRIPTS: [(Transition, Start, &[Action]); 21] = [
    (
        edge(
            StateKind::TakingOver,
            InputKind::SuccessorTookOver,
            StateKind::TakingOver,
        ),
        Start::ResumePending,
        &[
            Action::DeliverTakeoverReply(NEW),
            Action::Complete(NEW),
            Action::FromSuccessor(OLD),
            Action::Complete(OLD),
        ],
    ),
    (
        exiting(InputKind::SuccessorTookOver, StateKind::Exiting),
        Start::ResumePending,
        &[
            Action::Complete(OLD),
            Action::DeliverTakeoverReply(OLD),
            Action::DeliverTakeoverReply(NEW),
            Action::Complete(NEW),
            Action::FromSuccessor(OLD),
            Action::Complete(OLD),
        ],
    ),
    (
        exiting(InputKind::SuccessorTookOver, StateKind::Exited),
        Start::ResumePending,
        // The old process lost its resume and closed its connections
        // before the successor's `MAINPID=`, and waits for it.
        &[
            Action::Complete(OLD),
            Action::DeliverTakeoverReply(OLD),
            Action::Complete(OLD),
            Action::DeliverTakeoverReply(NEW),
            Action::Complete(NEW),
            Action::FromSuccessor(OLD),
        ],
    ),
    (
        exiting(InputKind::SuccessorGone, StateKind::Exited),
        Start::ResumePending,
        &[
            Action::DeliverTakeoverReply(NEW),
            Action::Complete(NEW),
            Action::Complete(OLD),
            Action::DeliverTakeoverReply(OLD),
            Action::Complete(OLD),
            Action::BreakLink(NEW),
            Action::FromSuccessor(OLD),
        ],
    ),
    (
        exiting(InputKind::SuccessorGone, StateKind::Exiting),
        Start::ResumePending,
        &[
            Action::DeliverTakeoverReply(NEW),
            Action::Complete(NEW),
            Action::Complete(OLD),
            Action::DeliverTakeoverReply(OLD),
            Action::BreakLink(NEW),
            Action::FromSuccessor(OLD),
        ],
    ),
    (
        edge(
            StateKind::TakingOver,
            InputKind::StepFailed,
            StateKind::Failed,
        ),
        Start::Booting,
        // A stop while a failed takeover's reply waits: the process
        // hears of the failure before SIGTERM, so it exits non-zero.
        &[
            Action::Complete(OLD),
            Action::Complete(OLD),
            Action::Complete(OLD),
            Action::Fail(OLD),
            Action::Stop,
            Action::DeliverTakeoverReply(OLD),
        ],
    ),
    // In the next three, a stop finds the old process resuming after it
    // heard, or with queued, that its successor is gone. Its takeover
    // conflicts before SIGTERM, so it exits non-zero.
    (
        RESUME_CONFLICT,
        Start::ResumePending,
        &[
            Action::BreakLink(NEW),
            Action::FromSuccessor(OLD),
            Action::Complete(OLD),
            Action::Stop,
            Action::DeliverTakeoverReply(OLD),
        ],
    ),
    (
        RESUME_CONFLICT,
        Start::ResumePending,
        &[
            Action::BreakLink(NEW),
            Action::FromSuccessor(OLD),
            Action::Stop,
            Action::Complete(OLD),
            Action::DeliverTakeoverReply(OLD),
        ],
    ),
    (
        edge(
            StateKind::AwaitingSuccessor,
            InputKind::SuccessorGone,
            StateKind::TakingOver,
        ),
        Start::SuccessorCommitted,
        &[
            Action::BreakLink(NEW),
            Action::Stop,
            Action::FromSuccessor(OLD),
            Action::Complete(OLD),
            Action::DeliverTakeoverReply(OLD),
        ],
    ),
    (
        notifying_main_pid(InputKind::MainPidUnsent, StateKind::Failed),
        Start::SuccessorCommitted,
        &[Action::DeliverTakeoverReply(NEW), Action::Fail(NEW)],
    ),
    (
        notifying_main_pid(InputKind::Terminate, StateKind::NotifyingMainPid),
        Start::SuccessorCommitted,
        STOP_DURING_MAIN_PID,
    ),
    (
        notifying_main_pid(InputKind::MainPidSent, StateKind::Draining),
        Start::SuccessorCommitted,
        STOP_DURING_MAIN_PID,
    ),
    // Rare periodic-snapshot, stop and fault overlaps while draining or persisting.
    (
        edge(
            StateKind::Draining,
            InputKind::SnapshotFailed,
            StateKind::Draining,
        ),
        Start::Running,
        &[
            Action::SnapshotDue(OLD),
            Action::Terminate(OLD),
            Action::Signal(OLD),
            Action::FailSnapshot(OLD),
        ],
    ),
    (
        edge(
            StateKind::Draining,
            InputKind::Terminate,
            StateKind::Draining,
        ),
        Start::Running,
        &[
            Action::Reload,
            Action::Complete(NEW),
            Action::Complete(NEW),
            Action::FromSuccessor(OLD),
            Action::Terminate(OLD),
            Action::Signal(OLD),
        ],
    ),
    (
        persisting(InputKind::SnapshotWritten, StateKind::Persisting),
        Start::Running,
        &[
            Action::SnapshotDue(OLD),
            Action::Terminate(OLD),
            Action::Signal(OLD),
            Action::Complete(OLD),
            Action::CompleteSnapshot(OLD),
        ],
    ),
    (
        persisting(InputKind::SnapshotFailed, StateKind::Persisting),
        Start::Running,
        &[
            Action::SnapshotDue(OLD),
            Action::Terminate(OLD),
            Action::Signal(OLD),
            Action::Complete(OLD),
            Action::FailSnapshot(OLD),
        ],
    ),
    (
        persisting(InputKind::SnapshotFailed, StateKind::AwaitingSuccessor),
        Start::RunningFollowing,
        // The switch waits for the periodic snapshot, whose failure then
        // sends it.
        &[
            Action::Reload,
            Action::Complete(NEW),
            Action::Complete(NEW),
            Action::Complete(NEW),
            Action::FromSuccessor(OLD),
            Action::CompleteSnapshot(OLD),
            Action::FromPredecessor(NEW),
            Action::Complete(NEW),
            Action::SnapshotDue(OLD),
            Action::FromSuccessor(OLD),
            Action::Complete(OLD),
            Action::FailSnapshot(OLD),
        ],
    ),
    (
        persisting(InputKind::SnapshotFailed, StateKind::Exiting),
        Start::Running,
        &[
            Action::Terminate(OLD),
            Action::Signal(OLD),
            Action::Complete(OLD),
            Action::FailSnapshot(OLD),
        ],
    ),
    (
        persisting(InputKind::Terminate, StateKind::Persisting),
        Start::Running,
        &[
            Action::Reload,
            Action::Complete(NEW),
            Action::Complete(NEW),
            Action::FromSuccessor(OLD),
            Action::Complete(OLD),
            Action::Terminate(OLD),
            Action::Signal(OLD),
        ],
    ),
    (
        persisting(InputKind::SuccessorGone, StateKind::Persisting),
        Start::Running,
        &[
            Action::Reload,
            Action::Complete(NEW),
            Action::Complete(NEW),
            Action::FromSuccessor(OLD),
            Action::Complete(OLD),
            Action::BreakLink(NEW),
            Action::FromSuccessor(OLD),
        ],
    ),
    (
        persisting(InputKind::Fatal, StateKind::Failed),
        Start::Running,
        &[
            Action::Terminate(OLD),
            Action::Signal(OLD),
            Action::Complete(OLD),
            Action::Intruder,
            Action::CompleteSnapshot(OLD),
        ],
    ),
];

/// Plays each script after its [`Start`], lets the service settle and checks it
/// as [`crate::simulation::run`] does.
///
/// # Panics
///
/// When a step is one no random choice would take there, as the lifecycle or
/// the model changed under the script, or when a check fails.
#[must_use]
pub(super) fn scripted_runs() -> Vec<ScriptedRun> {
    SCRIPTS
        .into_iter()
        .map(|(edge, start, script)| {
            let mut model = play(start, script.iter().copied());
            model.settle();
            model.check_settled();
            ScriptedRun { edge, model }
        })
        .collect()
}

/// Plays `actions` after `start`.
fn play(start: Start, actions: impl IntoIterator<Item = Action>) -> Model {
    let mut model = Model::new();
    let (before, tail): (&[Action], &[Action]) = match start {
        Start::Booting => (&[], &[]),
        Start::Running => {
            model.settle();
            (&[], &[])
        }
        Start::RunningFollowing => {
            model.settle();
            model.variation.handover = Handover::Log;
            (&[], &[])
        }
        Start::ResumePending => {
            model.settle();
            (
                SUCCESSOR_RESTORED,
                &[Action::FireTimer(OLD), Action::Complete(NEW)],
            )
        }
        Start::SuccessorCommitted => {
            model.settle();
            (SUCCESSOR_RESTORED, &[Action::Complete(NEW)])
        }
    };
    for action in before.iter().chain(tail).copied().chain(actions) {
        assert!(
            action.is_offered(&model),
            "random runs never take {action:?} here"
        );
        model.act(action);
    }
    model
}

mod tests;
