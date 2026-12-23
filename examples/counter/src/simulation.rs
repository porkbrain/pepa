//! Simulates systemd and any number of service processes, in one thread, on
//! the real driver and store.

mod actions;
mod checks;
mod conf;
mod model;
mod scripts;
mod steps;
mod tests;
mod variation;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use pepa_lifecycle::{
    Claim, Effect, Epoch, FromPredecessor, FromSuccessor, Input, LifecycleState, PeerEvent, Seq,
    Sigterm, SnapshotHash, Transition,
};
use pepa_primitives::{Freeze, IdempotencyKey, Timestamp};
use pepa_runtime::{Driver, Envelope, FingerprintNeed, Ports};
use pepa_store::{FactNumber, Store};
use tempfile::TempDir;

use crate::{
    Addition, Counter, CounterAnswer, CounterChange, CounterCommand, CounterDelta, CounterFact,
    RoomId, decode_fact,
};
use actions::Choice;
use variation::Variation;

type Submission = pepa_runtime::Submission<CounterCommand>;

/// A service process in the model.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Pid(usize);

impl Pid {
    fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

impl std::fmt::Display for Pid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// Simulated tick count of an active in-process room.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(transparent)]
struct RoomTicks(u64);

impl RoomTicks {
    const ONE: Self = Self(1);

    const fn new(ticks: u64) -> Self {
        Self(ticks)
    }

    fn advance(&mut self) {
        self.0 += 1;
    }
}

/// Whether a step the model completes succeeds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Succeeds,
    Fails,
}

/// Which of a process's timers fires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Timers {
    /// The periodic snapshot's.
    Snapshot,
    Timeouts,
}

fn seq(len: usize) -> Seq {
    Seq::new(len as u64)
}

fn len(seq: Seq) -> usize {
    usize::try_from(seq.get()).expect("fits")
}

/// The model's clock moves a millisecond per command, so nothing expires.
pub(crate) fn time(n: u64) -> Timestamp {
    let start = Duration::from_hours(500_000);
    Timestamp::since_unix_epoch(start + Duration::from_millis(n))
}

/// On tmpfs where there is one, since fsync there is free.
pub(crate) fn scratch() -> TempDir {
    TempDir::new_in("/dev/shm")
        .or_else(|_| TempDir::new())
        .expect("temp dir")
}

fn key(n: u64) -> IdempotencyKey {
    let mut random = [0; 10];
    random[2..].copy_from_slice(&n.to_be_bytes());
    IdempotencyKey::v7(time(n), random)
}

/// Rotates across three commands so retries prove they return their own
/// logged reply, not a constant or later one, and each caller sees all three.
fn command(n: u64) -> CounterCommand {
    match (n + n / 3) % 3 {
        0 => CounterCommand::Add(CounterDelta::new(1)),
        1 => CounterCommand::Add(CounterDelta::new(2)),
        _ => CounterCommand::Read,
    }
}

/// Collects effects for the model to perform once the step is done, since
/// they reach other processes.
#[derive(Debug, Default)]
struct Outbox(Vec<Effect>);

impl Ports for Outbox {
    fn perform(&mut self, effect: Effect) {
        self.0.push(effect);
    }
}

/// What the store should hold.
#[derive(Debug, Default)]
struct Reference {
    epoch: Epoch,
    counter: Counter,
    log: Vec<Logged>,
    additions: Vec<Addition>,
}

#[derive(Debug, Clone)]
enum Logged {
    Command {
        at: Timestamp,
        submission: Submission,
        result: CounterAnswer,
    },
    Change {
        at: Timestamp,
        change: CounterChange,
    },
}

impl Reference {
    fn freeze_after(&self, len: usize) -> Freeze {
        self.log[..len]
            .iter()
            .fold(Freeze::Unfrozen, |freeze, logged| match logged {
                Logged::Change { change, .. } => {
                    <Counter as pepa_runtime::App>::freeze_of(change).unwrap_or(freeze)
                }
                Logged::Command { .. } => freeze,
            })
    }

    fn counter_after(&self, len: usize) -> Counter {
        let mut counter = Counter::default();
        let mut clock = Timestamp::MIN;
        let mut freeze = Freeze::Unfrozen;
        let mut pending = Vec::new();
        for logged in &self.log[..len] {
            match logged {
                Logged::Command { at, submission, .. } => {
                    let effective = (*at).max(clock);
                    pepa_runtime::App::settle(
                        &mut counter,
                        pepa_runtime::SettleWindow {
                            from: clock,
                            to: effective,
                            freeze,
                        },
                        pepa_runtime::Settling::Entry,
                        &mut pepa_runtime::Facts::new(&mut pending),
                    );
                    clock = effective;
                    let _ = pepa_runtime::App::apply(
                        &mut counter,
                        effective,
                        submission.caller,
                        &submission.command,
                        &mut pepa_runtime::Facts::new(&mut pending),
                    );
                }
                Logged::Change { at, change } => {
                    let effective = (*at).max(clock);
                    pepa_runtime::App::settle(
                        &mut counter,
                        pepa_runtime::SettleWindow {
                            from: clock,
                            to: effective,
                            freeze,
                        },
                        pepa_runtime::Settling::Entry,
                        &mut pepa_runtime::Facts::new(&mut pending),
                    );
                    clock = effective;
                    if let Some(next) = <Counter as pepa_runtime::App>::freeze_of(change)
                        && next != freeze
                    {
                        freeze = next;
                        pepa_runtime::App::on_freeze(
                            &mut counter,
                            effective,
                            freeze,
                            &mut pepa_runtime::Facts::new(&mut pending),
                        );
                    }
                    pepa_runtime::App::apply_change(
                        &mut counter,
                        effective,
                        change,
                        &mut pepa_runtime::Facts::new(&mut pending),
                    );
                }
            }
            pending.clear();
        }
        counter
    }

    fn head(&self) -> Claim {
        Claim {
            epoch: self.epoch,
            log_head: seq(self.log.len()),
        }
    }

    fn result_of(&self, submission: &Submission) -> Option<CounterAnswer> {
        self.log.iter().find_map(|logged| match logged {
            Logged::Command {
                submission: logged,
                result,
                ..
            } if (logged.caller, logged.key) == (submission.caller, submission.key) => {
                Some(result.clone())
            }
            _ => None,
        })
    }

    /// Applies `submission` at `at`, recording emitted facts and updating the
    /// reference counter.
    fn push(
        &mut self,
        at: Timestamp,
        submission: &Submission,
        clock: &mut Timestamp,
    ) -> CounterAnswer {
        let effective = at.max(*clock);
        let freeze = self.freeze_after(self.log.len());
        let mut pending = Vec::new();
        pepa_runtime::App::settle(
            &mut self.counter,
            pepa_runtime::SettleWindow {
                from: *clock,
                to: effective,
                freeze,
            },
            pepa_runtime::Settling::Entry,
            &mut pepa_runtime::Facts::new(&mut pending),
        );
        *clock = effective;
        let result = pepa_runtime::App::apply(
            &mut self.counter,
            effective,
            submission.caller,
            &submission.command,
            &mut pepa_runtime::Facts::new(&mut pending),
        );
        for stored in pending {
            let CounterFact::Added(delta) = decode_fact(&stored.data).expect("valid fact");
            let fact = FactNumber::new(u64::try_from(self.additions.len() + 1).expect("fits"));
            self.additions.push(Addition {
                fact,
                caller_id: stored.caller_id,
                delta,
            });
        }
        self.log.push(Logged::Command {
            at: effective,
            submission: submission.clone(),
            result: result.clone(),
        });
        result
    }

    fn push_change(&mut self, at: Timestamp, change: CounterChange, clock: &mut Timestamp) {
        let effective = at.max(*clock);
        let freeze = self.freeze_after(self.log.len());
        let mut pending = Vec::new();
        pepa_runtime::App::settle(
            &mut self.counter,
            pepa_runtime::SettleWindow {
                from: *clock,
                to: effective,
                freeze,
            },
            pepa_runtime::Settling::Entry,
            &mut pepa_runtime::Facts::new(&mut pending),
        );
        *clock = effective;
        if let Some(next) = <Counter as pepa_runtime::App>::freeze_of(&change)
            && next != freeze
        {
            pepa_runtime::App::on_freeze(
                &mut self.counter,
                effective,
                next,
                &mut pepa_runtime::Facts::new(&mut pending),
            );
        }
        pepa_runtime::App::apply_change(
            &mut self.counter,
            effective,
            &change,
            &mut pepa_runtime::Facts::new(&mut pending),
        );
        for stored in pending {
            let CounterFact::Added(delta) = decode_fact(&stored.data).expect("valid fact");
            let fact = FactNumber::new(u64::try_from(self.additions.len() + 1).expect("fits"));
            self.additions.push(Addition {
                fact,
                caller_id: stored.caller_id,
                delta,
            });
        }
        self.log.push(Logged::Change {
            at: effective,
            change,
        });
    }
}

/// A step the lifecycle waits for. It waits for one at a time.
#[derive(Debug, Clone, Copy)]
enum Op {
    LoadConfig,
    Prepare,
    Restore(Option<Seq>),
    CatchUpSnapshot,
    CatchUpBatch,
    CheckFingerprint { seq: Seq, sha256: SnapshotHash },
    ReplayTo(Seq),
    TakeOver(Claim),
    StopSimulation,
    CloseConnections,
    NotifyMainPid,
}

impl Op {
    fn can_fail(self) -> bool {
        !matches!(self, Op::StopSimulation | Op::CloseConnections)
    }
}

/// Whether background log polling after `ReadyToSwitch` is active.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum FollowPoll {
    #[default]
    Idle,
    Active,
    Poisoned,
}

/// A snapshot on the writer thread, taken when it was asked for. It
/// finishes in any order with the step.
#[derive(Debug)]
struct SnapshotJob {
    epoch: Epoch,
    at: Seq,
    data: Vec<u8>,
    fingerprint: FingerprintNeed,
    freeze: Freeze,
    counter: Counter,
}

/// Which binary [`Model::spawn`] runs when a process prepares its store.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum InstalledBuild {
    #[default]
    Current,
    ExtraMigration(&'static str),
}

#[derive(Debug)]
struct Process {
    driver: Driver<Outbox>,
    /// Opened at [`Op::Prepare`], as the real runtime does.
    store: Option<Store>,
    /// Opened on the process's first [`Action::Fold`], as the inbox thread opens its own.
    inbox_store: Option<Store>,
    build: InstalledBuild,
    op: Option<Op>,
    /// A takeover's result not yet fed to the lifecycle, so others act
    /// between a successor's commit and its `MAINPID=`.
    takeover_reply: Option<Input>,
    writing: Option<SnapshotJob>,
    timers: Vec<pepa_lifecycle::TimerId>,
    /// Never run out, so settling leaves them alone.
    snapshot_timers: Vec<pepa_lifecycle::TimerId>,
    signals: VecDeque<Input>,
    sigterm: Sigterm,
    from_predecessor: VecDeque<PeerEvent<FromPredecessor>>,
    from_successor: VecDeque<PeerEvent<FromSuccessor>>,
    predecessor: Option<Pid>,
    successor: Option<Pid>,
    state: Envelope<Counter>,
    /// The snapshot the state was last restored from.
    restored_from: Seq,
    follow_poll: FollowPoll,
    simulation_running: bool,
    /// Active in-process rooms and their simulated tick counters, never written
    /// to `SQLite` snapshots and handed across planned handoffs in
    /// [`pepa_lifecycle::RoomHandover`].
    active_rooms: BTreeMap<RoomId, RoomTicks>,
    paused_rooms: Option<BTreeMap<RoomId, RoomTicks>>,
}

impl Process {
    fn state(&self) -> LifecycleState {
        self.driver.state().clone()
    }

    fn start_simulation(&mut self, rooms: Option<pepa_lifecycle::RoomHandover>) {
        self.simulation_running = true;
        if let Some(handover) = rooms {
            self.active_rooms =
                pepa_runtime::decode_body::<_, std::convert::Infallible>(handover.as_bytes())
                    .expect("valid room handover bytes");
            self.paused_rooms = None;
        } else if let Some(paused) = self.paused_rooms.take() {
            self.active_rooms = paused;
        } else {
            self.active_rooms.clear();
        }
    }

    fn close_rooms(&mut self) {
        self.active_rooms.clear();
        self.paused_rooms = None;
    }
}

/// What systemd does with the unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Unit {
    Active,
    Stopping(Stop),
    /// The main process exited 0 on its own.
    Inactive,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stop {
    /// No fault has happened since the stop, none that may decide a non-zero
    /// exit since the main process last owned the service or the unit
    /// restarted, and no timeout had decided one, so the main process must
    /// exit 0.
    Clean,
    Faulted,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum LastFold {
    #[default]
    None,
    EpochLost,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Action {
    Complete(Pid),
    Fail(Pid),
    DeliverTakeoverReply(Pid),
    CompleteSnapshot(Pid),
    FailSnapshot(Pid),
    SnapshotDue(Pid),
    Follow(Pid),
    Fold(Pid),
    FromPredecessor(Pid),
    FromSuccessor(Pid),
    Signal(Pid),
    FireTimer(Pid),
    Crash(Pid),
    BreakLink(Pid),
    Write(Pid),
    WriteFails(Pid),
    Kill(Pid),
    Terminate(Pid),
    Intruder,
    IntruderWrite,
    Reload,
    Stop,
}

#[derive(Debug)]
struct Model {
    dir: TempDir,
    /// The observer connection: the intruder, and checks.
    observer: Store,
    processes: BTreeMap<Pid, Process>,
    next_pid: Pid,
    next_key: u64,
    /// Everything ever sent, so any of it can be sent again.
    submitted: Vec<Submission>,
    reference: Reference,
    reference_clock: Timestamp,
    next_room: u64,
    main: Option<Pid>,
    reloading: bool,
    /// The main process sent STOPPING=1.
    stopping: bool,
    unit: Unit,
    /// What a stop now would count as: faulted from a fault that may decide
    /// a non-zero exit until the main process owns the service or the unit
    /// restarts.
    stop_now: Stop,
    /// Successors whose connection to their predecessor dropped.
    broken_links: BTreeSet<Pid>,
    /// The epoch an outside writer took the service from, until a process takes
    /// over again.
    intruder: Option<Epoch>,
    /// SIGKILL sent but not yet delivered.
    pending_kills: BTreeSet<Pid>,
    edges: BTreeSet<Transition>,
    /// Connections of processes that ended. A new process takes one, as
    /// opening its own costs a quarter of a history's time.
    spare_stores: Vec<Store>,
    folded: FactNumber,
    last_fold: LastFold,
    installed: InstalledBuild,
    variation: Variation,
}

/// Plays the choices, lets the service settle and checks it.
#[must_use]
fn run(choices: &[Choice]) -> Model {
    let mut model = Model::new();
    for &choice in choices {
        let actions = model.actions(choice);
        if actions.is_empty() {
            break;
        }
        model.variation = Variation::from(choice.bits());
        let action = actions[choice.pick(actions.len())];
        if action.is_fault()
            && let Unit::Stopping(stop) = &mut model.unit
        {
            *stop = Stop::Faulted;
        }
        model.act(action);
    }
    model.settle();
    model.check_settled();
    model
}
