use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::OnceLock;

use pepa_lifecycle::{
    Effect, Epoch, ExitCode, FromPredecessor, FromSuccessor, Input, LifecycleState, Mode,
    PeerEvent, Periodic, Seq, Sigterm, Successor, SystemdNotify, Timeouts, TimerId, TimerKind,
    Transition, is_listed,
};
use pepa_primitives::Timestamp;
use pepa_runtime::{Driver, Envelope, FingerprintNeed, Snapshot};
use pepa_store::{FactNumber, Store, WalCheckpoints, WriteSnapshotArgs};
use tempfile::TempDir;

use crate::simulation::variation::Variation;
use crate::simulation::{
    FollowPoll, InstalledBuild, LastFold, Model, Op, Outbox, Pid, Process, Reference, SnapshotJob,
    Stop, Unit, scratch, time,
};
use crate::{Counter, TABLES};

impl Model {
    pub(super) fn new() -> Self {
        let dir = scratch();
        let path = dir.path().join("service.sqlite");
        std::fs::write(&path, genesis()).expect("genesis");
        let observer = Store::open(&path, WalCheckpoints::Sqlite, TABLES).expect("open");
        let mut model = Self {
            dir,
            observer,
            processes: BTreeMap::new(),
            next_pid: Pid(0),
            next_key: 0,
            submitted: Vec::new(),
            reference: Reference::default(),
            reference_clock: Timestamp::MIN,
            next_room: 1,
            main: None,
            reloading: false,
            stopping: false,
            unit: Unit::Active,
            stop_now: Stop::Clean,
            broken_links: BTreeSet::new(),
            intruder: None,
            pending_kills: BTreeSet::new(),
            edges: BTreeSet::new(),
            spare_stores: Vec::new(),
            folded: FactNumber::ZERO,
            last_fold: LastFold::None,
            installed: InstalledBuild::Current,
            variation: Variation::from(0),
        };
        let pid = model.spawn(Mode::ColdStart, None);
        model.main = Some(pid);
        model
    }

    #[must_use]
    pub(super) fn edges(&self) -> &BTreeSet<Transition> {
        &self.edges
    }

    pub(super) fn install(&mut self, build: InstalledBuild) {
        self.spare_stores.clear();
        self.installed = build;
    }

    pub(super) fn persisted_schema(&self) -> pepa_store::SchemaVersion {
        self.observer.persisted_schema().expect("persisted schema")
    }

    fn spawn(&mut self, mode: Mode, predecessor: Option<Pid>) -> Pid {
        let pid = self.next_pid;
        self.next_pid = pid.next();
        let driver = Driver::new(mode, Timeouts::default(), Outbox::default());
        self.processes.insert(
            pid,
            Process {
                driver,
                store: None,
                inbox_store: None,
                build: self.installed,
                op: None,
                takeover_reply: None,
                writing: None,
                timers: Vec::new(),
                snapshot_timers: Vec::new(),
                signals: VecDeque::new(),
                sigterm: Sigterm::NotReceived,
                from_predecessor: VecDeque::new(),
                from_successor: VecDeque::new(),
                predecessor,
                successor: None,
                state: Envelope::default(),
                restored_from: Seq::ZERO,
                follow_poll: FollowPoll::Idle,
                simulation_running: false,
                active_rooms: BTreeMap::new(),
                paused_rooms: None,
            },
        );
        let earlier = predecessor
            .and_then(|p| self.processes.get_mut(&p))
            .and_then(|predecessor| {
                predecessor.from_successor.clear();
                predecessor.successor.replace(pid)
            });
        // The real port drops the earlier successor's connection.
        if let Some(earlier) = earlier {
            if let Some(process) = self.processes.get_mut(&earlier) {
                process.from_predecessor.push_back(PeerEvent::Gone);
            }
            self.broken_links.insert(earlier);
        }
        self.perform_effects(pid);
        pid
    }

    /// `None` means killed by a signal.
    pub(super) fn remove(&mut self, pid: Pid, exit: Option<ExitCode>) {
        let Some(mut process) = self.processes.remove(&pid) else {
            return;
        };
        self.recycle_store(&mut process);
        self.pending_kills.remove(&pid);
        self.broken_links.remove(&pid);
        if let Some(predecessor) = process.predecessor.and_then(|p| self.processes.get_mut(&p))
            && predecessor.successor == Some(pid)
        {
            predecessor.from_successor.push_back(PeerEvent::Gone);
        }
        if let Some(successor) = process.successor.and_then(|s| self.processes.get_mut(&s))
            && successor.predecessor == Some(pid)
        {
            successor.from_predecessor.push_back(PeerEvent::Gone);
        }
        if self.main == Some(pid) {
            self.main = None;
            self.reloading = false;
            self.stopping = false;
            let processes = std::mem::take(&mut self.processes);
            for mut ended in processes.into_values() {
                self.recycle_store(&mut ended);
            }
            self.pending_kills.clear();
            self.broken_links.clear();
            match self.unit {
                Unit::Stopping(Stop::Clean) => assert_eq!(
                    exit,
                    Some(ExitCode::Success),
                    "a stop without faults did not exit 0"
                ),
                Unit::Active if exit == Some(ExitCode::Success) => {
                    assert_eq!(
                        process.sigterm,
                        Sigterm::Received,
                        "the main process {pid} exited 0 without SIGTERM"
                    );
                    self.unit = Unit::Inactive;
                }
                Unit::Active if exit == Some(ExitCode::Unrecoverable) => {
                    // Listed in `RestartPreventExitStatus=`: systemd leaves
                    // the unit failed instead of restarting it.
                    self.unit = Unit::Inactive;
                }
                Unit::Active => {
                    // Systemd killed the rest, so only an outside writer
                    // outlives them.
                    if self.intruder.is_none() {
                        self.stop_now = Stop::Clean;
                    }
                    let pid = self.spawn(Mode::ColdStart, None);
                    self.main = Some(pid);
                }
                Unit::Stopping(Stop::Faulted) | Unit::Inactive => {}
            }
        }
    }

    fn recycle_store(&mut self, process: &mut Process) {
        let store = process.store.take();
        let inbox_store = process.inbox_store.take();
        if process.build != InstalledBuild::Current {
            return;
        }
        self.spare_stores.extend(store);
        self.spare_stores.extend(inbox_store);
    }

    pub(super) fn open_process_store(&mut self, pid: Pid) -> pepa_store::Result<Store> {
        let path = self.dir.path().join("service.sqlite");
        if let InstalledBuild::ExtraMigration(sql) = self.processes[&pid].build {
            return Store::open_unmigrated_with_extra(
                &path,
                WalCheckpoints::Sqlite,
                &[sql],
                TABLES,
            );
        }
        match self.spare_stores.pop() {
            Some(store) => Ok(store),
            None => Store::open_unmigrated(&path, WalCheckpoints::Sqlite, TABLES),
        }
    }

    /// `None` when the input changed nothing.
    pub(super) fn feed(&mut self, pid: Pid, input: Input) -> Option<Transition> {
        let process = self.processes.get_mut(&pid)?;
        let debug_input = format!("{input:?}");
        let fed = process.driver.feed(input);
        if let Some(transition) = fed.transition {
            assert!(
                is_listed(transition),
                "unlisted edge {transition:?} by {debug_input}"
            );
            self.edges.insert(transition);
        }
        self.perform_effects(pid);
        if fed.exit.is_some() {
            self.remove(pid, fed.exit);
        } else if let Some(process) = self.processes.get_mut(&pid) {
            let live = live_timers(process.state());
            process.timers.retain(|timer| live.contains(timer));
            process.snapshot_timers.retain(|timer| live.contains(timer));
        }
        fed.transition
    }

    fn perform_effects(&mut self, pid: Pid) {
        let process = self.processes.get_mut(&pid).expect("alive");
        let effects = std::mem::take(&mut process.driver.ports_mut().0);
        for effect in effects {
            self.perform(pid, effect);
        }
    }

    fn perform(&mut self, pid: Pid, effect: Effect) {
        let Some(process) = self.processes.get_mut(&pid) else {
            return;
        };
        let op = match effect {
            Effect::LoadConfig => Op::LoadConfig,
            Effect::Prepare => Op::Prepare,
            Effect::RestoreLatest => {
                process.follow_poll = FollowPoll::Idle;
                Op::Restore(None)
            }
            Effect::RestoreSnapshot(at) => {
                process.follow_poll = FollowPoll::Idle;
                Op::Restore(Some(at))
            }
            Effect::CatchUp => {
                process.follow_poll = FollowPoll::Idle;
                Op::CatchUpSnapshot
            }
            Effect::CheckFingerprint { seq, sha256 } => Op::CheckFingerprint { seq, sha256 },
            Effect::FollowLog => {
                process.follow_poll = FollowPoll::Active;
                return;
            }
            Effect::DropFollowed => {
                process.follow_poll = FollowPoll::Idle;
                process.op = None;
                process.state = Envelope::default();
                process.restored_from = Seq::ZERO;
                return;
            }
            Effect::ReplayTo(to) => {
                if process.follow_poll != FollowPoll::Poisoned {
                    process.follow_poll = FollowPoll::Idle;
                }
                Op::ReplayTo(to)
            }
            Effect::TakeOver(claim) => Op::TakeOver(claim),
            Effect::StopSimulation => Op::StopSimulation,
            Effect::CloseConnections(_) => {
                process.close_rooms();
                Op::CloseConnections
            }
            Effect::NotifyMainPid => Op::NotifyMainPid,
            Effect::StartSimulation { epoch: _, rooms } => {
                process.start_simulation(rooms);
                return;
            }
            Effect::WriteSnapshot(epoch) => {
                self.queue_snapshot(pid, epoch, FingerprintNeed::No);
                return;
            }
            Effect::WriteFingerprint(epoch) => {
                self.queue_snapshot(pid, epoch, FingerprintNeed::Yes);
                return;
            }
            Effect::StartTimer {
                id,
                kind: TimerKind::Snapshot,
                ..
            } => {
                process.snapshot_timers.push(id);
                return;
            }
            Effect::StartTimer { id, .. } => {
                process.timers.push(id);
                return;
            }
            Effect::SpawnSuccessor => {
                self.spawn(Mode::Successor, Some(pid));
                return;
            }
            Effect::KillSuccessor => {
                if let Some(successor) = process.successor
                    && self.processes.contains_key(&successor)
                {
                    self.pending_kills.insert(successor);
                }
                return;
            }
            Effect::SendPredecessor(message) => return self.send_predecessor(pid, message),
            Effect::SendSuccessor(message) => return self.send_successor(pid, message),
            Effect::Systemd(notify) => return self.notify(pid, notify),
            // Client connections and intake aren't modelled; the model
            // writes only while the simulation runs.
            Effect::SetIntake(_)
            | Effect::StartAccepting
            | Effect::StopAccepting
            | Effect::NotifyClients(_)
            | Effect::Exit(_) => return,
        };
        assert!(
            process.op.replace(op).is_none() && process.takeover_reply.is_none(),
            "{pid} was asked for {op:?} while another step was pending"
        );
    }

    fn queue_snapshot(&mut self, pid: Pid, epoch: Epoch, fingerprint: FingerprintNeed) {
        let process = self.processes.get_mut(&pid).expect("alive");
        assert!(
            process.writing.is_none(),
            "{pid} writes two snapshots at once"
        );
        let Snapshot { at, data } = process.state.snapshot();
        process.writing = Some(SnapshotJob {
            epoch,
            at,
            data,
            fingerprint,
            freeze: process.state.freeze(),
            counter: process.state.app().clone(),
        });
    }

    fn send_predecessor(&mut self, pid: Pid, message: FromSuccessor) {
        if self.broken_links.contains(&pid) {
            return;
        }
        let predecessor = self.processes.get(&pid).and_then(|p| p.predecessor);
        if let Some(predecessor) = predecessor.and_then(|p| self.processes.get_mut(&p))
            && predecessor.successor == Some(pid)
        {
            predecessor
                .from_successor
                .push_back(PeerEvent::Message(message));
        }
    }

    fn send_successor(&mut self, pid: Pid, message: FromPredecessor) {
        let successor = self.processes.get(&pid).and_then(|p| p.successor);
        if let Some(successor) = successor
            && !self.broken_links.contains(&successor)
            && let Some(successor) = self.processes.get_mut(&successor)
        {
            successor
                .from_predecessor
                .push_back(PeerEvent::Message(message));
        }
    }

    /// Systemd learns it in the same step as the lifecycle hears it was sent.
    pub(super) fn notify_main_pid(&mut self, pid: Pid) -> Input {
        assert!(!self.stopping, "MAINPID= from {pid} after STOPPING=1");
        let owner = match self.processes[&pid].state() {
            LifecycleState::NotifyingMainPid { epoch, .. } => Some(epoch),
            _ => None,
        };
        // An outside writer may have taken over since its takeover
        // committed.
        assert_eq!(
            owner,
            Some(self.intruder.unwrap_or(self.reference.epoch)),
            "MAINPID= from {pid}, which doesn't own the service"
        );
        self.main = Some(pid);
        Input::MainPidSent
    }

    fn notify(&mut self, pid: Pid, notify: SystemdNotify) {
        assert!(!self.stopping, "{notify:?} from {pid} after STOPPING=1");
        assert_eq!(
            self.main,
            Some(pid),
            "{notify:?} from {pid}, which is not the main process"
        );
        match notify {
            SystemdNotify::Reloading => self.reloading = true,
            SystemdNotify::Ready => self.reloading = false,
            SystemdNotify::Stopping => self.stopping = true,
        }
    }
}

/// The bytes of a database holding the schema and the genesis snapshot,
/// made once, as each history starts from a copy.
fn genesis() -> &'static [u8] {
    static GENESIS: OnceLock<Vec<u8>> = OnceLock::new();
    GENESIS.get_or_init(|| {
        let dir = TempDir::new().expect("temp dir");
        let path = dir.path().join("genesis.sqlite");
        let mut store = Store::open(&path, WalCheckpoints::Sqlite, TABLES).expect("open");
        store
            .write_snapshot(WriteSnapshotArgs {
                epoch: Epoch::ZERO,
                at: Seq::ZERO,
                data: &Envelope::<Counter>::default().snapshot().data,
                taken_at: time(0),
                keep_log_from: time(0),
            })
            .expect("genesis");
        // Closing the only connection checkpoints the WAL into the file.
        drop(store);
        assert!(
            !path.with_extension("sqlite-wal").exists(),
            "the genesis WAL wasn't checkpointed"
        );
        std::fs::read(&path).expect("read genesis")
    })
}

/// The timers the state still waits for. Firing any other changes nothing.
fn live_timers(state: LifecycleState) -> Vec<TimerId> {
    match state {
        LifecycleState::Standby { timer }
        | LifecycleState::Following { timer, .. }
        | LifecycleState::AwaitingSuccessor { timer, .. }
        | LifecycleState::Exiting { timer, .. } => vec![timer],
        LifecycleState::Draining(drain) | LifecycleState::Persisting(drain) => vec![drain.timer],
        LifecycleState::Running(owner) | LifecycleState::Frozen(owner) => {
            let successor = match owner.successor {
                Successor::Starting(timer) => Some(timer),
                Successor::Absent => None,
            };
            let snapshot = match owner.snapshot {
                Periodic::Waiting(timer) => Some(timer),
                Periodic::Writing
                | Periodic::WritingBeforeFingerprint
                | Periodic::Fingerprinting => None,
            };
            successor.into_iter().chain(snapshot).collect()
        }
        LifecycleState::Starting { .. }
        | LifecycleState::Preparing { .. }
        | LifecycleState::Restoring { .. }
        | LifecycleState::TakingOver { .. }
        | LifecycleState::NotifyingMainPid { .. }
        | LifecycleState::Exited { .. }
        | LifecycleState::Failed { .. } => Vec::new(),
    }
}
