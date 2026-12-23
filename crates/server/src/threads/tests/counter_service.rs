//! What a service plugs into the simulation, for [`Counter`]: projections, an
//! inbox, bans and an observer.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pepa_example_counter::{
    ADDITIONS_INBOX, Addition, AdditionsInbox, Counter, CounterAnswer, CounterCommand, CounterFact,
    CounterValue, TABLES, decode_fact, stored_additions,
};
use pepa_lifecycle::Entries;
use pepa_primitives::{CallerId, Limit, Timestamp};
use pepa_runtime::{
    ConnectionLogged, Folded, Inbox, InboxWriteError, OutboxSeq, ProjectionArgs, Projections,
};
use pepa_store::rusqlite::Transaction;
use pepa_store::{AppTables, FactNumber, InboxName, Store, StoredFact};

use crate::clients::{Clients, RequestOnlyFrames};
use crate::inbox::{
    ItemCount, Marked, PushChanged, PushConnected, ServedInbox, ShowArgs, ShowError, Shown,
    TakeMark,
};
use crate::pushes::{Projected, ProjectionPartKey, ServiceOnlyPush};
use crate::standing::{CallerStanding, StandingSource};
use crate::threads::SimulationObserver;

pub(super) type Frames = RequestOnlyFrames<CounterCommand, CounterAnswer>;
pub(super) type CounterClients = Clients<ServiceOnlyPush, Balance, Frames>;

/// The one part of a caller's projections: their balance.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Balance;

impl ProjectionPartKey for Balance {
    type Kind = Self;

    fn kind(self) -> Self::Kind {
        self
    }

    fn label(_: Self::Kind) -> &'static str {
        "balance"
    }
}

/// Shows each online caller their balance, and comes due at the next room's
/// refund.
#[derive(Debug)]
pub(super) struct BalancesShown {
    clients: Arc<CounterClients>,
    due: Option<Timestamp>,
    shown: BTreeMap<CallerId, (OutboxSeq, CounterValue)>,
}

impl BalancesShown {
    pub(super) fn new(clients: Arc<CounterClients>) -> Self {
        Self {
            clients,
            due: None,
            shown: BTreeMap::new(),
        }
    }

    fn push(&mut self, ProjectionArgs { state, online, now }: ProjectionArgs<'_, Counter>) {
        let counter = state.settled(now).app();
        self.due = counter.next_due();
        let mut changed = Vec::new();
        for (&caller, &outbox) in online {
            let balance = counter.value(caller);
            if self.shown.insert(caller, (outbox, balance)) != Some((outbox, balance)) {
                let text = balance.get().to_string();
                changed.push(Projected::from_text(caller, Balance, text.into()));
            }
        }
        self.clients
            .push_for_online(online, changed, online.keys().copied());
    }
}

impl Projections<Counter> for BalancesShown {
    fn next_due(&self) -> Option<Timestamp> {
        self.due
    }

    fn restored(&mut self, args: ProjectionArgs<'_, Counter>) {
        self.shown.clear();
        self.push(args);
    }

    fn started(&mut self, args: ProjectionArgs<'_, Counter>) {
        self.push(args);
    }

    fn stopped(&mut self) {}

    fn caller_left(&mut self, caller: CallerId, _now: Timestamp) {
        self.shown.remove(&caller);
    }

    fn push_changed(&mut self, args: ProjectionArgs<'_, Counter>) {
        self.push(args);
    }

    fn push_connections(&mut self, args: ProjectionArgs<'_, Counter>, _logged: ConnectionLogged) {
        self.push(args);
    }

    fn push_due(&mut self, args: ProjectionArgs<'_, Counter>) {
        self.push(args);
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum ProjectionCall {
    Restored,
    Started(BTreeMap<CallerId, OutboxSeq>),
    Stopped,
    CallerLeft(CallerId),
    PushChanged,
    PushConnections(ConnectionLogged, BTreeMap<CallerId, OutboxSeq>),
    PushDue,
}

/// When [`RecordingProjections`] come due.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ComesDue {
    /// Once, this long after the start.
    OnceAfter(Duration),
    /// At the start, and still due after every push.
    Always,
}

/// How many pushes of what's due a simulation that waits for work between them
/// stays well below in any test here.
const DUE_PUSHES_AT_MOST: usize = 100;

/// Reports each call the simulation makes, and shows nobody anything.
#[derive(Debug)]
pub(super) struct RecordingProjections {
    calls: Sender<ProjectionCall>,
    comes_due: ComesDue,
    due: Option<Timestamp>,
    due_pushes: usize,
    /// Each push of changes waits for one of these, once reported.
    release_changed: Option<Receiver<()>>,
}

impl RecordingProjections {
    pub(super) fn new(comes_due: ComesDue) -> (Self, Receiver<ProjectionCall>) {
        let (calls, called) = channel();
        let projections = Self {
            calls,
            comes_due,
            due: None,
            due_pushes: 0,
            release_changed: None,
        };
        (projections, called)
    }

    /// Each push of changes, once reported, waits until the test releases it.
    pub(super) fn held_at_changes() -> (Self, Receiver<ProjectionCall>, Sender<()>) {
        let (projections, called) = Self::new(ComesDue::OnceAfter(Duration::from_hours(3)));
        let (release, released) = channel();
        let projections = Self {
            release_changed: Some(released),
            ..projections
        };
        (projections, called, release)
    }

    fn report(&self, call: ProjectionCall) {
        let _ = self.calls.send(call);
    }
}

impl Projections<Counter> for RecordingProjections {
    fn next_due(&self) -> Option<Timestamp> {
        self.due
    }

    fn restored(&mut self, _args: ProjectionArgs<'_, Counter>) {
        self.report(ProjectionCall::Restored);
    }

    fn started(&mut self, args: ProjectionArgs<'_, Counter>) {
        self.due = Some(match self.comes_due {
            ComesDue::OnceAfter(wait) => args.now.saturating_add(wait),
            ComesDue::Always => args.now,
        });
        self.report(ProjectionCall::Started(args.online.clone()));
    }

    fn stopped(&mut self) {
        self.due = None;
        self.report(ProjectionCall::Stopped);
    }

    fn caller_left(&mut self, caller: CallerId, _now: Timestamp) {
        self.report(ProjectionCall::CallerLeft(caller));
    }

    fn push_changed(&mut self, _args: ProjectionArgs<'_, Counter>) {
        self.report(ProjectionCall::PushChanged);
        if let Some(released) = &self.release_changed {
            let _ = released.recv();
        }
    }

    fn push_connections(&mut self, args: ProjectionArgs<'_, Counter>, logged: ConnectionLogged) {
        self.report(ProjectionCall::PushConnections(logged, args.online.clone()));
    }

    fn push_due(&mut self, _args: ProjectionArgs<'_, Counter>) {
        self.due_pushes += 1;
        assert!(
            self.due_pushes <= DUE_PUSHES_AT_MOST,
            "pushed again and again without waiting for work"
        );
        if self.comes_due != ComesDue::Always {
            self.due = None;
        }
        self.report(ProjectionCall::PushDue);
    }
}

/// The caller [`TestBans`] bans.
pub(super) const BANNED: CallerId = CallerId::new(66).expect("small");

/// Bans [`BANNED`] at any outside change, and in a restored counter where
/// their balance is below zero. Reports each counter it is told was restored.
#[derive(Debug)]
pub(super) struct TestBans {
    restored: Sender<Counter>,
}

impl TestBans {
    pub(super) fn new() -> (Self, Receiver<Counter>) {
        let (restored, told) = channel();
        (Self { restored }, told)
    }
}

impl StandingSource<Counter> for TestBans {
    fn restored_standings(&self, app: &Counter) -> Vec<(CallerId, CallerStanding)> {
        let standing = if app.value(BANNED).get() < 0 {
            CallerStanding::Banned
        } else {
            CallerStanding::Allowed
        };
        vec![(BANNED, standing)]
    }

    fn changed_standings(&self, notes: Vec<()>) -> BTreeMap<CallerId, CallerStanding> {
        notes
            .into_iter()
            .map(|()| (BANNED, CallerStanding::Banned))
            .collect()
    }

    fn on_restored(&mut self, app: &Counter) {
        let _ = self.restored.send(app.clone());
    }
}

/// Shows each caller their additions, pending ones included. Pushes nothing
/// and takes no marks.
#[derive(Debug)]
pub(super) struct ServedAdditions(pub(super) AdditionsInbox);

impl Inbox for ServedAdditions {
    const NAME: InboxName = ADDITIONS_INBOX;
    type Batch = Vec<Addition>;

    fn fold(&self, store: &Store, after: FactNumber, facts: &[StoredFact]) -> Folded<Self::Batch> {
        self.0.fold(store, after, facts)
    }

    fn write(
        &self,
        tx: &Transaction<'_>,
        through: FactNumber,
        batch: &Self::Batch,
    ) -> Result<(), InboxWriteError> {
        self.0.write(tx, through, batch)
    }
}

impl ServedInbox for ServedAdditions {
    const TABLES: AppTables = TABLES;
    type Clients = ();
    type CommandResult = CounterAnswer;
    type Mark = ();
    type Shown = Vec<Addition>;
    type Pushed = Vec<Addition>;
    const PUSHED_AT_MOST: Limit = Limit::new(100);

    fn mark_applied() -> CounterAnswer {
        CounterAnswer::Value(CounterValue::new(0))
    }

    fn callers_in(batch: &Self::Batch) -> BTreeSet<CallerId> {
        batch.iter().map(|addition| addition.caller_id).collect()
    }

    fn items_in(batch: &Self::Batch) -> ItemCount {
        ItemCount::new(batch.len())
    }

    fn take_mark(&self, _store: &mut Store, _taken: TakeMark<()>) -> pepa_store::Result<()> {
        Ok(())
    }

    fn show(&self, store: &Store, args: ShowArgs<'_>) -> Result<Shown<Self::Shown>, ShowError> {
        let mut through = store.facts_folded(ADDITIONS_INBOX)?;
        let mut additions = stored_additions(store)?;
        for &(number, fact) in args.pending {
            let CounterFact::Added(delta) =
                decode_fact(&fact.data).map_err(|err| ShowError::Other(Box::new(err)))?;
            additions.push(Addition {
                fact: number,
                caller_id: fact.caller_id,
                delta,
            });
            through = through.max(number);
        }
        let shown = args
            .asks
            .iter()
            .map(|&(caller, at_most)| {
                additions
                    .iter()
                    .filter(|addition| addition.caller_id == caller)
                    .take(at_most.get())
                    .copied()
                    .collect()
            })
            .collect();
        Ok(Shown { shown, through })
    }

    fn pushed(shown: Self::Shown) -> Self::Pushed {
        shown
    }

    fn push_changed(&self, (): &(), _changed: PushChanged<'_, Self>) {}

    fn push_connected(&self, (): &(), _connected: PushConnected<'_, Self>) {}

    fn push_marked(&self, (): &(), _marked: Marked<'_, Self>) {}
}

/// What the simulation and the snapshot writer last reported.
#[derive(Debug, Default)]
pub(super) struct RecordingObserver {
    entries_since_snapshot: Mutex<Option<Entries>>,
    snapshots_failed: AtomicU64,
}

impl RecordingObserver {
    pub(super) fn entries_since_snapshot(&self) -> Option<Entries> {
        *self.entries_since_snapshot.lock().expect("lock")
    }

    pub(super) fn snapshots_failed(&self) -> u64 {
        self.snapshots_failed.load(Ordering::SeqCst)
    }
}

impl SimulationObserver for RecordingObserver {
    fn on_entries_since_snapshot(&self, entries: Entries) {
        *self.entries_since_snapshot.lock().expect("lock") = Some(entries);
    }

    fn on_snapshot_failed(&self) {
        self.snapshots_failed.fetch_add(1, Ordering::SeqCst);
    }
}
