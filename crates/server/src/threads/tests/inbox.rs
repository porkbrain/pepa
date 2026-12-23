use std::sync::{Arc, Mutex};
use std::time::Duration;

use pepa_example_counter::{
    ADDITIONS_INBOX, Addition, AdditionsInbox, CounterChange, CounterDelta, TABLES,
    stored_additions,
};
use pepa_lifecycle::Seq;
use pepa_primitives::sqlite::WalCheckpoints;
use pepa_primitives::{CallerId, Limit};
use pepa_store::{FactCount, FactNumber, Heads, Store, Takeover};

use super::counter_service::ServedAdditions;
use super::harness::{
    AtHand, CALLER, EPOCH, Harness, History, STAKE, add, answered, changes, wall_at_start,
};
use crate::inbox::{
    InboxEvent, InboxHandle, InboxHooks, InboxHooksArgs, InboxThread, ShownItems, collect_until,
};
use crate::testing::scratch;
use crate::threads::{StoreMeter, StoreMeterObserver, Work};

fn addition(fact: u64, delta: i64) -> Addition {
    Addition {
        fact: FactNumber::new(fact),
        caller_id: CALLER,
        delta: CounterDelta::new(delta),
    }
}

fn shown_to(inbox: &InboxHandle<ServedAdditions>, caller: CallerId) -> ShownItems<Vec<Addition>> {
    inbox
        .shown(caller, Limit::new(100))
        .blocking_recv()
        .expect("answered")
        .expect("shown")
}

/// [`CALLER`] in one room, refunded an hour after the wall clock's start, and
/// the additions stored so far: what they got, and their stake.
fn one_room() -> (History, [Addition; 2]) {
    let deadline = wall_at_start().saturating_add(Duration::from_hours(1));
    let history = History::new().rooms(wall_at_start(), &[deadline]);
    (history, [addition(1, 100), addition(2, -i64::from(STAKE))])
}

#[test]
fn a_logged_entry_s_facts_reach_the_running_inbox() {
    let mut harness = Harness::start();
    harness.send([Work::Start(EPOCH)]);
    collect_until(&harness.inbox_events, |event| {
        event == InboxEvent::CaughtUp(FactNumber::ZERO)
    });
    harness.send([harness.command(1, add(5))]);
    assert_eq!(harness.reply(), answered(1, 5));
    collect_until(&harness.inbox_events, |event| {
        event == InboxEvent::CaughtUp(FactNumber::new(1))
    });
    let stored = stored_additions(&harness.observer).expect("stored");
    assert_eq!(stored, [addition(1, 5)]);
}

#[test]
fn the_simulation_runs_on_after_the_inbox_halts_at_a_fact_it_can_t_fold() {
    let mut harness = Harness::start();
    let mut history = History::new().command(wall_at_start(), CALLER, add(5));
    history.entries[0].facts[0].data = vec![0xff; 3];
    harness.log(&history);
    harness.restore();
    harness.send([Work::Start(EPOCH)]);
    collect_until(&harness.inbox_events, |event| {
        event == InboxEvent::Halted(FactNumber::new(1))
    });

    harness.send([harness.command(1, add(2))]);
    assert_eq!(harness.reply(), answered(1, 7));
    let shown = shown_to(&harness.inbox, CALLER);
    assert_eq!(shown.through, FactNumber::ZERO, "the inbox still answers");
    let mut finished = harness.finish();
    assert!(
        finished.events.try_recv().is_err(),
        "the lifecycle heard of it"
    );
    assert_eq!(finished.log_head(), Seq::new(2));
    let folded = finished.observer.facts_folded(ADDITIONS_INBOX);
    assert_eq!(folded.expect("folded"), FactNumber::ZERO);
    let unfolded = finished.observer.unfolded_facts();
    assert_eq!(unfolded.expect("unfolded"), FactCount::new(2));
}

#[test]
fn the_running_simulation_hands_over_the_facts_a_quiet_wake_reports() {
    let mut harness = Harness::start();
    let (history, stored) = one_room();
    harness.log(&history);
    harness.restore();
    harness.send([Work::Start(EPOCH)]);
    harness.settle();
    assert_eq!(shown_to(&harness.inbox, CALLER).shown, stored);

    let deadline = harness
        .wall
        .waited_on("the simulation waits for the refund");
    assert_eq!(Some(deadline), history.counter.app().next_due());
    harness.wall.move_to(deadline);
    collect_until(&harness.inbox_events, |event| {
        event == InboxEvent::HandedOver(FactCount::new(1))
    });
    let shown = shown_to(&harness.inbox, CALLER);
    let [got, staked] = stored;
    assert_eq!(
        shown.shown,
        [got, staked, addition(3, i64::from(STAKE))],
        "the refund, pending"
    );
    assert_eq!(shown.through, FactNumber::new(3));
    assert_eq!(harness.finish().log_head(), history.head(), "logged");
}

/// Each fact handed over pending is numbered as the entry that stores it
/// numbers it, and once stored it is no longer pending.
#[test]
fn facts_handed_over_pending_are_stored_by_the_next_entry_under_their_numbers_and_not_twice() {
    let (history, _) = one_room();
    let mut at_hand = AtHand::after(&history);
    at_hand.simulation.start_epoch(EPOCH);
    let stored = at_hand.observer.heads().expect("heads");
    assert_eq!(
        stored,
        Heads {
            log: history.head(),
            facts: FactNumber::new(2),
        }
    );

    at_hand.wake_at(history.counter.app().next_due().expect("a room"));
    at_hand.simulation.hand_over_pending_facts();
    collect_until(&at_hand.inbox_events, |event| {
        event == InboxEvent::HandedOver(FactCount::new(1))
    });
    let reported = at_hand.simulation.state().pending_facts().facts.to_vec();
    let pending = shown_to(&at_hand.inbox, CALLER);
    assert_eq!(pending.shown.last(), Some(&addition(3, i64::from(STAKE))));

    let (entry, _outcome) = changes(&[(1, CounterChange::Unfrozen)]);
    assert!(at_hand.simulation.changes(entry).is_continue());
    at_hand.simulation.hand_over_pending_facts();
    assert_eq!(
        at_hand.observer.heads().expect("heads"),
        Heads {
            log: history.head().next(),
            facts: FactNumber::new(3),
        }
    );
    let numbered: Vec<_> = at_hand
        .observer
        .facts_after(stored.facts, Limit::new(10))
        .expect("facts")
        .into_iter()
        .map(|stored| stored.fact)
        .collect();
    assert_eq!(numbered, reported);
    assert_eq!(shown_to(&at_hand.inbox, CALLER), pending, "shown once");
}

#[derive(Default)]
struct RecordingMeterObserver {
    unfolded: Mutex<Option<FactCount>>,
}

impl StoreMeterObserver for RecordingMeterObserver {
    fn on_unfolded_facts(&self, unfolded: FactCount) {
        *self.unfolded.lock().expect("lock") = Some(unfolded);
    }
}

#[tokio::test]
async fn store_meter_reports_unfolded_facts_even_without_a_running_inbox() {
    let dir = scratch();
    let path = dir.path().join("service.sqlite");
    let observer = Arc::new(RecordingMeterObserver::default());
    let mut meter = StoreMeter::with_observer(path.clone(), TABLES, Arc::clone(&observer));
    let recorded = || *observer.unfolded.lock().expect("lock");

    // Before the store exists, measuring does not fail or report a stale count.
    meter.measure().await;
    assert_eq!(recorded(), None);

    let mut store = Store::open(&path, WalCheckpoints::Sqlite, TABLES).expect("open");
    let head = store.head().expect("head");
    assert_eq!(store.take_over(head).expect("take over"), Takeover::Won);
    let mut history = History::new();
    for delta in 1..=4 {
        history = history.command(wall_at_start(), CALLER, add(delta));
    }
    store.append(EPOCH, &history.entries).expect("append");

    // No inbox thread is running (as when it stopped or died); meter still sees lag.
    meter.measure().await;
    assert_eq!(recorded(), Some(FactCount::new(4)));

    // Once an inbox catches up, the count returns to 0.
    let (tx, rx) = std::sync::mpsc::channel();
    let mut inbox = InboxThread::with_hooks(InboxHooksArgs {
        inbox: ServedAdditions(AdditionsInbox {
            additions_per_write: Limit::new(100),
        }),
        path,
        checkpoints: WalCheckpoints::Sqlite,
        hooks: InboxHooks::observed(tx),
    });
    inbox.start(EPOCH);
    collect_until(&rx, |e| e == InboxEvent::CaughtUp(FactNumber::new(4)));
    meter.measure().await;
    assert_eq!(recorded(), Some(FactCount::ZERO));
}
