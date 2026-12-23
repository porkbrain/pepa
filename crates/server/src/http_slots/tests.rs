use std::sync::{Arc, Mutex, OnceLock, Weak};

use pepa_primitives::{CallerId, Limit};

use super::{HttpSlotLimits, HttpSlots, HttpSlotsObserver, NoSlot, SlotCount};

#[derive(Debug, Default)]
struct CountingObserver {
    slots: OnceLock<Weak<HttpSlots<Arc<Self>>>>,
    seen_on_acquire: Mutex<Vec<SlotCount>>,
    seen_on_release: Mutex<Vec<SlotCount>>,
}

impl HttpSlotsObserver for Arc<CountingObserver> {
    fn on_acquired(&self, _caller: CallerId) {
        if let Some(slots) = self.slots.get().and_then(Weak::upgrade) {
            self.seen_on_acquire
                .lock()
                .expect("lock")
                .push(slots.count());
        }
    }

    fn on_released(&self, _caller: CallerId) {
        if let Some(slots) = self.slots.get().and_then(Weak::upgrade) {
            self.seen_on_release
                .lock()
                .expect("lock")
                .push(slots.count());
        }
    }
}

#[test]
fn enforces_per_caller_and_total_caps_and_runs_observer_outside_table_lock() {
    let observer = Arc::new(CountingObserver::default());
    let limits = HttpSlotLimits {
        per_caller: Limit::new(2),
        total: Some(Limit::new(3)),
    };
    let slots = HttpSlots::with_observer(limits, Arc::clone(&observer));
    observer
        .slots
        .set(Arc::downgrade(&slots))
        .expect("set once");
    assert_eq!(slots.limits(), limits);
    assert!(slots.is_empty());
    assert_eq!(slots.count(), SlotCount::ZERO);

    let c1 = CallerId::from(1_u32);
    let c2 = CallerId::from(2_u32);

    let s1_a = slots.acquire(c1).expect("c1 first");
    let s1_b = slots.acquire(c1).expect("c1 second");
    assert_eq!(s1_a.caller(), c1);
    assert_eq!(slots.caller_count(c1), SlotCount::new(2));
    assert_eq!(slots.acquire(c1).expect_err("per-caller cap"), NoSlot::Full);

    let s2_a = slots.acquire(c2).expect("c2 first");
    assert_eq!(slots.count(), SlotCount::new(3));
    // Service-wide cap of 3 reached even though c2 only holds 1 of 2.
    assert_eq!(slots.acquire(c2).expect_err("total cap"), NoSlot::Full);

    drop(s1_a);
    assert_eq!(slots.caller_count(c1), SlotCount::new(1));
    assert_eq!(slots.count(), SlotCount::new(2));
    let s2_b = slots.acquire(c2).expect("c2 second after c1 released");

    drop(s1_b);
    drop(s2_a);
    drop(s2_b);
    assert!(slots.is_empty());
    assert_eq!(slots.count(), SlotCount::ZERO);
    assert_eq!(slots.caller_count(c1), SlotCount::ZERO);
    assert_eq!(slots.caller_count(c2), SlotCount::ZERO);
    assert_eq!(
        *observer.seen_on_acquire.lock().expect("lock"),
        [
            SlotCount::new(1),
            SlotCount::new(2),
            SlotCount::new(3),
            SlotCount::new(3),
        ]
    );
    assert_eq!(
        *observer.seen_on_release.lock().expect("lock"),
        [
            SlotCount::new(2),
            SlotCount::new(2),
            SlotCount::new(1),
            SlotCount::ZERO,
        ]
    );
}

#[tokio::test]
async fn close_wakes_stopping_drain_and_refuses_new_slots() {
    let slots = HttpSlots::new(HttpSlotLimits::per_caller(Limit::new(2)));
    let c1 = CallerId::from(1_u32);
    let held = slots.acquire(c1).expect("held before close");
    let drain = slots.stopping();
    assert!(!slots.is_closing());
    assert!(!drain.is_started());

    slots.close();
    drain.started().await;
    assert!(slots.is_closing());
    assert!(drain.is_started());
    assert_eq!(slots.acquire(c1).expect_err("closing"), NoSlot::Closing);

    drop(held);
    assert!(slots.is_empty());
}
