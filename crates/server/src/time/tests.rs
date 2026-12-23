use std::sync::Arc;
use std::sync::mpsc::RecvTimeoutError;
use std::time::{Duration, Instant};

use pepa_primitives::Timestamp;

use super::held::HeldWall;
use super::{ServiceClock, WallClock};

fn minutes(n: u64) -> Duration {
    Duration::from_mins(n)
}

fn at(minutes_after: u64) -> Timestamp {
    Timestamp::since_unix_epoch(Duration::from_hours(24 * 365 * 56) + minutes(minutes_after))
}

#[test]
fn it_follows_the_wall_clock() {
    let start = Instant::now();
    let time = ServiceClock::starting_at(WallClock::System, at(0), start);
    assert_eq!(time.read(at(1), start + minutes(1)), at(1));
    assert_eq!(
        time.read(at(3), start + minutes(2)),
        at(3),
        "a step forward"
    );
}

#[test]
fn a_wall_clock_stepped_back_doesnt_stop_it() {
    let start = Instant::now();
    let time = ServiceClock::starting_at(WallClock::System, at(10), start);
    assert_eq!(time.read(at(0), start + minutes(1)), at(11));
    assert_eq!(time.read(at(1), start + minutes(2)), at(12));
}

#[test]
fn it_follows_the_wall_clock_again_once_it_is_ahead() {
    let start = Instant::now();
    let time = ServiceClock::starting_at(WallClock::System, at(10), start);
    assert_eq!(time.read(at(0), start + minutes(1)), at(11));
    assert_eq!(time.read(at(20), start + minutes(2)), at(20));
    assert_eq!(time.read(at(21), start + minutes(3)), at(21));
}

#[test]
fn milliseconds_lost_to_rounding_never_add_up() {
    let start = Instant::now();
    let time = ServiceClock::starting_at(WallClock::System, at(10), start);
    let tick = Duration::from_micros(1500);
    for n in 1..=1000 {
        time.read(at(0), start + tick * n);
    }
    assert_eq!(
        time.read(at(0), start + tick * 1000),
        at(10).saturating_add(tick * 1000)
    );

    // Sub-millisecond reads within the same wall-clock millisecond must not
    // overwrite the anchor and discard elapsed microseconds.
    let sub_ms = ServiceClock::starting_at(WallClock::System, at(10), start);
    assert_eq!(
        sub_ms.read(at(10), start + Duration::from_micros(600)),
        at(10)
    );
    assert_eq!(
        sub_ms.read(at(10), start + Duration::from_micros(1_200)),
        at(10).saturating_add(Duration::from_millis(1))
    );
}

#[test]
fn it_reaches_the_clock_of_a_restored_service() {
    let start = Instant::now();
    let time = ServiceClock::starting_at(WallClock::System, at(0), start);
    time.reach_at(at(10), start);
    assert_eq!(time.read(at(0), start + minutes(1)), at(11));
    time.reach_at(at(5), start + minutes(1));
    assert_eq!(time.read(at(0), start + minutes(2)), at(12), "never back");
}

#[test]
fn held_wall_drives_recv_until_and_wakes_on_channel_send_or_clock_advance() {
    let wall = HeldWall::starting_at(at(0));
    let clock = Arc::new(ServiceClock::new(WallClock::Held(Arc::clone(&wall))));
    assert_eq!(clock.now(), at(0));

    let (tx, rx) = wall.channel::<u32>();
    // Already-due deadline times out immediately even if a message is queued.
    tx.send(1).expect("sent");
    assert_eq!(clock.recv_until(&rx, at(0)), Err(RecvTimeoutError::Timeout));
    assert_eq!(clock.recv_until(&rx, at(1)), Ok(1));

    let thread_clock = Arc::clone(&clock);
    let waiter = wall.waiter();
    let handle = std::thread::spawn(move || {
        let _waiter = waiter;
        let first = thread_clock.recv_until(&rx, at(5));
        let second = thread_clock.recv_until(&rx, at(10));
        let third = thread_clock.recv_until(&rx, at(15));
        (first, second, third)
    });

    assert_eq!(wall.waited_on("first wait"), at(5));
    wall.move_to(at(5));
    assert_eq!(wall.waited_on("second wait"), at(10));
    tx.send(42).expect("sent");
    assert_eq!(wall.waited_on("third wait"), at(15));
    drop(tx);

    assert_eq!(
        handle.join().expect("joined"),
        (
            Err(RecvTimeoutError::Timeout),
            Ok(42),
            Err(RecvTimeoutError::Disconnected),
        )
    );
    clock.reach(at(25));
    assert_eq!(clock.now(), at(25));
}
