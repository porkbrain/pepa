use std::time::Duration;

use super::*;

#[tokio::test]
async fn a_mark_waits_for_the_passes_after_it() {
    static PASSES: PassCount = PassCount::new();
    let default_passes = PassCount::default();
    default_passes.record();
    assert_eq!(default_passes.mark().since(), Times(0));

    PASSES.record();
    let mark = PASSES.mark();
    assert_eq!(mark.since(), Times(0));
    let waiting = tokio::spawn(async move { mark.passed(Times(2), "two passes").await });
    PASSES.record();
    PASSES.record();
    waiting.await.expect("passed");
    assert_eq!(mark.since(), Times(2));
}

#[tokio::test(start_paused = true)]
#[expect(
    clippy::disallowed_methods,
    reason = "verifies holding tokio's paused test clock"
)]
async fn a_held_clock_moves_only_to_the_deadlines_the_test_moves_it_to() {
    static DUE: Deadlines = Deadlines::new();
    let default_deadlines = Deadlines::default();
    assert_eq!(default_deadlines.mark().latest(), None);

    let _clock = HeldClock::hold();
    let mut mark = DUE.mark();
    let started = Instant::now();
    let sleeping = tokio::spawn(async {
        let due = Instant::now() + Duration::from_secs(60);
        DUE.record(due);
        tokio::time::sleep_until(due).await;
    });
    mark.passed(Times(1), "one deadline recorded").await;
    let due = mark.next("the sleep's deadline").await;
    assert_eq!(due, started + Duration::from_secs(60));
    // Reading `next` advances the read cursor without resetting `since`.
    assert_eq!(mark.since(), Times(1));
    // Without HeldClock, waiting on an external thread auto-advances tokio's paused clock to `due`.
    let (done, waited) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || done.send(()));
    waited.await.expect("sent");
    assert_eq!(Instant::now(), started);
    assert!(!sleeping.is_finished(), "slept while the clock was held");
    advance_to(due).await;
    sleeping.await.expect("slept");
    assert_eq!(mark.latest(), Some(due));
    assert_eq!(mark.since(), Times(1));
}

#[tokio::test]
async fn a_future_is_counted_while_it_waits() {
    static STALLED: StalledFutureCount = StalledFutureCount::new();
    assert_eq!(
        StalledFutureCount::default().waiting_now(),
        WaitingFutures(0)
    );
    let (send, receive) = tokio::sync::oneshot::channel::<()>();
    let waiting = tokio::spawn(STALLED.watch(receive));
    until("the future waits", || {
        STALLED.waiting_now() == WaitingFutures(1)
    })
    .await;
    send.send(()).expect("sent");
    waiting.await.expect("joined").expect("received");
    assert_eq!(STALLED.waiting_now(), WaitingFutures(0));
    let dropped = tokio::spawn(STALLED.watch(std::future::pending::<()>()));
    until("the pending future waits", || {
        STALLED.waiting_now() == WaitingFutures(1)
    })
    .await;
    dropped.abort();
    until("the dropped future is let go", || {
        STALLED.waiting_now() == WaitingFutures(0)
    })
    .await;
}

#[tokio::test]
async fn waking_recorder_forwards_descriptions_and_wakes_on_updates() {
    let (snapshotter, _guard) = recording();
    let meta = Metadata::new("pepa_test_signals", metrics::Level::INFO, None);
    metrics::with_recorder(|recorder| {
        recorder.describe_counter("test_counter_total".into(), None, "Counter help.".into());
        recorder.describe_gauge("test_gauge".into(), None, "Gauge help.".into());
        recorder.describe_histogram("test_hist_seconds".into(), None, "Histogram help.".into());

        let counter =
            recorder.register_counter(&Key::from_static_name("test_counter_total"), &meta);
        counter.increment(2);
        counter.absolute(5);

        let gauge = recorder.register_gauge(&Key::from_static_name("test_gauge"), &meta);
        gauge.set(10.0);
        gauge.increment(3.0);
        gauge.decrement(1.0);

        let histogram =
            recorder.register_histogram(&Key::from_static_name("test_hist_seconds"), &meta);
        histogram.record(0.25);
    });

    until("all three metrics recorded", || {
        snapshotter.snapshot().into_vec().len() == 3
    })
    .await;
}
