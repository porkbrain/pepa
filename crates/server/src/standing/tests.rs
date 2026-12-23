use std::collections::BTreeMap;
use std::time::Duration;

use pepa_primitives::{CallerId, ChangeSeq};

use super::{CallerStanding, Standing};

fn seq(n: u64) -> ChangeSeq {
    ChangeSeq::new(n).expect("valid seq")
}

#[test]
fn restored_and_changed_keep_applied_monotonic_and_gate_bans_by_change_seq() {
    let standing = Standing::new();
    let c1 = CallerId::from(1);
    let c2 = CallerId::from(2);

    let mut seen_banned = false;
    assert_eq!(
        standing.restored(
            seq(4),
            [(c1, CallerStanding::Banned), (c2, CallerStanding::Allowed)],
            |map| {
                seen_banned = map.get(&c1) == Some(&CallerStanding::Banned);
            },
        ),
        seq(4)
    );
    assert!(seen_banned);
    assert!(standing.is_banned(c1));
    assert!(standing.is_allowed(c2));
    assert!(standing.banned_since(c1, Some(seq(4))));
    assert!(
        !standing.banned_since(c1, Some(seq(5))),
        "newer credential may follow an unapplied unban"
    );

    // Older ChangeSeq never rewinds `applied`, while caller updates still land.
    assert_eq!(
        standing.changed(
            seq(3),
            &BTreeMap::from([(c1, CallerStanding::Allowed)]),
            |_| {}
        ),
        seq(4)
    );
    assert!(standing.is_allowed(c1));
    assert!(!standing.is_banned(c1));
}

#[tokio::test(start_paused = true)]
async fn reached_wakes_when_target_arrives_and_times_out_otherwise() {
    let standing = std::sync::Arc::new(Standing::new());
    let waiter = {
        let standing = std::sync::Arc::clone(&standing);
        tokio::spawn(async move { standing.reached(seq(3), Duration::from_secs(5)).await })
    };
    tokio::task::yield_now().await;
    assert_eq!(standing.waiting_count().get(), 1);
    standing.changed(seq(2), &BTreeMap::new(), |_| {});
    tokio::task::yield_now().await;
    assert!(!waiter.is_finished());

    standing.changed(seq(3), &BTreeMap::new(), |_| {});
    assert!(waiter.await.expect("joined"));
    assert_eq!(standing.waiting_count().get(), 0);

    let timed_out = {
        let standing = std::sync::Arc::clone(&standing);
        tokio::spawn(async move { standing.reached(seq(9), Duration::from_secs(2)).await })
    };
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(!timed_out.await.expect("joined"));
}
