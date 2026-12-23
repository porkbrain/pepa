use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt;
use pepa_frames::ReopenIn;
use pepa_primitives::{CallerId, Freeze, Limit};

use super::super::*;
use super::harness::{TestClients, seq};
use crate::conf::{REOPEN_EVERY, REOPENS};
use crate::standing::CallerStanding;

/// Room for every connection a test registers.
const ROOM: Limit = Limit::new(10);

#[test]
fn a_caller_with_several_connections_counts_once() {
    let clients = Arc::new(TestClients::new());
    let [one, two] = [1, 2].map(CallerId::from);
    let first = clients.register(one, ROOM).expect("registered");
    let second = clients.register(one, ROOM).expect("registered");
    let other = clients.register(two, ROOM).expect("registered");
    let recorded = || {
        let r = clients.observer.recorded();
        (r.callers, r.sockets_open, r.sockets_closing)
    };
    assert_eq!(clients.caller_count(), CallerCount::new(2));
    assert_eq!(recorded(), (CallerCount::new(2), 3, 0));
    assert_eq!(clients.online(), [one, two].into());
    assert_eq!(first.unregister(), LastOfCaller::No);
    assert_eq!(clients.caller_count(), CallerCount::new(2));
    assert_eq!(second.unregister(), LastOfCaller::Yes);
    assert_eq!(clients.online(), [two].into());
    other.ending();
    assert_eq!(recorded(), (CallerCount::new(1), 0, 1));
    assert_eq!(other.unregister(), LastOfCaller::Yes);
    assert_eq!(clients.caller_count(), CallerCount::ZERO);
    assert_eq!(recorded(), (CallerCount::ZERO, 0, 0));
}

#[test]
fn a_restored_service_brings_its_bans() {
    let clients = Arc::new(TestClients::new());
    let caller = CallerId::from(1);
    let open = clients.register(caller, ROOM).expect("registered");
    clients.restored(seq(4), Freeze::Unfrozen, [(caller, CallerStanding::Banned)]);
    assert_eq!(*open.close.borrow(), Some(ServerClose::Banned));
    assert_eq!(
        clients.register(caller, ROOM).err(),
        Some(Unregistered::Banned)
    );
    assert_eq!(
        clients.hold_http(caller, Some(seq(4))).err(),
        Some(NoHttpSlot::Banned)
    );
    assert!(clients.hold_http(caller, Some(seq(5))).is_ok());
    assert_eq!(clients.applied_change(), seq(4));
}

#[test]
fn an_older_change_never_moves_the_applied_change_back() {
    let clients = Arc::new(TestClients::new());
    let caller = CallerId::from(1);
    clients.restored(seq(4), Freeze::Unfrozen, [(caller, CallerStanding::Banned)]);
    clients.changed(seq(3), &BTreeMap::from([(caller, CallerStanding::Allowed)]));
    assert_eq!(clients.applied_change(), seq(4));
    assert!(clients.register(caller, ROOM).is_ok());
    assert!(clients.hold_http(caller, Some(seq(4))).is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_caller_opens_only_so_many_sockets_in_a_row() {
    let clients = Arc::new(TestClients::new());
    let opens = |caller: u32| clients.register(CallerId::from(caller), ROOM).map(drop);
    for _ in 0..REOPENS.get() {
        opens(1).expect("opened");
    }
    let refused_for = |wait: Duration| Err(Unregistered::TooOften(ReopenIn(wait)));
    assert_eq!(opens(1), refused_for(REOPEN_EVERY));
    opens(2).expect("another caller opened");
    let early = Duration::from_secs(4);
    let rest = REOPEN_EVERY.saturating_sub(early);
    tokio::time::advance(early).await;
    assert_eq!(opens(1), refused_for(rest), "told the rest");
    tokio::time::advance(rest).await;
    opens(1).expect("opened once more");
    assert_eq!(opens(1), refused_for(REOPEN_EVERY));
    let all = u32::try_from(REOPENS.get()).expect("small");
    tokio::time::advance(REOPEN_EVERY * all).await;
    opens(3).expect("a third caller opened");
    assert_eq!(
        clients.reopening_count(),
        CallerCount::new(1),
        "the others forgotten"
    );
    for _ in 0..REOPENS.get() {
        opens(1).expect("opened");
    }
}

#[test]
fn dropping_a_registered_connection_releases_its_slot() {
    let clients = Arc::new(TestClients::new());
    let two_at_once = Limit::new(2);
    let register = |caller: u32| clients.register(CallerId::from(caller), two_at_once);
    let first = register(1).expect("registered");
    let second = register(2).expect("registered");
    assert_eq!(register(3).err(), Some(Unregistered::Full));
    drop(first);
    drop(second);
    assert_eq!(clients.connection_count().get(), 0);
    assert_eq!(clients.caller_count(), CallerCount::ZERO);
    assert!(clients.online().is_empty());
    assert!(clients.closed().now_or_never().is_some());
    assert!(register(3).is_ok());
}
