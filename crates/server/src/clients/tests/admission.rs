//! Who gets in, who is refused and told why, and who holds a handshake slot
//! meanwhile.

use std::future::poll_fn;
use std::net::Ipv4Addr;
use std::os::fd::AsRawFd;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use futures_util::FutureExt;
use pepa_frames::{Close, ReopenIn, Unauthorized};
use pepa_lifecycle::{CloseReason, Intake};
use pepa_listener::testing::{FIRST_REQUESTS_DUE, TLS_DUE};
use pepa_primitives::{CallerId, Limit};
use pepa_test_signals::{DeadlineMark, HeldClock, PassMark, Times, advance_to, until};
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;

use super::super::http::{self, Ended, ServeHttpArgs};
use super::super::*;
use super::harness::{
    Asked, HOST, JOIN_WAIT, Listener, Setup, TEST_TLS, TestClients, TestServer, TestSocket,
    TokenIs, closed_with, code, ended_cleanly, refused, seq, server_name, tcp, tcp_from, tls,
    tls_over, token, token_after, token_that, upgrade_over, upgrade_over_tls, welcomed,
};
use super::observer::{Accepting, RecordingObserver};
use crate::conf::{
    ACCEPT_START_RETRY, HANDSHAKES_PER_ADDRESS, PER_CALLER, REOPEN_EVERY, REOPENS, STALLED_AFTER,
    TLS_TIMEOUT,
};
use crate::events::ClientLimits;
use crate::standing::CallerStanding::{Allowed, Banned};
use crate::testing::{ANSWERS_STARTED, CHANGE_CHECKS, SLOT_WAITS};

/// Waits until a newcomer waits for a slot, or wrongly got one.
async fn started_or_waits(started: &DeadlineMark<'_>, waits: &PassMark<'_>) {
    until("the newcomer waits for a slot", || {
        waits.since() > Times(0) || started.since() > Times(0)
    })
    .await;
    assert_eq!(started.since(), Times(0), "got a slot");
}

/// The newcomer's socket, which must get its slot without waiting for one
/// since the mark.
async fn upgraded_without_a_wait(
    newcomer: JoinHandle<TestSocket>,
    waits: &PassMark<'_>,
) -> TestSocket {
    tokio::select! {
        biased;
        socket = newcomer => socket.expect("upgraded"),
        () = waits.passed(Times(1), "the newcomer waits for a slot") => {
            panic!("closed nobody for the newcomer")
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_full_service_turns_new_callers_away() {
    let server = Setup {
        max_connections: Limit::new(2),
        ..Setup::default()
    }
    .start();
    let _first = server.connect(1).await;
    let _second = server.connect(2).await;
    let mut third = server.open(&token(3)).await;
    assert_eq!(refused(&mut third).await.code, code(Close::Full));
}

#[tokio::test(start_paused = true)]
async fn a_new_connection_replaces_its_callers_oldest() {
    let server = Setup {
        max_connections: Limit::new(PER_CALLER.get() + 1),
        ..Setup::default()
    }
    .start();
    let mut oldest = server.connect(1).await;
    let mut others = Vec::new();
    for _ in 1..PER_CALLER.get() {
        others.push(server.connect(1).await);
    }
    let _newest = server.connect(1).await;
    assert_eq!(server.recorded().sockets_closing, 1);
    assert_eq!(closed_with(&mut oldest).await.code, code(Close::Replaced));
    drop(oldest);
    server.connections_become(PER_CALLER.get()).await;
}

#[tokio::test(start_paused = true)]
async fn a_ban_closes_its_callers_connections_and_refuses_their_upgrades() {
    let server = TestServer::start();
    let banned = server.connect(1).await;
    let also = server.connect(1).await;
    let _other = server.connect(2).await;
    server.apply_change(seq(1), &[(CallerId::from(1), Banned)]);
    assert_eq!(server.recorded().sockets_closing, 2);
    for mut socket in [banned, also] {
        assert_eq!(closed_with(&mut socket).await.code, code(Close::Banned));
        ended_cleanly(socket).await;
    }
    let mut again = server.open(&token(1)).await;
    assert_eq!(refused(&mut again).await.code, code(Close::Banned));
    ended_cleanly(again).await;
    server.connections_become(1).await;
    server.apply_change(seq(2), &[(CallerId::from(1), Allowed)]);
    let _back = server.connect(1).await;
    assert_eq!(server.clients.applied_change(), seq(2));
}

/// On a held clock, so the wait for the change doesn't run out on a busy
/// machine.
#[tokio::test(start_paused = true)]
async fn an_upgrade_waits_for_the_change_its_token_names() {
    let server = Setup {
        join_wait: Some(JOIN_WAIT),
        ..Setup::default()
    }
    .start();
    server.push_service(0);
    let upgrade = server.opening(token_after(CallerId::from(1), seq(3)));
    server.one_waits_for_a_change().await;
    server.apply_change(seq(2), &[]);
    // Let in at once, after the waiting upgrade saw the change too.
    let _fence = server
        .connect_with(&token_after(CallerId::from(3), seq(2)))
        .await;
    assert_eq!(
        server.clients.waiting_for_change().get(),
        1,
        "upgraded before the service had its changes"
    );
    assert!(!upgrade.is_finished());
    server.apply_change(seq(3), &[]);
    let mut socket = upgrade.await.expect("upgraded");
    welcomed(&mut socket).await;
    let _caught_up = server
        .connect_with(&token_after(CallerId::from(2), seq(3)))
        .await;
}

#[tokio::test(start_paused = true)]
async fn a_caller_the_service_knows_waits_only_for_their_own_unban() {
    let server = Setup {
        join_wait: Some(JOIN_WAIT),
        ..Setup::default()
    }
    .start();
    server.push_service(0);
    server.apply_change(
        seq(2),
        &[(CallerId::from(1), Allowed), (CallerId::from(2), Banned)],
    );
    let _known = server
        .connect_with(&token_after(CallerId::from(1), seq(9)))
        .await;
    let unbanned = server.opening(token_after(CallerId::from(2), seq(3)));
    server.one_waits_for_a_change().await;
    assert!(
        !unbanned.is_finished(),
        "upgraded before the service had their unban"
    );
    server.apply_change(seq(3), &[(CallerId::from(2), Allowed)]);
    welcomed(&mut unbanned.await.expect("upgraded")).await;
}

#[tokio::test(start_paused = true)]
async fn an_upgrade_whose_change_doesnt_come_is_told_the_service_is_behind() {
    let server = Setup {
        join_wait: Some(JOIN_WAIT),
        ..Setup::default()
    }
    .start();
    let upgrade = server.opening(token_after(CallerId::from(1), seq(3)));
    server.one_waits_for_a_change().await;
    tokio::time::advance(JOIN_WAIT.saturating_sub(Duration::from_secs(1))).await;
    // An earlier change wakes the wait, which then gives up if it is due.
    let checks = CHANGE_CHECKS.mark();
    server.apply_change(seq(2), &[]);
    checks
        .passed(Times(1), "the waiting upgrade checked the change")
        .await;
    assert_eq!(
        server.clients.waiting_for_change().get(),
        1,
        "gave up early"
    );
    tokio::time::advance(Duration::from_secs(1)).await;
    let mut socket = upgrade.await.expect("upgraded");
    assert_eq!(refused(&mut socket).await.code, code(Close::Behind));
    ended_cleanly(socket).await;
    assert_eq!(server.handshakes_ended(1).await, [HandshakeOutcome::Behind]);
}

#[tokio::test(start_paused = true)]
async fn a_handshake_is_timed_by_its_steps_and_its_wait_for_a_change() {
    let server = Setup {
        join_wait: Some(JOIN_WAIT),
        ..Setup::default()
    }
    .start();
    server.push_service(0);
    let [in_tls, asking, joining] = [1, 2, 4].map(Duration::from_secs);
    let started = TLS_DUE.mark();
    let stream = tcp(server.address).await;
    started.passed(Times(1), "TLS started").await;
    tokio::time::advance(in_tls).await;
    let finished = FIRST_REQUESTS_DUE.mark();
    let stream = tls_over(stream).await.expect("tls connect");
    finished.passed(Times(1), "TLS finished").await;
    tokio::time::advance(asking).await;
    let upgrade = tokio::spawn(async move {
        let token = token_after(CallerId::from(1), seq(3));
        upgrade_over_tls(stream, Asked::with_token(&token))
            .await
            .expect("upgraded")
    });
    server.one_waits_for_a_change().await;
    tokio::time::advance(joining).await;
    server.apply_change(seq(3), &[(CallerId::from(1), Allowed)]);
    welcomed(&mut upgrade.await.expect("upgraded")).await;
    // Known now, so let in without a wait.
    let _again = server
        .connect_with(&token_after(CallerId::from(1), seq(3)))
        .await;

    assert_eq!(
        server.recorded().timings,
        [
            HandshakeTimings {
                total: in_tls + asking + joining,
                tls: in_tls,
                request: asking,
                join: Some(joining),
            },
            HandshakeTimings {
                total: Duration::ZERO,
                tls: Duration::ZERO,
                request: Duration::ZERO,
                join: None,
            },
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_server_that_fails_to_start_accepting_tries_again() {
    let server = Setup {
        listener: Listener::File,
        ..Setup::default()
    }
    .start();
    for tries in 1..=2 {
        server
            .records(&format!("{tries} failures to start accepting"), |r| {
                r.accept_start_failures == tries
            })
            .await;
        assert_eq!(server.recorded().accepting, Some(Accepting::No));
        tokio::time::advance(ACCEPT_START_RETRY).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_server_out_of_file_descriptors_as_it_starts_accepts_once_it_has_one() {
    let server = TestServer::start();
    let out_of_files = OutOfFiles::now();
    server
        .records("a failure to start accepting", |r| {
            r.accept_start_failures > 0
        })
        .await;
    assert_eq!(server.recorded().accepting, Some(Accepting::No));
    drop(out_of_files);
    tokio::time::advance(ACCEPT_START_RETRY).await;
    let _socket = server.connect(1).await;
    assert_eq!(server.recorded().accept_start_failures, 1, "failed again");
    assert_eq!(server.recorded().accepting, Some(Accepting::Yes));
}

/// Takes every file descriptor the process may open, by lowering its limit
/// to the lowest one free and holding that, until dropped. Nextest runs each
/// test in a process of its own.
struct OutOfFiles {
    limit: Rlimit,
    _held: std::fs::File,
}

impl OutOfFiles {
    fn now() -> Self {
        let limit = getrlimit(Resource::Nofile);
        let held = std::fs::File::open("/dev/null").expect("a file");
        // A file opens as the lowest descriptor free, so every one below is
        // taken.
        let lowest_free = u64::try_from(held.as_raw_fd()).expect("a descriptor");
        let lowered = Rlimit {
            current: Some(lowest_free + 1),
            maximum: limit.maximum,
        };
        setrlimit(Resource::Nofile, lowered).expect("a lower limit");
        Self { limit, _held: held }
    }
}

impl Drop for OutOfFiles {
    fn drop(&mut self) {
        setrlimit(Resource::Nofile, self.limit).expect("the limit back");
    }
}

#[tokio::test(start_paused = true)]
async fn a_service_without_outside_changes_waits_for_none() {
    let server = TestServer::start();
    let _socket = server
        .connect_with(&token_after(CallerId::from(1), seq(3)))
        .await;
}

/// On a held clock, so the silent connection's TLS handshake doesn't time
/// out and give its slot back on a busy machine, nor wait long enough for a
/// newcomer to close it.
#[tokio::test(start_paused = true)]
async fn connections_wait_for_a_free_handshake_slot() {
    let server = Setup {
        max_handshakes: Limit::new(1),
        ..Setup::default()
    }
    .start();
    let silent = tcp(server.address).await;
    server
        .records("the silent connection took the slot", |r| {
            r.handshake_slots_in_use == 1
        })
        .await;
    let started = TLS_DUE.mark();
    let waits = SLOT_WAITS.mark();
    let waiting = server.opening(token(1));
    started_or_waits(&started, &waits).await;
    assert!(
        !waiting.is_finished(),
        "upgraded while the only slot was taken"
    );
    drop(silent);
    welcomed(&mut waiting.await.expect("upgraded")).await;
}

#[tokio::test(start_paused = true)]
async fn a_refused_token_closes_the_connection_saying_why() {
    let server = TestServer::start();
    let mut outcomes = Vec::new();
    for (is, reason, outcome) in [
        (TokenIs::Expired, Unauthorized::Expired, "expired"),
        (
            TokenIs::Untrusted,
            Unauthorized::UnknownKey,
            "untrusted_key",
        ),
        (
            TokenIs::ForOtherService,
            Unauthorized::WrongService,
            "elsewhere",
        ),
    ] {
        let mut socket = server.open(&token_that(is, 1)).await;
        let frame = refused(&mut socket).await;
        assert_eq!(frame.code, code(Close::Unauthorized));
        assert_eq!(frame.reason.as_str(), reason.reason());
        ended_cleanly(socket).await;
        outcomes.push(HandshakeOutcome::AuthRefused(outcome));
        assert_eq!(server.handshakes_ended(outcomes.len()).await, outcomes);
    }
    assert_eq!(server.clients.connection_count().get(), 0);
}

#[tokio::test(start_paused = true)]
async fn an_upgrade_without_a_token_is_accepted_only_to_be_told_why() {
    let server = TestServer::start();
    let mut socket = server.open_asking(Asked::default()).await;
    let frame = refused(&mut socket).await;
    assert_eq!(frame.code, code(Close::Unauthorized));
    assert_eq!(frame.reason.as_str(), "no credentials");
    assert_eq!(server.clients.connection_count().get(), 0);
}

/// So each tab may be another caller, in a debug build only.
#[tokio::test(start_paused = true)]
async fn a_debug_build_takes_a_token_from_the_upgrades_query() {
    let server = TestServer::start();
    let mut socket = server
        .open_asking(Asked {
            // Over a token for another caller, as in a browser signed in as one.
            token: Some(&token(2)),
            query_token: Some(&token(1)),
            ..Asked::default()
        })
        .await;
    assert_eq!(welcomed(&mut socket).await, CallerId::from(1));
    assert_eq!(server.clients.online(), [CallerId::from(1)].into());
}

#[tokio::test(start_paused = true)]
async fn an_outdated_client_is_told_so() {
    let server = TestServer::start();
    let mut socket = server
        .open_asking(Asked {
            protocol: "test-v0",
            token: Some(&token(1)),
            ..Asked::default()
        })
        .await;
    assert_eq!(refused(&mut socket).await.code, code(Close::Outdated));
    assert_eq!(server.clients.connection_count().get(), 0);
}

/// 1012 sends clients to the successor at once, 1001 tells them to back off.
#[tokio::test(start_paused = true)]
async fn closing_tells_clients_why_and_waits_for_them() {
    for (reason, close) in [
        (CloseReason::Handoff, Close::Restart),
        (CloseReason::Shutdown, Close::Away),
    ] {
        let server = TestServer::start();
        let sockets = [server.connect(1).await, server.connect(2).await];
        let mut closed = std::pin::pin!(server.clients.closed());
        assert!(
            closed.as_mut().now_or_never().is_none(),
            "closed while clients were connected"
        );
        server.clients.close_all(reason);
        for mut socket in sockets {
            assert_eq!(closed_with(&mut socket).await.code, code(close));
            ended_cleanly(socket).await;
        }
        closed.await;

        let mut late = server.open(&token(3)).await;
        assert_eq!(refused(&mut late).await.code, code(close));
    }
}

#[tokio::test(start_paused = true)]
async fn a_client_that_doesnt_speak_tls_is_counted_and_gives_up_its_slot() {
    let server = TestServer::start();
    let mut stream = tcp(server.address).await;
    stream
        .write_all(b"GET / HTTP/1.1\r\nHost: service.test\r\n\r\n")
        .await
        .expect("sent");
    assert_eq!(
        server.handshakes_ended(1).await,
        [HandshakeOutcome::TlsFailed]
    );
    assert_eq!(server.recorded().handshake_slots_in_use, 0);
}

#[tokio::test(start_paused = true)]
async fn a_client_silent_through_the_tls_handshake_gives_up_its_slot() {
    let server = Setup {
        max_handshakes: Limit::new(1),
        ..Setup::default()
    }
    .start();
    let mut started = TLS_DUE.mark();
    let connected = tokio::time::Instant::now();
    let _silent = tcp(server.address).await;
    let due = started.next("the silent connection's TLS started").await;
    assert_eq!(due, connected + TLS_TIMEOUT);
    advance_to(due).await;
    assert_eq!(
        server.handshakes_ended(1).await,
        [HandshakeOutcome::TlsTimeout]
    );
    let _socket = server.connect(1).await;
}

#[tokio::test(start_paused = true)]
async fn a_client_that_leaves_before_asking_for_the_upgrade_is_counted() {
    let server = TestServer::start();
    drop(tls(server.address).await);
    // Its handshake takes many turns, in which the first one's end is seen.
    let _other = server.connect(1).await;
    assert_eq!(server.recorded().http_ends, [HttpEnd::Closed]);
}

/// Any host under the token's domain could run a page that opens a socket,
/// and the browser would send the token with it.
#[tokio::test(start_paused = true)]
async fn an_upgrade_from_another_origin_is_refused_where_only_the_same_is_allowed() {
    let server = Setup {
        origin: OriginPolicy::SameOrigin,
        ..Setup::default()
    }
    .start();
    let own = format!("https://{HOST}");
    let token = token(1);
    for (origin, is_foreign) in [
        (Some("https://evil.test"), true),
        (Some(own.as_str()), false),
        (None, false),
    ] {
        let mut socket = server
            .open_asking(Asked {
                token: Some(&token),
                origin,
                ..Asked::default()
            })
            .await;
        if is_foreign {
            let frame = refused(&mut socket).await;
            assert_eq!(frame.code, code(Close::Unauthorized));
            assert_eq!(frame.reason.as_str(), "another origin");
        } else {
            welcomed(&mut socket).await;
        }
    }
}

/// So whoever issues tokens renews what changed since, such as the latest
/// change.
#[tokio::test(start_paused = true)]
async fn an_upgrade_with_a_token_due_for_renewal_is_refused() {
    let server = TestServer::start();
    for is in [TokenIs::DueForRenewal, TokenIs::PastRenewal] {
        let mut socket = server.open(&token_that(is, 1)).await;
        let frame = refused(&mut socket).await;
        assert_eq!(frame.code, code(Close::Unauthorized), "{is:?}");
        assert_eq!(frame.reason.as_str(), "old credentials", "{is:?}");
    }
}

/// Connects from an address holding all its slots, which must be refused
/// before TLS and before anyone is closed for it, and end unanswered.
async fn refused_unanswered(server: &TestServer) {
    let started = TLS_DUE.mark();
    let ended = server.recorded().handshakes.len();
    let mut stream = TcpStream::connect(server.address).await.expect("connected");
    server
        .records("the connection refused", |r| {
            r.handshakes.len() > ended || started.since() > Times(0)
        })
        .await;
    assert_eq!(started.since(), Times(0), "took another slot");
    assert_eq!(
        server.recorded().handshakes[ended..],
        [HandshakeOutcome::AddressFull]
    );
    let read = stream.read(&mut [0; 1]).await;
    assert!(!matches!(read, Ok(n) if n > 0), "{read:?}");
}

#[tokio::test(start_paused = true)]
async fn one_address_holds_only_so_many_handshake_slots_while_others_get_in() {
    // One more than an address may hold, which its refusals don't take.
    let server = Setup {
        max_handshakes: Limit::new(HANDSHAKES_PER_ADDRESS.get() + 1),
        ..Setup::default()
    }
    .start();
    server.push_service(0);
    let started = TLS_DUE.mark();
    let mut silent = Vec::new();
    for _ in 0..HANDSHAKES_PER_ADDRESS.get() {
        silent.push(tcp(server.address).await);
    }
    // They hold their slots while the clock is held.
    started
        .passed(Times(HANDSHAKES_PER_ADDRESS.get()), "their slots taken")
        .await;
    for _ in 0..3 {
        refused_unanswered(&server).await;
    }
    let elsewhere = tcp_from(server.address, Ipv4Addr::new(127, 0, 0, 2)).await;
    let socket = upgrade_over(elsewhere, Asked::with_token(&token(1)))
        .await
        .expect("upgraded");
    let _elsewhere = server.let_in(socket).await;
    drop(silent.pop());
    // After the three refused and the one let in.
    assert_eq!(
        server.handshakes_ended(5).await[4],
        HandshakeOutcome::TlsFailed
    );
    let _socket = server.connect(2).await;
}

/// An address holding all its slots is refused before it waits for one,
/// so it never closes another's.
#[tokio::test(start_paused = true)]
async fn an_address_holding_all_its_slots_closes_nobody_for_its_newcomer() {
    let server = Setup {
        max_handshakes: HANDSHAKES_PER_ADDRESS,
        ..Setup::default()
    }
    .start();
    let started = TLS_DUE.mark();
    let mut silent = Vec::new();
    for _ in 0..HANDSHAKES_PER_ADDRESS.get() {
        silent.push(tcp(server.address).await);
    }
    started
        .passed(Times(HANDSHAKES_PER_ADDRESS.get()), "every slot taken")
        .await;
    tokio::time::advance(STALLED_AFTER).await;
    refused_unanswered(&server).await;
    assert_eq!(server.recorded().handshakes.len(), 1, "closed another");
}

/// The attack the default limits must outlast: every handshake slot held by
/// addresses holding all theirs, half still in TLS, half past it and asking
/// nothing.
#[tokio::test(start_paused = true)]
async fn stalled_connections_from_many_addresses_still_let_a_caller_in() {
    let slots = ClientLimits::default().max_handshakes.get();
    let server = TestServer::start();
    server.push_service(0);
    let started = TLS_DUE.mark();
    let finished = FIRST_REQUESTS_DUE.mark();
    let mut in_tls = Vec::new();
    let mut asking_nothing = Vec::new();
    for n in 0..slots {
        let address = u8::try_from(n / HANDSHAKES_PER_ADDRESS.get()).expect("few addresses");
        let stream = tcp_from(server.address, Ipv4Addr::new(127, 0, 1, address)).await;
        // The oldest past TLS, so a newcomer closes one in its wait for
        // the first request.
        if n % 2 == 0 {
            asking_nothing.push(tls_over(stream).await.expect("tls connect"));
        } else {
            in_tls.push(stream);
        }
    }
    started.passed(Times(slots), "every slot taken").await;
    finished.passed(Times(slots / 2), "half past TLS").await;
    tokio::time::advance(STALLED_AFTER).await;
    let waits = SLOT_WAITS.mark();
    let stream = tcp_from(server.address, Ipv4Addr::new(127, 0, 2, 1)).await;
    let caller = tokio::spawn(async move {
        upgrade_over(stream, Asked::with_token(&token(1)))
            .await
            .expect("upgraded")
    });
    // A handshake with another server takes many turns, in which this one
    // closes the oldest.
    let _elsewhere = TestServer::start().connect(2).await;
    assert_eq!(server.recorded().closed_for_newcomers(), 1);
    let caller = upgraded_without_a_wait(caller, &waits).await;
    let _caller = server.let_in(caller).await;
    assert_eq!(
        server.recorded().closed_for_newcomers(),
        1,
        "closed more than the oldest"
    );
}

/// A burst of callers reconnecting finishes its handshakes sooner, so it
/// closes none of its own.
#[tokio::test(start_paused = true)]
async fn a_newcomer_closes_no_connection_younger_than_the_stalled_age() {
    let server = Setup {
        max_handshakes: Limit::new(2),
        ..Setup::default()
    }
    .start();
    server.push_service(0);
    let started = TLS_DUE.mark();
    let _silent = [tcp(server.address).await, tcp(server.address).await];
    started.passed(Times(2), "every slot taken").await;
    tokio::time::advance(STALLED_AFTER.saturating_sub(Duration::from_millis(1))).await;
    let started = TLS_DUE.mark();
    let waits = SLOT_WAITS.mark();
    let newcomer = server.opening(token(1));
    started_or_waits(&started, &waits).await;
    assert_eq!(
        server.recorded().closed_for_newcomers(),
        0,
        "closed one too young"
    );
    assert!(
        !newcomer.is_finished(),
        "upgraded while every slot was taken"
    );
    let waits = SLOT_WAITS.mark();
    tokio::time::advance(Duration::from_millis(1)).await;
    let newcomer = upgraded_without_a_wait(newcomer, &waits).await;
    server.let_in(newcomer).await;
    assert_eq!(
        server.recorded().closed_for_newcomers(),
        1,
        "closed more than the oldest"
    );
}

/// A caller whose upgrade waits for a change holds a slot that no newcomer
/// takes, however long it waits.
#[tokio::test(start_paused = true)]
async fn a_newcomer_never_closes_a_connection_its_token_let_in() {
    let server = Setup {
        max_handshakes: Limit::new(2),
        join_wait: Some(Duration::from_mins(1)),
        ..Setup::default()
    }
    .start();
    server.push_service(0);
    let joining = server.opening(token_after(CallerId::from(1), seq(3)));
    server.one_waits_for_a_change().await;
    let started = TLS_DUE.mark();
    let _silent = tcp(server.address).await;
    started.passed(Times(1), "every slot taken").await;
    tokio::time::advance(STALLED_AFTER).await;
    // The joining caller's is the oldest, but past its first request.
    let waits = SLOT_WAITS.mark();
    let newcomer = server.opening(token(2));
    // A handshake with another server takes many turns, in which this one
    // closes the silent one.
    let _elsewhere = TestServer::start().connect(4).await;
    assert_eq!(server.recorded().closed_for_newcomers(), 1);
    let newcomer = upgraded_without_a_wait(newcomer, &waits).await;
    let _newcomer = server.let_in(newcomer).await;
    assert_eq!(
        server.recorded().closed_for_newcomers(),
        1,
        "closed more for the newcomer"
    );
    let started = TLS_DUE.mark();
    let _young = tcp(server.address).await;
    started.passed(Times(1), "every slot taken").await;
    let started = TLS_DUE.mark();
    let waits = SLOT_WAITS.mark();
    let late = server.opening(token(3));
    started_or_waits(&started, &waits).await;
    assert_eq!(
        server.recorded().closed_for_newcomers(),
        1,
        "closed another for the late one"
    );
    assert_eq!(
        server.clients.waiting_for_change().get(),
        1,
        "closed the joining caller"
    );
    assert!(!joining.is_finished(), "closed the joining caller");
    server.apply_change(seq(3), &[]);
    welcomed(&mut joining.await.expect("upgraded")).await;
    server.let_in(late.await.expect("upgraded")).await;
}

#[tokio::test(start_paused = true)]
async fn a_caller_reconnecting_in_a_loop_is_told_so_before_the_welcome() {
    let server = TestServer::start();
    for _ in 0..REOPENS.get() {
        let registered = server.clients.register(CallerId::from(1), Limit::new(10));
        drop(registered.expect("registered"));
    }
    let mut socket = server.open(&token(1)).await;
    let frame = refused(&mut socket).await;
    assert_eq!(frame.code, code(Close::TooOften));
    assert_eq!(
        frame.reason.as_str(),
        ReopenIn(REOPEN_EVERY).reason(),
        "said when to come back"
    );
    ended_cleanly(socket).await;
    let too_often = HandshakeOutcome::Unregistered(Unregistered::TooOften(ReopenIn(REOPEN_EVERY)));
    assert_eq!(server.handshakes_ended(1).await, [too_often]);
    let _other = server.connect(2).await;
    tokio::time::advance(REOPEN_EVERY).await;
    let _socket = server.connect(1).await;
}

/// Polls `future` once, to be woken as the test's task is.
async fn poll_once<T>(mut future: Pin<&mut impl Future<Output = T>>) -> Poll<T> {
    poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}

/// When an evicted HTTP connection sends a request in the same wakeup that
/// a newcomer closes it, `drive()` must drop the connection immediately as
/// `ClosedForNewcomer` rather than holding `HandshakeSlot` through `close()`.
#[tokio::test(start_paused = true)]
async fn an_evicted_connection_frees_its_slot_without_waiting_for_a_refusal_to_close() {
    let _clock = HeldClock::hold();
    let handshakes = Arc::new(Handshakes::new(Limit::new(1), STALLED_AFTER));
    let permit = handshakes.free_slot().await.expect("initial slot");
    let (handshake, closed_for_newcomer) = handshakes
        .take(
            permit,
            Address::new(Ipv4Addr::LOCALHOST.into()),
            Arc::new(RecordingObserver::default()),
        )
        .expect("under address cap");
    let clients = Arc::new(TestClients::new());
    clients.set_intake(Intake::Accept);
    let gate = Arc::new(Setup::default().gate());

    // Over HTTP/2, where `graceful_shutdown()` sends `GOAWAY` and waits for
    // `timeouts.close` unless `drive()` drops.
    let (client_io, server_io) = tokio::io::duplex(64 * 1024);
    let acceptor = TlsAcceptor::from(Arc::clone(&TEST_TLS.server));
    let (client_tls, server_tls) = tokio::join!(
        TEST_TLS.h2_client.connect(server_name(), client_io),
        acceptor.accept(server_io),
    );
    let client_tls = client_tls.expect("client TLS");
    let server_tls = server_tls.expect("server TLS");

    let rooms: Arc<dyn crate::RoomSockets> = Arc::new(crate::NoRooms);
    let served = http::serve(
        server_tls,
        pepa_listener::Protocol::Http2,
        ServeHttpArgs {
            handshake,
            closed_for_newcomer,
            gate: &gate,
            rooms: &rooms,
            clients: &clients,
        },
    );
    tokio::pin!(served);
    assert!(
        poll_once(served.as_mut()).await.is_pending(),
        "parked in http::drive"
    );

    let handshake_h2 = hyper::client::conn::http2::handshake(
        hyper_util::rt::TokioExecutor::new(),
        hyper_util::rt::TokioIo::new(client_tls),
    );
    tokio::pin!(handshake_h2);
    let (mut sender, h2_conn) = tokio::select! {
        ready = &mut handshake_h2 => ready.expect("h2 preface"),
        _ = &mut served => panic!("server ended during h2 preface"),
    };
    tokio::pin!(h2_conn);
    {
        let ready = sender.ready();
        tokio::pin!(ready);
        loop {
            tokio::select! {
                res = &mut ready => {
                    res.expect("h2 ready");
                    break;
                }
                _ = &mut h2_conn => {}
                _ = &mut served => panic!("server ended during h2 settings"),
            }
        }
    }

    tokio::time::advance(STALLED_AFTER).await;
    let answers = ANSWERS_STARTED.mark();
    let in_flight = sender.send_request(
        hyper::Request::builder()
            .uri(format!("https://{HOST}/"))
            .body(http_body_util::Full::<bytes::Bytes>::default())
            .expect("request"),
    );
    tokio::pin!(in_flight);
    // Enough rounds for the request to pass from hyper's queue through its
    // tasks into the pipe. In a spare one nobody has more to write, and the
    // server reads nothing, as only this test polls it.
    for _ in 0..4 {
        let _ = poll_once(in_flight.as_mut()).await;
        tokio::task::yield_now().await;
        let _ = poll_once(h2_conn.as_mut()).await;
    }
    // One poll of `served` reads `HEADERS` and spawns `answer` without running
    // it yet; `free_slot` then evicts the slot before `answer` runs, so both
    // `closed_for_newcomer` and `shared.decided` are ready when `served` next
    // polls on a silent client.
    assert!(poll_once(served.as_mut()).await.is_pending());
    let next_slot = handshakes.free_slot();
    tokio::pin!(next_slot);
    assert!(
        poll_once(next_slot.as_mut()).await.is_pending(),
        "close_oldest fired and now waits for the evicted slot"
    );
    answers
        .passed(Times(1), "answer ran against the evicted slot")
        .await;

    let (ended, handshake) = served.await;
    drop(handshake);
    assert!(matches!(ended, Ended::Http(HttpEnd::ClosedForNewcomer)));
    assert!(
        next_slot.await.is_some(),
        "slot freed on a held clock without waiting for the close timeout"
    );
}

#[tokio::test(start_paused = true)]
async fn a_refused_upgrade_frees_its_handshake_slot_while_its_close_handshake_waits() {
    let server = Setup {
        max_handshakes: Limit::new(1),
        join_wait: Some(JOIN_WAIT),
        ..Setup::default()
    }
    .start();
    server.push_service(0);

    // Expired: upgraded to 101, then left unanswered in `close()`.
    let mut expired = server.open(&token_that(TokenIs::Expired, 1)).await;
    let frame = refused(&mut expired).await;
    assert_eq!(frame.code, code(Close::Unauthorized));
    assert_eq!(server.recorded().handshake_slots_in_use, 0);
    let admitted = server.connect(1).await;
    drop(admitted);
    server.connections_become(0).await;

    // Behind: waits out `join_wait`, upgrades to 101, then sits in `close()`.
    let behind = server.opening(token_after(CallerId::from(2), seq(9)));
    server.one_waits_for_a_change().await;
    tokio::time::advance(JOIN_WAIT).await;
    let mut behind = behind.await.expect("upgraded");
    assert_eq!(refused(&mut behind).await.code, code(Close::Behind));
    assert_eq!(server.recorded().handshake_slots_in_use, 0);
    let _admitted = server.connect(1).await;
}
