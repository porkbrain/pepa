use std::fmt;
use std::sync::{Mutex, OnceLock, PoisonError};

use pepa_frames::ErrorCode;
use pepa_primitives::Bytes;

use super::super::*;
use crate::pushes::tests::TestShared;

/// Whether the server says it accepts connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Accepting {
    No,
    Yes,
}

/// What connections reported so far, each list in order.
#[derive(Debug, Clone, Default)]
pub(super) struct Recorded {
    /// None until the server first said either.
    pub(super) accepting: Option<Accepting>,
    pub(super) accept_start_failures: usize,
    pub(super) handshake_slots_in_use: usize,
    pub(super) handshakes: Vec<HandshakeOutcome>,
    pub(super) timings: Vec<HandshakeTimings>,
    pub(super) http_ends: Vec<HttpEnd>,
    pub(super) sockets_open: usize,
    pub(super) sockets_closing: usize,
    pub(super) callers: CallerCount,
    pub(super) socket_ends: Vec<SocketEnd>,
    pub(super) sent: Vec<(SentKind<TestShared>, Bytes)>,
    pub(super) pushed_sizes: Vec<(&'static str, Bytes)>,
    pub(super) refused_commands: Vec<ErrorCode>,
}

impl Recorded {
    /// Connections closed for a newcomer, in TLS or after it.
    pub(super) fn closed_for_newcomers(&self) -> usize {
        let in_tls = self
            .handshakes
            .iter()
            .filter(|&&outcome| outcome == HandshakeOutcome::ClosedForNewcomer);
        let after_tls = self
            .http_ends
            .iter()
            .filter(|&&end| end == HttpEnd::ClosedForNewcomer);
        in_tls.count() + after_tls.count()
    }
}

/// Keeps what connections report, and wakes the test waiting on it.
#[derive(Debug, Default)]
pub(super) struct RecordingObserver {
    recorded: Mutex<Recorded>,
    after_each_message: OnceLock<AfterEachMessage>,
}

struct AfterEachMessage(Box<dyn Fn() + Send + Sync>);

impl fmt::Debug for AfterEachMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AfterEachMessage")
    }
}

impl RecordingObserver {
    /// Runs `act` in the connection's own turn after each message it sends, so
    /// what it does is there before the connection looks for more.
    pub(super) fn after_each_message(&self, act: impl Fn() + Send + Sync + 'static) {
        let act = AfterEachMessage(Box::new(act));
        self.after_each_message.set(act).expect("set once");
    }

    pub(super) fn recorded(&self) -> Recorded {
        self.recorded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn record(&self, change: impl FnOnce(&mut Recorded)) {
        change(&mut self.recorded.lock().unwrap_or_else(PoisonError::into_inner));
        pepa_test_signals::wake_waiting_tests();
    }
}

impl ClientsObserver<TestShared> for RecordingObserver {
    fn on_accept_init(&self) {
        self.record(|r| r.accepting = Some(Accepting::No));
    }

    fn on_accept_start_failure(&self) {
        self.record(|r| r.accept_start_failures += 1);
    }

    fn on_accepting_started(&self) {
        self.record(|r| r.accepting = Some(Accepting::Yes));
    }

    fn on_accepting_stopped(&self) {
        self.record(|r| r.accepting = Some(Accepting::No));
    }

    fn on_handshake_slot_taken(&self) {
        self.record(|r| r.handshake_slots_in_use += 1);
    }

    fn on_handshake_slot_released(&self) {
        self.record(|r| r.handshake_slots_in_use -= 1);
    }

    fn on_handshake_outcome(&self, outcome: HandshakeOutcome) {
        self.record(|r| r.handshakes.push(outcome));
    }

    fn on_handshake_timings(&self, timings: HandshakeTimings) {
        self.record(|r| r.timings.push(timings));
    }

    fn on_http_connection_ended(&self, end: HttpEnd) {
        self.record(|r| r.http_ends.push(end));
    }

    fn on_ws_registered(&self, callers: CallerCount) {
        self.record(|r| {
            r.sockets_open += 1;
            r.callers = callers;
        });
    }

    fn on_ws_closing(&self) {
        self.record(|r| {
            r.sockets_open -= 1;
            r.sockets_closing += 1;
        });
    }

    fn on_ws_unregistered(&self, was_closing: WasClosing, callers: CallerCount) {
        self.record(|r| {
            match was_closing {
                WasClosing::Yes => r.sockets_closing -= 1,
                WasClosing::No => r.sockets_open -= 1,
            }
            r.callers = callers;
        });
    }

    fn on_ws_closed(&self, end: SocketEnd) {
        self.record(|r| r.socket_ends.push(end));
    }

    fn on_message_sent(&self, kind: SentKind<TestShared>, bytes: Bytes) {
        self.record(|r| r.sent.push((kind, bytes)));
        if let Some(AfterEachMessage(act)) = self.after_each_message.get() {
            act();
        }
    }

    fn on_pushed_bytes(&self, kind_label: &'static str, bytes: Bytes) {
        self.record(|r| r.pushed_sizes.push((kind_label, bytes)));
    }

    fn on_command_rejected_at_intake(&self, code: ErrorCode) {
        self.record(|r| r.refused_commands.push(code));
    }
}
