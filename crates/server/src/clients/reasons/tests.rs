//! Dashboards group by these labels.

use pepa_lifecycle::CloseReason;

use super::{HttpEnd, ServerClose, SocketEnd};

#[test]
fn a_sockets_end_is_labelled_by_its_reason() {
    for (end, label) in [
        (
            SocketEnd::Closed(ServerClose::Lifecycle(CloseReason::Handoff)),
            "handoff",
        ),
        (
            SocketEnd::Closed(ServerClose::Lifecycle(CloseReason::Shutdown)),
            "shutdown",
        ),
        (SocketEnd::Closed(ServerClose::Full), "full"),
        (SocketEnd::Closed(ServerClose::TooOften), "too_often"),
        (SocketEnd::Closed(ServerClose::Slow), "slow_notices"),
        (SocketEnd::Closed(ServerClose::Replaced), "replaced"),
        (SocketEnd::Closed(ServerClose::Banned), "banned"),
        (SocketEnd::TooBig, "too_big"),
        (SocketEnd::Malformed, "policy"),
        (SocketEnd::WriteTimeout, "write_timeout"),
        (SocketEnd::WriteFailed, "write_error"),
        (SocketEnd::ClientClosed, "client_closed"),
        (SocketEnd::ClientGone, "client_gone"),
        (SocketEnd::ServerGone, "server_gone"),
    ] {
        assert_eq!(end.label(), label, "{end:?}");
    }
}

#[test]
fn an_http_connections_end_is_labelled_by_its_outcome() {
    for (end, label) in [
        (HttpEnd::Served, "served"),
        (HttpEnd::Refused, "refused"),
        (HttpEnd::Idle, "idle"),
        (HttpEnd::ClosedForNewcomer, "closed_for_newcomer"),
        (HttpEnd::Closed, "closed"),
    ] {
        assert_eq!(end.label(), label, "{end:?}");
    }
}
