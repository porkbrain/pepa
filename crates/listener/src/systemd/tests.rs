use std::ffi::OsStr;
use std::io::IoSliceMut;
use std::os::linux::net::SocketAddrExt;
use std::os::unix::net::{SocketAddr, UnixDatagram};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use rustix::net::{RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, recvmsg};

use super::*;

/// Never reached while the barrier's pipe closes once the fake systemd confirms
/// or its socket is gone; if it stopped closing, the test runner's limit ends
/// the wait.
const NEVER: Duration = Duration::from_hours(24);
const CHILD_MODE_ENV: &str = "PEPA_LISTENER_TEST_NOTIFY_CHILD";

fn recv_barrier_pipe(socket: &UnixDatagram) -> (String, Vec<OwnedFd>) {
    let mut buffer = [0; 256];
    let n = socket.recv(&mut buffer).expect("notification");
    let message = String::from_utf8(buffer[..n].to_vec()).expect("utf-8");

    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = RecvAncillaryBuffer::new(&mut space);
    let received = recvmsg(
        socket,
        &mut [IoSliceMut::new(&mut buffer)],
        &mut control,
        RecvFlags::empty(),
    )
    .expect("barrier");
    assert_eq!(&buffer[..received.bytes], b"BARRIER=1");
    let fds: Vec<_> = control
        .drain()
        .flat_map(|message| match message {
            RecvAncillaryMessage::ScmRights(fds) => fds.collect(),
            _ => Vec::new(),
        })
        .collect();
    assert_eq!(fds.len(), 1, "the barrier carries one pipe");
    (message, fds)
}

/// Receives one notification and its barrier, and closes the barrier's pipe
/// as systemd does once it has processed the notification.
fn serve(socket: &UnixDatagram, processed: &AtomicUsize) -> String {
    let (message, fds) = recv_barrier_pipe(socket);
    processed.fetch_add(1, Ordering::SeqCst);
    drop(fds);
    message
}

#[test]
fn every_confirmed_notification_waits_for_the_barrier() {
    let name = format!("listener-test-notify-{}", std::process::id());
    let address = SocketAddr::from_abstract_name(name.as_bytes()).expect("address");
    let systemd = UnixDatagram::bind_addr(&address).expect("bind");
    let socket = NotifySocket::new(format!("@{name}")).expect("socket");
    let processed = Arc::new(AtomicUsize::new(0));
    let server = {
        let processed = Arc::clone(&processed);
        std::thread::spawn(move || {
            (0..5)
                .map(|_| serve(&systemd, &processed))
                .collect::<Vec<_>>()
        })
    };
    for (sent, notice) in [
        Notice::Reloading,
        Notice::MainPid,
        Notice::Ready,
        Notice::Stopping,
        Notice::Status("line one\nline two".to_owned()),
    ]
    .iter()
    .enumerate()
    {
        notify_confirmed_at(Some(&socket), notice, NEVER).expect("notify");
        assert_eq!(processed.load(Ordering::SeqCst), sent + 1, "returned early");
    }
    let messages = server.join().expect("fake systemd");
    assert!(
        messages[0].starts_with("RELOADING=1\nMONOTONIC_USEC="),
        "{}",
        messages[0]
    );
    assert_eq!(messages[1], format!("MAINPID={}", std::process::id()));
    assert_eq!(
        messages[2..],
        ["READY=1", "STOPPING=1", "STATUS=line one line two"]
    );
}

#[test]
fn a_confirmed_notification_with_nothing_bound_to_receive_it_is_unsent() {
    let socket = NotifySocket::new(format!(
        "@listener-test-notify-unbound-{}",
        std::process::id()
    ))
    .expect("ok");
    let sent = notify_confirmed_at(Some(&socket), &Notice::MainPid, NEVER);
    let Err(err @ NotifyError::Unsent(_)) = sent else {
        panic!("{sent:?}");
    };
    assert!(err.to_string().starts_with("not sent:"));
}

#[test]
fn a_confirmed_notification_whose_barrier_never_closes_is_unconfirmed() {
    let name = format!("listener-test-notify-stalled-{}", std::process::id());
    let address = SocketAddr::from_abstract_name(name.as_bytes()).expect("address");
    let systemd = UnixDatagram::bind_addr(&address).expect("bind");
    let socket = NotifySocket::new(format!("@{name}")).expect("socket");
    let (returned_tx, returned_rx) = std::sync::mpsc::channel();
    let holder = std::thread::spawn(move || {
        let (_message, _held_pipe) = recv_barrier_pipe(&systemd);
        returned_rx.recv().expect("caller timed out first");
    });
    let sent = notify_confirmed_at(Some(&socket), &Notice::MainPid, Duration::from_millis(5));
    returned_tx.send(()).expect("release pipe holder");
    holder.join().expect("holder thread");
    let Err(err @ NotifyError::Unconfirmed(_)) = sent else {
        panic!("{sent:?}");
    };
    assert!(err.to_string().starts_with("sent, but not confirmed:"));
}

#[test]
fn notifies_systemd_over_the_configured_socket_without_a_barrier() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("notify.sock");
    let receiver = UnixDatagram::bind(&path).expect("bind");
    let socket = NotifySocket::new(path).expect("socket");
    let mut buf = [0_u8; 32];

    notify_at(Some(&socket), &Notice::Ready).expect("ready");
    let n = receiver.recv(&mut buf).expect("recv ready");
    assert_eq!(&buf[..n], b"READY=1");

    notify_at(Some(&socket), &Notice::Stopping).expect("stopping");
    let n = receiver.recv(&mut buf).expect("recv stopping");
    assert_eq!(&buf[..n], b"STOPPING=1");
}

#[test]
fn notify_at_and_confirmed_at_do_nothing_without_a_socket() {
    notify_at(None, &Notice::Ready).expect("ignored outside systemd");
    notify_confirmed_at(None, &Notice::MainPid, NEVER).expect("ignored outside systemd");
}

#[test]
fn an_empty_notify_socket_counts_as_unset() {
    assert_eq!(NotifySocket::new(""), None);
    assert_eq!(
        NotifySocket::new("@systemd"),
        Some(NotifySocket(OsString::from("@systemd")))
    );
}

#[test]
fn notify_sends_to_the_socket_named_in_notify_socket() {
    if std::env::var_os(CHILD_MODE_ENV).as_deref() == Some(OsStr::new("set")) {
        let configured = std::env::var_os(SOCKET_VARIABLE).expect("NOTIFY_SOCKET set in child");
        assert_eq!(notify_socket(), NotifySocket::new(configured));
        notify(&Notice::Ready).expect("send READY=1 to child NOTIFY_SOCKET");
        return;
    }

    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("notify.sock");
    let receiver = UnixDatagram::bind(&path).expect("bind");

    let output = Command::new(std::env::current_exe().expect("test binary"))
        .args([
            "--exact",
            "systemd::tests::notify_sends_to_the_socket_named_in_notify_socket",
        ])
        .env(CHILD_MODE_ENV, "set")
        .env(SOCKET_VARIABLE, &path)
        .output()
        .expect("run child test");
    assert!(
        output.status.success(),
        "child failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("1 passed"), "child output: {stdout}");

    // The child sent before it exited, so the notification is here or never comes.
    receiver.set_nonblocking(true).expect("nonblocking");
    let mut buf = [0_u8; 32];
    let n = receiver.recv(&mut buf).expect("recv ready from child");
    assert_eq!(&buf[..n], b"READY=1");
}

#[test]
fn notify_does_nothing_when_notify_socket_is_unset_or_empty() {
    if matches!(
        std::env::var_os(CHILD_MODE_ENV)
            .as_deref()
            .and_then(OsStr::to_str),
        Some("unset" | "empty")
    ) {
        assert_eq!(notify_socket(), None);
        notify(&Notice::Ready).expect("no-op without NOTIFY_SOCKET");
        return;
    }

    let exe = std::env::current_exe().expect("test binary");
    for mode in ["unset", "empty"] {
        let mut command = Command::new(&exe);
        command
            .args([
                "--exact",
                "systemd::tests::notify_does_nothing_when_notify_socket_is_unset_or_empty",
            ])
            .env(CHILD_MODE_ENV, mode);
        if mode == "empty" {
            command.env(SOCKET_VARIABLE, "");
        } else {
            command.env_remove(SOCKET_VARIABLE);
        }
        let output = command.output().expect("run child test");
        assert!(
            output.status.success(),
            "child ({mode}) failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains("1 passed"),
            "child ({mode}) output: {stdout}"
        );
    }
}
