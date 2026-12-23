//! `sd_notify`: what a service tells systemd, over the datagram socket that
//! `NOTIFY_SOCKET` names.

use std::ffi::OsString;
use std::fmt;
use std::io::{self, IoSlice};
use std::mem::MaybeUninit;
use std::os::fd::OwnedFd;
use std::os::unix::ffi::OsStrExt;
use std::time::{Duration, Instant};

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::net::{
    AddressFamily, SendAncillaryBuffer, SendAncillaryMessage, SendFlags, SocketAddrUnix,
    SocketFlags, SocketType, sendmsg_addr, sendto, socket_with,
};
use rustix::pipe::{PipeFlags, pipe_with};
use rustix::time::{ClockId, clock_gettime};

const SOCKET_VARIABLE: &str = "NOTIFY_SOCKET";

/// The address of systemd's notification socket, from `NOTIFY_SOCKET`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotifySocket(OsString);

impl NotifySocket {
    /// `None` when `path` is empty, which counts as unset.
    #[must_use]
    pub fn new(path: impl Into<OsString>) -> Option<Self> {
        let path = path.into();
        (!path.is_empty()).then_some(Self(path))
    }

    fn as_bytes(&self) -> &[u8] {
        self.0.as_os_str().as_bytes()
    }
}

/// Reads `NOTIFY_SOCKET` from the process environment, treating an empty value
/// as unset.
#[must_use]
pub fn notify_socket() -> Option<NotifySocket> {
    std::env::var_os(SOCKET_VARIABLE).and_then(NotifySocket::new)
}

/// What a service tells systemd.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Notice {
    Ready,
    /// Carries the monotonic clock as `Type=notify-reload` requires.
    Reloading,
    Stopping,
    /// This process is now the service's main one.
    MainPid,
    /// One line for `systemctl status`; line breaks become spaces.
    Status(String),
}

/// Why a notice waited on didn't get through.
#[derive(Debug)]
pub enum NotifyError {
    Unsent(io::Error),
    /// Sent, but not confirmed in time.
    Unconfirmed(io::Error),
}

impl fmt::Display for NotifyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unsent(e) => write!(f, "not sent: {e}"),
            Self::Unconfirmed(e) => write!(f, "sent, but not confirmed: {e}"),
        }
    }
}

// The message already says the cause, so a source would print it twice in a
// chain.
impl std::error::Error for NotifyError {}

/// Sends to the socket in `NOTIFY_SOCKET` without waiting for systemd to
/// process it. Does nothing outside systemd, where it is unset or empty.
///
/// # Errors
///
/// Fails if the socket can't be addressed or the notice not sent.
pub fn notify(notice: &Notice) -> io::Result<()> {
    notify_at(notify_socket().as_ref(), notice)
}

/// Does nothing without a socket.
fn notify_at(socket: Option<&NotifySocket>, notice: &Notice) -> io::Result<()> {
    match socket {
        Some(path) => send(path.as_bytes(), notice).map(drop),
        None => Ok(()),
    }
}

/// Sends, then waits up to `timeout` for systemd to process everything sent
/// before (`BARRIER=1`), so a `MAINPID=` is known before the old main process
/// exits. Does nothing without a socket.
///
/// # Errors
///
/// [`NotifyError::Unsent`] if the notice didn't go out, and
/// [`NotifyError::Unconfirmed`] if systemd didn't confirm it within `timeout`.
pub fn notify_confirmed_at(
    socket: Option<&NotifySocket>,
    notice: &Notice,
    timeout: Duration,
) -> Result<(), NotifyError> {
    let Some(path) = socket else {
        return Ok(());
    };
    let (socket, addr) = send(path.as_bytes(), notice).map_err(NotifyError::Unsent)?;
    barrier(&socket, &addr, timeout).map_err(NotifyError::Unconfirmed)
}

fn send(path: &[u8], notice: &Notice) -> io::Result<(OwnedFd, SocketAddrUnix)> {
    let addr = match path.strip_prefix(b"@") {
        Some(name) => SocketAddrUnix::new_abstract_name(name)?,
        None => SocketAddrUnix::new(path)?,
    };
    let socket = socket_with(
        AddressFamily::UNIX,
        SocketType::DGRAM,
        SocketFlags::CLOEXEC,
        None,
    )?;
    sendto(
        &socket,
        message(notice).as_bytes(),
        SendFlags::empty(),
        &addr,
    )?;
    Ok((socket, addr))
}

fn message(notice: &Notice) -> String {
    match notice {
        Notice::Ready => "READY=1".to_owned(),
        Notice::Reloading => {
            let now = clock_gettime(ClockId::Monotonic);
            let usec = now.tv_sec * 1_000_000 + now.tv_nsec / 1_000;
            format!("RELOADING=1\nMONOTONIC_USEC={usec}")
        }
        Notice::Stopping => "STOPPING=1".to_owned(),
        Notice::MainPid => format!("MAINPID={}", std::process::id()),
        Notice::Status(status) => {
            let line = status.replace(['\r', '\n'], " ");
            format!("STATUS={line}")
        }
    }
}

fn barrier(socket: &OwnedFd, addr: &SocketAddrUnix, timeout: Duration) -> io::Result<()> {
    // systemd closes its copy of the pipe once it has processed everything
    // sent before it.
    let (read, write) = pipe_with(PipeFlags::CLOEXEC)?;
    let fds = [rustix::fd::AsFd::as_fd(&write)];
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = SendAncillaryBuffer::new(&mut space);
    control.push(SendAncillaryMessage::ScmRights(&fds));
    sendmsg_addr(
        socket,
        addr,
        &[IoSlice::new(b"BARRIER=1")],
        &mut control,
        SendFlags::empty(),
    )?;
    drop(write);
    let mut fds = [PollFd::new(&read, PollFlags::IN)];
    let started = Instant::now();
    let ready = loop {
        let remaining = timeout.saturating_sub(started.elapsed());
        let wait = Timespec::try_from(remaining).map_err(io::Error::other)?;
        match poll(&mut fds, Some(&wait)) {
            Err(rustix::io::Errno::INTR) => {}
            ready => break ready?,
        }
    };
    if ready == 0 {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "systemd did not confirm the notification",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
