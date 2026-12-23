use std::io::IoSliceMut;
use std::mem::MaybeUninit;
use std::os::fd::OwnedFd;
use std::os::linux::net::SocketAddrExt;
use std::os::unix::net::{SocketAddr, UnixDatagram};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use rustix::net::{RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, recvmsg};
use rustix::process::{Pid, PidfdFlags, pidfd_open};

use crate::lock;
use crate::log::ServiceLog;

/// What becomes of `systemd`'s notification socket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotifySocket {
    Kept,
    /// Gone once a reload begins, until the next cold start, so no successor's
    /// notification can be sent.
    GoneDuringReload,
}

/// Count of `READY=1` notifications processed by [`Notifications`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct ReadyCount(u64);

impl ReadyCount {
    pub(crate) const ZERO: Self = Self(0);

    fn increment(&mut self) {
        self.0 += 1;
    }
}

/// What the notification thread has processed. It updates this before it
/// releases a barrier, as `systemd` does.
#[derive(Debug, Default)]
pub(crate) struct Notified {
    /// Every process that was the main one, in turn: the last is.
    pub(crate) mains: Vec<MainProcess>,
    /// How many `READY=1` came.
    pub(crate) ready: ReadyCount,
    /// Every message, as the service sent it.
    pub(crate) messages: Vec<String>,
    binding: NotifyBinding,
}

impl Notified {
    /// Watched from when its pid is known, before it can be reaped.
    pub(crate) fn main_is(&mut self, pid: Pid) {
        self.mains.push(MainProcess {
            pid,
            pidfd: pidfd_open(pid, PidfdFlags::empty()).ok(),
            state: MainState::Running,
        });
    }
}

/// Whether the socket is there; once gone, until the next start binds it
/// again.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum NotifyBinding {
    #[default]
    Bound,
    Gone,
}

/// A process that was the main one. Its exit wakes the test, as a main process
/// that exits may stay its parent's, a predecessor, until that parent exits
/// too.
#[derive(Debug)]
pub(crate) struct MainProcess {
    pub(crate) pid: Pid,
    /// `None` when the process was gone before it could be watched.
    pub(crate) pidfd: Option<OwnedFd>,
    pub(crate) state: MainState,
}

/// Whether the test has seen a main process exit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MainState {
    Running,
    Exited,
}

/// The socket `NOTIFY_SOCKET` names and the thread that reads it.
#[derive(Debug)]
pub(crate) struct Notifications {
    name: String,
    socket: NotifySocket,
    notified: Arc<Mutex<Notified>>,
    log: ServiceLog,
    stop: Arc<AtomicBool>,
    /// Ends only when the socket is gone or [`Notifications`] drops.
    thread: Option<JoinHandle<()>>,
}

impl Notifications {
    pub(crate) fn bind(socket: NotifySocket, log: ServiceLog) -> Result<Self, String> {
        static SOCKETS: AtomicU64 = AtomicU64::new(0);
        let mut notifications = Self {
            name: format!(
                "process-harness-{}-{}",
                std::process::id(),
                SOCKETS.fetch_add(1, Ordering::Relaxed)
            ),
            socket,
            notified: Arc::default(),
            log,
            stop: Arc::new(AtomicBool::new(false)),
            thread: None,
        };
        notifications.serve()?;
        Ok(notifications)
    }

    /// The value of `NOTIFY_SOCKET`.
    pub(crate) fn address(&self) -> String {
        format!("@{}", self.name)
    }

    pub(crate) fn notified(&self) -> &Mutex<Notified> {
        &self.notified
    }

    pub(crate) fn bind_again_if_gone(&mut self) -> Result<(), String> {
        if lock(&self.notified).binding == NotifyBinding::Bound {
            return Ok(());
        }
        if let Some(gone) = self.thread.take() {
            let _ = gone.join();
        }
        self.stop = Arc::new(AtomicBool::new(false));
        lock(&self.notified).binding = NotifyBinding::Bound;
        self.serve()
    }

    fn serve(&mut self) -> Result<(), String> {
        let address =
            SocketAddr::from_abstract_name(self.name.as_bytes()).map_err(|e| e.to_string())?;
        let datagrams = UnixDatagram::bind_addr(&address)
            .map_err(|e| format!("binding the notification socket: {e}"))?;
        let socket = self.socket;
        let notified = Arc::clone(&self.notified);
        let log = self.log.clone();
        let stop = Arc::clone(&self.stop);
        self.thread = Some(std::thread::spawn(move || {
            serve_notifications(&datagrams, socket, &notified, &log, &stop);
            // Before the drop, so a restart that follows it can't miss it.
            lock(&notified).binding = NotifyBinding::Gone;
            drop(datagrams);
        }));
        Ok(())
    }
}

impl Drop for Notifications {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Ok(address) = SocketAddr::from_abstract_name(self.name.as_bytes())
            && let Ok(poke) = UnixDatagram::unbound()
        {
            let _ = poke.send_to_addr(&[], &address);
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Returns once the socket is to go or `stop` is set.
fn serve_notifications(
    datagrams: &UnixDatagram,
    socket: NotifySocket,
    notified: &Mutex<Notified>,
    log: &ServiceLog,
    stop: &AtomicBool,
) {
    let mut buffer = [0; 4096];
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(4))];
    loop {
        let mut control = RecvAncillaryBuffer::new(&mut space);
        let Ok(received) = recvmsg(
            datagrams,
            &mut [IoSliceMut::new(&mut buffer)],
            &mut control,
            // Else a service started meanwhile would hold the barrier open.
            RecvFlags::CMSG_CLOEXEC,
        ) else {
            return;
        };
        if stop.load(Ordering::Acquire) {
            return;
        }
        let message = String::from_utf8_lossy(&buffer[..received.bytes]).into_owned();
        {
            let mut notified = lock(notified);
            for line in message.lines() {
                if line == "READY=1" {
                    notified.ready.increment();
                } else if let Some(pid) = line.strip_prefix("MAINPID=")
                    && let Some(pid) = pid.parse().ok().and_then(Pid::from_raw)
                {
                    notified.main_is(pid);
                }
            }
            notified.messages.push(message.clone());
        }
        log.push(format!("supervisor: {}", message.replace('\n', " ")));
        // Closing the barrier's pipe tells the sender everything before it
        // has been processed.
        for message in control.drain() {
            if let RecvAncillaryMessage::ScmRights(fds) = message {
                fds.for_each(drop);
            }
        }
        if socket == NotifySocket::GoneDuringReload
            && message.lines().any(|line| line == "RELOADING=1")
        {
            return;
        }
    }
}
