use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::fd::{AsFd, OwnedFd};
use std::path::{Path, PathBuf};

use command_fds::{CommandFdExt, FdMapping};
use pepa_lifecycle::Handover;
use pepa_primitives::Freeze;
use pepa_runtime::crash::{self, CrashPoint};
use rustix::event::{PollFd, PollFlags, Timespec};
use rustix::io::Errno;
use rustix::process::{
    Pid, Signal, WaitId, WaitIdOptions, pidfd_send_signal, test_kill_process, waitid,
};

use crate::command::ServiceCommand;
use crate::conf::MAX_RESTARTS;
use crate::group::ServiceGroup;
use crate::log::{LogCursor, ServiceLog, with_logs};
use crate::notifications::{MainState, Notifications, NotifySocket, ReadyCount};
use crate::transitions::{
    CRASH_TRIAL_TOOK_OVER, TAKEOVER_SUCCEEDED, handoff_failed, ready_unsent, restored_by,
    successor_took_over,
};
use crate::wake::TestWake;
use crate::{lock, poll_uninterrupted};

/// What a unit does once its main process fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestartPolicy {
    /// Every wait fails at once.
    Never,
    /// The wait that finds it out starts a cold process, as
    /// `Restart=on-failure`, a few times at most.
    OnFailure,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MainExit {
    Success,
    Failure,
}

/// The code a main process exited with, for a service that tells failures apart
/// by it, as `RestartPreventExitStatus=` does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MainExitCode(i32);

impl MainExitCode {
    #[must_use]
    pub const fn new(code: i32) -> Self {
        Self(code)
    }
}

/// A start that failed before the service was ready.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusedStart {
    pub code: MainExitCode,
    /// What the service told `systemd`, in turn, barriers included. One it sent
    /// without a barrier may be missing.
    pub notifications: Vec<String>,
}

/// How a main process ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MainEnd {
    Exited(MainExitCode),
    /// Killed, or reaped by its parent, so its status is lost.
    WithoutCode,
}

impl MainEnd {
    fn exit(self) -> MainExit {
        match self {
            Self::Exited(MainExitCode(0)) => MainExit::Success,
            Self::Exited(_) | Self::WithoutCode => MainExit::Failure,
        }
    }
}

/// How often a unit restarted its failed main process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct RestartCount(u32);

impl RestartCount {
    #[must_use]
    pub(crate) const fn new(count: u32) -> Self {
        Self(count)
    }

    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}

/// How often a process of a unit became the owner of the store, cold or as a
/// successor. Each moves the store's epoch by one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct TakeoverCount(u64);

impl TakeoverCount {
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// A reload [`Unit::begin_reload`] began.
#[derive(Debug, Clone, Copy)]
pub struct BegunReload {
    /// The end of the log before it.
    seen: LogCursor,
    /// How many `READY=1` came before it.
    ready: ReadyCount,
}

/// Loopback addresses that stay the unit's own from one process to the next.
#[derive(Debug, Clone, Copy)]
pub struct ReservedAddresses {
    /// Of the listener the unit passes to its processes.
    pub listen: SocketAddr,
    /// For the service to serve `/metrics` at.
    pub metrics: SocketAddr,
}

/// A service whose configuration and store are written.
#[derive(Debug, Clone)]
pub struct ConfiguredService {
    pub store: PathBuf,
    /// Serves until stopped.
    pub serve: ServiceCommand,
}

#[derive(Debug)]
pub struct UnitArgs {
    /// How the configuration tells successors to take the service over.
    pub handover: Handover,
    pub restart: RestartPolicy,
    /// Passed to each cold start until it fires.
    pub crash_at: Option<CrashPoint>,
    pub notify_socket: NotifySocket,
    pub wake: TestWake,
}

/// A service under an imitation of `systemd`: `Type=notify-reload`,
/// `NotifyAccess=all`, socket activation and `KillMode=control-group`. Killed
/// on drop.
#[derive(Debug)]
pub struct Unit {
    service: ConfiguredService,
    handover: Handover,
    restart: RestartPolicy,
    crash_at: Option<CrashPoint>,
    listener: TcpListener,
    addresses: ReservedAddresses,
    /// Keeps the metrics address this unit's between processes.
    _metrics_port: OwnedFd,
    notifications: Notifications,
    log: ServiceLog,
    group: Option<ServiceGroup>,
    wake: TestWake,
    restarts: RestartCount,
    /// How many `READY=1` came before the last start.
    ready_before_start: ReadyCount,
    /// How many messages did.
    messages_before_start: usize,
}

impl Unit {
    /// Has `configure` write the service's configuration and store for the
    /// addresses it gets. Starts nothing.
    ///
    /// # Errors
    ///
    /// If `configure` fails, or an address or socket can't be bound.
    pub fn new(
        args: UnitArgs,
        configure: impl FnOnce(ReservedAddresses) -> Result<ConfiguredService, String>,
    ) -> Result<Self, String> {
        let (metrics_port, metrics) =
            reserve_port().map_err(|e| format!("reserving a port for metrics: {e}"))?;
        let listener = TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
        let addresses = ReservedAddresses {
            listen: listener.local_addr().map_err(|e| e.to_string())?,
            metrics,
        };
        let service = configure(addresses)?;
        let log = ServiceLog::new(args.wake.clone());
        Ok(Self {
            service,
            handover: args.handover,
            restart: args.restart,
            crash_at: args.crash_at,
            listener,
            addresses,
            _metrics_port: metrics_port,
            notifications: Notifications::bind(args.notify_socket, log.clone())?,
            log,
            group: None,
            wake: args.wake,
            restarts: RestartCount::new(0),
            ready_before_start: ReadyCount::ZERO,
            messages_before_start: 0,
        })
    }

    #[must_use]
    pub fn store(&self) -> &Path {
        &self.service.store
    }

    /// Where clients reach the service, whichever process serves it.
    #[must_use]
    pub fn address(&self) -> SocketAddr {
        self.addresses.listen
    }

    #[must_use]
    pub fn restarts(&self) -> RestartCount {
        self.restarts
    }

    #[must_use]
    pub fn takeovers(&self) -> TakeoverCount {
        TakeoverCount(self.log.count(TAKEOVER_SUCCEEDED).get())
    }

    /// What every process logged so far, and each notification as a
    /// `supervisor:` line.
    #[must_use]
    pub fn logs(&self) -> Vec<String> {
        self.log.lines()
    }

    #[must_use]
    pub fn logs_since(&self, seen: LogCursor) -> Vec<String> {
        self.log.lines_since(seen)
    }

    /// The end of the log so far.
    #[must_use]
    pub(crate) fn log_cursor(&self) -> LogCursor {
        self.log.end()
    }

    /// Whether the unit's crash point fired.
    #[must_use]
    pub(crate) fn crashed(&self) -> bool {
        self.log
            .find_since(LogCursor::START, |line| {
                line.starts_with(crash::MARKER).then_some(())
            })
            .is_some()
    }

    pub(crate) fn has_crash_point(&self) -> bool {
        self.crash_at.is_some()
    }

    /// The process `systemd` follows: the last started or named by `MAINPID=`.
    #[must_use]
    pub fn main_pid(&self) -> Option<Pid> {
        lock(self.notifications.notified())
            .mains
            .last()
            .map(|main| main.pid)
    }

    /// Starts a cold process.
    ///
    /// # Errors
    ///
    /// If the unit is already running or the process can't be started.
    pub fn start(&mut self) -> Result<(), String> {
        if self.group.is_some() {
            return Err("the unit is already running".to_owned());
        }
        self.notifications.bind_again_if_gone()?;
        let listener = OwnedFd::from(self.listener.try_clone().map_err(|e| e.to_string())?);
        let mut command = self.service.serve.to_command();
        command
            .env("LISTEN_FDS", "1")
            .env("NOTIFY_SOCKET", self.notifications.address())
            .fd_mappings(vec![FdMapping {
                parent_fd: listener,
                child_fd: 3,
            }])
            .map_err(|e| e.to_string())?;
        if let Some(at) = self.crash_at
            && !self.crashed()
        {
            command.env(crash::VARIABLE, at.to_string());
        }
        let group = {
            let mut notified = lock(self.notifications.notified());
            self.ready_before_start = notified.ready;
            self.messages_before_start = notified.messages.len();
            let (child, group) = ServiceGroup::spawn(&mut command, &self.log)?;
            notified.main_is(Pid::from_child(&child));
            group
        };
        self.group = Some(group);
        Ok(())
    }

    /// Waits for a `READY=1` since the last [`Self::start`].
    ///
    /// # Errors
    ///
    /// As [`Self::wait_for`].
    pub fn wait_ready(&mut self) -> Result<(), String> {
        self.wait_ready_after(self.ready_before_start)
    }

    /// `systemctl reload`: SIGHUP to the main process, then the next
    /// `READY=1`, which a predecessor that resumed or a restarted process
    /// sends too.
    ///
    /// # Errors
    ///
    /// As [`Self::wait_for`].
    pub fn reload(&mut self) -> Result<(), String> {
        let reload = self.begin_reload()?;
        self.wait_ready_after(reload.ready)
    }

    /// Reloads and waits until the successor owns the service, `freeze` as the
    /// service was, and is ready.
    ///
    /// # Errors
    ///
    /// As [`Self::finish_hand_off`], for the unit's own handover.
    pub fn hand_off(&mut self, freeze: Freeze) -> Result<(), String> {
        let reload = self.begin_reload()?;
        self.finish_hand_off(reload, freeze, self.handover)
    }

    /// The first half of [`Self::hand_off`], for work before the second,
    /// [`Self::finish_hand_off`]. A main process that is already gone is left
    /// to the next wait.
    ///
    /// # Errors
    ///
    /// If the unit was never started or can't be signalled.
    pub fn begin_reload(&self) -> Result<BegunReload, String> {
        let reload = BegunReload {
            seen: self.log_cursor(),
            ready: self.ready_count(),
        };
        self.signal_main(Signal::HUP)?;
        Ok(reload)
    }

    /// Waits until the successor of `reload` owns the service and sent
    /// `READY=1`. Not for a trial that crashes a process.
    ///
    /// # Errors
    ///
    /// At once if the predecessor kept or resumed the service, the unit ever
    /// restarted or `READY=1` couldn't be sent; and if the successor got its
    /// state otherwise than by `handover`.
    pub fn finish_hand_off(
        &mut self,
        reload: BegunReload,
        freeze: Freeze,
        handover: Handover,
    ) -> Result<(), String> {
        let BegunReload { seen, ready } = reload;
        let took_over_at = self.wait_for_log_in_handoff(&reload, successor_took_over(freeze))?;
        let handed_over_by = self
            .log
            .find_last_between(seen, took_over_at, |line| restored_by(line));
        if handed_over_by != Some(handover) {
            return Err(self.failure(&format!(
                "expected a handover by {handover:?}, got {handed_over_by:?}"
            )));
        }
        self.wait_for("the successor sent READY=1", |unit| {
            unit.check_never_restarted()?;
            if unit.ready_count() > ready {
                return Ok(Some(()));
            }
            match unit
                .log
                .find_since(seen, |line| ready_unsent(line).then(|| line.to_owned()))
            {
                Some((_, line)) => Err(format!("the successor couldn't send READY=1: {line}")),
                None => Ok(None),
            }
        })
    }

    /// [`Self::wait_for_log`] while `reload` hands the service over. Not for a
    /// trial that crashes a process.
    ///
    /// # Errors
    ///
    /// At once if the predecessor kept or resumed the service or the unit ever
    /// restarted.
    pub fn wait_for_log_in_handoff(
        &mut self,
        reload: &BegunReload,
        text: &str,
    ) -> Result<LogCursor, String> {
        let seen = reload.seen;
        self.wait_for(&format!("the handoff logged {text:?}"), |unit| {
            unit.check_never_restarted()?;
            let told = unit.log.find_since(seen, |line| {
                if line.contains(text) {
                    Some(Ok(()))
                } else {
                    handoff_failed(line).then(|| Err(line.to_owned()))
                }
            });
            match told {
                Some((at, Ok(()))) => Ok(Some(at)),
                Some((_, Err(line))) => Err(format!(
                    "the handoff failed and the predecessor kept or resumed the service: {line}"
                )),
                None => Ok(None),
            }
        })
    }

    /// Waits until the service has an owner again since `seen`: a successor,
    /// or a cold start that replaced a crashed process. Only for a trial that
    /// crashes a process, or after [`Self::hand_off`] proved the handoff, as a
    /// failed one followed by a restart passes.
    ///
    /// # Errors
    ///
    /// As [`Self::wait_for`].
    pub(crate) fn wait_for_crash_trial_takeover(
        &mut self,
        seen: LogCursor,
    ) -> Result<LogCursor, String> {
        self.wait_for("a successor or a restarted process took over", |unit| {
            Ok(unit.logged_since(seen, &CRASH_TRIAL_TOOK_OVER))
        })
    }

    /// Waits until a line since `seen` contains `text`, and returns the place
    /// after it.
    ///
    /// # Errors
    ///
    /// As [`Self::wait_for`].
    pub fn wait_for_log(&mut self, seen: LogCursor, text: &str) -> Result<LogCursor, String> {
        self.wait_for(&format!("logged {text:?}"), |unit| {
            Ok(unit.logged_since(seen, &[text]))
        })
    }

    /// Waits until lines since `seen` contain each of `texts` in turn, unless
    /// the crash point fires first, and returns the place after the last found.
    ///
    /// # Errors
    ///
    /// As [`Self::wait_for`].
    pub(crate) fn wait_for_logs_unless_crashed(
        &mut self,
        mut seen: LogCursor,
        texts: &[&str],
    ) -> Result<LogCursor, String> {
        for text in texts {
            let found = self.wait_for(&format!("logged {text:?}, or crashed"), |unit| {
                Ok(if unit.crashed() {
                    Some(None)
                } else {
                    unit.logged_since(seen, &[text]).map(Some)
                })
            })?;
            match found {
                Some(at) => seen = at,
                None => break,
            }
        }
        Ok(seen)
    }

    /// Waits until `/metrics` answers with a text that `wanted` accepts, and
    /// returns it. Says `what` it waits for as [`Self::wait_for`] does.
    ///
    /// A process binds the endpoint just after `READY=1` and logs that, while
    /// a predecessor may still serve it, so `wanted` tells whose text it is.
    ///
    /// # Errors
    ///
    /// As [`Self::wait_for`].
    pub fn scrape_until(
        &mut self,
        what: &str,
        mut wanted: impl FnMut(&str) -> bool,
    ) -> Result<String, String> {
        self.wait_for(what, |unit| {
            // Both an exiting predecessor and the new owner may briefly share
            // the `SO_REUSEPORT` metrics socket, so try a few connections
            // before parking on `wait_for_change`.
            for _ in 0..4 {
                let Ok(text) = unit.metrics() else {
                    break;
                };
                if text.starts_with("HTTP/1.1 200") && wanted(&text) {
                    return Ok(Some(text));
                }
            }
            Ok(None)
        })
    }

    /// # Errors
    ///
    /// If something still serves `/metrics`.
    pub(crate) fn check_unscraped(&self) -> Result<(), String> {
        match self.metrics() {
            Ok(_) => Err("metrics are still served".to_owned()),
            Err(_) => Ok(()),
        }
    }

    fn metrics(&self) -> std::io::Result<String> {
        let mut stream = TcpStream::connect(self.addresses.metrics)?;
        let io_timeout = Some(crate::conf::METRICS_IO_TIMEOUT);
        stream.set_read_timeout(io_timeout)?;
        stream.set_write_timeout(io_timeout)?;
        stream.write_all(b"GET /metrics HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")?;
        let mut text = String::new();
        stream.read_to_string(&mut text)?;
        Ok(text)
    }

    /// Waits until `ready` has something, looking again whenever the wake rings
    /// or a main process exits, and restarting a failed one if the unit's
    /// policy says so. Says `what` it waits for on stderr, so a test ended at
    /// nextest's limit names it.
    ///
    /// # Errors
    ///
    /// If `ready` fails, or the main process exits for good; with the logs.
    pub fn wait_for<T>(
        &mut self,
        what: &str,
        ready: impl FnMut(&Self) -> Result<Option<T>, String>,
    ) -> Result<T, String> {
        self.wait_until(what, ready)
            .map_err(|message| self.failure(&message))
    }

    fn wait_until<T>(
        &mut self,
        what: &str,
        mut ready: impl FnMut(&Self) -> Result<Option<T>, String>,
    ) -> Result<T, String> {
        let mut said = false;
        loop {
            if let Some(found) = ready(self)? {
                return Ok(found);
            }
            match (self.main_end()?.map(MainEnd::exit), self.restart) {
                (None, _) => {}
                (Some(MainExit::Failure), RestartPolicy::OnFailure) => self.restart()?,
                (Some(exit), _) => {
                    // Its last lines are in the log then.
                    self.end_group()?;
                    return Err(format!(
                        "the main process exited ({exit:?}) while waiting until {what}"
                    ));
                }
            }
            if !said {
                eprintln!("waiting until {what}");
                said = true;
            }
            self.wait_for_change()?;
        }
    }

    /// Waits until the process the last [`Self::start`] started exits without
    /// having been ready. Never restarts it, whatever the unit's policy.
    ///
    /// # Errors
    ///
    /// At once if the service sent `READY=1`; and if the process was killed or
    /// panicked; with the logs.
    pub fn wait_for_refused_start(&mut self) -> Result<RefusedStart, String> {
        eprintln!("waiting until the service refuses to start");
        self.refused_start()
            .map_err(|message| self.failure(&message))
    }

    fn refused_start(&mut self) -> Result<RefusedStart, String> {
        let end = loop {
            self.check_not_ready_since_start()?;
            if let Some(end) = self.main_end()? {
                break end;
            }
            self.wait_for_change()?;
        };
        self.end_group()?;
        // It may have become ready and exited since the loop looked.
        self.check_not_ready_since_start()?;
        match end {
            MainEnd::Exited(code) => Ok(RefusedStart {
                code,
                notifications: lock(self.notifications.notified()).messages
                    [self.messages_before_start..]
                    .to_vec(),
            }),
            MainEnd::WithoutCode => Err("the main process was killed".to_owned()),
        }
    }

    fn check_not_ready_since_start(&self) -> Result<(), String> {
        if self.ready_count() > self.ready_before_start {
            return Err("the service started".to_owned());
        }
        Ok(())
    }

    /// `systemctl stop`: SIGTERM to the main process, its exit, then the end
    /// of the group. Returns how the main process exited.
    ///
    /// # Errors
    ///
    /// If the unit was never started, or any of its processes panicked; with
    /// the logs.
    pub fn stop(&mut self) -> Result<MainExit, String> {
        self.stop_main_and_group()
            .map_err(|message| self.failure(&message))
    }

    fn stop_main_and_group(&mut self) -> Result<MainExit, String> {
        self.signal_main(Signal::TERM)?;
        let end = loop {
            if let Some(end) = self.main_end()? {
                break end;
            }
            self.wait_for_change()?;
        };
        self.end_group()?;
        Ok(end.exit())
    }

    fn logged_since(&self, seen: LogCursor, texts: &[&str]) -> Option<LogCursor> {
        self.log
            .find_since(seen, |line| {
                texts.iter().any(|text| line.contains(text)).then_some(())
            })
            .map(|(at, ())| at)
    }

    fn check_never_restarted(&self) -> Result<(), String> {
        if self.restarts.get() > 0 {
            return Err("the main process failed and the unit restarted".to_owned());
        }
        Ok(())
    }

    fn wait_ready_after(&mut self, ready: ReadyCount) -> Result<(), String> {
        self.wait_for("READY=1", |unit| {
            Ok((unit.ready_count() > ready).then_some(()))
        })
    }

    fn ready_count(&self) -> ReadyCount {
        lock(self.notifications.notified()).ready
    }

    #[cfg(test)]
    pub(crate) fn notify_address(&self) -> String {
        self.notifications.address()
    }

    #[cfg(test)]
    pub(crate) fn service_log(&self) -> ServiceLog {
        self.log.clone()
    }

    fn failure(&self, message: &str) -> String {
        with_logs(message, &self.log.lines())
    }

    /// Blocks until something rings the wake or a main process exits.
    fn wait_for_change(&mut self) -> Result<(), String> {
        // Copies, so the notification thread can add a main process meanwhile.
        let running: Vec<(usize, OwnedFd)> = lock(self.notifications.notified())
            .mains
            .iter()
            .enumerate()
            .filter(|(_, main)| main.state == MainState::Running)
            .filter_map(|(at, main)| Some((at, main.pidfd.as_ref()?.try_clone().ok()?)))
            .collect();
        let mut fds: Vec<PollFd<'_>> =
            std::iter::once(PollFd::from_borrowed_fd(self.wake.fd(), PollFlags::IN))
                .chain(
                    running
                        .iter()
                        .map(|(_, pidfd)| PollFd::new(pidfd, PollFlags::IN)),
                )
                .collect();
        poll_uninterrupted(&mut fds, None)?;
        let exited: Vec<usize> = fds[1..]
            .iter()
            .zip(&running)
            .filter(|(fd, _)| !fd.revents().is_empty())
            .map(|(_, &(at, _))| at)
            .collect();
        drop(fds);
        let mut notified = lock(self.notifications.notified());
        for at in exited {
            notified.mains[at].state = MainState::Exited;
        }
        drop(notified);
        self.wake.clear();
        Ok(())
    }

    /// A main process that is already gone is not an error; waiting for it
    /// tells how it ended.
    fn signal_main(&self, signal: Signal) -> Result<(), String> {
        let notified = lock(self.notifications.notified());
        let main = notified.mains.last().ok_or("no main process")?;
        let Some(pidfd) = &main.pidfd else {
            return Ok(());
        };
        match pidfd_send_signal(pidfd, signal) {
            Ok(()) | Err(Errno::SRCH) => Ok(()),
            Err(e) => Err(format!("{signal:?}: {e}")),
        }
    }

    /// Follows `MAINPID=` before looking at the main process, so a
    /// predecessor's exit after the handoff isn't the main process exiting.
    fn main_end(&self) -> Result<Option<MainEnd>, String> {
        let (pid, pidfd) = {
            let notified = lock(self.notifications.notified());
            let main = notified.mains.last().ok_or("no main process")?;
            let pidfd = main.pidfd.as_ref().map(OwnedFd::try_clone).transpose();
            (main.pid, pidfd.map_err(|e| e.to_string())?)
        };
        let Some(pidfd) = pidfd else {
            return Ok(Some(MainEnd::WithoutCode));
        };
        let mut fds = [PollFd::new(&pidfd, PollFlags::IN)];
        let at_once = Timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        if poll_uninterrupted(&mut fds, Some(&at_once))? == 0 {
            return Ok(None);
        }
        let status = match waitid(WaitId::PidFd(pidfd.as_fd()), WaitIdOptions::EXITED) {
            Ok(status) => status,
            // A zombie whose parent, the predecessor, is still alive. It
            // becomes ours when that parent exits.
            Err(Errno::CHILD) if test_kill_process(pid).is_ok() => return Ok(None),
            // Reaped by its parent, so the status is lost.
            Err(_) => None,
        };
        let code = status.and_then(|status| status.exit_status());
        Ok(Some(code.map_or(MainEnd::WithoutCode, |code| {
            MainEnd::Exited(MainExitCode(code))
        })))
    }

    fn restart(&mut self) -> Result<(), String> {
        self.end_group()?;
        self.restarts = RestartCount::new(self.restarts.get() + 1);
        if self.restarts > MAX_RESTARTS {
            return Err("the unit restarted too often".to_owned());
        }
        self.start()
    }

    fn end_group(&mut self) -> Result<(), String> {
        let Some(mut group) = self.group.take() else {
            return Ok(());
        };
        group.terminate()?;
        for main in &mut lock(self.notifications.notified()).mains {
            main.state = MainState::Exited;
        }
        self.log.check_not_panicked()
    }
}

/// A port no other process can take, while connections to it reach only the
/// service: bound with `SO_REUSEPORT` as the service binds its metrics, and
/// never listening.
fn reserve_port() -> std::io::Result<(OwnedFd, SocketAddr)> {
    use rustix::net::{AddressFamily, SocketFlags, SocketType, sockopt};
    let socket = rustix::net::socket_with(
        AddressFamily::INET,
        SocketType::STREAM,
        SocketFlags::CLOEXEC,
        None,
    )?;
    sockopt::set_socket_reuseaddr(&socket, true)?;
    sockopt::set_socket_reuseport(&socket, true)?;
    rustix::net::bind(&socket, &SocketAddr::from(([127, 0, 0, 1], 0)))?;
    let address = rustix::net::getsockname(&socket)?
        .try_into()
        .map_err(|_| std::io::Error::other("not an IP address"))?;
    Ok((socket, address))
}
