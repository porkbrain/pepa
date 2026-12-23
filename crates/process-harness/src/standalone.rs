use std::net::SocketAddr;
use std::os::fd::OwnedFd;
use std::process::Child;

use rustix::event::{PollFd, PollFlags};
use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};

use crate::command::ServiceCommand;
use crate::group::ServiceGroup;
use crate::log::{LogCursor, ServiceLog, with_logs};
use crate::poll_uninterrupted;
use crate::transitions::{COLD_START_TOOK_OVER, parse_bound_listener};
use crate::wake::TestWake;

/// A service that binds its own listener, run without `systemd`'s sockets.
/// Killed on drop.
#[derive(Debug)]
pub struct StandaloneProcess {
    child: Child,
    pidfd: OwnedFd,
    group: ServiceGroup,
    log: ServiceLog,
    wake: TestWake,
}

impl StandaloneProcess {
    /// # Errors
    ///
    /// If the process can't be started or watched.
    pub fn spawn(serve: &ServiceCommand, wake: TestWake) -> Result<Self, String> {
        let log = ServiceLog::new(wake.clone());
        let (child, group) = ServiceGroup::spawn(&mut serve.to_command(), &log)?;
        let pidfd = pidfd_open(Pid::from_child(&child), PidfdFlags::empty())
            .map_err(|e| format!("opening the service's pidfd: {e}"))?;
        Ok(Self {
            child,
            pidfd,
            group,
            log,
            wake,
        })
    }

    /// Waits until the cold process owns the service, and returns the address
    /// it logged it is bound to.
    ///
    /// # Errors
    ///
    /// If the process exits first or logs no real port.
    pub fn wait_until_running(&mut self) -> Result<SocketAddr, String> {
        let address = self.wait_for("the service bound its listener", |process| {
            Ok(process
                .log
                .find_since(LogCursor::START, parse_bound_listener)
                .map(|(_, address)| address))
        })?;
        if address.port() == 0 {
            return Err(format!("logged an unbound port: {address}"));
        }
        self.wait_for("the cold start took over", |process| {
            Ok(process.log.contains(COLD_START_TOOK_OVER).then_some(()))
        })?;
        Ok(address)
    }

    /// What the process logged so far; all of it once it ended.
    #[must_use]
    pub fn logs(&self) -> Vec<String> {
        self.log.lines()
    }

    /// Waits until `ready` has something, looking again whenever the wake
    /// rings. Says `what` it waits for on stderr, so a test ended at nextest's
    /// limit names it.
    ///
    /// # Errors
    ///
    /// If `ready` fails, or the process exits first; with the logs.
    pub fn wait_for<T>(
        &mut self,
        what: &str,
        ready: impl FnMut(&Self) -> Result<Option<T>, String>,
    ) -> Result<T, String> {
        self.wait_until(what, ready)
            .map_err(|message| with_logs(&message, &self.log.lines()))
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
            let exited = self.child.try_wait();
            if let Some(status) = exited.map_err(|e| format!("try_wait: {e}"))? {
                let _ = self.group.terminate();
                return Err(format!(
                    "the service exited early ({status}) while waiting until {what}"
                ));
            }
            if !said {
                eprintln!("waiting until {what}");
                said = true;
            }
            let mut fds = [
                PollFd::from_borrowed_fd(self.wake.fd(), PollFlags::IN),
                PollFd::new(&self.pidfd, PollFlags::IN),
            ];
            poll_uninterrupted(&mut fds, None)?;
            self.wake.clear();
        }
    }

    /// # Errors
    ///
    /// If the process is gone.
    pub fn send_sigterm(&self) -> Result<(), String> {
        pidfd_send_signal(&self.pidfd, Signal::TERM).map_err(|e| format!("sending SIGTERM: {e}"))
    }

    /// Kills the process as a crash would.
    ///
    /// # Errors
    ///
    /// If it is gone already or can't be reaped.
    pub fn sigkill_and_reap(&mut self) -> Result<(), String> {
        self.group.kill()?;
        self.log.check_not_panicked()
    }

    /// Waits for the exit after [`Self::send_sigterm`].
    ///
    /// # Errors
    ///
    /// If the process exits otherwise than with 0, or panicked; with the logs.
    pub fn wait_exit_zero(&mut self) -> Result<(), String> {
        self.end_with_zero()
            .map_err(|message| with_logs(&message, &self.log.lines()))
    }

    fn end_with_zero(&mut self) -> Result<(), String> {
        eprintln!("waiting until the service exits");
        let status = self
            .child
            .wait()
            .map_err(|e| format!("reaping the service: {e}"))?;
        self.group.terminate()?;
        self.log.check_not_panicked()?;
        if status.code() != Some(0) {
            return Err(format!("expected exit code 0 after SIGTERM, got {status}"));
        }
        Ok(())
    }
}
