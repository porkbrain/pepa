use std::io::{BufRead, BufReader};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread::JoinHandle;

use rustix::io::Errno;
use rustix::process::{Pid, Signal, WaitOptions, kill_process_group, waitpgid};

use crate::conf::KILL_TIMEOUT;
use crate::lock;
use crate::log::ServiceLog;

/// The groups started and not seen to end, which a signal that ends the test
/// ends with it.
static GROUPS: Mutex<Vec<Pid>> = Mutex::new(Vec::new());

/// A service's process group and the thread collecting its stderr, killed and
/// reaped on drop.
#[derive(Debug)]
pub(crate) struct ServiceGroup {
    /// `None` once reaped, as the id may then belong to another process.
    id: Option<Pid>,
    /// Ends once every process of the group has closed its stderr.
    log_reader: Option<JoinHandle<()>>,
}

impl ServiceGroup {
    /// Starts `command` as the first process of a group of its own.
    pub(crate) fn spawn(command: &mut Command, log: &ServiceLog) -> Result<(Child, Self), String> {
        rustix::process::set_child_subreaper(Some(rustix::process::getpid()))
            .map_err(|e| format!("becoming a subreaper: {e}"))?;
        // Hold GROUPS across spawn + registration so a signal ending the test
        // never misses a newly spawned process group.
        let mut groups = lock(&GROUPS);
        let mut child = command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .process_group(0)
            .spawn()
            .map_err(|e| format!("starting the service: {e}"))?;
        let id = Pid::from_child(&child);
        groups.push(id);
        drop(groups);
        let mut group = Self {
            id: Some(id),
            log_reader: None,
        };
        let stderr = child.stderr.take().expect("piped stderr");
        let log = log.clone();
        group.log_reader = Some(std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines() {
                let Ok(line) = line else { break };
                log.push(line);
            }
        }));
        Ok((child, group))
    }

    /// Sends SIGTERM, then SIGKILL after [`KILL_TIMEOUT`], and reaps every
    /// process of the group.
    pub(crate) fn terminate(&mut self) -> Result<(), String> {
        self.end(terminate_group)
    }

    pub(crate) fn kill(&mut self) -> Result<(), String> {
        self.end(|group| {
            let killed = kill_process_group(group, Signal::KILL);
            let reaped = reap_group(group);
            killed.map_err(|e| format!("sending SIGKILL: {e}"))?;
            reaped
        })
    }

    fn end(&mut self, end_group: impl FnOnce(Pid) -> Result<(), String>) -> Result<(), String> {
        let ended = self.id.take().map_or(Ok(()), |group| {
            let ended = end_group(group);
            lock(&GROUPS).retain(|&started| started != group);
            ended
        });
        if let Some(reader) = self.log_reader.take() {
            let _ = reader.join();
        }
        ended
    }
}

impl Drop for ServiceGroup {
    fn drop(&mut self) {
        let _ = self.kill();
    }
}

fn terminate_group(group: Pid) -> Result<(), String> {
    let _ = kill_process_group(group, Signal::TERM);
    let (gone, kill) = mpsc::channel::<()>();
    let killer = std::thread::spawn(move || {
        if kill.recv_timeout(KILL_TIMEOUT) == Err(RecvTimeoutError::Timeout) {
            let _ = kill_process_group(group, Signal::KILL);
        }
    });
    let reaped = reap_group(group);
    drop(gone);
    let _ = killer.join();
    reaped
}

/// Every process of the group descends from the first, and as the subreaper
/// this process inherits any whose parent exits, so the group is gone once
/// none of it is left to reap.
fn reap_group(group: Pid) -> Result<(), String> {
    loop {
        match waitpgid(group, WaitOptions::empty()) {
            Ok(_) | Err(Errno::INTR) => {}
            Err(Errno::CHILD) => return Ok(()),
            Err(e) => return Err(format!("reaping the group: {e}")),
        }
    }
}

/// Kills every service started and exits on SIGTERM, which nextest sends a test
/// at its hang limit, or on SIGINT or SIGHUP, which it passes on: in groups of
/// their own, the services would outlive the test, and no `Drop` runs then.
/// Called before any test starts a service: by a `main` before its trials, and
/// by plain `#[test]`s each, through a `OnceLock`.
///
/// # Errors
///
/// If the signals can't be listened for.
pub fn end_groups_on_ending_signals() -> Result<(), String> {
    use tokio::signal::unix::{SignalKind, signal};
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .map_err(|e| format!("a runtime for the signals: {e}"))?;
    let listen = |kind: SignalKind| {
        runtime
            .block_on(async { signal(kind) })
            .map_err(|e| format!("listening for {kind:?}: {e}"))
    };
    let mut terminate = listen(SignalKind::terminate())?;
    let mut interrupt = listen(SignalKind::interrupt())?;
    let mut hangup = listen(SignalKind::hangup())?;
    std::thread::spawn(move || {
        let ending = runtime.block_on(async {
            tokio::select! {
                _ = terminate.recv() => Signal::TERM,
                _ = interrupt.recv() => Signal::INT,
                _ = hangup.recv() => Signal::HUP,
            }
        });
        // Held through the exit, so no group starts or its id is reaped and
        // reused meanwhile.
        let groups = lock(&GROUPS);
        for &group in groups.iter() {
            let _ = kill_process_group(group, Signal::KILL);
        }
        std::process::exit(128 + ending.as_raw());
    });
    Ok(())
}
