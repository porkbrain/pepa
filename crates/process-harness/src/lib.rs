#![doc = include_str!("../README.md")]
#![cfg(debug_assertions)]

mod change_feed;
mod command;
mod conf;
mod crash_trials;
mod group;
mod log;
mod notifications;
mod standalone;
#[cfg(test)]
mod tests;
mod transitions;
mod unit;
mod wake;

use std::sync::{Mutex, MutexGuard, PoisonError};

use rustix::event::{PollFd, Timespec, poll};
use rustix::io::Errno;

pub use crate::change_feed::{ChangeFeed, EncodeChangePage, SentChanges};
pub use crate::command::ServiceCommand;
pub use crate::crash_trials::{CrashTrial, RecoveringService, crash_trials, run_recovery_scenario};
pub use crate::group::end_groups_on_ending_signals;
pub use crate::log::{LogCursor, with_logs};
pub use crate::notifications::NotifySocket;
pub use crate::standalone::StandaloneProcess;
pub use crate::transitions::{COLD_START_TOOK_OVER, MAIN_PID_UNSENT, SUCCESSOR_TOOK_OVER};
pub use crate::unit::{
    BegunReload, ConfiguredService, MainExit, MainExitCode, RefusedStart, ReservedAddresses,
    RestartCount, RestartPolicy, TakeoverCount, Unit, UnitArgs,
};
pub use crate::wake::TestWake;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Returns how many of `fds` are ready: none once `timeout` ran out.
fn poll_uninterrupted(fds: &mut [PollFd<'_>], timeout: Option<&Timespec>) -> Result<usize, String> {
    loop {
        match poll(fds, timeout) {
            Ok(ready) => return Ok(ready),
            Err(Errno::INTR) => {}
            Err(e) => return Err(format!("waiting: {e}")),
        }
    }
}
