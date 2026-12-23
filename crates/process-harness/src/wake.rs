use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::sync::Arc;

use rustix::event::{EventfdFlags, eventfd};
use rustix::io::Errno;

/// Wakes the test's thread to look again at what it waits for. Rung by
/// whoever changes that: a line logged, `systemd` notified, a poll answered, a
/// client's command acknowledged.
#[derive(Debug, Clone)]
pub struct TestWake(Arc<OwnedFd>);

impl TestWake {
    /// # Errors
    ///
    /// If the kernel gives no eventfd.
    pub fn new() -> Result<Self, String> {
        let fd = eventfd(0, EventfdFlags::CLOEXEC | EventfdFlags::NONBLOCK)
            .map_err(|e| format!("an eventfd: {e}"))?;
        Ok(Self(Arc::new(fd)))
    }

    pub fn ring(&self) {
        // Only a counter at its maximum refuses, and it is rung already.
        let _ = rustix::io::write(&*self.0, &1_u64.to_ne_bytes());
    }

    /// Readable once rung since the last [`Self::clear`].
    pub(crate) fn fd(&self) -> BorrowedFd<'_> {
        self.0.as_fd()
    }

    pub(crate) fn clear(&self) {
        let mut count = [0; 8];
        match rustix::io::read(&*self.0, &mut count) {
            Ok(_) | Err(Errno::AGAIN) => {}
            Err(e) => panic!("reading the eventfd: {e}"),
        }
    }
}
