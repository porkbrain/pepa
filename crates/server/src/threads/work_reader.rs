//! Async reader forwarding the blocking `Simulation` channel in tests.

use std::sync::mpsc::{Sender, channel};

use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

use super::Work;

/// Forwards a blocking [`Work`] channel onto an async `tokio` receiver so
/// single-threaded paused-clock tests can await items sent to the simulation.
#[derive(Debug)]
pub struct WorkReader<Cmd, Ans, Ch> {
    fence: Sender<Work<Cmd, Ans, Ch>>,
    forwarded: UnboundedReceiver<Work<Cmd, Ans, Ch>>,
}

impl<Cmd, Ans, Ch> WorkReader<Cmd, Ans, Ch>
where
    Cmd: Send + 'static,
    Ans: Send + 'static,
    Ch: Send + 'static,
{
    #[must_use]
    pub fn new() -> (Sender<Work<Cmd, Ans, Ch>>, Self) {
        let (simulation, work) = channel();
        let (forward, forwarded) = unbounded_channel();
        std::thread::spawn(move || {
            while let Ok(item) = work.recv() {
                if forward.send(item).is_err() {
                    return;
                }
            }
        });
        let reader = Self {
            fence: simulation.clone(),
            forwarded,
        };
        (simulation, reader)
    }

    /// Awaits the next work item forwarded to the reader.
    ///
    /// # Panics
    ///
    /// Panics if the forwarding task exited unexpectedly.
    pub async fn next(&mut self) -> Work<Cmd, Ans, Ch> {
        self.forwarded
            .recv()
            .await
            .expect("forwarded while the reader holds a sender")
    }

    /// Drains every work item sent up to a fence barrier.
    ///
    /// # Panics
    ///
    /// Panics if the forwarding channel closed unexpectedly.
    pub async fn received(&mut self) -> Vec<Work<Cmd, Ans, Ch>> {
        self.fence
            .send(Work::Fence)
            .expect("forwarded while the reader holds the receiver");
        let mut received = Vec::new();
        loop {
            match self.next().await {
                Work::Fence => return received,
                item => received.push(item),
            }
        }
    }
}
