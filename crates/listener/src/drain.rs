//! Coordinated shutdown signaling for listeners, polls and open connections.

use tokio::sync::watch;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Open,
    Draining,
}

/// Watched by listeners, long-polls and connections to stop accepting new work
/// and finish requests in flight.
#[derive(Debug, Clone)]
pub struct Drain(watch::Receiver<State>);

/// Starts the [`Drain`] created alongside it.
#[derive(Debug)]
pub struct Drainer(watch::Sender<State>);

impl Drain {
    #[must_use]
    pub fn new() -> (Drainer, Self) {
        let (sender, receiver) = watch::channel(State::Open);
        (Drainer(sender), Self(receiver))
    }

    #[must_use]
    pub fn is_started(&self) -> bool {
        *self.0.borrow() == State::Draining
    }

    /// Resolves once [`Drainer::start`] has been called; stays pending if its
    /// [`Drainer`] was dropped without starting the drain.
    pub async fn started(&self) {
        let mut receiver = self.0.clone();
        if receiver
            .wait_for(|&state| state == State::Draining)
            .await
            .is_err()
        {
            std::future::pending::<()>().await;
        }
    }
}

impl Drainer {
    pub fn start(&self) {
        self.0.send_replace(State::Draining);
    }
}
