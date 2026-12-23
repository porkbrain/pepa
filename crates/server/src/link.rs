//! One end of the peer `UnixStream` socket during a handoff, run on `tokio`.

use std::io;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::sync::mpsc::RecvTimeoutError;
use std::time::Duration;

use pepa_lifecycle::PeerEvent;
use pepa_runtime::peer::{self, Decoder, Message};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::runtime::Handle;
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;

use crate::conf::{PEER_FLUSH_TIMEOUT, PEER_OUTGOING};
use crate::events::{Event, Queue};

/// Dropping it closes the peer connection without reporting the peer as gone.
#[derive(Debug)]
pub(crate) struct Link {
    sender: LinkSender,
    task: JoinHandle<()>,
}

#[derive(Debug, Clone)]
pub(crate) struct LinkSender {
    outgoing: mpsc::Sender<Outgoing>,
    /// The peer stopped reading, so the connection closes rather than dropping
    /// a message and waiting for a timeout.
    stuck: Arc<Notify>,
}

#[derive(Debug)]
enum Outgoing {
    Message(Vec<u8>),
    Flushed {
        bytes: Vec<u8>,
        ack: std::sync::mpsc::SyncSender<()>,
    },
}

impl Outgoing {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Message(bytes) | Self::Flushed { bytes, .. } => bytes,
        }
    }
}

impl Link {
    /// Reads the peer's messages, `M`.
    pub(crate) fn open<M: Message + Send + 'static>(
        stream: UnixStream,
        handle: &Handle,
        queue: Queue,
        mut tag: impl FnMut(PeerEvent<M>) -> Event + Send + 'static,
    ) -> io::Result<Self> {
        stream.set_nonblocking(true)?;
        let stream = {
            let _runtime = handle.enter();
            tokio::net::UnixStream::from_std(stream)?
        };
        let (outgoing, mut to_send) = mpsc::channel::<Outgoing>(PEER_OUTGOING.get());
        let stuck = Arc::new(Notify::new());
        let notified = Arc::clone(&stuck);
        let task = handle.spawn(async move {
            let (mut read, mut write) = stream.into_split();
            let reader = async {
                let mut decoder = Decoder::<M>::default();
                let mut buffer = [0; 1024];
                loop {
                    let n = match read.read(&mut buffer).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    let received = decoder.receive(&buffer[..n]);
                    for message in received.messages {
                        queue.send(tag(PeerEvent::Message(message))).await;
                    }
                    if let Some(e) = received.error {
                        tracing::warn!(%e, "the peer broke the protocol");
                        return;
                    }
                }
            };
            let writer = async {
                if write.write_all(&peer::hello()).await.is_ok() {
                    while let Some(outgoing) = to_send.recv().await {
                        let (bytes, ack) = match outgoing {
                            Outgoing::Message(bytes) => (bytes, None),
                            Outgoing::Flushed { bytes, ack } => (bytes, Some(ack)),
                        };
                        if write.write_all(&bytes).await.is_err() {
                            break;
                        }
                        if let Some(ack) = ack {
                            let _ = ack.send(());
                        }
                    }
                }
                // Let the reader drain any messages sent before the peer closed.
                drop(write);
                drop(to_send);
                std::future::pending::<()>().await;
            };
            tokio::select! {
                () = reader => {}
                () = writer => {}
                () = notified.notified() => {}
            }
            queue.send(tag(PeerEvent::Gone)).await;
        });
        Ok(Self {
            sender: LinkSender { outgoing, stuck },
            task,
        })
    }

    pub(crate) fn sender(&self) -> LinkSender {
        self.sender.clone()
    }

    pub(crate) fn send(&self, message: impl Message) {
        self.sender.send(message);
    }
}

impl LinkSender {
    pub(crate) fn send(&self, message: impl Message) {
        let encoded = peer::encode(message);
        self.enqueue(Outgoing::Message(encoded));
    }

    /// Sends `message` and waits until the writer has flushed it to the socket,
    /// the connection has closed, or [`PEER_FLUSH_TIMEOUT`] ran out, which
    /// closes it. Only from threads outside `tokio`.
    pub(crate) fn send_blocking(&self, message: impl Message) {
        self.send_blocking_within(message, PEER_FLUSH_TIMEOUT);
    }

    fn send_blocking_within(&self, message: impl Message, within: Duration) {
        let (ack, flushed) = std::sync::mpsc::sync_channel(1);
        let bytes = peer::encode(message);
        if self.enqueue(Outgoing::Flushed { bytes, ack })
            && flushed.recv_timeout(within) == Err(RecvTimeoutError::Timeout)
        {
            tracing::warn!("the peer stopped reading");
            self.stuck.notify_one();
        }
    }

    fn enqueue(&self, outgoing: Outgoing) -> bool {
        match self.outgoing.try_send(outgoing) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(dropped)) => {
                let line = String::from_utf8_lossy(dropped.bytes())
                    .trim_end()
                    .to_owned();
                tracing::warn!(line, "the peer stopped reading");
                self.stuck.notify_one();
                false
            }
            Err(mpsc::error::TrySendError::Closed(dropped)) => {
                let line = String::from_utf8_lossy(dropped.bytes())
                    .trim_end()
                    .to_owned();
                tracing::debug!(line, "the peer connection is closed");
                false
            }
        }
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[cfg(test)]
mod tests;
