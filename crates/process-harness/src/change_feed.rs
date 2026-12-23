use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::JoinHandle;

use pepa_primitives::{ChangeSeq, Freeze};

use crate::conf::POLL_HOLD;
use crate::lock;
use crate::wake::TestWake;

/// Writes a page of changes as the JSON its service reads.
pub type EncodeChangePage<Change> = fn(Vec<(ChangeSeq, Change)>) -> Result<String, String>;

/// The source of changes from outside that a service long-polls: answers at
/// once with the changes the poll is behind on, else an empty page after a
/// short hold. Reads `after=<seq>` and `freeze=<frozen or unfrozen>` from a
/// poll's query.
#[derive(Debug)]
pub struct ChangeFeed<Change> {
    address: SocketAddr,
    shared: Arc<Shared<Change>>,
    thread: Option<JoinHandle<()>>,
}

/// The last of the changes sent, and whether they leave the service frozen, if
/// known.
#[derive(Debug, Clone, Copy)]
pub struct SentChanges {
    last: Result<ChangeSeq, &'static str>,
    freeze_after: Option<Freeze>,
}

#[derive(Debug)]
struct Shared<Change> {
    sent: Mutex<Sent<Change>>,
    /// A change was sent or the feed is stopping.
    moved: Condvar,
    encode_page: EncodeChangePage<Change>,
    /// Rung as a poll comes.
    wake: TestWake,
}

#[derive(Debug)]
struct Sent<Change> {
    /// Numbered from 1.
    changes: Vec<Change>,
    polled: Option<Polled>,
    stop: bool,
}

/// What the service's last poll said: the last change it applied, and whether
/// it is frozen.
#[derive(Debug, Clone, Copy)]
struct Polled {
    applied: u64,
    freeze: Freeze,
}

impl<Change: Clone + Send + 'static> ChangeFeed<Change> {
    /// # Errors
    ///
    /// If no loopback port can be bound.
    pub fn start(encode_page: EncodeChangePage<Change>, wake: TestWake) -> Result<Self, String> {
        let listener = TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
        let address = listener.local_addr().map_err(|e| e.to_string())?;
        let shared = Arc::new(Shared {
            sent: Mutex::new(Sent {
                changes: Vec::new(),
                polled: None,
                stop: false,
            }),
            moved: Condvar::new(),
            encode_page,
            wake,
        });
        let thread = {
            let shared = Arc::clone(&shared);
            std::thread::spawn(move || serve(&listener, &shared))
        };
        Ok(Self {
            address,
            shared,
            thread: Some(thread),
        })
    }
}

impl<Change> ChangeFeed<Change> {
    /// Where the service's configuration points its polls.
    #[must_use]
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Sends `changes`; [`Self::applied`] then looks for the last, and checks
    /// `freeze_after`, if given, against what the service is then.
    pub fn send(
        &self,
        changes: impl IntoIterator<Item = Change>,
        freeze_after: Option<Freeze>,
    ) -> SentChanges {
        let last = {
            let mut sent = lock(&self.shared.sent);
            let before = sent.changes.len();
            sent.changes.extend(changes);
            if sent.changes.len() == before {
                Err("no changes sent")
            } else {
                ChangeSeq::new(sent.changes.len() as u64).ok_or("too many changes")
            }
        };
        self.shared.moved.notify_all();
        SentChanges { last, freeze_after }
    }

    /// The seq of the last change of `sent` once a poll says the service
    /// applied it.
    ///
    /// # Errors
    ///
    /// If that poll says the changes left the service otherwise than frozen or
    /// unfrozen as they should.
    pub fn applied(&self, sent: SentChanges) -> Result<Option<ChangeSeq>, String> {
        let SentChanges { last, freeze_after } = sent;
        let last = last.map_err(str::to_owned)?;
        let Some(polled) = lock(&self.shared.sent).polled else {
            return Ok(None);
        };
        if polled.applied < last.get() {
            return Ok(None);
        }
        if freeze_after.is_some_and(|freeze| polled.freeze != freeze) {
            return Err(format!("applied change {last}, the poll says {polled:?}"));
        }
        Ok(Some(last))
    }
}

impl<Change> Drop for ChangeFeed<Change> {
    fn drop(&mut self) {
        lock(&self.shared.sent).stop = true;
        self.shared.moved.notify_all();
        // Wakes the accept, which then sees the stop.
        let _ = TcpStream::connect(self.address);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn serve<Change: Clone + Send + 'static>(listener: &TcpListener, shared: &Arc<Shared<Change>>) {
    loop {
        let accepted = listener.accept();
        if lock(&shared.sent).stop {
            return;
        }
        match accepted {
            Ok((stream, _)) => {
                let shared = Arc::clone(shared);
                std::thread::spawn(move || {
                    if let Err(e) = answer(stream, &shared) {
                        eprintln!("answering a poll for changes: {e}");
                    }
                });
            }
            Err(_) => return,
        }
    }
}

/// One poll on its own connection, as a service makes each.
fn answer<Change: Clone>(mut stream: TcpStream, shared: &Shared<Change>) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header)? == 0 || header == "\r\n" {
            break;
        }
    }
    let polled = parse_poll(&line)
        .ok_or_else(|| std::io::Error::other(format!("no `after` and `freeze` in {line:?}")))?;
    let mut sent = lock(&shared.sent);
    if sent
        .polled
        .is_none_or(|prev| polled.applied >= prev.applied)
    {
        sent.polled = Some(polled);
    }
    shared.wake.ring();
    let (sent, _) = shared
        .moved
        .wait_timeout_while(sent, POLL_HOLD, |sent| {
            !sent.stop && sent.changes.len() as u64 <= polled.applied
        })
        .unwrap_or_else(PoisonError::into_inner);
    let page = (polled.applied + 1..)
        .zip(
            sent.changes
                .iter()
                .skip(usize::try_from(polled.applied).unwrap_or(usize::MAX)),
        )
        .filter_map(|(seq, change)| Some((ChangeSeq::new(seq)?, change.clone())))
        .collect();
    drop(sent);
    let body = (shared.encode_page)(page).map_err(std::io::Error::other)?;
    write!(
        stream,
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\
         connection: close\r\n\r\n{body}",
        body.len()
    )
}

/// `GET <path>?after=<seq>&freeze=<freeze> HTTP/1.1`, among other parameters.
fn parse_poll(line: &str) -> Option<Polled> {
    let target = line.split(' ').nth(1)?;
    let (_, query) = target.split_once('?')?;
    let value = |name: &str| {
        query
            .split('&')
            .find_map(|pair| pair.strip_prefix(name)?.strip_prefix('='))
    };
    let freeze = value("freeze")?;
    Some(Polled {
        applied: value("after")?.parse().ok()?,
        freeze: [Freeze::Frozen, Freeze::Unfrozen]
            .into_iter()
            .find(|known| known.as_str() == freeze)?,
    })
}
