use std::io::Write;
use std::net::Shutdown;

use pepa_lifecycle::{FromPredecessor, FromSuccessor, Input};
use tokio::runtime::Runtime;
use tokio::sync::mpsc;

use super::*;

struct Harness {
    runtime: Runtime,
    link: Link,
    /// `None` once the peer has hung up.
    theirs: Option<UnixStream>,
    events: mpsc::Receiver<Event>,
}

fn open() -> Harness {
    open_with(|_| {})
}

/// Opens a link over a socket pair whose own end `prepare` has seen first.
/// On real time, which nothing here waits on: the link sets no timer.
fn open_with(prepare: impl FnOnce(&mut UnixStream)) -> Harness {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("runtime");
    let (mut ours, theirs) = UnixStream::pair().expect("socket pair");
    // A peer that stops reading fills them after a few messages.
    rustix::net::sockopt::set_socket_send_buffer_size(&ours, 4096).expect("a buffer size");
    rustix::net::sockopt::set_socket_recv_buffer_size(&theirs, 4096).expect("a buffer size");
    prepare(&mut ours);
    let (sender, events) = mpsc::channel(64);
    let link = Link::open(ours, runtime.handle(), Queue(sender), |event| {
        Event::Input(Input::Predecessor(event))
    })
    .expect("open");
    Harness {
        runtime,
        link,
        theirs: Some(theirs),
        events,
    }
}

impl Harness {
    fn next(&mut self) -> Option<PeerEvent<FromPredecessor>> {
        let events = &mut self.events;
        let event = self.runtime.block_on(events.recv());
        match event? {
            Event::Input(Input::Predecessor(event)) => Some(event),
            other => panic!("{other:?}"),
        }
    }

    fn write(&mut self, bytes: &[u8]) {
        let theirs = self.theirs.as_mut().expect("the peer hung up");
        theirs.write_all(bytes).expect("write");
    }

    /// Closes the peer's end as a crash does, with what it hasn't read still
    /// queued, so the link's read fails rather than ends.
    fn hang_up(&mut self) {
        self.theirs = None;
    }
}

#[test]
fn a_peer_that_stops_reading_is_gone() {
    let mut harness = open();
    // Far more than the buffers and the queue hold.
    for _ in 0..1_000 {
        harness.link.send(FromSuccessor::Abort);
    }
    assert_eq!(harness.next(), Some(PeerEvent::Gone));
}

#[test]
fn the_messages_before_a_broken_line_arrive() {
    let mut harness = open();
    let mut bytes = peer::hello();
    bytes.extend(peer::encode(FromPredecessor::Abort));
    bytes.extend(b"{\"resign\":{}}\n");
    harness.write(&bytes);
    assert_eq!(
        harness.next(),
        Some(PeerEvent::Message(FromPredecessor::Abort))
    );
    assert_eq!(harness.next(), Some(PeerEvent::Gone));
}

/// Fills `ours` until the kernel refuses further writes, so `Link`'s
/// initial `write_all` blocks immediately without reaching `PEER_OUTGOING`.
fn fill(ours: &mut UnixStream) {
    ours.set_nonblocking(true).expect("nonblocking");
    let filler = [b'x'; 1024];
    loop {
        match ours.write(&filler) {
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
            Err(e) => panic!("{e}"),
        }
    }
}

#[test]
fn a_flush_the_peer_does_not_take_in_time_closes_the_link() {
    let mut harness = open_with(fill);
    harness
        .link
        .sender()
        .send_blocking_within(FromSuccessor::TookOver, Duration::ZERO);
    // The peer's end is still open, so only the missed flush closes the link.
    assert_eq!(harness.next(), Some(PeerEvent::Gone));
}

#[test]
fn incoming_messages_arrive_while_writes_wait_for_a_full_peer_buffer() {
    let mut harness = open_with(fill);
    let mut incoming = peer::hello();
    incoming.extend(peer::encode(FromPredecessor::Abort));
    harness.write(&incoming);
    assert_eq!(
        harness.next(),
        Some(PeerEvent::Message(FromPredecessor::Abort))
    );
    harness.hang_up();
    assert_eq!(harness.next(), Some(PeerEvent::Gone));
}

#[test]
fn sends_after_a_broken_write_do_not_abort_draining_incoming_messages() {
    // Writes to the peer fail at once, while what it sends can still be read.
    let mut harness = open_with(|ours| {
        ours.shutdown(Shutdown::Write)
            .expect("shut down local write");
    });
    harness
        .runtime
        .block_on(harness.link.sender.outgoing.closed());
    for _ in 0..(PEER_OUTGOING.get() * 4) {
        harness.link.send(FromSuccessor::Abort);
    }
    let mut incoming = peer::hello();
    incoming.extend(peer::encode(FromPredecessor::Abort));
    harness.write(&incoming);
    assert_eq!(
        harness.next(),
        Some(PeerEvent::Message(FromPredecessor::Abort))
    );
}
