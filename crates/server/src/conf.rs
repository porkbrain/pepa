//! Default buffer capacities, frame piece sizes, connection limits and process timings.

use std::time::Duration;

use hyper::header::HeaderValue;
use pepa_primitives::sqlite::BUSY_TIMEOUT;
use pepa_primitives::{Bytes, BytesPerSecond, Limit};

/// Events waiting for the lifecycle driver.
pub const EVENTS: Limit = Limit::new(64);

/// Grace period for `tokio` tasks once the lifecycle exits.
pub const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);

/// How often an open socket reports its caller still connected.
pub const STILL_CONNECTED_EVERY: Duration = Duration::from_hours(1);

/// Most commands or connection events gathered into one simulation batch.
pub const MAX_BATCH: Limit = Limit::new(1024);

/// Longer than `SQLite`'s busy timeout so a slow lock is not an unknown outcome.
pub const TAKEOVER_TIMEOUT: Duration = Duration::from_secs(10);
const _: () = assert!(TAKEOVER_TIMEOUT.as_millis() > BUSY_TIMEOUT.as_millis());

/// How often database file sizes and unfolded facts are sampled.
pub const STORE_MEASURED_EVERY: Duration = Duration::from_secs(15);

/// Wait limit for `systemd` to confirm a barrier notification.
pub const BARRIER_TIMEOUT: Duration = Duration::from_secs(5);

/// Outgoing messages queued to a peer process before considering it stuck.
pub const PEER_OUTGOING: Limit = Limit::new(16);

/// Wait limit for flushing a blocking peer message to the peer socket.
pub const PEER_FLUSH_TIMEOUT: Duration = Duration::from_secs(5);

/// Listen backlog of the shared `/metrics` socket.
pub const METRICS_BACKLOG: Limit = Limit::new(64);

/// Delay before retrying `/metrics` socket bind after failure.
pub const METRICS_BIND_RETRY: Duration = Duration::from_secs(1);

/// Facts an [`InboxThread`](crate::InboxThread) reads from `SQLite` at once, so
/// runs of empty or merging facts still commit progress and rest between
/// transactions.
pub(crate) const INBOX_FACTS_PER_READ: Limit = Limit::new(100);

/// How long an [`InboxThread`](crate::InboxThread) rests between back-to-back
/// catch-up transactions so `SQLite`'s polling write-lock waiters let waiting
/// log appends through.
pub(crate) const INBOX_REST_BETWEEN_WRITES: Duration = Duration::from_millis(1);

/// Initial backoff after a transient `SQLite` failure in an
/// [`InboxThread`](crate::InboxThread), doubling up to [`INBOX_RETRY_MAX`].
pub(crate) const INBOX_RETRY_FIRST: Duration = Duration::from_millis(50);

/// Maximum backoff after repeated transient `SQLite` failures in an
/// [`InboxThread`](crate::InboxThread).
pub(crate) const INBOX_RETRY_MAX: Duration = Duration::from_secs(5);

/// Wait between `SQLite` log polls once a log-following successor is caught up
/// and waiting for its predecessor to drain.
pub const FOLLOW_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Per-socket read buffer and buffer shrink threshold.
pub const READ_BUFFER: Bytes = Bytes::new(4 * 1024);

/// Outgoing `WebSocket` messages shorter than this stay uncompressed: a
/// heartbeat, welcome, small push or short reply already fits one packet with
/// room to spare.
pub(crate) const MIN_COMPRESS_BYTES: Bytes = Bytes::new(128);

/// Outgoing `WebSocket` messages longer than this split into data frames of at
/// most `PIECE`, so a connection buffers one piece at a time.
pub const PIECE: Bytes = Bytes::new(64 * 1024);

/// Per-socket write buffer ceiling: holds at most a piece and a control frame,
/// and drops capacity past [`READ_BUFFER`] once flushed.
pub(crate) const MAX_WRITE_BUFFER: Bytes = Bytes::new(1024 * 1024);
const _: () = assert!(PIECE.get() * 2 < MAX_WRITE_BUFFER.get());

/// Time limit for the `TLS` handshake.
pub const TLS_TIMEOUT: Duration = Duration::from_secs(3);

/// Time limit for writing one piece of a message to a socket.
pub const WRITE_TIMEOUT: Duration = Duration::from_secs(10);

/// Slowest client throughput kept before dropping the socket as slow.
pub const SLOWEST_READER: BytesPerSecond = BytesPerSecond::new(32 * 1024);
const _: () = assert!(SLOWEST_READER.time_for(PIECE).as_millis() < WRITE_TIMEOUT.as_millis());

/// Upper bound on writing an entire multi-piece message.
pub const WHOLE_MESSAGE_TIMEOUT: Duration =
    pepa_frames::SILENCE.saturating_sub(pepa_frames::HEARTBEAT);
const _: () = assert!(WRITE_TIMEOUT.as_millis() < WHOLE_MESSAGE_TIMEOUT.as_millis());

/// Time limit for completing the `WebSocket` close handshake and draining input.
pub const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

/// Delay before retrying listener duplication when starting to accept fails.
pub const ACCEPT_START_RETRY: Duration = Duration::from_secs(1);

/// Lifecycle notices queued per socket before closing it as slow.
pub const NOTICES: Limit = Limit::new(8);

/// Inbox marks coalesced per socket before closing it as slow.
pub const MAX_PENDING_INBOX_MARKS: Limit = Limit::new(256);

/// Open sockets of one caller; opening another replaces the oldest.
pub const PER_CALLER: Limit = Limit::new(4);

/// Default service-wide authenticated `WebSocket` connection cap.
pub const MAX_CONNECTIONS: Limit = Limit::new(1000);

/// Default service-wide handshake slot cap.
pub const MAX_HANDSHAKES: Limit = Limit::new(256);

/// Open and closing sockets of one caller combined.
pub const PER_CALLER_CLOSING: Limit = Limit::new(2 * PER_CALLER.get());

/// Sockets one caller may open in a burst, refilling one every [`REOPEN_EVERY`].
pub const REOPENS: Limit = Limit::new(16);
pub const REOPEN_EVERY: Duration = Duration::from_secs(10);

/// Commands and inbox marks one caller may submit in a burst across all of
/// their sockets, refilling one every [`COMMAND_EVERY`].
pub const COMMAND_BURST: Limit = Limit::new(64);
pub const COMMAND_EVERY: Duration = Duration::from_secs(1);

/// Handshake slots connections from one client address (`IPv4` or `IPv6` `/48`)
/// may hold at once.
pub const HANDSHAKES_PER_ADDRESS: Limit = Limit::new(16);

/// Wait limit from `TLS` completion to a connection's first `HTTP` request.
pub const FIRST_REQUEST: Duration = Duration::from_secs(5);

/// Age after which an unasked handshake slot may be evicted for a newcomer when
/// every handshake slot is full.
pub const STALLED_AFTER: Duration = Duration::from_secs(1);
const _: () = assert!(STALLED_AFTER.as_millis() < TLS_TIMEOUT.as_millis());

/// Idle time before an authenticated `HTTP` connection closes.
pub const HTTP_IDLE: Duration = Duration::from_mins(2);

/// Drain grace for in-flight answers on a closing `HTTP` connection.
pub const HTTP_GRACE: Duration = Duration::from_secs(10);

/// Open authenticated `HTTP` connections allowed per caller.
pub const HTTP_PER_CALLER: Limit = Limit::new(16);

/// `HTTP/1.1` read buffer and `HTTP/2` header list cap.
pub const HTTP_MAX_BUFFER: Bytes = Bytes::new(8 * 1024);

/// Concurrent `HTTP/2` streams per connection.
pub const H2_STREAMS: Limit = Limit::new(32);

/// Response body bytes one caller may hold unread across all open `HTTP`
/// connections and streams.
pub const HTTP_UNREAD_BYTES_PER_CALLER: Bytes = Bytes::new(4 * 1024 * 1024);

/// Chunk yielded per `HTTP` response body poll so flow control holds the unread
/// budget guard until bytes leave.
pub const HTTP_BODY_CHUNK: Bytes = Bytes::new(16 * 1024);

/// Reset-stream cap on `HTTP/2` connections.
pub const H2_RESETS: Limit = Limit::new(20);

/// `Strict-Transport-Security` header attached to every `HTTP` response.
pub const HSTS: HeaderValue = HeaderValue::from_static("max-age=86400");

/// Read-only `SQLite` queries executing at once across custom `HTTP` routes.
pub const STORE_READS_AT_ONCE: Limit = Limit::new(4);

/// Read-only `SQLite` queries executing or queued for one caller at once.
pub const STORE_READS_PER_CALLER: Limit = Limit::new(2);
const _: () = assert!(STORE_READS_PER_CALLER.get() < STORE_READS_AT_ONCE.get());

/// Exit code (`EX_DATAERR = 65`) returned on deterministic unrecoverable store
/// or restore failures so `systemd` (`RestartPreventExitStatus=65`) leaves the
/// unit failed instead of restarting it in a loop.
pub const EXIT_UNRECOVERABLE: u8 = 65;
