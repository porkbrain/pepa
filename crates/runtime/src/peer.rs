//! The handoff protocol on the socket between predecessor and successor:
//! newline-delimited JSON, starting with a `hello` that names the highest
//! version each side speaks.
//!
//! Older binaries talk to newer ones here, so a message's encoding never
//! changes. A new version may add messages, sent only once the peer's hello
//! allows them, and fields, which older code ignores.

use std::fmt;
use std::marker::PhantomData;

use pepa_lifecycle::{Claim, FromPredecessor, FromSuccessor};

use crate::conf::MAX_LINE;
use wire::Line;
pub use wire::Version;

/// Version 2 added `ready_to_switch` and `switch_at`; version 3 adds
/// `ask_fingerprint` and `fingerprint` so a log-following successor verifies an
/// early periodic snapshot's digest before telling its predecessor to switch.
pub const VERSION: Version = Version(3);

/// Oldest peer protocol version that understands [`FromSuccessor::AskFingerprint`].
pub const MIN_FOLLOW_VERSION: Version = Version(3);

/// A line's length on the socket, in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LineBytes(usize);

impl LineBytes {
    #[must_use]
    pub(crate) const fn new(bytes: usize) -> Self {
        Self(bytes)
    }

    #[must_use]
    pub(crate) const fn get(self) -> usize {
        self.0
    }
}

impl fmt::Display for LineBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Unnameable outside this module, so the wire format stays out of the
/// crate's API and only this module implements [`Message`].
mod wire {
    use pepa_lifecycle::{Epoch, RoomHandover, Seq, SnapshotHash};
    use serde::{Deserialize, Serialize};

    /// A version of this protocol. Each side speaks every version up to its
    /// own.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    #[serde(transparent)]
    pub struct Version(pub(super) u32);

    impl Version {
        #[must_use]
        pub const fn new(version: u32) -> Self {
            Self(version)
        }

        #[must_use]
        pub const fn get(self) -> u32 {
            self.0
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum Line {
        Hello(Version),
        Ready {},
        AskFingerprint {},
        ReadyToSwitch {},
        SnapshotAt {
            epoch: Epoch,
            seq: Seq,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            rooms: Option<RoomHandover>,
        },
        Fingerprint {
            seq: Seq,
            sha256: SnapshotHash,
        },
        SwitchAt {
            epoch: Epoch,
            seq: Seq,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            rooms: Option<RoomHandover>,
        },
        TookOver {},
        Abort {},
    }
}

/// The messages one side sends.
pub trait Message: Clone + fmt::Debug {
    fn line(self) -> Line;
    /// `None` for the other side's messages.
    fn from_line(line: Line) -> Option<Self>;
}

impl Message for FromPredecessor {
    fn line(self) -> Line {
        match self {
            Self::SnapshotAt { claim, rooms } => Line::SnapshotAt {
                epoch: claim.epoch,
                seq: claim.log_head,
                rooms,
            },
            Self::Fingerprint { seq, sha256 } => Line::Fingerprint { seq, sha256 },
            Self::SwitchAt { claim, rooms } => Line::SwitchAt {
                epoch: claim.epoch,
                seq: claim.log_head,
                rooms,
            },
            Self::Abort => Line::Abort {},
        }
    }

    fn from_line(line: Line) -> Option<Self> {
        match line {
            Line::SnapshotAt { epoch, seq, rooms } => Some(Self::SnapshotAt {
                claim: Claim {
                    epoch,
                    log_head: seq,
                },
                rooms,
            }),
            Line::Fingerprint { seq, sha256 } => Some(Self::Fingerprint { seq, sha256 }),
            Line::SwitchAt { epoch, seq, rooms } => Some(Self::SwitchAt {
                claim: Claim {
                    epoch,
                    log_head: seq,
                },
                rooms,
            }),
            Line::Abort {} => Some(Self::Abort),
            Line::Hello(_)
            | Line::Ready {}
            | Line::AskFingerprint {}
            | Line::ReadyToSwitch {}
            | Line::TookOver {} => None,
        }
    }
}

impl Message for FromSuccessor {
    fn line(self) -> Line {
        match self {
            Self::Ready => Line::Ready {},
            Self::AskFingerprint => Line::AskFingerprint {},
            Self::ReadyToSwitch => Line::ReadyToSwitch {},
            Self::TookOver => Line::TookOver {},
            Self::Abort => Line::Abort {},
        }
    }

    fn from_line(line: Line) -> Option<Self> {
        match line {
            Line::Ready {} => Some(Self::Ready),
            Line::AskFingerprint {} => Some(Self::AskFingerprint),
            Line::ReadyToSwitch {} => Some(Self::ReadyToSwitch),
            Line::TookOver {} => Some(Self::TookOver),
            Line::Abort {} => Some(Self::Abort),
            Line::Hello(_)
            | Line::SnapshotAt { .. }
            | Line::Fingerprint { .. }
            | Line::SwitchAt { .. } => None,
        }
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum Error {
    #[error("line longer than {MAX_LINE} bytes")]
    TooLong,
    #[error("invalid line: {0}")]
    Invalid(String),
    #[error("message before hello")]
    NoHello,
    #[error("second hello")]
    SecondHello,
    #[error("peer speaks version 0")]
    VersionZero,
    #[error("message from the wrong side")]
    WrongSide,
    #[error("decoder failed on an earlier line")]
    Poisoned,
}

fn line(line: &Line) -> Vec<u8> {
    let mut bytes = serde_json::to_vec(line).expect("serializable");
    bytes.push(b'\n');
    bytes
}

/// The first line each side sends.
#[must_use]
pub fn hello() -> Vec<u8> {
    line(&Line::Hello(VERSION))
}

#[must_use]
pub fn encode(message: impl Message) -> Vec<u8> {
    let raw = message.line();
    let bytes = line(&raw);
    if bytes.len() <= MAX_LINE.get() + 1 {
        return bytes;
    }
    match raw {
        Line::SnapshotAt {
            epoch,
            seq,
            rooms: Some(_),
        } => {
            tracing::warn!(
                len = bytes.len(),
                max = %MAX_LINE,
                "handoff room payload exceeds peer line limit; dropping room handover"
            );
            line(&Line::SnapshotAt {
                epoch,
                seq,
                rooms: None,
            })
        }
        Line::SwitchAt {
            epoch,
            seq,
            rooms: Some(_),
        } => {
            tracing::warn!(
                len = bytes.len(),
                max = %MAX_LINE,
                "switch room payload exceeds peer line limit; dropping room handover"
            );
            line(&Line::SwitchAt {
                epoch,
                seq,
                rooms: None,
            })
        }
        _ => bytes,
    }
}

/// What one read held.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub struct Received<M> {
    /// Those before any error, so they don't depend on how the bytes were
    /// split into reads.
    pub messages: Vec<M>,
    /// The peer broke the protocol.
    pub error: Option<Error>,
}

/// Splits received bytes into the other side's messages, `M`. After an error
/// the connection must be closed, which the lifecycle sees as the peer being
/// gone.
#[derive(Debug)]
pub struct Decoder<M> {
    buffer: Vec<u8>,
    version: Option<Version>,
    failed: bool,
    incoming: PhantomData<M>,
}

impl<M> Default for Decoder<M> {
    fn default() -> Self {
        Self {
            buffer: Vec::new(),
            version: None,
            failed: false,
            incoming: PhantomData,
        }
    }
}

impl<M: Message> Decoder<M> {
    /// The version both sides speak, once the peer's hello has arrived.
    #[must_use]
    #[cfg(test)]
    pub(crate) fn version(&self) -> Option<Version> {
        self.version
    }

    pub fn receive(&mut self, bytes: &[u8]) -> Received<M> {
        if self.failed {
            return Received {
                messages: Vec::new(),
                error: Some(Error::Poisoned),
            };
        }
        let mut messages = Vec::new();
        let error = self.decode(bytes, &mut messages).err();
        if error.is_some() {
            self.failed = true;
            self.buffer.clear();
        }
        Received { messages, error }
    }

    fn decode(&mut self, bytes: &[u8], messages: &mut Vec<M>) -> Result<(), Error> {
        for &byte in bytes {
            if byte != b'\n' {
                if self.buffer.len() == MAX_LINE.get() {
                    return Err(Error::TooLong);
                }
                self.buffer.push(byte);
                continue;
            }
            let line = std::mem::take(&mut self.buffer);
            let line: Line =
                serde_json::from_slice(&line).map_err(|e| Error::Invalid(e.to_string()))?;
            let message = match (line, self.version) {
                (Line::Hello(Version(0)), None) => return Err(Error::VersionZero),
                (Line::Hello(theirs), None) => {
                    self.version = Some(theirs.min(VERSION));
                    continue;
                }
                (Line::Hello(_), Some(_)) => return Err(Error::SecondHello),
                (_, None) => return Err(Error::NoHello),
                (line, Some(_)) => M::from_line(line).ok_or(Error::WrongSide)?,
            };
            messages.push(message);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
