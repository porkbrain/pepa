//! The generic envelope around an [`App`]: log position, clock, freeze,
//! recent commands, outside-change sequence, pending facts, and snapshots.

use std::borrow::Cow;
use std::fmt;
use std::marker::PhantomData;

use pepa_lifecycle::Seq;
use pepa_primitives::{CallerId, ChangeSeq, Freeze, IdempotencyKey, Rejection, Timestamp};
use pepa_store::{LogEntry, Origin};
use serde::de::DeserializeOwned;
use serde::ser::SerializeStruct;
use serde::{Deserialize, Serialize, Serializer};

use crate::recent::{Admission, RecentCommands};

/// The reply to a submitted command: its answer or why it was refused before
/// reaching the log.
pub type Reply<R> = Result<R, Rejection>;

/// A command submitted by a caller under an idempotency key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Submission<C> {
    pub caller: CallerId,
    pub key: IdempotencyKey,
    pub command: C,
}

impl<C: Serialize> Submission<C> {
    #[must_use]
    pub fn entry(&self, applied_at: Timestamp, result: &impl Serialize) -> LogEntry {
        LogEntry {
            applied_at,
            origin: Origin::Caller {
                caller: self.caller,
                key: self.key,
            },
            command: encode(&self.command),
            result: encode(result),
            facts: Vec::new(),
        }
    }
}

/// An ordered change arriving from outside the service.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeEntry<Ch> {
    pub seq: ChangeSeq,
    pub change: Ch,
}

/// What applying a batch of caller submissions did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedBatch<R> {
    /// One for each submission, in order.
    pub replies: Vec<Reply<R>>,
    /// Of the commands it applied.
    pub entries: Vec<LogEntry>,
}

/// What applying a batch of outside changes did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedChanges<N> {
    pub entries: Vec<LogEntry>,
    /// One note per applied change, in order.
    pub notes: Vec<N>,
}

/// A stored log entry, decoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decoded<C, R, Ch> {
    Command {
        caller: CallerId,
        key: IdempotencyKey,
        command: C,
        result: R,
    },
    Change(ChangeSeq, Ch),
}

/// A decoded [`LogEntry`] parameterized by an [`App`].
pub type DecodedEntry<A> = Decoded<<A as App>::Command, <A as App>::Answer, <A as App>::Change>;

/// Snapshots start with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SnapshotVersion(u32);

impl SnapshotVersion {
    #[must_use]
    pub const fn new(version: u32) -> Self {
        Self(version)
    }

    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl fmt::Display for SnapshotVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// An encoded envelope and app state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    /// The log position it covers.
    pub at: Seq,
    pub data: Vec<u8>,
}

/// Whom the app settles for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Settling {
    /// A logged entry, which a replay settles alike.
    Entry,
    /// A copy shown between entries.
    Copy,
}

/// The time window an app settles across, and whether the envelope is frozen
/// during it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SettleWindow {
    pub from: Timestamp,
    pub to: Timestamp,
    pub freeze: Freeze,
}

/// Errors decoding or replaying an [`Envelope`] snapshot or log entry.
#[derive(Debug, thiserror::Error)]
pub enum EnvelopeError<E = std::convert::Infallible> {
    #[error("corrupt command {0:?}")]
    CorruptCommand(Vec<u8>),
    #[error("corrupt result {0:?}")]
    CorruptResult(Vec<u8>),
    #[error("corrupt change {0:?}")]
    CorruptChange(Vec<u8>),
    #[error("corrupt snapshot: {0}")]
    CorruptSnapshot(postcard::Error),
    #[error("snapshot at {at:?} covers the log up to {covers:?}")]
    Mislabelled { at: Seq, covers: Seq },
    #[error("replaying entry {0:?} gives a different result than logged")]
    Diverged(Seq),
    #[error(transparent)]
    App(E),
}

/// Collects facts emitted by an [`App`] while applying an entry or settling.
/// Encodes each fact immediately so quiet spells keep memory small.
pub struct Facts<'a, A: App> {
    out: &'a mut Vec<pepa_store::Fact>,
    _app: PhantomData<fn(&A::Fact)>,
}

impl<A: App> fmt::Debug for Facts<'_, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Facts")
            .field("count", &self.out.len())
            .finish()
    }
}

impl<'a, A: App> Facts<'a, A> {
    #[must_use]
    pub fn new(out: &'a mut Vec<pepa_store::Fact>) -> Self {
        Self {
            out,
            _app: PhantomData,
        }
    }

    /// Encodes and records `fact` for `caller`, to be stored with the entry
    /// or held pending until the next one.
    pub fn report(&mut self, caller: CallerId, fact: &A::Fact) {
        self.out.push(pepa_store::Fact {
            caller_id: caller,
            data: A::encode_fact(fact),
        });
    }
}

/// Deterministic application rules run inside an [`Envelope`].
///
/// A total everyone adds to, reporting each addition as a fact.
/// A server normally calls [`Envelope::apply_batch`] for you.
///
/// ```
/// use std::time::Duration;
///
/// use pepa_primitives::{CallerId, IdempotencyKey, Timestamp};
/// use pepa_runtime::{
///     App, Envelope, EnvelopeError, Facts, SnapshotVersion, Submission, decode_body, encode_into,
/// };
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Clone, Default, Serialize, Deserialize)]
/// struct Tally {
///     total: u64,
/// }
///
/// #[derive(Serialize, Deserialize)]
/// struct Add(u32);
///
/// #[derive(Serialize)]
/// struct Added(u32);
///
/// /// The first byte of each stored fact, as a later build may read it.
/// const FACT_VERSION: u8 = 1;
///
/// impl App for Tally {
///     type Command = Add;
///     type Answer = u64;
///     type Change = ();
///     type ChangeNote = ();
///     type Fact = Added;
///     type SnapshotError = String;
///
///     const SNAPSHOT_VERSION: SnapshotVersion = SnapshotVersion::new(1);
///
///     fn apply(
///         &mut self,
///         _at: Timestamp,
///         caller: CallerId,
///         command: &Add,
///         facts: &mut Facts<'_, Self>,
///     ) -> u64 {
///         self.total += u64::from(command.0);
///         facts.report(caller, &Added(command.0));
///         self.total
///     }
///
///     fn apply_change(&mut self, _at: Timestamp, _change: &(), _facts: &mut Facts<'_, Self>) {}
///
///     fn encode_fact(fact: &Added) -> Vec<u8> {
///         encode_into(fact, vec![FACT_VERSION])
///     }
///
///     fn encode_snapshot(&self, out: Vec<u8>) -> Vec<u8> {
///         encode_into(self, out)
///     }
///
///     fn check_snapshot_version(version: SnapshotVersion) -> Result<(), String> {
///         if version == Self::SNAPSHOT_VERSION {
///             Ok(())
///         } else {
///             Err(format!("unknown snapshot version {version}"))
///         }
///     }
///
///     fn decode_snapshot(
///         _version: SnapshotVersion,
///         body: &[u8],
///         _clock: Timestamp,
///     ) -> Result<Self, EnvelopeError<String>> {
///         decode_body(body)
///     }
/// }
///
/// let now = Timestamp::since_unix_epoch(Duration::from_secs(1_700_000_000));
/// let add = |amount, key| Submission {
///     caller: CallerId::from(1),
///     key: IdempotencyKey::v7(now, [key; 10]),
///     command: Add(amount),
/// };
/// let mut tally = Envelope::new(Tally::default());
///
/// // The last is a retry of the first: answered alike, not applied again.
/// let batch = tally.apply_batch(now, &[add(5, 1), add(7, 2), add(5, 1)]);
/// assert_eq!(batch.replies, [Ok(5), Ok(12), Ok(5)]);
/// assert_eq!(batch.entries.len(), 2);
/// assert_eq!(tally.app().total, 12);
/// ```
pub trait App: Clone + Sized {
    type Command: Serialize + DeserializeOwned;
    type Answer: Clone + Eq + Serialize + DeserializeOwned;
    type Change: Serialize + DeserializeOwned;
    type ChangeNote;
    type Fact;
    type SnapshotError: fmt::Display + fmt::Debug;

    const SNAPSHOT_VERSION: SnapshotVersion;

    /// Applies one caller command at `at` and returns its answer.
    fn apply(
        &mut self,
        at: Timestamp,
        caller: CallerId,
        command: &Self::Command,
        facts: &mut Facts<'_, Self>,
    ) -> Self::Answer;

    /// Applies one outside change at `at`.
    fn apply_change(
        &mut self,
        at: Timestamp,
        change: &Self::Change,
        facts: &mut Facts<'_, Self>,
    ) -> Self::ChangeNote;

    /// Encodes a fact emitted by the rules into bytes for the store.
    fn encode_fact(fact: &Self::Fact) -> Vec<u8>;

    /// Appends the app's snapshot bytes onto `out`.
    fn encode_snapshot(&self, out: Vec<u8>) -> Vec<u8>;

    /// Checks whether this build can read snapshots of `version`, before
    /// decoding the envelope header or app body.
    ///
    /// # Errors
    ///
    /// Returns an app error when `version` is older than supported, newer
    /// than this build, or has no upgrade path.
    fn check_snapshot_version(version: SnapshotVersion) -> Result<(), Self::SnapshotError>;

    /// Decodes the app state of `version` from `body`, given the envelope's
    /// restored `clock`.
    ///
    /// # Errors
    ///
    /// Returns a corrupt-snapshot or app error if `body` cannot be decoded.
    fn decode_snapshot(
        version: SnapshotVersion,
        body: &[u8],
        clock: Timestamp,
    ) -> Result<Self, EnvelopeError<Self::SnapshotError>>;

    /// Checks app-level invariants before replacing `self` with `restored`
    /// (such as that both are the same instance).
    ///
    /// # Errors
    ///
    /// Returns an app error when `restored` does not belong to this service.
    fn check_restored(&self, restored: &Self) -> Result<(), Self::SnapshotError> {
        let _ = restored;
        Ok(())
    }

    /// Whether a frozen envelope refuses `command`.
    fn waits_out_a_freeze(command: &Self::Command) -> bool {
        let _ = command;
        true
    }

    /// Whether `command`'s answer is remembered in [`RecentCommands`].
    fn remember_command(command: &Self::Command) -> bool {
        let _ = command;
        true
    }

    /// Whether `change` freezes or unfreezes the envelope.
    fn freeze_of(change: &Self::Change) -> Option<Freeze> {
        let _ = change;
        None
    }

    /// Called when an outside change flips the envelope's freeze state, right
    /// after settling up to `at` under the previous freeze state.
    fn on_freeze(&mut self, at: Timestamp, freeze: Freeze, facts: &mut Facts<'_, Self>) {
        let _ = (at, freeze, facts);
    }

    /// Returns a command to log when `caller` connects at `at`, or `None` to
    /// log nothing.
    ///
    /// [`Envelope::connected`] derives a unique synthetic [`IdempotencyKey`]
    /// from `(Timestamp::MIN, next_seq)` and bypasses admission; return `false`
    /// from [`Self::remember_command`] for that command so it does not fill
    /// [`RecentCommands`].
    fn on_connected(&self, at: Timestamp, caller: CallerId) -> Option<Self::Command> {
        let _ = (at, caller);
        None
    }

    /// Whether settling across `window` changes anything for a copy shown
    /// between entries. Skipping the clone when false keeps a quiet service
    /// cheap.
    fn settles_by(&self, window: SettleWindow) -> bool {
        let _ = window;
        false
    }

    /// Advances the app's state across `window` before a logged entry or on a
    /// settled copy.
    ///
    /// Settling across `a..b` then `b..c` under the same freeze state must
    /// yield the same state and facts as settling across `a..c` directly, so
    /// promoting a cached settled copy matches replaying the log.
    fn settle(&mut self, window: SettleWindow, settling: Settling, facts: &mut Facts<'_, Self>) {
        let _ = (window, settling, facts);
    }
}

/// Encodes `value` in postcard format.
///
/// # Panics
///
/// If `value`'s [`Serialize`] implementation returns an error.
#[must_use]
pub fn encode(value: &impl Serialize) -> Vec<u8> {
    postcard::to_allocvec(value).expect("serializing to memory never fails")
}

/// Appends `value` in postcard format onto `out`.
///
/// # Panics
///
/// If `value`'s [`Serialize`] implementation returns an error.
#[must_use]
pub fn encode_into(value: &impl Serialize, out: Vec<u8>) -> Vec<u8> {
    postcard::to_extend(value, out).expect("serializing to memory never fails")
}

/// Decodes a postcard snapshot body.
///
/// # Errors
///
/// [`EnvelopeError::CorruptSnapshot`] when `body` is not a valid `T`.
pub fn decode_body<T: DeserializeOwned, E>(body: &[u8]) -> Result<T, EnvelopeError<E>> {
    postcard::from_bytes(body).map_err(EnvelopeError::CorruptSnapshot)
}

/// Decodes a stored [`LogEntry`] into a caller command or an outside change.
fn decode_entry_raw<C, R, Ch, E>(entry: &LogEntry) -> Result<Decoded<C, R, Ch>, EnvelopeError<E>>
where
    C: DeserializeOwned,
    R: DeserializeOwned,
    Ch: DeserializeOwned,
{
    match entry.origin {
        Origin::Caller { caller, key } => {
            let command = postcard::from_bytes(&entry.command)
                .map_err(|_| EnvelopeError::CorruptCommand(entry.command.clone()))?;
            let result = postcard::from_bytes(&entry.result)
                .map_err(|_| EnvelopeError::CorruptResult(entry.result.clone()))?;
            Ok(Decoded::Command {
                caller,
                key,
                command,
                result,
            })
        }
        Origin::Change(seq) => postcard::from_bytes(&entry.command)
            .map(|change| Decoded::Change(seq, change))
            .map_err(|_| EnvelopeError::CorruptChange(entry.command.clone())),
    }
}

#[derive(Debug, Deserialize)]
struct EnvelopeHeader<R> {
    applied: Seq,
    freeze: Freeze,
    clock: Timestamp,
    recent: RecentCommands<R>,
    last_change: ChangeSeq,
}

#[derive(Serialize)]
struct EnvelopeHeaderRef<'a, R> {
    applied: Seq,
    freeze: Freeze,
    clock: Timestamp,
    recent: &'a RecentCommands<R>,
    last_change: ChangeSeq,
}

/// The framework-owned state wrapping an [`App`]: log position, freeze,
/// monotonic clock, recent command answers, last outside change, and pending
/// facts.
pub struct Envelope<A: App> {
    applied: Seq,
    freeze: Freeze,
    /// The latest time an entry was logged at. It never goes back, so a wall
    /// clock stepping back can't apply a command twice.
    clock: Timestamp,
    recent: RecentCommands<A::Answer>,
    last_change: ChangeSeq,
    app: A,
    /// Facts emitted since the last logged entry. Not persisted in snapshots,
    /// because the log keeps them with their entries.
    pending_facts: Vec<pepa_store::Fact>,
}

impl<A: App + Default> Default for Envelope<A> {
    fn default() -> Self {
        Self::new(A::default())
    }
}

impl<A: App> Clone for Envelope<A> {
    fn clone(&self) -> Self {
        Self {
            applied: self.applied,
            freeze: self.freeze,
            clock: self.clock,
            recent: self.recent.clone(),
            last_change: self.last_change,
            app: self.app.clone(),
            pending_facts: self.pending_facts.clone(),
        }
    }
}

impl<A: App + fmt::Debug> fmt::Debug for Envelope<A>
where
    A::Answer: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Envelope")
            .field("applied", &self.applied)
            .field("freeze", &self.freeze)
            .field("clock", &self.clock)
            .field("recent", &self.recent)
            .field("last_change", &self.last_change)
            .field("app", &self.app)
            .field("pending_facts", &self.pending_facts)
            .finish()
    }
}

impl<A: App + PartialEq> PartialEq for Envelope<A> {
    fn eq(&self, other: &Self) -> bool {
        self.applied == other.applied
            && self.freeze == other.freeze
            && self.clock == other.clock
            && self.recent == other.recent
            && self.last_change == other.last_change
            && self.app == other.app
            && self.pending_facts == other.pending_facts
    }
}

impl<A: App + Eq> Eq for Envelope<A> {}

impl<A: App + Serialize> Serialize for Envelope<A> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut state = serializer.serialize_struct("Envelope", 6)?;
        state.serialize_field("applied", &self.applied)?;
        state.serialize_field("freeze", &self.freeze)?;
        state.serialize_field("clock", &self.clock)?;
        state.serialize_field("recent", &self.recent)?;
        state.serialize_field("last_change", &self.last_change)?;
        state.serialize_field("app", &self.app)?;
        state.end()
    }
}

impl<A: App> Envelope<A> {
    #[must_use]
    pub fn new(app: A) -> Self {
        Self {
            applied: Seq::ZERO,
            freeze: Freeze::Unfrozen,
            clock: Timestamp::MIN,
            recent: RecentCommands::default(),
            last_change: ChangeSeq::ZERO,
            app,
            pending_facts: Vec::new(),
        }
    }

    #[must_use]
    pub fn app(&self) -> &A {
        &self.app
    }

    /// Mutable access to the inner app state, bypassing command logging, clock
    /// advancement, and replay checks. Intended for tests and fixture builders.
    #[must_use]
    pub fn app_mut(&mut self) -> &mut A {
        &mut self.app
    }

    #[must_use]
    pub fn into_app(self) -> A {
        self.app
    }

    #[must_use]
    pub fn applied(&self) -> Seq {
        self.applied
    }

    #[must_use]
    pub fn freeze(&self) -> Freeze {
        self.freeze
    }

    #[must_use]
    pub fn clock(&self) -> Timestamp {
        self.clock
    }

    #[must_use]
    pub fn last_change(&self) -> ChangeSeq {
        self.last_change
    }

    #[must_use]
    pub fn recent(&self) -> &RecentCommands<A::Answer> {
        &self.recent
    }

    #[must_use]
    pub fn pending_facts(&self) -> &[pepa_store::Fact] {
        &self.pending_facts
    }

    /// The state as an entry at `at` would find it before its command, settled
    /// on a copy if anything comes due by `at`, or borrowed directly otherwise.
    #[must_use]
    pub fn settled_by(&self, at: Timestamp) -> Cow<'_, Self> {
        let to = at.max(self.clock);
        let window = SettleWindow {
            from: self.clock,
            to,
            freeze: self.freeze,
        };
        if !self.app.settles_by(window) {
            return Cow::Borrowed(self);
        }
        let mut settled = self.clone();
        settled.settle_inner(to, Settling::Copy);
        Cow::Owned(settled)
    }

    /// Advances a settled copy in place to `at`, if anything comes due by then.
    /// Only call on a copy kept for pushes, never on the logged state.
    pub(crate) fn settle_copy_by(&mut self, at: Timestamp) {
        let to = at.max(self.clock);
        let window = SettleWindow {
            from: self.clock,
            to,
            freeze: self.freeze,
        };
        if !self.app.settles_by(window) {
            return;
        }
        self.settle_inner(to, Settling::Copy);
    }

    /// Applies the commands in order, at `now` or the envelope's clock if that
    /// is later. A retried command gets its original answer and isn't applied
    /// again. A batch that logs nothing leaves the envelope as it was.
    #[must_use]
    pub fn apply_batch(
        &mut self,
        now: Timestamp,
        batch: &[Submission<A::Command>],
    ) -> AppliedBatch<A::Answer> {
        let now = now.max(self.clock);
        let mut entries = Vec::new();
        let replies = batch
            .iter()
            .map(|submission| {
                let (caller, key) = (submission.caller, submission.key);
                match self.recent.admit(caller, key, now) {
                    Admission::Retry(answer) => return Ok(answer),
                    Admission::Expired => return Err(Rejection::Expired),
                    Admission::TooFast => return Err(Rejection::TooFast),
                    Admission::New => {}
                }
                if self.freeze == Freeze::Frozen && A::waits_out_a_freeze(&submission.command) {
                    return Err(Rejection::Frozen);
                }
                let answer = self.apply_one(now, caller, key, &submission.command);
                entries.push(LogEntry {
                    facts: std::mem::take(&mut self.pending_facts),
                    ..submission.entry(now, &answer)
                });
                Ok(answer)
            })
            .collect();
        if !entries.is_empty() {
            self.advance(now);
        }
        AppliedBatch { replies, entries }
    }

    /// Applies the outside changes after [`Self::last_change`], at `now` or
    /// the envelope's clock if that is later, skipping any already applied.
    #[must_use]
    pub fn apply_changes(
        &mut self,
        now: Timestamp,
        changes: &[ChangeEntry<A::Change>],
    ) -> AppliedChanges<A::ChangeNote> {
        let now = now.max(self.clock);
        let mut entries = Vec::new();
        let mut notes = Vec::new();
        for ChangeEntry { seq, change } in changes {
            if *seq <= self.last_change {
                continue;
            }
            let note = self.apply_change_one(*seq, change, now);
            notes.push(note);
            entries.push(LogEntry {
                applied_at: now,
                origin: Origin::Change(*seq),
                command: encode(change),
                result: Vec::new(),
                facts: std::mem::take(&mut self.pending_facts),
            });
        }
        if !entries.is_empty() {
            self.advance(now);
        }
        AppliedChanges { entries, notes }
    }

    /// Asks the app whether to log `caller`'s connection at `now` (or the
    /// envelope's clock if later), and logs it if so.
    #[must_use]
    pub fn connected(&mut self, now: Timestamp, caller: CallerId) -> Option<LogEntry> {
        let now = now.max(self.clock);
        let command = self.app.on_connected(now, caller)?;
        // Created at the Unix epoch, where no client command is admitted, with
        // the next monotonic log `Seq` placed in the unmasked UUIDv7 bytes
        // (`random[0]` top 4 bits and `random[2]` top 2 bits are masked by v7),
        // so multiple connections logged for one caller at the same timestamp
        // remain unique.
        let seq = self.applied.next().get().to_be_bytes();
        let mut random = [0; 10];
        random[0] = 1;
        random[1] = seq[0];
        random[3..].copy_from_slice(&seq[1..]);
        let key = IdempotencyKey::v7(Timestamp::MIN, random);
        let answer = self.apply_one(now, caller, key, &command);
        self.advance(now);
        Some(LogEntry {
            applied_at: now,
            origin: Origin::Caller { caller, key },
            command: encode(&command),
            result: encode(&answer),
            facts: std::mem::take(&mut self.pending_facts),
        })
    }

    /// Encodes the envelope and app state into a versioned [`Snapshot`].
    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        let header = EnvelopeHeaderRef {
            applied: self.applied,
            freeze: self.freeze,
            clock: self.clock,
            recent: &self.recent,
            last_change: self.last_change,
        };
        let data = encode(&A::SNAPSHOT_VERSION);
        let data = encode_into(&header, data);
        let data = self.app.encode_snapshot(data);
        Snapshot {
            at: self.applied,
            data,
        }
    }

    /// Decodes a versioned snapshot into an [`Envelope`].
    ///
    /// # Errors
    ///
    /// The snapshot's version is unsupported, or its bytes are corrupt.
    pub fn decode(data: &[u8]) -> Result<Self, EnvelopeError<A::SnapshotError>> {
        let (version, rest) = postcard::take_from_bytes::<SnapshotVersion>(data)
            .map_err(EnvelopeError::CorruptSnapshot)?;
        A::check_snapshot_version(version).map_err(EnvelopeError::App)?;
        let (header, body) = postcard::take_from_bytes::<EnvelopeHeader<A::Answer>>(rest)
            .map_err(EnvelopeError::CorruptSnapshot)?;
        let app = A::decode_snapshot(version, body, header.clock)?;
        Ok(Self {
            applied: header.applied,
            freeze: header.freeze,
            clock: header.clock,
            recent: header.recent,
            last_change: header.last_change,
            app,
            pending_facts: Vec::new(),
        })
    }

    /// Decodes a stored [`LogEntry`] using this app's command, answer and
    /// change types.
    ///
    /// # Errors
    ///
    /// The entry's command, result or change cannot be decoded.
    pub fn decode_entry(
        entry: &LogEntry,
    ) -> Result<DecodedEntry<A>, EnvelopeError<A::SnapshotError>> {
        decode_entry_raw(entry)
    }

    /// Applies one logged entry again, returning the facts it reported, which
    /// the original run stored with the entry.
    ///
    /// # Errors
    ///
    /// The entry cannot be decoded, or replaying a command produces a
    /// different answer than logged.
    pub fn replay(
        &mut self,
        entry: &LogEntry,
    ) -> Result<Vec<pepa_store::Fact>, EnvelopeError<A::SnapshotError>> {
        let at = entry.applied_at.max(self.clock);
        match Self::decode_entry(entry)? {
            Decoded::Command {
                caller,
                key,
                command,
                result,
            } => {
                if self.apply_one(at, caller, key, &command) != result {
                    return Err(EnvelopeError::Diverged(self.applied));
                }
            }
            Decoded::Change(seq, change) => {
                let _ = self.apply_change_one(seq, &change, at);
            }
        }
        let reported = std::mem::take(&mut self.pending_facts);
        self.advance(at);
        Ok(reported)
    }

    /// Replaces `self` with the snapshot taken after `snapshot`, then replays
    /// `tail`.
    ///
    /// # Errors
    ///
    /// The snapshot or tail cannot be decoded, fails app checks, is
    /// mislabelled, or diverges during replay.
    pub fn restore(
        &mut self,
        snapshot: Seq,
        data: &[u8],
        tail: &[LogEntry],
    ) -> Result<Freeze, EnvelopeError<A::SnapshotError>> {
        let mut restored = Self::decode(data)?;
        self.app
            .check_restored(&restored.app)
            .map_err(EnvelopeError::App)?;
        if restored.applied != snapshot {
            return Err(EnvelopeError::Mislabelled {
                at: snapshot,
                covers: restored.applied,
            });
        }
        for entry in tail {
            restored.replay(entry)?;
        }
        *self = restored;
        Ok(self.freeze)
    }

    fn settle_inner(&mut self, to: Timestamp, settling: Settling) {
        let window = SettleWindow {
            from: self.clock,
            to,
            freeze: self.freeze,
        };
        let mut facts = Facts::new(&mut self.pending_facts);
        self.app.settle(window, settling, &mut facts);
        self.clock = to;
    }

    fn apply_one(
        &mut self,
        at: Timestamp,
        caller: CallerId,
        key: IdempotencyKey,
        command: &A::Command,
    ) -> A::Answer {
        self.applied = self.applied.next();
        self.settle_inner(at, Settling::Entry);
        let mut facts = Facts::new(&mut self.pending_facts);
        let answer = self.app.apply(at, caller, command, &mut facts);
        if A::remember_command(command) {
            self.recent.remember(caller, key, answer.clone());
        }
        answer
    }

    fn apply_change_one(
        &mut self,
        seq: ChangeSeq,
        change: &A::Change,
        at: Timestamp,
    ) -> A::ChangeNote {
        self.applied = self.applied.next();
        self.settle_inner(at, Settling::Entry);
        self.last_change = seq;
        let mut facts = Facts::new(&mut self.pending_facts);
        if let Some(target) = A::freeze_of(change)
            && self.freeze != target
        {
            self.freeze = target;
            self.app.on_freeze(at, target, &mut facts);
        }
        self.app.apply_change(at, change, &mut facts)
    }

    fn advance(&mut self, now: Timestamp) {
        self.clock = now;
        self.recent.forget(now);
    }
}

#[cfg(test)]
mod tests;
