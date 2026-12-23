//! Latest-only shared push channels, per-caller projection outboxes, wire
//! priority ordering and compressed push wire-size tracking.

use std::collections::BTreeMap;
use std::fmt;
use std::marker::PhantomData;
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};

use pepa_frames::{Encoded, ServiceView};
use pepa_primitives::{Bytes, CallerId};
pub use pepa_runtime::OutboxSeq;
use tokio::sync::watch;
use tungstenite::Utf8Bytes;

#[cfg(test)]
use crate::http_slots::SlotCount;
use crate::ws::WireMessage;

/// Returned by [`Pushes`] when the push channels have been dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerGone;

/// Where a shared push sits on the wire relative to a caller's projections.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireOrder {
    /// Written ahead of the caller's projections.
    BeforeProjections,
    /// Written after the caller's projections.
    AfterProjections,
}

/// Key enumerating a service's shared broadcast push slots in wire priority
/// order (`BeforeProjections` ahead of `AfterProjections`).
pub trait SharedPushKey: Copy + Eq + Ord + fmt::Debug + Send + Sync + 'static {
    const ALL: &'static [Self];
    /// Built-in service view ([`pepa_frames::ServiceView`]), pushed on restore and
    /// freeze flips and gating inbox frames until sent.
    const SERVICE: Self;

    fn label(self) -> &'static str;
    fn order(self) -> WireOrder;
}

/// Default [`SharedPushKey`] for services with no app-wide shared pushes beyond
/// [`pepa_frames::ServiceView`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ServiceOnlyPush {
    Service,
}

impl SharedPushKey for ServiceOnlyPush {
    const ALL: &'static [Self] = &[Self::Service];
    const SERVICE: Self = Self::Service;

    fn label(self) -> &'static str {
        match self {
            Self::Service => "service",
        }
    }

    fn order(self) -> WireOrder {
        match self {
            Self::Service => WireOrder::BeforeProjections,
        }
    }
}

/// Associates an encoded broadcast message type with its [`SharedPushKey`] slot.
pub trait SharedPush<S: SharedPushKey> {
    const KIND: S;
}

impl SharedPush<ServiceOnlyPush> for ServiceView {
    const KIND: ServiceOnlyPush = ServiceOnlyPush::Service;
}

/// Key naming one replaceable part of a caller's projection outbox.
///
/// Withdrawals (`is_withdrawal` returning `true`) are always drained ahead of
/// live parts on the wire, regardless of [`Ord`] variant order.
pub trait ProjectionPartKey: Copy + Eq + Ord + fmt::Debug + Send + Sync + 'static {
    type Kind: Copy + Eq + Ord + fmt::Debug + Send + Sync + 'static;

    fn kind(self) -> Self::Kind;
    fn label(kind: Self::Kind) -> &'static str;

    /// Whether this part withdraws earlier parts from open connections without
    /// replaying to connections opened afterwards.
    fn is_withdrawal(self) -> bool {
        false
    }

    /// Whether `self` should be evicted when `withdrawal` is published.
    fn withdrawn_by(self, _withdrawal: Self) -> bool {
        false
    }
}

/// Associates an encoded per-caller projection message type with its
/// [`ProjectionPartKey`] constructor.
pub trait Projection<P: ProjectionPartKey> {
    type Key: Copy;

    fn part(key: Self::Key) -> P;
}

/// Monotonic stamp on each shared push so out-of-order compressed writes never
/// overwrite a size gauge with a stale push's size.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct PushSeq(u64);

/// A shared push paired with its publish order.
#[derive(Debug, Clone)]
pub struct Stamped {
    pub seq: PushSeq,
    pub message: WireMessage,
}

impl Stamped {
    #[must_use]
    pub fn shared_text(&self) -> Utf8Bytes {
        self.message.shared_text()
    }

    #[must_use]
    pub fn text(&self) -> &Utf8Bytes {
        self.message.text()
    }
}

/// Category of a pushed frame for compressed wire-size tracking.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushedKind<S> {
    Shared(S, PushSeq),
    Part(&'static str),
}

/// One per-caller projection part ready to publish into its caller's outbox.
#[derive(Debug, Clone)]
pub struct Projected<P> {
    pub caller: CallerId,
    pub part: P,
    message: WireMessage,
}

impl<P: ProjectionPartKey> Projected<P> {
    #[must_use]
    pub fn new<M: Projection<P>>(caller: CallerId, key: M::Key, projection: Encoded<M>) -> Self {
        Self {
            caller,
            part: M::part(key),
            message: WireMessage::new(projection.into_string().into()),
        }
    }

    #[must_use]
    pub fn from_text(caller: CallerId, part: P, text: Utf8Bytes) -> Self {
        Self {
            caller,
            part,
            message: WireMessage::new(text),
        }
    }

    #[must_use]
    pub fn shared_text(&self) -> Utf8Bytes {
        self.message.shared_text()
    }

    #[must_use]
    pub fn text(&self) -> &str {
        self.message.text().as_str()
    }

    #[must_use]
    pub(crate) fn into_message(self) -> WireMessage {
        self.message
    }
}

/// A shared broadcast push on its way to every connection, replacing the
/// previous push of its kind.
#[derive(Debug)]
pub struct ToEveryone<T> {
    message: WireMessage,
    kind: PhantomData<fn() -> T>,
}

impl<T> Clone for ToEveryone<T> {
    fn clone(&self) -> Self {
        Self {
            message: self.message.clone(),
            kind: PhantomData,
        }
    }
}

impl<T> From<Encoded<T>> for ToEveryone<T> {
    fn from(message: Encoded<T>) -> Self {
        Self::from_text(message.into_string().into())
    }
}

impl<T> ToEveryone<T> {
    #[must_use]
    pub fn from_text(text: Utf8Bytes) -> Self {
        Self {
            message: WireMessage::new(text),
            kind: PhantomData,
        }
    }

    #[must_use]
    pub fn shared_text(&self) -> Utf8Bytes {
        self.message.shared_text()
    }

    #[must_use]
    pub fn text(&self) -> &str {
        self.message.text().as_str()
    }

    #[must_use]
    pub(crate) fn into_message(self) -> WireMessage {
        self.message
    }
}

#[derive(Debug, Default)]
struct PushedSizes<S> {
    shared: BTreeMap<S, PushSeq>,
    largest_parts: BTreeMap<&'static str, Bytes>,
}

#[derive(Debug)]
struct Outboxes<P> {
    next: OutboxSeq,
    by_caller: BTreeMap<CallerId, CallerOutbox<P>>,
}

/// Shared pushes to every connection, per-caller projection outboxes, and
/// compressed wire-size tracking.
#[derive(Debug)]
pub struct PushChannels<S: SharedPushKey, P: ProjectionPartKey> {
    shared: BTreeMap<S, watch::Sender<Option<Stamped>>>,
    shared_changed: watch::Sender<()>,
    outboxes: Mutex<Outboxes<P>>,
    next_push_seq: AtomicU64,
    pushed_sizes: Mutex<PushedSizes<S>>,
}

impl<S: SharedPushKey, P: ProjectionPartKey> Default for PushChannels<S, P> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S: SharedPushKey, P: ProjectionPartKey> PushChannels<S, P> {
    /// Creates latest-only channels for every kind in `S::ALL`.
    ///
    /// # Panics
    ///
    /// Panics if `S::ALL` does not contain `S::SERVICE`, contains duplicate
    /// keys, or places a `BeforeProjections` kind after an `AfterProjections`
    /// kind.
    #[must_use]
    pub fn new() -> Self {
        let mut shared = BTreeMap::new();
        let mut seen_after = false;
        for &kind in S::ALL {
            match kind.order() {
                WireOrder::BeforeProjections => {
                    assert!(
                        !seen_after,
                        "BeforeProjections shared pushes must precede AfterProjections"
                    );
                }
                WireOrder::AfterProjections => seen_after = true,
            }
            let prev = shared.insert(kind, watch::Sender::new(None));
            assert!(
                prev.is_none(),
                "SharedPushKey::ALL contains duplicate {kind:?}"
            );
        }
        assert!(
            shared.contains_key(&S::SERVICE),
            "SharedPushKey::ALL must include SharedPushKey::SERVICE"
        );
        assert!(
            S::SERVICE.order() == WireOrder::BeforeProjections,
            "SharedPushKey::SERVICE must use WireOrder::BeforeProjections"
        );
        Self {
            shared,
            shared_changed: watch::Sender::new(()),
            outboxes: Mutex::new(Outboxes {
                next: OutboxSeq::FIRST,
                by_caller: BTreeMap::new(),
            }),
            next_push_seq: AtomicU64::new(1),
            pushed_sizes: Mutex::new(PushedSizes {
                shared: BTreeMap::new(),
                largest_parts: BTreeMap::new(),
            }),
        }
    }

    fn lock_outboxes(&self) -> std::sync::MutexGuard<'_, Outboxes<P>> {
        self.outboxes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn sender(&self, kind: S) -> &watch::Sender<Option<Stamped>> {
        self.shared
            .get(&kind)
            .expect("every SharedPushKey variant is listed in SharedPushKey::ALL")
    }

    /// Subscribes a newly registered connection of `caller` to every shared
    /// push channel and to `caller`'s projection outbox, creating the outbox if
    /// this is `caller`'s first active connection.
    #[must_use]
    pub fn subscribe(&self, caller: CallerId) -> Pushes<S, P> {
        let shared = S::ALL
            .iter()
            .map(|&kind| {
                let mut receiver = self.sender(kind).subscribe();
                receiver.mark_changed();
                (
                    kind,
                    SharedSlot {
                        receiver,
                        taken: None,
                    },
                )
            })
            .collect();
        let shared_changed = self.shared_changed.subscribe();
        let mut projection = {
            let mut guard = self.lock_outboxes();
            let outboxes = &mut *guard;
            let next = &mut outboxes.next;
            outboxes
                .by_caller
                .entry(caller)
                .or_insert_with(|| {
                    let seq = *next;
                    *next = seq.next();
                    CallerOutbox {
                        seq,
                        sender: watch::Sender::new(Outbox::default()),
                    }
                })
                .sender
                .subscribe()
        };
        projection.mark_changed();
        Pushes {
            shared,
            shared_changed,
            projection,
            ready: OutboxState::Waiting,
            stage: SubscriptionStage::Initial,
            seen: ProjectionSeq::ZERO,
            taken_withdrawals: BTreeMap::new(),
            taken_parts: BTreeMap::new(),
        }
    }

    /// Drops `caller`'s outbox once their last connection closes.
    pub fn remove_caller(&self, caller: CallerId) {
        self.lock_outboxes().by_caller.remove(&caller);
    }

    /// Tracks the compressed wire size of a pushed message on its first
    /// compressed write: the latest by [`PushSeq`] for shared pushes, or the
    /// high-water mark since process start for a projection or inbox part.
    pub fn record_pushed(
        &self,
        kind: PushedKind<S>,
        bytes: Bytes,
        on_recorded: impl FnOnce(&'static str, Bytes),
    ) {
        let mut sizes = self
            .pushed_sizes
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match kind {
            PushedKind::Shared(shared, seq) => {
                let last = sizes.shared.entry(shared).or_default();
                if seq > *last {
                    *last = seq;
                    drop(sizes);
                    on_recorded(shared.label(), bytes);
                }
            }
            PushedKind::Part(label) => {
                let largest = sizes.largest_parts.entry(label).or_insert(Bytes::ZERO);
                if bytes > *largest {
                    *largest = bytes;
                    drop(sizes);
                    on_recorded(label, bytes);
                }
            }
        }
    }

    fn stamp(&self, message: WireMessage) -> Stamped {
        let seq = PushSeq(self.next_push_seq.fetch_add(1, Ordering::Relaxed));
        Stamped { seq, message }
    }

    /// Publishes `message` to `kind`'s latest-only slot for every connection.
    pub fn push_shared_kind(&self, kind: S, message: WireMessage) {
        self.sender(kind).send_replace(Some(self.stamp(message)));
        // Bumped after replacing the slot so any connection that cleared
        // `shared_changed` before checking the slot still wakes on it.
        self.shared_changed.send_modify(|()| {});
    }

    /// Publishes `push` to every connection, replacing the last of its kind.
    pub fn push_shared<T: SharedPush<S>>(&self, push: ToEveryone<T>) {
        self.push_shared_kind(T::KIND, push.into_message());
    }

    /// Connected callers and each caller's current outbox sequence, read
    /// together under one lock.
    #[must_use]
    pub fn online_outboxes(&self) -> BTreeMap<CallerId, OutboxSeq> {
        self.lock_outboxes()
            .by_caller
            .iter()
            .map(|(&caller, outbox)| (caller, outbox.seq))
            .collect()
    }

    /// Publishes projections built for the snapshot `online`, ignoring any
    /// caller who disconnected or opened a newer outbox since, and marks
    /// `primed` outboxes ready atomically with their initial parts.
    pub fn push_for_online(
        &self,
        online: &BTreeMap<CallerId, OutboxSeq>,
        projections: impl IntoIterator<Item = Projected<P>>,
        primed: impl IntoIterator<Item = CallerId>,
    ) {
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum Prime {
            Yes,
            No,
        }
        let mut by_caller: BTreeMap<CallerId, (Vec<(P, WireMessage)>, Prime)> = BTreeMap::new();
        for caller in primed {
            by_caller
                .entry(caller)
                .or_insert_with(|| (Vec::new(), Prime::Yes))
                .1 = Prime::Yes;
        }
        for projected in projections {
            let caller = projected.caller;
            let part = projected.part;
            let message = projected.into_message();
            by_caller
                .entry(caller)
                .or_insert_with(|| (Vec::new(), Prime::No))
                .0
                .push((part, message));
        }
        if by_caller.is_empty() {
            return;
        }
        let mut updates = Vec::with_capacity(by_caller.len());
        {
            let outboxes = self.lock_outboxes();
            for (caller, (parts, prime)) in by_caller {
                let Some(&expected_seq) = online.get(&caller) else {
                    continue;
                };
                let Some(outbox) = outboxes.by_caller.get(&caller) else {
                    continue;
                };
                if outbox.seq != expected_seq {
                    continue;
                }
                updates.push((outbox.sender.clone(), parts, prime));
            }
        }
        for (sender, parts, prime) in updates {
            sender.send_modify(|outbox| {
                for (part, message) in parts {
                    outbox.put(part, message);
                }
                if prime == Prime::Yes {
                    outbox.state = OutboxState::Ready;
                }
            });
        }
    }

    /// Pushes projections to currently connected callers in tests without a
    /// simulation thread, flipping each touched outbox ready and dropping parts
    /// for offline callers.
    #[cfg(any(test, feature = "testing"))]
    pub fn push_projections(&self, projections: impl IntoIterator<Item = Projected<P>>) {
        let mut by_caller: BTreeMap<CallerId, Vec<(P, WireMessage)>> = BTreeMap::new();
        for projected in projections {
            by_caller
                .entry(projected.caller)
                .or_default()
                .push((projected.part, projected.into_message()));
        }
        if by_caller.is_empty() {
            return;
        }
        let mut updates = Vec::with_capacity(by_caller.len());
        {
            let outboxes = self.lock_outboxes();
            for (caller, parts) in by_caller {
                let Some(outbox) = outboxes.by_caller.get(&caller) else {
                    continue;
                };
                updates.push((outbox.sender.clone(), parts));
            }
        }
        for (sender, parts) in updates {
            sender.send_modify(|outbox| {
                for (part, message) in parts {
                    outbox.put(part, message);
                }
                outbox.state = OutboxState::Ready;
            });
        }
    }

    /// Marks a connected caller's waiting outbox ready with no extra parts, for
    /// tests without a simulation thread.
    #[cfg(any(test, feature = "testing"))]
    pub fn prime_waiting(&self, caller: CallerId) {
        let sender = {
            let outboxes = self.lock_outboxes();
            outboxes.by_caller.get(&caller).map(|o| o.sender.clone())
        };
        if let Some(sender) = sender {
            sender.send_if_modified(|outbox| {
                if outbox.state == OutboxState::Ready {
                    return false;
                }
                outbox.state = OutboxState::Ready;
                true
            });
        }
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn shared_pushed(&self, kind: S) -> Option<Utf8Bytes> {
        self.sender(kind)
            .borrow()
            .as_ref()
            .map(Stamped::shared_text)
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn shared_watched(&self, kind: S) -> watch::Receiver<Option<Stamped>> {
        self.sender(kind).subscribe()
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn projection_pushed(&self, caller: CallerId, part: P) -> Option<Utf8Bytes> {
        let outboxes = self.lock_outboxes();
        let outbox = outboxes.by_caller.get(&caller)?.sender.borrow();
        if part.is_withdrawal() {
            outbox
                .withdrawals
                .get(&part)
                .map(|(_, message)| message.shared_text())
        } else {
            outbox
                .parts
                .get(&part)
                .map(|(_, message)| message.shared_text())
        }
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn outbox_count(&self) -> SlotCount {
        SlotCount::new(self.lock_outboxes().by_caller.len())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
struct ProjectionSeq(u64);

impl ProjectionSeq {
    const ZERO: Self = Self(0);
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum OutboxState {
    #[default]
    Waiting,
    Ready,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum SubscriptionStage {
    #[default]
    Initial,
    Live,
}

#[derive(Debug)]
struct CallerOutbox<P> {
    seq: OutboxSeq,
    sender: watch::Sender<Outbox<P>>,
}

#[derive(Debug)]
struct Outbox<P> {
    state: OutboxState,
    latest: ProjectionSeq,
    parts: BTreeMap<P, (ProjectionSeq, WireMessage)>,
    /// Delivered only to connections that already read an earlier state; a
    /// fresh connection replays only `parts`.
    withdrawals: BTreeMap<P, (ProjectionSeq, WireMessage)>,
    withdrawals_by_seq: BTreeMap<ProjectionSeq, P>,
}

impl<P> Default for Outbox<P> {
    fn default() -> Self {
        Self {
            state: OutboxState::Waiting,
            latest: ProjectionSeq::ZERO,
            parts: BTreeMap::new(),
            withdrawals: BTreeMap::new(),
            withdrawals_by_seq: BTreeMap::new(),
        }
    }
}

impl<P: ProjectionPartKey> Outbox<P> {
    fn put(&mut self, part: P, message: WireMessage) {
        self.latest = ProjectionSeq(self.latest.0 + 1);
        let seq = self.latest;
        if part.is_withdrawal() {
            self.parts
                .retain(|&existing, _| !existing.withdrawn_by(part));
            if let Some((old_seq, _)) = self.withdrawals.insert(part, (seq, message)) {
                self.withdrawals_by_seq.remove(&old_seq);
            }
            self.withdrawals_by_seq.insert(seq, part);
        } else {
            self.parts.insert(part, (seq, message));
        }
    }
}

#[derive(Debug)]
struct SharedSlot {
    receiver: watch::Receiver<Option<Stamped>>,
    taken: Option<Stamped>,
}

/// Per-connection subscription across all shared pushes and one caller's
/// projection outbox.
#[derive(Debug)]
pub struct Pushes<S: SharedPushKey, P: ProjectionPartKey> {
    shared: BTreeMap<S, SharedSlot>,
    shared_changed: watch::Receiver<()>,
    projection: watch::Receiver<Outbox<P>>,
    ready: OutboxState,
    stage: SubscriptionStage,
    seen: ProjectionSeq,
    taken_withdrawals: BTreeMap<P, WireMessage>,
    taken_parts: BTreeMap<P, WireMessage>,
}

/// One staged message popped from [`Pushes`] in wire priority order.
#[derive(Debug)]
pub enum Push<S, K> {
    Shared(S, Stamped),
    Projection(K, WireMessage),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ProjectionWoken {
    Yes,
    No,
}

impl<S: SharedPushKey, P: ProjectionPartKey> Pushes<S, P> {
    /// Takes every push already waiting into one list, in wire order, so a
    /// reply written after them never overtakes a push enqueued before it.
    ///
    /// # Errors
    ///
    /// Returns [`ServerGone`] if the underlying push channels were dropped.
    pub fn drain_ready(&mut self) -> Result<Vec<Push<S, P::Kind>>, ServerGone> {
        self.poll_changed(ProjectionWoken::No)?;
        let mut ready = Vec::new();
        while let Some(push) = self.pop_taken() {
            ready.push(push);
        }
        Ok(ready)
    }

    /// Awaits the next push in wire order (`BeforeProjections` shared pushes,
    /// then caller projections, then `AfterProjections` shared pushes). Cancel
    /// safe.
    ///
    /// # Errors
    ///
    /// Returns [`ServerGone`] if the underlying push channels were dropped.
    pub async fn next(&mut self) -> Result<Push<S, P::Kind>, ServerGone> {
        let gone = |_| ServerGone;
        let mut projection_woken = ProjectionWoken::No;
        loop {
            self.poll_changed(projection_woken)?;
            if let Some(push) = self.pop_taken() {
                return Ok(push);
            }
            if self.ready != OutboxState::Ready {
                self.projection.changed().await.map_err(gone)?;
                projection_woken = ProjectionWoken::Yes;
                continue;
            }
            projection_woken = tokio::select! {
                changed = self.shared_changed.changed() => {
                    changed.map_err(gone)?;
                    ProjectionWoken::No
                }
                changed = self.projection.changed() => {
                    changed.map_err(gone)?;
                    ProjectionWoken::Yes
                }
            };
        }
    }

    fn poll_changed(&mut self, projection_woken: ProjectionWoken) -> Result<(), ServerGone> {
        let gone = |_| ServerGone;
        self.shared_changed.borrow_and_update();
        for &kind in S::ALL
            .iter()
            .rev()
            .filter(|k| k.order() == WireOrder::AfterProjections)
        {
            self.poll_shared(kind)?;
        }
        if projection_woken == ProjectionWoken::Yes
            || self.projection.has_changed().map_err(gone)?
        {
            self.take();
        }
        for &kind in S::ALL
            .iter()
            .rev()
            .filter(|k| k.order() == WireOrder::BeforeProjections)
        {
            self.poll_shared(kind)?;
        }
        Ok(())
    }

    fn poll_shared(&mut self, kind: S) -> Result<(), ServerGone> {
        let slot = self
            .shared
            .get_mut(&kind)
            .expect("every SharedPushKey variant is subscribed");
        if slot.receiver.has_changed().map_err(|_| ServerGone)?
            && let Some(stamped) = slot.receiver.borrow_and_update().clone()
        {
            slot.taken = Some(stamped);
        }
        Ok(())
    }

    fn pop_taken(&mut self) -> Option<Push<S, P::Kind>> {
        if self.ready != OutboxState::Ready {
            return None;
        }
        for &kind in S::ALL
            .iter()
            .filter(|k| k.order() == WireOrder::BeforeProjections)
        {
            if let Some(stamped) = self
                .shared
                .get_mut(&kind)
                .and_then(|slot| slot.taken.take())
            {
                return Some(Push::Shared(kind, stamped));
            }
        }
        if let Some((part, text)) = self.taken_withdrawals.pop_first() {
            return Some(Push::Projection(part.kind(), text));
        }
        if let Some((part, text)) = self.taken_parts.pop_first() {
            return Some(Push::Projection(part.kind(), text));
        }
        for &kind in S::ALL
            .iter()
            .filter(|k| k.order() == WireOrder::AfterProjections)
        {
            if let Some(stamped) = self
                .shared
                .get_mut(&kind)
                .and_then(|slot| slot.taken.take())
            {
                return Some(Push::Shared(kind, stamped));
            }
        }
        None
    }

    fn take(&mut self) {
        let outbox = self.projection.borrow_and_update();
        self.ready = outbox.state;
        if self.stage == SubscriptionStage::Live {
            for (_, &withdrawal) in outbox
                .withdrawals_by_seq
                .range((Excluded(self.seen), Unbounded))
            {
                if let Some((_, text)) = outbox.withdrawals.get(&withdrawal) {
                    self.taken_parts
                        .retain(|&part, _| !part.withdrawn_by(withdrawal));
                    self.taken_withdrawals.insert(withdrawal, text.clone());
                }
            }
        }
        for (&part, (at, text)) in &outbox.parts {
            if *at > self.seen {
                self.taken_parts.insert(part, text.clone());
            }
        }
        self.seen = outbox.latest;
        if self.ready == OutboxState::Ready {
            self.stage = SubscriptionStage::Live;
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
