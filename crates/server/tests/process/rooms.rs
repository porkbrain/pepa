//! Fixed-tick binary-frame rooms for the `Counter` process test service,
//! crossing planned handoffs via [`pepa_lifecycle::RoomHandover`] and settling
//! deterministically through [`pepa_server::CommandSink`].

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use pepa_example_counter::{
    Counter, CounterAnswer, CounterCommand, OpenRoom, RoomId, RoomPayout, SettleRoom,
};
use pepa_lifecycle::{Epoch, RoomHandover};
use pepa_primitives::{CallerId, IdempotencyKey};
use pepa_runtime::{Decoded, Envelope, Submission, decode_body, encode};
use pepa_server::ws::{BinaryMessage, Incoming, WsError};
use pepa_server::{CommandSink, RoomFuture, RoomSocketEnd, RoomSockets, RoomUpgrade, ServiceRooms};
use pepa_store::LogEntry;
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, mpsc, watch};
use tracing::Span;

/// Non-UTF-8 prefix carried by every binary room frame in both directions.
pub(crate) const ROOM_MAGIC: [u8; 4] = [0xff, 0xfe, 0x00, 0x80];
const OP_STEP: u8 = 0x01;
const STAGE_ACTIVE: u8 = 0x10;
const STAGE_SETTLING: u8 = 0x11;
const STEP_PADDING_LEN: usize = 160;
const PAYLOAD_BYTES_LEN: usize = 160;
const TICK_EVERY: Duration = Duration::from_millis(15);
const STEPS_REQUIRED: u32 = 2;

/// Monotonic step number submitted by a participant inside a room (`1..=N`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct RoomStepSeq(u32);

impl RoomStepSeq {
    pub(crate) const ZERO: Self = Self(0);

    pub(crate) const fn new(seq: u32) -> Self {
        Self(seq)
    }

    pub(crate) const fn get(self) -> u32 {
        self.0
    }
}

/// Move weight (`1..=10`) submitted in a binary room step frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RoomStepWeight(u8);

impl RoomStepWeight {
    pub(crate) const fn new(weight: u8) -> Self {
        Self(weight)
    }

    pub(crate) const fn get(self) -> u8 {
        self.0
    }
}

/// Monotonic fixed-tick counter broadcast by a running room.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct RoomTick(u32);

impl RoomTick {
    pub(crate) const ZERO: Self = Self(0);

    pub(crate) const fn new(tick: u32) -> Self {
        Self(tick)
    }

    pub(crate) const fn get(self) -> u32 {
        self.0
    }

    const fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }
}

/// Deterministic score accumulated by one participant inside a room.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct RoomScore(u64);

impl RoomScore {
    pub(crate) const fn new(score: u64) -> Self {
        Self(score)
    }

    pub(crate) const fn get(self) -> u64 {
        self.0
    }
}

/// Lifecycle phase encoded in a room's binary tick broadcast.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RoomWireStage {
    Active,
    Settling,
}

/// Per-participant state broadcast in every binary [`RoomTickFrame`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ParticipantProgress {
    pub(crate) steps: RoomStepSeq,
    pub(crate) score: RoomScore,
}

/// Decoded server-to-client binary tick frame from `/rooms/<id>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RoomTickFrame {
    pub(crate) stage: RoomWireStage,
    pub(crate) room: RoomId,
    pub(crate) tick: RoomTick,
    pub(crate) participants: BTreeMap<CallerId, ParticipantProgress>,
}

/// Encodes a client-to-room binary step frame with non-UTF-8 magic and
/// compressible non-UTF-8 padding.
pub(crate) fn encode_room_step(seq: RoomStepSeq, weight: RoomStepWeight) -> Vec<u8> {
    let mut out = Vec::with_capacity(10 + STEP_PADDING_LEN);
    out.extend_from_slice(&ROOM_MAGIC);
    out.push(OP_STEP);
    out.extend_from_slice(&seq.get().to_be_bytes());
    out.push(weight.get());
    for idx in 0..(STEP_PADDING_LEN / 2) {
        out.push(0xc3);
        out.push(0x28 ^ u8::try_from(idx % 4).unwrap_or(0));
    }
    out
}

fn decode_room_step(bytes: &[u8]) -> Option<(RoomStepSeq, RoomStepWeight)> {
    if bytes.len() != 10 + STEP_PADDING_LEN || bytes[..4] != ROOM_MAGIC || bytes[4] != OP_STEP {
        return None;
    }
    let seq = u32::from_be_bytes([bytes[5], bytes[6], bytes[7], bytes[8]]);
    let weight = bytes[9];
    if seq == 0 || !(1..=10).contains(&weight) {
        return None;
    }
    Some((RoomStepSeq::new(seq), RoomStepWeight::new(weight)))
}

fn encode_tick_frame(instance: &RoomInstance) -> BinaryMessage {
    let stage_byte = match instance.stage {
        RoomStage::Active => STAGE_ACTIVE,
        RoomStage::Settling(_) => STAGE_SETTLING,
    };
    let seed_tag = instance.open.seed.get() ^ u64::from(instance.open.rules_version.get());
    let count = u8::try_from(instance.participants.len()).unwrap_or(u8::MAX);
    let mut out = Vec::with_capacity(26 + instance.participants.len() * 20 + PAYLOAD_BYTES_LEN);
    out.extend_from_slice(&ROOM_MAGIC);
    out.push(stage_byte);
    out.extend_from_slice(&instance.open.room.get().to_be_bytes());
    out.extend_from_slice(&instance.tick.get().to_be_bytes());
    out.extend_from_slice(&seed_tag.to_be_bytes());
    out.push(count);
    for (&caller, progress) in &instance.participants {
        out.extend_from_slice(&u64::from(caller).to_be_bytes());
        out.extend_from_slice(&progress.steps.get().to_be_bytes());
        out.extend_from_slice(&progress.score.get().to_be_bytes());
    }
    let seed_low = seed_tag.to_be_bytes()[7];
    let payload_word = [0xff, 0xfe, 0x00, seed_low | 0x80];
    for _ in 0..(PAYLOAD_BYTES_LEN / payload_word.len()) {
        out.extend_from_slice(&payload_word);
    }
    BinaryMessage::new(Bytes::from(out))
}

/// Decodes a server-to-client binary tick frame from `/rooms/<id>`.
pub(crate) fn decode_tick_frame(bytes: &[u8]) -> Result<RoomTickFrame, String> {
    if bytes.len() < 26 + PAYLOAD_BYTES_LEN || bytes[..4] != ROOM_MAGIC {
        return Err(format!("invalid binary tick header (len={})", bytes.len()));
    }
    let stage = match bytes[4] {
        STAGE_ACTIVE => RoomWireStage::Active,
        STAGE_SETTLING => RoomWireStage::Settling,
        other => return Err(format!("unknown room stage byte {other:#x}")),
    };
    let room = RoomId::new(u64::from_be_bytes(
        bytes[5..13].try_into().expect("8-byte room id"),
    ));
    let tick = RoomTick::new(u32::from_be_bytes(
        bytes[13..17].try_into().expect("4-byte tick"),
    ));
    let seed_tag = u64::from_be_bytes(bytes[17..25].try_into().expect("8-byte seed tag"));
    let count = usize::from(bytes[25]);
    let expected_len = 26 + count * 20 + PAYLOAD_BYTES_LEN;
    if bytes.len() != expected_len {
        return Err(format!(
            "tick frame length {} != expected {expected_len}",
            bytes.len()
        ));
    }
    let mut participants = BTreeMap::new();
    let mut offset = 26;
    for _ in 0..count {
        let raw_caller =
            u64::from_be_bytes(bytes[offset..offset + 8].try_into().expect("8-byte caller"));
        let caller = CallerId::new(raw_caller)
            .ok_or_else(|| "out-of-range caller id in tick frame".to_owned())?;
        let steps = RoomStepSeq::new(u32::from_be_bytes(
            bytes[offset + 8..offset + 12]
                .try_into()
                .expect("4-byte steps"),
        ));
        let score = RoomScore::new(u64::from_be_bytes(
            bytes[offset + 12..offset + 20]
                .try_into()
                .expect("8-byte score"),
        ));
        participants.insert(caller, ParticipantProgress { steps, score });
        offset += 20;
    }
    let seed_low = seed_tag.to_be_bytes()[7];
    let payload_word = [0xff, 0xfe, 0x00, seed_low | 0x80];
    for &chunk in bytes[offset..].as_chunks::<4>().0 {
        if chunk != payload_word {
            return Err("corrupt non-UTF-8 payload bytes in tick frame".to_owned());
        }
    }
    Ok(RoomTickFrame {
        stage,
        room,
        tick,
        participants,
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum RoomStage {
    Active,
    Settling(SettleRoom),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct HandoverRoom {
    open: OpenRoom,
    tick: RoomTick,
    participants: BTreeMap<CallerId, ParticipantProgress>,
    stage: RoomStage,
}

#[derive(Debug)]
struct RoomInstance {
    open: OpenRoom,
    tick: RoomTick,
    participants: BTreeMap<CallerId, ParticipantProgress>,
    stage: RoomStage,
    settle_in_flight: bool,
    settle_attempts: u64,
    subscribers: BTreeMap<u64, mpsc::Sender<BinaryMessage>>,
}

impl RoomInstance {
    fn from_open(open: OpenRoom) -> Self {
        let participants = open
            .participants
            .iter()
            .map(|&caller| {
                (
                    caller,
                    ParticipantProgress {
                        steps: RoomStepSeq::ZERO,
                        score: RoomScore::default(),
                    },
                )
            })
            .collect();
        Self {
            open,
            tick: RoomTick::ZERO,
            participants,
            stage: RoomStage::Active,
            settle_in_flight: false,
            settle_attempts: 0,
            subscribers: BTreeMap::new(),
        }
    }

    fn from_handover(saved: HandoverRoom) -> Self {
        Self {
            open: saved.open,
            tick: saved.tick,
            participants: saved.participants,
            stage: saved.stage,
            settle_in_flight: false,
            settle_attempts: 0,
            subscribers: BTreeMap::new(),
        }
    }

    fn to_handover(&self) -> HandoverRoom {
        HandoverRoom {
            open: self.open.clone(),
            tick: self.tick,
            participants: self.participants.clone(),
            stage: self.stage.clone(),
        }
    }

    fn broadcast(&mut self) {
        if self.subscribers.is_empty() {
            return;
        }
        let message = encode_tick_frame(self);
        self.subscribers.retain(|_, tx| {
            !matches!(
                tx.try_send(message.clone()),
                Err(mpsc::error::TrySendError::Closed(_))
            )
        });
    }

    fn apply_step(&mut self, caller: CallerId, seq: RoomStepSeq, weight: RoomStepWeight) -> bool {
        if !matches!(self.stage, RoomStage::Active) {
            return false;
        }
        let Some(progress) = self.participants.get_mut(&caller) else {
            return false;
        };
        if seq.get() != progress.steps.get().saturating_add(1) || seq.get() > STEPS_REQUIRED {
            return false;
        }
        let bonus = (self
            .open
            .seed
            .get()
            .wrapping_add(u64::from(self.open.rules_version.get()))
            .wrapping_add(u64::from(caller))
            .wrapping_add(u64::from(seq.get())))
            % 5;
        progress.steps = seq;
        progress.score = RoomScore::new(
            progress
                .score
                .get()
                .saturating_add(u64::from(weight.get()))
                .saturating_add(bonus),
        );
        if self
            .participants
            .values()
            .all(|p| p.steps.get() >= STEPS_REQUIRED)
        {
            self.stage = RoomStage::Settling(compute_settlement(&self.open, &self.participants));
        }
        self.broadcast();
        true
    }
}

fn compute_settlement(
    open: &OpenRoom,
    participants: &BTreeMap<CallerId, ParticipantProgress>,
) -> SettleRoom {
    let pot = (open.participants.len() as u64).saturating_mul(u64::from(open.stake.get()));
    let winner = participants
        .iter()
        .max_by_key(|&(&caller, progress)| (progress.score, Reverse(caller)))
        .map(|(&caller, _)| caller)
        .expect("open room has at least one participant");
    let consolation = u64::from(open.stake.get()) / 2;
    let mut payouts = BTreeMap::new();
    let mut distributed = 0_u64;
    for &caller in &open.participants {
        if caller != winner {
            payouts.insert(caller, RoomPayout::new(consolation));
            distributed = distributed.saturating_add(consolation);
        }
    }
    payouts.insert(winner, RoomPayout::new(pot.saturating_sub(distributed)));
    SettleRoom {
        room: open.room,
        payouts,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunPhase {
    Starting,
    Active,
    Paused,
    Closed,
}

struct RoomsState {
    phase: RunPhase,
    epoch: Epoch,
    rooms: BTreeMap<RoomId, RoomInstance>,
    settled: BTreeSet<RoomId>,
    next_sub_id: u64,
    sink: Option<CommandSink<CounterCommand, CounterAnswer>>,
}

struct RoomsShared {
    state: Mutex<RoomsState>,
    phase_tx: watch::Sender<RunPhase>,
    wake: Notify,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Fixed-tick in-process room runner wired into `CounterWithInboxService`.
pub(crate) struct CounterRooms {
    shared: Arc<RoomsShared>,
}

impl std::fmt::Debug for CounterRooms {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CounterRooms").finish_non_exhaustive()
    }
}

impl CounterRooms {
    pub(crate) fn new() -> Arc<Self> {
        let (phase_tx, _) = watch::channel(RunPhase::Starting);
        let shared = Arc::new(RoomsShared {
            state: Mutex::new(RoomsState {
                phase: RunPhase::Starting,
                epoch: Epoch::ZERO,
                rooms: BTreeMap::new(),
                settled: BTreeSet::new(),
                next_sub_id: 0,
                sink: None,
            }),
            phase_tx,
            wake: Notify::new(),
        });
        let worker_shared = Arc::clone(&shared);
        std::thread::Builder::new()
            .name("counter-rooms".to_owned())
            .spawn(move || run_room_driver(worker_shared))
            .expect("spawn counter-rooms thread");
        Arc::new(Self { shared })
    }
}

impl Drop for CounterRooms {
    fn drop(&mut self) {
        self.close();
    }
}

fn run_room_driver(shared: Arc<RoomsShared>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("counter-rooms tokio runtime");
    runtime.block_on(async move {
        let mut ticker = tokio::time::interval(TICK_EVERY);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = ticker.tick() => {}
                () = shared.wake.notified() => {}
            }
            let pending_settlements = {
                let mut guard = lock(&shared.state);
                match guard.phase {
                    RunPhase::Closed => return,
                    RunPhase::Starting | RunPhase::Paused => continue,
                    RunPhase::Active => {}
                }
                let epoch = guard.epoch;
                let sink = guard.sink.clone();
                let mut to_settle = Vec::new();
                for instance in guard.rooms.values_mut() {
                    if matches!(instance.stage, RoomStage::Active) {
                        instance.tick = instance.tick.next();
                    }
                    instance.broadcast();
                    if let (Some(sink), RoomStage::Settling(settle)) = (&sink, &instance.stage)
                        && !instance.settle_in_flight
                    {
                        instance.settle_in_flight = true;
                        instance.settle_attempts = instance.settle_attempts.saturating_add(1);
                        let submitter = *instance
                            .open
                            .participants
                            .first()
                            .expect("room has participant");
                        to_settle.push((
                            sink.clone(),
                            epoch,
                            submitter,
                            settle.clone(),
                            instance.settle_attempts,
                        ));
                    }
                }
                to_settle
            };
            for (sink, epoch, submitter, settle, attempt) in pending_settlements {
                let task_shared = Arc::clone(&shared);
                tokio::spawn(async move {
                    submit_settlement(task_shared, sink, epoch, submitter, settle, attempt).await;
                });
            }
        }
    });
}

async fn submit_settlement(
    shared: Arc<RoomsShared>,
    sink: CommandSink<CounterCommand, CounterAnswer>,
    epoch: Epoch,
    submitter: CallerId,
    settle: SettleRoom,
    attempt: u64,
) {
    let room_id = settle.room;
    let mut rand_bytes = [0_u8; 10];
    let attempt_bytes = attempt.to_be_bytes();
    rand_bytes[..8].copy_from_slice(&room_id.get().to_be_bytes());
    rand_bytes[8..10].copy_from_slice(&attempt_bytes[6..8]);
    let key = IdempotencyKey::v7(sink.now(), rand_bytes);
    let outcome = sink
        .submit(
            Submission {
                caller: submitter,
                key,
                command: CounterCommand::SettleRoom(settle),
            },
            Span::none(),
        )
        .await;
    let mut guard = lock(&shared.state);
    match outcome {
        Ok(Ok(
            CounterAnswer::RoomSettled(_)
            | CounterAnswer::RoomClosed(_)
            | CounterAnswer::RoomUnknown(_),
        )) => {
            guard.rooms.remove(&room_id);
            guard.settled.insert(room_id);
        }
        Ok(Ok(_) | Err(_)) | Err(_) => {
            if guard.epoch == epoch
                && let Some(instance) = guard.rooms.get_mut(&room_id)
                && instance.settle_attempts == attempt
            {
                instance.settle_in_flight = false;
            }
        }
    }
}

fn parse_room_path(path: &str) -> Option<RoomId> {
    let raw = path.strip_prefix("/rooms/")?;
    if raw.is_empty() || raw.contains('/') {
        return None;
    }
    raw.parse::<u64>().ok().map(RoomId::new)
}

enum Subscription {
    Ready {
        sub_id: u64,
        rx: mpsc::Receiver<BinaryMessage>,
    },
    Refused(RoomSocketEnd),
}

impl CounterRooms {
    fn subscribe(&self, room_id: RoomId, caller: CallerId) -> Subscription {
        let mut guard = lock(&self.shared.state);
        let next_id = guard.next_sub_id.saturating_add(1);
        let Some(instance) = guard.rooms.get_mut(&room_id) else {
            return Subscription::Refused(RoomSocketEnd::NotFound);
        };
        if !instance.open.participants.contains(&caller) {
            return Subscription::Refused(RoomSocketEnd::Unauthorized);
        }
        let (tx, rx) = mpsc::channel(32);
        let _ = tx.try_send(encode_tick_frame(instance));
        instance.subscribers.insert(next_id, tx);
        guard.next_sub_id = next_id;
        Subscription::Ready {
            sub_id: next_id,
            rx,
        }
    }

    fn unsubscribe(&self, room_id: RoomId, sub_id: u64) {
        let mut guard = lock(&self.shared.state);
        if let Some(instance) = guard.rooms.get_mut(&room_id) {
            instance.subscribers.remove(&sub_id);
        }
    }

    async fn wait_until_started(
        &self,
        close: &mut watch::Receiver<Option<pepa_server::ServerClose>>,
    ) -> Result<(), RoomSocketEnd> {
        let mut phase_rx = self.shared.phase_tx.subscribe();
        while *phase_rx.borrow_and_update() == RunPhase::Starting {
            if let Some(reason) = *close.borrow() {
                return Err(RoomSocketEnd::Closed(reason));
            }
            tokio::select! {
                changed = close.changed() => {
                    if changed.is_err() {
                        return Err(RoomSocketEnd::Disconnected);
                    }
                    if let Some(reason) = *close.borrow() {
                        return Err(RoomSocketEnd::Closed(reason));
                    }
                }
                changed = phase_rx.changed() => {
                    if changed.is_err() {
                        return Err(RoomSocketEnd::Disconnected);
                    }
                }
            }
        }
        if *phase_rx.borrow() == RunPhase::Closed {
            return Err(RoomSocketEnd::Disconnected);
        }
        Ok(())
    }
}

impl RoomSockets for CounterRooms {
    fn handles(&self, path: &str) -> bool {
        path.starts_with("/rooms/")
    }

    fn serve<'a>(&'a self, mut upgrade: RoomUpgrade<'a>) -> RoomFuture<'a> {
        Box::pin(async move {
            let Some(room_id) = parse_room_path(&upgrade.path) else {
                return RoomSocketEnd::Malformed;
            };
            if let Err(end) = self.wait_until_started(&mut upgrade.close).await {
                return end;
            }
            let (sub_id, mut rx) = match self.subscribe(room_id, upgrade.caller) {
                Subscription::Ready { sub_id, rx } => (sub_id, rx),
                Subscription::Refused(end) => return end,
            };
            let end = drive_room_socket(&self.shared, room_id, &mut upgrade, &mut rx).await;
            self.unsubscribe(room_id, sub_id);
            end
        })
    }
}

async fn drive_room_socket(
    shared: &Arc<RoomsShared>,
    room_id: RoomId,
    upgrade: &mut RoomUpgrade<'_>,
    rx: &mut mpsc::Receiver<BinaryMessage>,
) -> RoomSocketEnd {
    loop {
        if let Some(reason) = *upgrade.close.borrow_and_update() {
            return RoomSocketEnd::Closed(reason);
        }
        tokio::select! {
            biased;
            changed = upgrade.close.changed() => {
                if let Some(reason) = *upgrade.close.borrow_and_update() {
                    return RoomSocketEnd::Closed(reason);
                }
                if changed.is_err() {
                    return RoomSocketEnd::Disconnected;
                }
            }
            outbound = rx.recv() => {
                let Some(message) = outbound else {
                    if let Some(reason) = *upgrade.close.borrow() {
                        return RoomSocketEnd::Closed(reason);
                    }
                    return RoomSocketEnd::ClientClosed;
                };
                if let Err(end) = upgrade.send_binary(&message).await {
                    return end;
                }
            }
            incoming = upgrade.socket.next() => match incoming {
                Some(Ok(Incoming::Binary(bytes))) => {
                    let Some((seq, weight)) = decode_room_step(&bytes) else {
                        return RoomSocketEnd::Malformed;
                    };
                    let mut settled_now = false;
                    {
                        let mut guard = lock(&shared.state);
                        if guard.phase == RunPhase::Active
                            && let Some(instance) = guard.rooms.get_mut(&room_id)
                            && instance.apply_step(upgrade.caller, seq, weight)
                        {
                            settled_now = matches!(instance.stage, RoomStage::Settling(_));
                        }
                    }
                    if settled_now {
                        shared.wake.notify_one();
                    }
                }
                Some(Ok(Incoming::Text(_))) => return RoomSocketEnd::Malformed,
                Some(Ok(Incoming::Close)) => return RoomSocketEnd::ClientClosed,
                Some(Err(WsError::TooBig)) => return RoomSocketEnd::TooBig,
                Some(Err(WsError::Protocol | WsError::Io)) | None => {
                    return RoomSocketEnd::Disconnected;
                }
            }
        }
    }
}

impl ServiceRooms<CounterCommand, CounterAnswer> for CounterRooms {
    fn start(
        &self,
        epoch: Epoch,
        handover: Option<RoomHandover>,
        sink: CommandSink<CounterCommand, CounterAnswer>,
    ) {
        let mut guard = lock(&self.shared.state);
        guard.epoch = epoch;
        guard.sink = Some(sink);
        if let Some(payload) = handover {
            let decoded: Vec<HandoverRoom> =
                decode_body::<Vec<HandoverRoom>, Infallible>(payload.as_bytes())
                    .expect("valid CounterRooms handover payload");
            guard.rooms.clear();
            for saved in decoded {
                if !guard.settled.contains(&saved.open.room) {
                    guard
                        .rooms
                        .insert(saved.open.room, RoomInstance::from_handover(saved));
                }
            }
        } else {
            for instance in guard.rooms.values_mut() {
                instance.settle_in_flight = false;
            }
        }
        guard.phase = RunPhase::Active;
        let _ = self.shared.phase_tx.send_replace(RunPhase::Active);
        drop(guard);
        self.shared.wake.notify_one();
    }

    fn on_committed(&self, entries: &[LogEntry]) {
        let mut guard = lock(&self.shared.state);
        let mut wake_driver = false;
        for entry in entries {
            let Ok(Decoded::Command { result, .. }) = Envelope::<Counter>::decode_entry(entry)
            else {
                continue;
            };
            match result {
                CounterAnswer::RoomOpened(open) => {
                    if !guard.settled.contains(&open.room) && !guard.rooms.contains_key(&open.room)
                    {
                        guard.rooms.insert(open.room, RoomInstance::from_open(open));
                        wake_driver = true;
                    }
                }
                CounterAnswer::RoomSettled(room_id) | CounterAnswer::RoomClosed(room_id) => {
                    if let Some(mut finished) = guard.rooms.remove(&room_id) {
                        finished.broadcast();
                    }
                    guard.settled.insert(room_id);
                }
                _ => {}
            }
        }
        drop(guard);
        if wake_driver {
            self.shared.wake.notify_one();
        }
    }

    fn pause(&self) -> Option<RoomHandover> {
        let mut guard = lock(&self.shared.state);
        guard.phase = RunPhase::Paused;
        let _ = self.shared.phase_tx.send_replace(RunPhase::Paused);
        if guard.rooms.is_empty() {
            return None;
        }
        let saved: Vec<HandoverRoom> = guard
            .rooms
            .values()
            .map(RoomInstance::to_handover)
            .collect();
        Some(RoomHandover::new(encode(&saved)))
    }

    fn close(&self) {
        let mut guard = lock(&self.shared.state);
        guard.phase = RunPhase::Closed;
        guard.rooms.clear();
        guard.sink = None;
        let _ = self.shared.phase_tx.send_replace(RunPhase::Closed);
        drop(guard);
        self.shared.wake.notify_one();
    }
}
