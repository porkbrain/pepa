use std::collections::{BTreeMap, BTreeSet};
use std::sync::mpsc::{self, sync_channel};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use pepa_example_counter::{
    Counter, CounterAnswer, CounterCommand, CounterDelta, CounterValue, OpenRoom, RoomId,
    RoomPayout, RoomRulesVersion, RoomSeed, RoomStake, SettleRoom, TABLES,
};
use pepa_frames::Close;
use pepa_lifecycle::{Claim, CloseReason, Epoch, Input, RoomHandover, Seq};
use pepa_primitives::sqlite::WalCheckpoints;
use pepa_primitives::{CallerId, IdempotencyKey};
use pepa_runtime::{
    ConnectionLogged, Decoded, Envelope, Live, ProjectionArgs, Projections, Rejection, Submission,
};
use pepa_store::Store;
use tokio::sync::oneshot;
use tracing::Span;

use super::*;
use crate::clients::{Clients, RequestOnlyFrames, ServerClose};
use crate::events::{Event, Queue};
use crate::inbox_slot::NoInbox;
use crate::pushes::{ProjectionPartKey, ServiceOnlyPush};
use crate::threads::{FollowSession, Simulation, SimulationArgs, Work, WrittenSnapshot};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct NoPart;

impl ProjectionPartKey for NoPart {
    type Kind = Self;

    fn kind(self) -> Self::Kind {
        self
    }

    fn label(_: Self::Kind) -> &'static str {
        "none"
    }
}

#[derive(Debug, Default)]
struct NoProjections;

impl Projections<Counter> for NoProjections {
    fn next_due(&self) -> Option<Timestamp> {
        None
    }

    fn restored(&mut self, _args: ProjectionArgs<'_, Counter>) {}

    fn started(&mut self, _args: ProjectionArgs<'_, Counter>) {}

    fn stopped(&mut self) {}

    fn caller_left(&mut self, _caller: CallerId, _now: Timestamp) {}

    fn push_changed(&mut self, _args: ProjectionArgs<'_, Counter>) {}

    fn push_connections(&mut self, _args: ProjectionArgs<'_, Counter>, _logged: ConnectionLogged) {}

    fn push_due(&mut self, _args: ProjectionArgs<'_, Counter>) {}
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Debug, Default)]
struct RecordedRooms {
    started: Mutex<Vec<(Epoch, Option<RoomHandover>)>>,
    committed: Mutex<Vec<CounterAnswer>>,
    pause_payload: Mutex<Option<RoomHandover>>,
    sink: Mutex<Option<CommandSink<CounterCommand, CounterAnswer>>>,
}

impl RecordedRooms {
    fn set_pause_payload(&self, payload: Option<RoomHandover>) {
        *lock(&self.pause_payload) = payload;
    }

    fn sink(&self) -> CommandSink<CounterCommand, CounterAnswer> {
        lock(&self.sink)
            .clone()
            .expect("simulation started rooms with a command sink")
    }
}

impl RoomSockets for RecordedRooms {
    fn handles(&self, path: &str) -> bool {
        path.starts_with("/rooms/")
    }

    fn serve<'a>(&'a self, _upgrade: RoomUpgrade<'a>) -> RoomFuture<'a> {
        Box::pin(async { RoomSocketEnd::NotFound })
    }
}

impl ServiceRooms<CounterCommand, CounterAnswer> for RecordedRooms {
    fn start(
        &self,
        epoch: Epoch,
        handover: Option<RoomHandover>,
        sink: CommandSink<CounterCommand, CounterAnswer>,
    ) {
        lock(&self.started).push((epoch, handover));
        *lock(&self.sink) = Some(sink);
    }

    fn on_committed(&self, entries: &[LogEntry]) {
        let mut committed = lock(&self.committed);
        for entry in entries {
            if let Ok(Decoded::Command { result, .. }) = Envelope::<Counter>::decode_entry(entry) {
                committed.push(result);
            }
        }
    }

    fn pause(&self) -> Option<RoomHandover> {
        lock(&self.pause_payload).clone()
    }

    fn close(&self) {}
}

/// Submits `command` to a sink that is open, under a key made of `key_tag`.
async fn submit(
    sink: &CommandSink<CounterCommand, CounterAnswer>,
    caller: u32,
    key_tag: u8,
    command: CounterCommand,
) -> Result<CounterAnswer, Rejection> {
    let submission = Submission {
        caller: CallerId::from(caller),
        key: IdempotencyKey::v7(sink.now(), [0, 0, 0, 0, 0, 0, 0, 0, 0, key_tag]),
        command,
    };
    sink.submit(submission, Span::none())
        .await
        .expect("the sink is open")
}

struct RunningSim {
    sender: Arc<
        mpsc::Sender<Work<CounterCommand, CounterAnswer, <Counter as pepa_runtime::App>::Change>>,
    >,
    events: tokio::sync::mpsc::Receiver<Event>,
    rooms: Arc<RecordedRooms>,
    sink: CommandSink<CounterCommand, CounterAnswer>,
    join: std::thread::JoinHandle<()>,
}

impl RunningSim {
    fn spawn(db_path: &std::path::Path, claim: Option<Claim>) -> Self {
        let mut store = Store::open(db_path, WalCheckpoints::Sqlite, TABLES).expect("open store");
        if store
            .snapshot_taken_at(Seq::ZERO)
            .expect("check initial snapshot")
            .is_none()
        {
            let initial = Live::new(Counter::default());
            let pepa_runtime::Snapshot { at, data } = initial.logged().snapshot();
            store
                .write_snapshot(pepa_store::WriteSnapshotArgs {
                    epoch: Epoch::ZERO,
                    at,
                    data: &data,
                    taken_at: Timestamp::MIN,
                    keep_log_from: Timestamp::MIN,
                })
                .expect("write initial snapshot");
        }
        if let Some(claim) = claim {
            assert_eq!(
                store.take_over(claim).expect("take over store"),
                pepa_store::Takeover::Won
            );
        }
        let (events_tx, events) = tokio::sync::mpsc::channel(32);
        let queue = Queue::new(events_tx);
        let clients = Arc::new(Clients::<
            ServiceOnlyPush,
            NoPart,
            RequestOnlyFrames<CounterCommand, CounterAnswer>,
        >::new());
        let (snapshots, _snapshots_rx) = sync_channel(4);
        let (sender, receiver) = mpsc::channel();
        let sender = Arc::new(sender);
        let rooms = Arc::new(RecordedRooms::default());
        let clock_clients = Arc::clone(&clients);
        let sink = CommandSink::new(
            Arc::new(move || clock_clients.time().now()),
            Arc::downgrade(&sender),
        );
        let rooms_for_thread = Arc::clone(&rooms);
        let sink_for_thread = sink.clone();
        let join = std::thread::spawn(move || {
            let mut sim = Simulation::new(SimulationArgs {
                store,
                inbox: NoInbox,
                snapshots,
                queue,
                clients,
                state: Live::new(Counter::default()),
                running: None,
                written_snapshot: Arc::new(WrittenSnapshot::none()),
                projections: NoProjections,
                standing: (),
                observer: Arc::new(()),
            })
            .with_rooms(rooms_for_thread, sink_for_thread);
            sim.run(&receiver);
        });
        Self {
            sender,
            events,
            rooms,
            sink,
            join,
        }
    }

    async fn barrier(&self) {
        let (tx, rx) = oneshot::channel();
        self.sender.send(Work::Barrier(tx)).expect("send barrier");
        rx.await.expect("barrier reached");
    }

    fn shutdown(self) {
        drop(self.sender);
        drop(self.sink);
        lock(&self.rooms.sink).take();
        self.join.join().expect("simulation thread exits cleanly");
    }
}

#[test]
fn every_room_socket_end_maps_to_its_close_frame() {
    for (end, ending) in [
        (
            RoomSocketEnd::Closed(ServerClose::Lifecycle(CloseReason::Handoff)),
            Ending::Close(Close::Restart, ""),
        ),
        (
            RoomSocketEnd::Closed(ServerClose::Lifecycle(CloseReason::Shutdown)),
            Ending::Close(Close::Away, ""),
        ),
        (
            RoomSocketEnd::Closed(ServerClose::Banned),
            Ending::Close(Close::Banned, ""),
        ),
        (
            RoomSocketEnd::Unauthorized,
            Ending::Close(Close::Unauthorized, "not a participant"),
        ),
        (
            RoomSocketEnd::NotFound,
            Ending::Close(Close::Policy, "unknown room"),
        ),
        (
            RoomSocketEnd::Malformed,
            Ending::Close(Close::Policy, "malformed request"),
        ),
        (
            RoomSocketEnd::TooBig,
            Ending::Close(Close::TooBig, "message too big"),
        ),
        (RoomSocketEnd::ClientClosed, Ending::Answer),
        (RoomSocketEnd::Disconnected, Ending::Drop),
    ] {
        assert_eq!(end.ending(), ending, "{end:?}");
    }
}

#[test]
fn a_service_without_rooms_takes_no_room_path_and_hands_nothing_over() {
    assert!(!NoRooms.handles("/rooms/1"));
    assert_eq!(
        <NoRooms as ServiceRooms<CounterCommand, CounterAnswer>>::pause(&NoRooms),
        None
    );
}

#[tokio::test]
async fn live_commits_pause_resume_and_command_sink_settlement_flow_through_simulation() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("service.db");
    let mut sim = RunningSim::spawn(
        &db_path,
        Some(Claim {
            epoch: Epoch::ZERO,
            log_head: Seq::ZERO,
        }),
    );

    // Before Start, internal settlement retries cleanly without mutating state.
    let add_ten = || CounterCommand::Add(CounterDelta::new(10));
    let stopped_reply = submit(&sim.sink, 1, 1, add_ten()).await;
    assert_eq!(stopped_reply, Err(Rejection::Retry));

    sim.sender
        .send(Work::Restore(None, Span::none()))
        .expect("restore");
    let Some(Event::Input(Input::Restored(_))) = sim.events.recv().await else {
        panic!("expected Restored");
    };
    sim.sender
        .send(Work::Start(Epoch::new(1)))
        .expect("start epoch 1");
    sim.barrier().await;

    let active_sink = sim.rooms.sink();
    for (caller, key_tag) in [(1_u32, 2_u8), (2_u32, 3_u8)] {
        let reply = submit(&active_sink, caller, key_tag, add_ten()).await;
        assert_eq!(reply, Ok(CounterAnswer::Value(CounterValue::new(10))));
    }
    let open = OpenRoom {
        room: RoomId::new(7),
        participants: BTreeSet::from([CallerId::from(1), CallerId::from(2)]),
        stake: RoomStake::new(4),
        seed: RoomSeed::new(0xfeed),
        rules_version: RoomRulesVersion::new(1),
        deadline: active_sink.now().saturating_add(Duration::from_secs(3600)),
    };
    let opened = submit(&active_sink, 1, 4, CounterCommand::OpenRoom(open.clone())).await;
    assert_eq!(opened, Ok(CounterAnswer::RoomOpened(open.clone())));
    assert_eq!(
        *lock(&sim.rooms.committed),
        vec![
            CounterAnswer::Value(CounterValue::new(10)),
            CounterAnswer::Value(CounterValue::new(10)),
            CounterAnswer::RoomOpened(open),
        ]
    );

    let handover = RoomHandover::new(vec![0xaa, 0xbb, 0xcc]);
    sim.rooms.set_pause_payload(Some(handover.clone()));
    sim.sender.send(Work::Stop(Span::none())).expect("stop");
    let Some(Event::Input(Input::SimulationStopped { head, rooms })) = sim.events.recv().await
    else {
        panic!("expected SimulationStopped");
    };
    assert_eq!(head, Seq::new(3));
    assert_eq!(rooms, Some(handover.clone()));

    // Aborted handoff resume passes None to start, keeping in-memory rooms alive.
    sim.sender
        .send(Work::Start(Epoch::new(2)))
        .expect("resume epoch 2");
    sim.barrier().await;
    assert_eq!(
        *lock(&sim.rooms.started),
        vec![(Epoch::new(1), None), (Epoch::new(2), None)]
    );
    sim.shutdown();
}

async fn seed_predecessor_funded_callers(db_path: &std::path::Path) -> RunningSim {
    let mut predecessor = RunningSim::spawn(
        db_path,
        Some(Claim {
            epoch: Epoch::ZERO,
            log_head: Seq::ZERO,
        }),
    );
    predecessor
        .sender
        .send(Work::Restore(None, Span::none()))
        .expect("restore");
    let _ = predecessor.events.recv().await;
    predecessor
        .sender
        .send(Work::Start(Epoch::new(1)))
        .expect("start");
    predecessor.barrier().await;

    let sink = predecessor.rooms.sink();
    for (caller, tag) in [(1_u32, 10_u8), (2_u32, 11_u8)] {
        submit(
            &sink,
            caller,
            tag,
            CounterCommand::Add(CounterDelta::new(10)),
        )
        .await
        .expect("fund");
    }
    predecessor
}

async fn catch_up_follower_to(sim: &RunningSim, session: FollowSession) {
    sim.sender
        .send(Work::BeginFollow(session))
        .expect("begin follow");
    let (snap_tx, snap_rx) = oneshot::channel();
    sim.sender
        .send(Work::CatchUpSnapshot {
            session,
            reply: snap_tx,
            span: Span::none(),
        })
        .expect("catch up snapshot");
    assert!(snap_rx.await.expect("snap reply").is_ok());

    let (batch_tx, batch_rx) = oneshot::channel();
    sim.sender
        .send(Work::FollowBatch {
            session,
            reply: batch_tx,
            span: Span::none(),
        })
        .expect("follow batch");
    assert!(batch_rx.await.expect("batch reply").is_ok());
}

async fn open_room_and_pause_predecessor(mut predecessor: RunningSim) -> RoomHandover {
    let pred_sink = predecessor.rooms.sink();
    let open = OpenRoom {
        room: RoomId::new(9),
        participants: BTreeSet::from([CallerId::from(1), CallerId::from(2)]),
        stake: RoomStake::new(5),
        seed: RoomSeed::new(42),
        rules_version: RoomRulesVersion::new(1),
        deadline: pred_sink.now().saturating_add(Duration::from_secs(3600)),
    };
    let opened = submit(&pred_sink, 1, 12, CounterCommand::OpenRoom(open)).await;
    assert!(matches!(opened, Ok(CounterAnswer::RoomOpened(_))));
    let handover = RoomHandover::new(vec![1, 2, 3, 4]);
    predecessor.rooms.set_pause_payload(Some(handover.clone()));
    predecessor
        .sender
        .send(Work::Stop(Span::none()))
        .expect("stop predecessor");
    let Some(Event::Input(Input::SimulationStopped {
        head,
        rooms: Some(stopped_handover),
    })) = predecessor.events.recv().await
    else {
        panic!("expected SimulationStopped with room handover");
    };
    assert_eq!(head, Seq::new(3));
    assert_eq!(stopped_handover, handover);
    predecessor.shutdown();
    stopped_handover
}

#[tokio::test]
async fn follower_replay_skips_room_notifications_and_successor_settles_handed_over_room() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("service.db");
    let predecessor = seed_predecessor_funded_callers(&db_path).await;

    // Successor catches up to seq 2 while the predecessor is still running.
    let mut successor = RunningSim::spawn(&db_path, None);
    let session = FollowSession::ZERO.next();
    catch_up_follower_to(&successor, session).await;

    // Predecessor opens room 9 at seq 3 in `(followed..=at]` and pauses with `RoomHandover`.
    let stopped_handover = open_room_and_pause_predecessor(predecessor).await;

    // Successor replays the switch tail `(2..=3]` (`OpenRoom(9)`) without calling `on_committed`.
    successor
        .sender
        .send(Work::ReplayTo(Seq::new(3), Span::none()))
        .expect("replay switch tail");
    let Some(Event::Input(Input::Restored(restored))) = successor.events.recv().await else {
        panic!("expected Restored after ReplayTo");
    };
    assert_eq!(restored.log_head, Seq::new(3));
    assert!(lock(&successor.rooms.committed).is_empty());

    // Take over store and start successor simulation with handed-over room bytes.
    {
        let mut takeover =
            Store::open(&db_path, WalCheckpoints::Sqlite, TABLES).expect("open store");
        assert_eq!(
            takeover
                .take_over(Claim {
                    epoch: Epoch::new(1),
                    log_head: Seq::new(3),
                })
                .expect("take over epoch 2"),
            pepa_store::Takeover::Won
        );
    }
    successor
        .sender
        .send(Work::StartWithRooms {
            epoch: Epoch::new(2),
            rooms: stopped_handover.clone(),
        })
        .expect("start with rooms");
    successor.barrier().await;
    assert_eq!(
        *lock(&successor.rooms.started),
        vec![(Epoch::new(2), Some(stopped_handover))]
    );

    let settle = SettleRoom {
        room: RoomId::new(9),
        payouts: BTreeMap::from([
            (CallerId::from(1), RoomPayout::new(8)),
            (CallerId::from(2), RoomPayout::new(2)),
        ]),
    };
    let settled = submit(
        &successor.rooms.sink(),
        1,
        13,
        CounterCommand::SettleRoom(settle),
    )
    .await;
    assert_eq!(settled, Ok(CounterAnswer::RoomSettled(RoomId::new(9))));
    assert_eq!(
        *lock(&successor.rooms.committed),
        vec![CounterAnswer::RoomSettled(RoomId::new(9))]
    );
    successor.shutdown();
}
