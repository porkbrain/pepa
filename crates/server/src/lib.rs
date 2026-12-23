#![doc = include_str!("../README.md")]

pub mod clients;
pub mod conf;
mod events;
mod flags;
mod http_slots;
pub mod inbox;
pub mod inbox_slot;
pub mod lifecycle_states;
mod link;
pub mod ports;
pub mod pushes;
pub mod rooms;
pub mod routes;
mod runner;
pub mod standing;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
pub mod threads;
pub mod time;
pub mod ws;

#[cfg(any(test, feature = "testing"))]
pub use clients::HeldOpen;
pub use clients::{
    AcceptArgs, AcceptingHandle, Address, AuthError, AuthFailureKind, Authenticated, Authenticator,
    CallerCount, ClientFrames, Clients, ClientsObserver, ConnectionTimeouts, CredentialRenewal,
    DecodedFrame, DefaultWelcome, FrameDecodeError, Gate, HandshakeOutcome, HandshakeTimings,
    HttpAsked, HttpEnd, HttpRoutes, HttpSurface, NoRoutes, OriginPolicy, RateBucket, Registered,
    RequestOnlyFrames, ResponseBody, RouteFuture, SentKind, ServerClose, SocketEnd, TooManyUnread,
    UnreadBodies, UnreadGuard, Unregistered, Upgraded, WasClosing, WelcomeBuilder, accept, always,
    foreign_origin, parameter, plain,
};
pub use events::{
    ALWAYS_TRACED, ClientLimits, Event, HandoverBy, Queue, RulesVersion, SuccessorAttempt,
};
pub use http_slots::SlotCount;
#[cfg(any(test, feature = "testing"))]
pub use inbox::InboxEvent;
pub use inbox::{
    ConnectionId, InboxClients, InboxClientsArgs, InboxControl, InboxHandle, InboxHooks,
    InboxHooksArgs, InboxMark, InboxThread, ItemCount, Marked, PushChanged, PushConnected,
    ReplySlot, RestBetweenWrites, Retry, ServedInbox, ShowArgs, ShowError, Shown, TakeMark,
    channel as inbox_channel,
};
pub use inbox_slot::{
    ConnectionInbox, InboxWiring, NoInbox, PendingMarks, ServedInboxWiring, SimulationInbox,
};
pub use lifecycle_states::{
    HandoffOutcome, HandoffOwned, HandoffRole, LifecycleObserver, StateTransition, TRACEPARENT,
    fail_reason_label, fallback_reason_label, handover_label, mode_label, state_label,
};
pub use ports::{
    BuiltSimulation, ClientsOf, InboxConfigOf, LoadedConfig, PortsObserver, RealPorts,
    RealPortsArgs, Service,
};
pub use pushes::{
    OutboxSeq, Projected, Projection, ProjectionPartKey, Push, PushChannels, PushSeq, PushedKind,
    Pushes, ServerGone, ServiceOnlyPush, SharedPush, SharedPushKey, Stamped, ToEveryone, WireOrder,
};
pub use rooms::{
    CommandSink, NoRooms, RoomFuture, RoomSocketEnd, RoomSockets, RoomUpgrade, ServiceRooms,
};
pub use routes::{NotRead, ReaderLimits, Readers};
pub use runner::{RunArgs, run};
pub use standing::{CallerStanding, Standing, StandingSource};
pub use threads::{
    BatchSize, ChangeCount, ChangePoller, ChangeSink, ChangeState, Changes, ChangesOutcome,
    CommandCount, CommandOutcome, CoreThreads, Pending, RecentCount, Simulation, SimulationArgs,
    SimulationObserver, SinkClosed, SnapshotJob, StoreFileKind, StoreMeter, StoreMeterObserver,
    TakeOver, Work, WrittenSnapshot,
};
pub use time::{ServiceClock, WallClock};
pub use ws::{
    BinaryMessage, Compression, EXTENSION_HEADER, Incoming, PayloadEncoding, Socket, WireMessage,
    WsError, pieces,
};
