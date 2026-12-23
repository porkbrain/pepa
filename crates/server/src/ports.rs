//! Live [`Ports`] implementation performing lifecycle effects across threads,
//! `tokio` tasks, `systemd` barriers, `/metrics` `SO_REUSEPORT` sockets and
//! peer handoff links.

use std::ffi::OsString;
use std::fmt;
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::{Child, Command};
use std::sync::mpsc::{Sender, channel};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, UNIX_EPOCH};

use command_fds::{CommandFdExt, FdMapping};
use listenfd::ListenFd;
use pepa_lifecycle::{
    Effect, FollowError, FromSuccessor, Input, Mode, PeerEvent, Settings, StepFailure,
    SystemdNotify,
};
use pepa_listener::systemd::{self, Notice, NotifyError, NotifySocket};
use pepa_primitives::Bytes;
use pepa_primitives::sqlite::WalCheckpoints;
use pepa_runtime::{App, CatchUpProgress, Ports, Projections};
use pepa_store::{AppTables, FactCount};
use pepa_telemetry::Metrics;
use rustix::net::{AddressFamily, SocketFlags, SocketType, sockopt};
use tokio::runtime::Handle;
use tokio::signal::unix::Signal;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio_rustls::rustls::ServerConfig;
use tracing::field::Empty;

use crate::clients::{
    AcceptArgs, AcceptingHandle, ClientFrames, Clients, ClientsObserver, Gate, accept,
};
use crate::conf::{
    BARRIER_TIMEOUT, FOLLOW_POLL_INTERVAL, METRICS_BACKLOG, METRICS_BIND_RETRY,
    STORE_MEASURED_EVERY, TAKEOVER_TIMEOUT,
};
use crate::events::{ClientLimits, Event, HandoverBy, Queue, RulesVersion, SuccessorAttempt};
use crate::inbox_slot::InboxWiring;
use crate::lifecycle_states::{LifecycleObserver, TRACEPARENT};
use crate::link::{Link, LinkSender};
use crate::pushes::{ProjectionPartKey, SharedPushKey};
use crate::rooms::{RoomSockets, ServiceRooms};
use crate::standing::StandingSource;
use crate::threads::{
    ChangePoller, ChangeSink, CoreThreads, FollowAfterReadyOutcome, FollowSession, Receivers,
    SimulationObserver, StartThreadsArgs, StoreFileKind, StoreMeter, StoreMeterObserver, TakeOver,
    Work, spawn_thread, start_threads,
};

/// Environment variable passing `<rules_version>:<pid>:<peer_version>` from
/// predecessor to successor so log-following catch-up runs only when both
/// builds share rules and speak a peer protocol with fingerprint checks.
pub(crate) const PREDECESSOR_RULES_VERSION: &str = "PREDECESSOR_RULES_VERSION";

/// Convenience alias for the [`Clients`] instantiation of a [`Service`].
pub type ClientsOf<Svc> = Clients<
    <Svc as Service>::SharedPush,
    <Svc as Service>::ProjectionPart,
    <Svc as Service>::Frames,
    <Svc as Service>::ClientsObserver,
>;

/// Observer hooks for port-level events (`TLS` expiry, `/metrics` bind retries,
/// store file sizes and unfolded inbox facts).
pub trait PortsObserver: fmt::Debug + Send + Sync + 'static {
    fn on_certificate_expires(&self, _expires_since_epoch: Duration) {}
    fn on_metrics_bind_failure(&self) {}
    fn on_store_file_bytes(&self, _kind: StoreFileKind, _bytes: Bytes) {}
    fn on_unfolded_facts(&self, _unfolded: FactCount) {}
}

impl PortsObserver for () {}

#[derive(Debug)]
struct MeterAdapter<O>(Arc<O>);

impl<O: PortsObserver> StoreMeterObserver for MeterAdapter<O> {
    fn on_store_file_bytes(&self, kind: StoreFileKind, bytes: Bytes) {
        self.0.on_store_file_bytes(kind, bytes);
    }

    fn on_unfolded_facts(&self, unfolded: FactCount) {
        self.0.on_unfolded_facts(unfolded);
    }
}

/// Generic process configuration returned by [`Service::load_config`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadedConfig {
    pub store: PathBuf,
    pub wal_checkpoints: WalCheckpoints,
    pub tls: pepa_tls::Tls,
    pub listen: SocketAddr,
    pub snapshot_every: Duration,
    pub keep_log: Duration,
    pub handover: HandoverBy,
    pub follow_timeout: Duration,
    pub clients: ClientLimits,
    pub metrics: Option<SocketAddr>,
}

/// Convenience alias for the inbox config type of a [`Service`].
pub type InboxConfigOf<Svc> = <<Svc as Service>::Inbox as InboxWiring<
    ClientsOf<Svc>,
    <<Svc as Service>::Frames as ClientFrames>::Mark,
    <<Svc as Service>::Frames as ClientFrames>::Reply,
>>::Config;

/// Initial application state, projections, standing source and inbox config
/// returned by [`Service::build_simulation`].
pub struct BuiltSimulation<Svc: Service> {
    pub initial_app: Svc::App,
    pub projections: Svc::Projections,
    pub standing: Svc::Standing,
    pub inbox: InboxConfigOf<Svc>,
}

impl<Svc: Service> fmt::Debug for BuiltSimulation<Svc> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BuiltSimulation").finish_non_exhaustive()
    }
}

/// Pluggable application specification driven by [`RealPorts`] and
/// [`run`](crate::run).
///
/// The workspace's `examples/counter/src/main.rs` implements it in full for a
/// service small enough to start from.
pub trait Service: fmt::Debug + Send + Sync + 'static {
    type App: App<
            Command = Self::Command,
            Answer = Self::Answer,
            Change = Self::Change,
            ChangeNote = Self::ChangeNote,
        > + Send
        + 'static;
    type Command: serde::Serialize + serde::de::DeserializeOwned + Send + 'static;
    type Answer: Clone + Eq + serde::Serialize + serde::de::DeserializeOwned + Send + 'static;
    type Change: serde::Serialize + serde::de::DeserializeOwned + Send + 'static;
    type ChangeNote: Send + 'static;

    type SharedPush: SharedPushKey;
    type ProjectionPart: ProjectionPartKey;
    type Frames: ClientFrames<Command = Self::Command, Reply = Self::Answer>;
    type Projections: Projections<Self::App> + Send + 'static;
    type Standing: StandingSource<Self::App>;
    type Inbox: InboxWiring<
            ClientsOf<Self>,
            <Self::Frames as ClientFrames>::Mark,
            <Self::Frames as ClientFrames>::Reply,
        >;
    type Poller: ChangePoller<Self::Change>;
    type Rooms: ServiceRooms<Self::Command, Self::Answer>;
    type ClientsObserver: ClientsObserver<Self::SharedPush>;
    type SimulationObserver: SimulationObserver;
    type PortsObserver: PortsObserver;
    type LifecycleObserver: LifecycleObserver;
    type Loaded: fmt::Debug + Send + Sync + 'static;

    const TABLES: AppTables;
    const RULES_VERSION: RulesVersion;

    fn clients_observer(&self) -> Self::ClientsObserver;
    fn simulation_observer(&self) -> Self::SimulationObserver;
    fn ports_observer(&self) -> Self::PortsObserver;
    fn lifecycle_observer(&self) -> Self::LifecycleObserver;

    /// Loads and validates configuration on [`Effect::LoadConfig`].
    ///
    /// # Errors
    ///
    /// Returns any I/O or validation error if the config cannot be loaded.
    fn load_config(&self) -> io::Result<(LoadedConfig, Self::Loaded)>;

    /// Optional hook run on the `"prepare"` thread before opening `SQLite`
    /// connections.
    fn before_prepare(&self, _loaded: &Self::Loaded) {}

    /// Constructs the initial app state, projections, standing source and inbox
    /// configuration once `SQLite` connections have opened.
    fn build_simulation(
        &self,
        loaded: &Self::Loaded,
        clients: &Arc<ClientsOf<Self>>,
    ) -> BuiltSimulation<Self>
    where
        Self: Sized;

    /// Builds the connection admission [`Gate`] on [`Effect::StartAccepting`].
    fn gate(
        &self,
        loaded: &Self::Loaded,
        tls: Arc<ServerConfig>,
        clients: &Arc<ClientsOf<Self>>,
    ) -> Gate<Self::Frames>
    where
        Self: Sized;

    /// Builds the outside-change poller on [`Effect::StartAccepting`].
    fn poller(&self, loaded: &Self::Loaded) -> Self::Poller;

    /// Builds the in-process room runner shared by [`Simulation`](crate::Simulation)
    /// and [`Gate`].
    fn rooms(&self, loaded: &Self::Loaded) -> Arc<Self::Rooms>;
}

#[derive(Debug)]
struct Successor {
    link: Link,
    process: Arc<Mutex<SuccessorProcess>>,
}

#[derive(Debug)]
enum SuccessorProcess {
    Pending,
    Running(Child),
    Killed,
}

#[derive(Debug)]
struct Loaded<L, R> {
    config: LoadedConfig,
    app: Arc<L>,
    rooms: Arc<R>,
    tls: pepa_tls::Served,
    listener: Arc<OwnedFd>,
}

#[derive(Debug)]
enum SystemdJob {
    Notify {
        socket: Option<NotifySocket>,
        notice: Notice,
    },
    SpawnSuccessor {
        command: Box<Command>,
        process: Arc<Mutex<SuccessorProcess>>,
    },
    SendPredecessor {
        link: LinkSender,
        message: FromSuccessor,
    },
}

impl SystemdJob {
    fn run(self, queue: &Queue, handle: &Handle) {
        match self {
            Self::Notify { socket, notice } => match &notice {
                Notice::Ready | Notice::Reloading | Notice::Stopping => {
                    if let Err(e) =
                        systemd::notify_confirmed_at(socket.as_ref(), &notice, BARRIER_TIMEOUT)
                    {
                        tracing::error!(%e, ?notice, "notifying systemd");
                    }
                }
                Notice::Status(_) => {
                    if let Err(e) =
                        systemd::notify_confirmed_at(socket.as_ref(), &notice, BARRIER_TIMEOUT)
                    {
                        tracing::error!(%e, "reporting status to systemd");
                    }
                }
                Notice::MainPid => {
                    let input = match systemd::notify_confirmed_at(
                        socket.as_ref(),
                        &notice,
                        BARRIER_TIMEOUT,
                    ) {
                        Ok(()) => Input::MainPidSent,
                        Err(e) => {
                            tracing::error!(%e, "telling systemd this is the main process");
                            match e {
                                NotifyError::Unconfirmed(_) => Input::MainPidSent,
                                NotifyError::Unsent(_) => Input::MainPidUnsent,
                            }
                        }
                    };
                    let queue = queue.clone();
                    handle.spawn(async move { queue.send(Event::Input(input)).await });
                }
            },
            Self::SpawnSuccessor {
                mut command,
                process,
            } => {
                let mut guard = process.lock().unwrap_or_else(PoisonError::into_inner);
                if matches!(*guard, SuccessorProcess::Killed) {
                    return;
                }
                match command.spawn() {
                    Ok(child) => *guard = SuccessorProcess::Running(child),
                    Err(e) => {
                        *guard = SuccessorProcess::Killed;
                        tracing::error!(%e, "starting the successor");
                    }
                }
            }
            Self::SendPredecessor { link, message } => link.send_blocking(message),
        }
    }
}

type WorkOf<Svc> =
    Work<<Svc as Service>::Command, <Svc as Service>::Answer, <Svc as Service>::Change>;

type InboxHandleOf<Svc> = <<Svc as Service>::Inbox as InboxWiring<
    ClientsOf<Svc>,
    <<Svc as Service>::Frames as ClientFrames>::Mark,
    <<Svc as Service>::Frames as ClientFrames>::Reply,
>>::Handle;

type InboxControlOf<Svc> = <<Svc as Service>::Inbox as InboxWiring<
    ClientsOf<Svc>,
    <<Svc as Service>::Frames as ClientFrames>::Mark,
    <<Svc as Service>::Frames as ClientFrames>::Reply,
>>::Control;

type ReceiversOf<Svc> = Receivers<
    <Svc as Service>::Command,
    <Svc as Service>::Answer,
    <Svc as Service>::Change,
    InboxControlOf<Svc>,
>;

/// Inputs to [`RealPorts::new`].
#[derive(Debug)]
pub struct RealPortsArgs<Svc: Service> {
    pub service: Arc<Svc>,
    pub mode: Mode,
    pub handle: Handle,
    pub queue: Queue,
    pub metrics: Metrics,
    pub renewed: Signal,
}

/// Production [`Ports`] driver executing [`Effect`]s for any [`Service`].
pub struct RealPorts<Svc: Service> {
    service: Arc<Svc>,
    mode: Mode,
    loaded: Option<Loaded<Svc::Loaded, Svc::Rooms>>,
    renewed: Option<Signal>,
    handle: Handle,
    queue: Queue,
    clients: Arc<ClientsOf<Svc>>,
    ports_observer: Arc<Svc::PortsObserver>,
    accepting: Option<AcceptingHandle>,
    metrics: Metrics,
    scrapes: Option<JoinHandle<()>>,
    measuring: Option<JoinHandle<()>>,
    polling: Option<JoinHandle<()>>,
    following: Option<JoinHandle<()>>,
    follow_session: FollowSession,
    predecessor: Option<Link>,
    successor: Option<Successor>,
    successor_attempt: SuccessorAttempt,
    simulation: Sender<WorkOf<Svc>>,
    room_commands: Arc<Sender<WorkOf<Svc>>>,
    inbox: InboxHandleOf<Svc>,
    takeovers: Sender<TakeOver>,
    systemd: Option<Sender<SystemdJob>>,
    systemd_thread: Option<std::thread::JoinHandle<()>>,
    core_threads: Arc<Mutex<Option<CoreThreads>>>,
    notify_socket: Option<NotifySocket>,
    receivers: Option<ReceiversOf<Svc>>,
}

impl<Svc: Service> fmt::Debug for RealPorts<Svc> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RealPorts")
            .field("mode", &self.mode)
            .field("successor_attempt", &self.successor_attempt)
            .finish_non_exhaustive()
    }
}

impl<Svc: Service> Drop for RealPorts<Svc> {
    fn drop(&mut self) {
        self.stop_accepting();
        self.stop_following();
        if let Some(successor) = &self.successor {
            let mut guard = successor
                .process
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if matches!(*guard, SuccessorProcess::Pending) {
                *guard = SuccessorProcess::Killed;
            }
        }
        self.systemd.take();
        if !std::thread::panicking()
            && let Some(thread) = self.systemd_thread.take()
        {
            let _ = thread.join();
        }
    }
}

impl<Svc: Service> RealPorts<Svc> {
    /// Creates a new [`RealPorts`] and spawns its dedicated `systemd` worker
    /// thread.
    ///
    /// # Panics
    ///
    /// Panics if the OS refuses to spawn the `systemd` worker thread.
    #[must_use]
    pub fn new(args: RealPortsArgs<Svc>) -> Self {
        let RealPortsArgs {
            service,
            mode,
            handle,
            queue,
            metrics,
            renewed,
        } = args;
        let (simulation, simulation_work) = channel();
        let (inbox, inbox_control) = Svc::Inbox::channel();
        let (takeovers, takeover_work) = channel();
        let (systemd, systemd_jobs) = channel::<SystemdJob>();
        let systemd_thread = {
            let queue = queue.clone();
            let handle = handle.clone();
            std::thread::Builder::new()
                .name("systemd".to_owned())
                .spawn(move || {
                    for job in systemd_jobs {
                        job.run(&queue, &handle);
                    }
                })
                .expect("spawning the systemd thread")
        };
        let clients = Arc::new(Clients::with_observer(service.clients_observer()));
        let ports_observer = Arc::new(service.ports_observer());
        let room_commands = Arc::new(simulation.clone());
        Self {
            service,
            mode,
            loaded: None,
            renewed: Some(renewed),
            handle,
            queue,
            clients,
            ports_observer,
            accepting: None,
            metrics,
            scrapes: None,
            measuring: None,
            polling: None,
            following: None,
            follow_session: FollowSession::ZERO,
            predecessor: None,
            successor: None,
            successor_attempt: SuccessorAttempt::ZERO,
            simulation,
            room_commands,
            inbox,
            takeovers,
            systemd: Some(systemd),
            systemd_thread: Some(systemd_thread),
            core_threads: Arc::new(Mutex::new(None)),
            notify_socket: systemd::notify_socket(),
            receivers: Some(Receivers {
                simulation: simulation_work,
                takeovers: takeover_work,
                inbox: inbox_control,
            }),
        }
    }

    #[must_use]
    pub fn successor_attempt(&self) -> SuccessorAttempt {
        self.successor_attempt
    }

    pub(crate) fn take_core_threads(&self) -> Option<CoreThreads> {
        self.core_threads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn set_notify_socket(&mut self, socket: Option<NotifySocket>) {
        self.notify_socket = socket;
    }

    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn bound_listener(&self) -> Option<io::Result<OwnedFd>> {
        self.loaded.as_ref().map(|l| l.listener.try_clone())
    }

    pub fn notify_status(&self, status: String) {
        if self.mode == Mode::ColdStart {
            self.notify_systemd(Notice::Status(status));
        }
    }

    fn reply(&self, input: Input) {
        let queue = self.queue.clone();
        self.handle
            .spawn(async move { queue.send(Event::Input(input)).await });
    }

    fn work(&self, work: WorkOf<Svc>, failed: Input) {
        if self.simulation.send(work).is_err() {
            self.reply(failed);
        }
    }

    fn load_config(&mut self) -> io::Result<Settings> {
        let (config, app) = self.service.load_config()?;
        let tls = config.tls.serve().map_err(io::Error::other)?;
        certificate_expires(&tls, &*self.ports_observer);
        if let Some(mut renewed) = self.renewed.take() {
            let tls = tls.clone();
            let observer = Arc::clone(&self.ports_observer);
            self.handle.spawn(async move {
                while renewed.recv().await.is_some() {
                    match tls.reload() {
                        Ok(()) => {
                            tracing::info!("reloaded the certificate");
                            certificate_expires(&tls, &*observer);
                        }
                        Err(e) => tracing::error!(%e, "reloading the certificate"),
                    }
                }
            });
        }
        let mut fds = ListenFd::from_env();
        let listener = if let Some(listener) = fds.take_tcp_listener(0)? {
            listener
        } else {
            let listener = TcpListener::bind(config.listen)?;
            let address = listener.local_addr()?;
            tracing::info!(%address, "bound the listener");
            listener
        };
        let settings = Settings {
            snapshot_every: config.snapshot_every,
            follow_timeout: Some(config.follow_timeout),
        };
        let rooms = self.service.rooms(&app);
        self.loaded = Some(Loaded {
            config,
            app: Arc::new(app),
            rooms,
            tls,
            listener: Arc::new(listener.into()),
        });
        if self.mode == Mode::ColdStart {
            self.serve_metrics();
        }
        if self.mode == Mode::Successor {
            let stream: UnixStream = fds
                .take_custom(1, libc::AF_UNIX, libc::SOCK_STREAM, "unix stream socket")?
                .ok_or_else(|| io::Error::other("no peer socket was passed"))?;
            let link = Link::open(stream, &self.handle, self.queue.clone(), |event| {
                Event::Input(Input::Predecessor(event))
            })?;
            self.predecessor = Some(link);
        }
        Ok(settings)
    }

    fn prepare(&mut self) {
        let (
            Some(receivers),
            Some(Loaded {
                config, app, rooms, ..
            }),
        ) = (self.receivers.take(), &self.loaded)
        else {
            self.reply(Input::StepFailed(StepFailure::Transient));
            return;
        };
        let config = config.clone();
        let app = Arc::clone(app);
        let rooms = Arc::clone(rooms);
        let simulation_sender = Arc::downgrade(&self.room_commands);
        let prepared = match self.mode {
            Mode::Successor => prepared_for_predecessor(
                config.handover,
                Svc::RULES_VERSION,
                std::env::var(PREDECESSOR_RULES_VERSION).ok().as_deref(),
                std::os::unix::process::parent_id(),
            ),
            Mode::ColdStart => Input::Prepared,
        };
        if self.mode == Mode::ColdStart {
            self.measure_store();
        }
        let queue = self.queue.clone();
        let clients = Arc::clone(&self.clients);
        let service = Arc::clone(&self.service);
        let sim_observer = Arc::new(self.service.simulation_observer());
        let core_threads = Arc::clone(&self.core_threads);
        let span = tracing::info_span!("prepare");
        let _prepare = spawn_thread("prepare", move || {
            let _span = span.enter();
            service.before_prepare(&app);
            let Receivers {
                simulation,
                takeovers,
                inbox: inbox_control,
            } = receivers;
            let inbox_path = config.store.clone();
            let checkpoints = config.wal_checkpoints;
            let inbox_clients = Arc::clone(&clients);
            let build_clients = Arc::clone(&clients);
            let result = start_threads(StartThreadsArgs {
                path: config.store,
                checkpoints,
                tables: Svc::TABLES,
                keep_log: config.keep_log,
                takeovers,
                simulation_work: simulation,
                simulation_sender,
                queue: queue.clone(),
                clients,
                rooms,
                observer: sim_observer,
                build: move || {
                    let built = service.build_simulation(&app, &build_clients);
                    let sim_inbox = Svc::Inbox::build(
                        built.inbox,
                        inbox_path,
                        checkpoints,
                        inbox_control,
                        inbox_clients,
                    );
                    (
                        built.initial_app,
                        built.projections,
                        built.standing,
                        sim_inbox,
                    )
                },
            });
            match result {
                Ok(threads) => {
                    *core_threads.lock().unwrap_or_else(PoisonError::into_inner) = Some(threads);
                    queue.send_blocking(prepared);
                }
                Err(e) => {
                    tracing::error!(%e, "opening the store");
                    if matches!(
                        e,
                        pepa_store::Error::UnknownSchema(_)
                            | pepa_store::Error::BehindSchema { .. }
                            | pepa_store::Error::UnknownAppSchema(_)
                            | pepa_store::Error::BehindAppSchema { .. }
                            | pepa_store::Error::NotWal(_)
                            | pepa_store::Error::CorruptLog { .. }
                    ) {
                        queue.send_permanent_failure(e.to_string());
                    } else {
                        queue.send_blocking(Input::StepFailed(StepFailure::Transient));
                    }
                }
            }
        });
    }

    fn take_over(&self, claim: pepa_lifecycle::Claim) {
        let (reply, answer) = oneshot::channel();
        let span = tracing::info_span!("take_over");
        if self
            .takeovers
            .send(TakeOver { claim, reply, span })
            .is_err()
        {
            self.reply(Input::StepFailed(StepFailure::Transient));
            return;
        }
        let queue = self.queue.clone();
        self.handle.spawn(async move {
            let answer = tokio::time::timeout(TAKEOVER_TIMEOUT, answer).await;
            let input = answer.ok().and_then(Result::ok).unwrap_or_else(|| {
                tracing::error!("the takeover did not answer in time");
                Input::StepFailed(StepFailure::Transient)
            });
            queue.send(Event::Input(input)).await;
        });
    }

    fn start_accepting(&mut self) {
        if self.accepting.is_some() {
            return;
        }
        let Some(Loaded {
            config,
            app,
            rooms,
            tls,
            listener,
        }) = &self.loaded
        else {
            return;
        };
        let _runtime = self.handle.enter();
        let gate = self
            .service
            .gate(app, Arc::clone(&tls.config), &self.clients);
        let task = accept(AcceptArgs {
            listener: Arc::clone(listener),
            clients: Arc::clone(&self.clients),
            simulation: self.simulation.clone(),
            inbox: self.inbox.clone(),
            rooms: Arc::clone(rooms) as Arc<dyn RoomSockets>,
            limits: config.clients,
            gate,
        });
        let sink = ChangeSink::new(
            Arc::clone(&self.clients) as Arc<dyn crate::threads::ChangeState>,
            self.simulation.clone(),
        );
        self.polling = self.service.poller(app).spawn(sink);
        self.accepting = Some(task);
        self.serve_metrics();
        self.measure_store();
    }

    fn notify_systemd(&self, notice: Notice) {
        let is_main_pid = notice == Notice::MainPid;
        let job = SystemdJob::Notify {
            socket: self.notify_socket.clone(),
            notice,
        };
        let failed = self
            .systemd
            .as_ref()
            .is_none_or(|systemd| systemd.send(job).is_err());
        if failed && is_main_pid {
            self.reply(Input::MainPidUnsent);
        }
    }

    fn stop_accepting(&mut self) {
        self.accepting.take();
        if let Some(task) = self.scrapes.take() {
            task.abort();
        }
        if let Some(task) = self.measuring.take() {
            task.abort();
        }
        if let Some(task) = self.polling.take() {
            task.abort();
        }
    }

    fn measure_store(&mut self) {
        let Some(Loaded { config, .. }) = &self.loaded else {
            return;
        };
        if self.measuring.is_some() {
            return;
        }
        let mut meter = StoreMeter::with_observer(
            config.store.clone(),
            Svc::TABLES,
            Arc::new(MeterAdapter(Arc::clone(&self.ports_observer))),
        );
        self.measuring = Some(self.handle.spawn(async move {
            let mut every = tokio::time::interval(STORE_MEASURED_EVERY);
            loop {
                every.tick().await;
                meter.measure().await;
                #[cfg(any(test, feature = "testing"))]
                crate::testing::STORE_MEASURED.record();
            }
        }));
    }

    fn serve_metrics(&mut self) {
        let Some(address) = self.loaded.as_ref().and_then(|l| l.config.metrics) else {
            return;
        };
        if self.scrapes.is_some() {
            return;
        }
        let metrics = self.metrics.clone();
        let observer = Arc::clone(&self.ports_observer);
        self.scrapes = Some(self.handle.spawn(async move {
            metrics.serve(bind_metrics(address, &*observer).await).await;
        }));
    }

    fn close_connections(&self, reason: pepa_lifecycle::CloseReason) {
        self.clients.close_all(reason);
        if let Some(loaded) = &self.loaded {
            loaded.rooms.close();
        }
        let clients = Arc::clone(&self.clients);
        let queue = self.queue.clone();
        self.handle.spawn(async move {
            clients.closed().await;
            queue.send(Event::Input(Input::ConnectionsClosed)).await;
        });
    }

    fn spawn_successor(&mut self, attempt: SuccessorAttempt) -> io::Result<Successor> {
        let listener = self
            .loaded
            .as_ref()
            .ok_or_else(|| io::Error::other("no configuration"))?
            .listener
            .try_clone()?;
        let (ours, theirs) = UnixStream::pair()?;
        let mut raw_args = std::env::args_os();
        let program = raw_args
            .next()
            .ok_or_else(|| io::Error::other("missing program path in argv"))?;
        let args: Vec<OsString> = raw_args.filter(|arg| arg != "--successor").collect();
        let mut command = Command::new(program);
        command.env_remove(TRACEPARENT);
        if let Some(traceparent) = pepa_telemetry::traceparent(&tracing::Span::current()) {
            command.env(TRACEPARENT, traceparent);
        }
        command
            .args(args)
            .arg("--successor")
            .env(
                PREDECESSOR_RULES_VERSION,
                format!(
                    "{}:{}:{}",
                    Svc::RULES_VERSION.get(),
                    std::process::id(),
                    pepa_runtime::peer::VERSION.get()
                ),
            )
            .env("LISTEN_FDS", "2")
            .env_remove("LISTEN_PID")
            .env_remove("LISTEN_FDNAMES")
            .fd_mappings(vec![
                FdMapping {
                    parent_fd: listener,
                    child_fd: 3,
                },
                FdMapping {
                    parent_fd: theirs.into(),
                    child_fd: 4,
                },
            ])
            .map_err(io::Error::other)?;
        let link = Link::open(ours, &self.handle, self.queue.clone(), move |event| {
            Event::Successor { attempt, event }
        })?;
        let process = Arc::new(Mutex::new(SuccessorProcess::Pending));
        let job = SystemdJob::SpawnSuccessor {
            command: Box::new(command),
            process: Arc::clone(&process),
        };
        if self
            .systemd
            .as_ref()
            .is_none_or(|systemd| systemd.send(job).is_err())
        {
            return Err(io::Error::other("the systemd thread is gone"));
        }
        Ok(Successor { link, process })
    }

    fn spawn_next_successor(&mut self) {
        self.successor = None;
        self.successor_attempt = self.successor_attempt.next();
        let attempt = self.successor_attempt;
        match self.spawn_successor(attempt) {
            Ok(successor) => self.successor = Some(successor),
            Err(e) => {
                tracing::error!(%e, "starting the successor");
                let queue = self.queue.clone();
                self.handle.spawn(async move {
                    let event = PeerEvent::Gone;
                    queue.send(Event::Successor { attempt, event }).await;
                });
            }
        }
    }

    fn kill_successor(&mut self) {
        let Some(successor) = self.successor.take() else {
            return;
        };
        let previous = {
            let mut guard = successor
                .process
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            std::mem::replace(&mut *guard, SuccessorProcess::Killed)
        };
        if let SuccessorProcess::Running(mut child) = previous {
            let _ = child.kill();
            self.handle.spawn_blocking(move || {
                let _ = child.wait();
            });
        }
    }

    fn send_predecessor(&self, message: FromSuccessor) {
        let Some(link) = &self.predecessor else {
            return;
        };
        if message == FromSuccessor::TookOver {
            let job = SystemdJob::SendPredecessor {
                link: link.sender(),
                message,
            };
            if let Some(systemd) = &self.systemd {
                let _ = systemd.send(job);
            }
        } else {
            link.send(message);
        }
    }

    fn stop_following(&mut self) {
        self.follow_session = self.follow_session.next();
        if let Some(task) = self.following.take() {
            task.abort();
        }
    }

    fn start_catch_up(&mut self) {
        self.stop_following();
        let session = self.follow_session;
        if self.simulation.send(Work::BeginFollow(session)).is_err() {
            self.reply(Input::FollowFailed(FollowError::ReplayFailed));
            return;
        }
        let simulation = self.simulation.clone();
        let queue = self.queue.clone();
        let span = tracing::info_span!("catch_up");
        self.following = Some(self.handle.spawn(async move {
            let (tx, rx) = oneshot::channel();
            if simulation
                .send(Work::CatchUpSnapshot {
                    session,
                    reply: tx,
                    span: span.clone(),
                })
                .is_err()
            {
                queue
                    .send(Event::Input(Input::FollowFailed(FollowError::ReplayFailed)))
                    .await;
                return;
            }
            let mut progress = match rx.await {
                Ok(Ok(progress)) => progress,
                Ok(Err(error)) => {
                    queue.send(Event::Input(Input::FollowFailed(error))).await;
                    return;
                }
                Err(_) => {
                    queue
                        .send(Event::Input(Input::FollowFailed(FollowError::ReplayFailed)))
                        .await;
                    return;
                }
            };
            while progress == CatchUpProgress::Behind {
                let (tx, rx) = oneshot::channel();
                if simulation
                    .send(Work::FollowBatch {
                        session,
                        reply: tx,
                        span: span.clone(),
                    })
                    .is_err()
                {
                    queue
                        .send(Event::Input(Input::FollowFailed(FollowError::ReplayFailed)))
                        .await;
                    return;
                }
                progress = match rx.await {
                    Ok(Ok(next)) => next,
                    Ok(Err(error)) => {
                        queue.send(Event::Input(Input::FollowFailed(error))).await;
                        return;
                    }
                    Err(_) => {
                        queue
                            .send(Event::Input(Input::FollowFailed(FollowError::ReplayFailed)))
                            .await;
                        return;
                    }
                };
            }
            queue.send(Event::Input(Input::CaughtUp)).await;
        }));
    }

    fn start_follow_log(&mut self) {
        self.stop_following();
        let session = self.follow_session;
        if self.simulation.send(Work::BeginFollow(session)).is_err() {
            return;
        }
        let simulation = self.simulation.clone();
        let span = tracing::debug_span!("follow_log");
        self.following = Some(self.handle.spawn(async move {
            loop {
                let (tx, rx) = oneshot::channel();
                if simulation
                    .send(Work::FollowAfterReady {
                        session,
                        reply: tx,
                        span: span.clone(),
                    })
                    .is_err()
                {
                    return;
                }
                match rx.await {
                    Ok(FollowAfterReadyOutcome::Behind) => {}
                    Ok(FollowAfterReadyOutcome::CaughtUp) => {
                        tokio::time::sleep(FOLLOW_POLL_INTERVAL).await;
                    }
                    Ok(FollowAfterReadyOutcome::Stopped) | Err(_) => return,
                }
            }
        }));
    }
}

impl<Svc: Service> Ports for RealPorts<Svc> {
    fn perform(&mut self, effect: Effect) {
        match effect {
            Effect::LoadConfig => {
                let _span = tracing::info_span!("load_config").entered();
                match self.load_config() {
                    Ok(settings) => self.reply(Input::ConfigLoaded(settings)),
                    Err(e) => {
                        tracing::error!(%e, "loading the configuration");
                        self.reply(Input::StepFailed(StepFailure::Transient));
                    }
                }
            }
            Effect::Prepare => self.prepare(),
            Effect::RestoreLatest => {
                self.stop_following();
                let span = tracing::info_span!("restore");
                self.work(
                    Work::Restore(None, span),
                    Input::StepFailed(StepFailure::Transient),
                );
            }
            Effect::RestoreSnapshot(at) => {
                self.stop_following();
                let span = tracing::info_span!("restore", at = at.get());
                self.work(
                    Work::Restore(Some(at), span),
                    Input::StepFailed(StepFailure::Transient),
                );
            }
            Effect::CatchUp => self.start_catch_up(),
            Effect::CheckFingerprint { seq, sha256 } => {
                let span = tracing::info_span!("check_fingerprint", seq = seq.get());
                self.work(
                    Work::CheckFingerprint {
                        session: self.follow_session,
                        seq,
                        sha256,
                        span,
                    },
                    Input::FollowFailed(FollowError::ReplayFailed),
                );
            }
            Effect::FollowLog => self.start_follow_log(),
            Effect::DropFollowed => {
                self.stop_following();
                let _ = self.simulation.send(Work::DropFollowed);
            }
            Effect::ReplayTo(to) => {
                self.stop_following();
                let span = tracing::info_span!("replay_to", to = to.get());
                self.work(
                    Work::ReplayTo(to, span),
                    Input::StepFailed(StepFailure::Transient),
                );
            }
            Effect::TakeOver(claim) => self.take_over(claim),
            Effect::StopSimulation => {
                let span = tracing::info_span!("drain");
                self.work(Work::Stop(span), Input::StepFailed(StepFailure::Transient));
            }
            Effect::StartSimulation { epoch, rooms } => {
                let work = match rooms {
                    Some(rooms) => Work::StartWithRooms { epoch, rooms },
                    None => Work::Start(epoch),
                };
                self.work(work, Input::StepFailed(StepFailure::Transient));
            }
            Effect::WriteSnapshot(epoch) => {
                let span = tracing::info_span!("snapshot", at = Empty, bytes = Empty);
                self.work(Work::Snapshot(epoch, span), Input::SnapshotFailed);
            }
            Effect::WriteFingerprint(epoch) => {
                let span = tracing::info_span!("snapshot", at = Empty, bytes = Empty);
                self.work(Work::Fingerprint(epoch, span), Input::SnapshotFailed);
            }
            Effect::SetIntake(intake) => self.clients.set_intake(intake),
            Effect::StartAccepting => self.start_accepting(),
            Effect::StopAccepting => self.stop_accepting(),
            Effect::NotifyClients(notice) => self.clients.broadcast(pepa_frames::notice(notice)),
            Effect::CloseConnections(reason) => self.close_connections(reason),
            Effect::SpawnSuccessor => self.spawn_next_successor(),
            Effect::KillSuccessor => self.kill_successor(),
            Effect::SendPredecessor(message) => self.send_predecessor(message),
            Effect::SendSuccessor(message) => {
                if let Some(successor) = &self.successor {
                    successor.link.send(message);
                }
            }
            Effect::Systemd(notify) => self.notify_systemd(systemd_notice(notify)),
            Effect::NotifyMainPid => self.notify_systemd(Notice::MainPid),
            Effect::StartTimer { id, after, .. } => {
                let queue = self.queue.clone();
                self.handle.spawn(async move {
                    tokio::time::sleep(after).await;
                    queue.send(Event::Input(Input::TimerFired(id))).await;
                });
            }
            Effect::Exit(_) => {}
        }
    }
}

fn prepared_for_predecessor(
    handover: HandoverBy,
    ours: RulesVersion,
    passed: Option<&str>,
    parent: u32,
) -> Input {
    if handover == HandoverBy::Snapshot {
        tracing::info!("waiting for a snapshot, as configured");
        return Input::Prepared;
    }
    let mut parts = passed.unwrap_or_default().split(':');
    let rules = parts
        .next()
        .and_then(|raw| raw.parse().ok())
        .map(RulesVersion::new);
    let pid = parts.next().and_then(|raw| raw.parse::<u32>().ok());
    let peer = parts
        .next()
        .and_then(|raw| raw.parse().ok())
        .map(pepa_runtime::peer::Version::new);
    if pid != Some(parent) || rules != Some(ours) {
        tracing::info!(
            predecessor = ?rules,
            ?ours,
            "rules differ or are unknown, so waiting for a snapshot"
        );
        return Input::Prepared;
    }
    let Some(peer) = peer.filter(|&v| v >= pepa_runtime::peer::MIN_FOLLOW_VERSION) else {
        tracing::info!(
            predecessor_peer = ?peer,
            needed = ?pepa_runtime::peer::MIN_FOLLOW_VERSION,
            "predecessor speaks an older peer protocol, so waiting for a snapshot"
        );
        return Input::Prepared;
    };
    tracing::info!(?peer, "catching up from the log");
    Input::PreparedToCatchUp
}

fn bind_shared(address: SocketAddr) -> io::Result<tokio::net::TcpListener> {
    let family = if address.is_ipv4() {
        AddressFamily::INET
    } else {
        AddressFamily::INET6
    };
    let socket = rustix::net::socket_with(
        family,
        SocketType::STREAM,
        SocketFlags::CLOEXEC | SocketFlags::NONBLOCK,
        None,
    )?;
    sockopt::set_socket_reuseaddr(&socket, true)?;
    sockopt::set_socket_reuseport(&socket, true)?;
    rustix::net::bind(&socket, &address)?;
    rustix::net::listen(
        &socket,
        i32::try_from(METRICS_BACKLOG.get()).unwrap_or(i32::MAX),
    )?;
    tokio::net::TcpListener::from_std(TcpListener::from(socket))
}

/// Binds `/metrics` with `SO_REUSEPORT`, retrying until available.
pub(crate) async fn bind_metrics<O: PortsObserver>(
    address: SocketAddr,
    observer: &O,
) -> tokio::net::TcpListener {
    let mut failed = false;
    loop {
        match bind_shared(address) {
            Ok(listener) => {
                if failed {
                    tracing::info!(%address, "serving metrics after all");
                } else {
                    tracing::info!(%address, "serving metrics");
                }
                return listener;
            }
            Err(e) => {
                if failed {
                    tracing::debug!(%e, %address, "serving metrics");
                } else {
                    tracing::error!(%e, %address, "serving metrics, trying again");
                }
                failed = true;
                observer.on_metrics_bind_failure();
                tokio::time::sleep(METRICS_BIND_RETRY).await;
            }
        }
    }
}

fn systemd_notice(notify: SystemdNotify) -> Notice {
    match notify {
        SystemdNotify::Ready => Notice::Ready,
        SystemdNotify::Reloading => Notice::Reloading,
        SystemdNotify::Stopping => Notice::Stopping,
    }
}

fn certificate_expires<O: PortsObserver>(tls: &pepa_tls::Served, observer: &O) {
    let at = tls.expires().duration_since(UNIX_EPOCH).unwrap_or_default();
    observer.on_certificate_expires(at);
}

#[cfg(test)]
mod tests;
