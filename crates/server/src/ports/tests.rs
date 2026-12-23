use std::os::unix::net::UnixDatagram;
use std::sync::atomic::{AtomicUsize, Ordering};

use hyper::header::HeaderMap;
use pepa_example_counter::{Counter, CounterAnswer, CounterChange, CounterCommand};
use pepa_frames::{ProtocolHash, Unauthorized};
use pepa_primitives::sqlite::WalCheckpoints;
use pepa_primitives::{CallerId, Timestamp, Token};
use pepa_runtime::{ConnectionLogged, ProjectionArgs};
use pepa_test_signals::{HeldClock, Times, until};

use super::*;
use crate::clients::{
    AuthError, AuthFailureKind, Authenticated, Authenticator, CredentialRenewal, DefaultWelcome,
    NoRoutes, OriginPolicy, RequestOnlyFrames,
};
use crate::inbox_slot::NoInbox;
use crate::pushes::{ProjectionPartKey, ServiceOnlyPush};
use crate::rooms::NoRooms;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct DummyPart;

impl ProjectionPartKey for DummyPart {
    type Kind = Self;

    fn kind(self) -> Self::Kind {
        self
    }

    fn label(_: Self::Kind) -> &'static str {
        "dummy"
    }
}

#[derive(Debug)]
struct NoopProjections;

impl Projections<Counter> for NoopProjections {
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

#[derive(Debug)]
struct DummyAuth;

impl Authenticator for DummyAuth {
    fn tokens(&self, _headers: &HeaderMap) -> Vec<Token> {
        Vec::new()
    }

    fn missing_credentials(&self) -> AuthError {
        AuthError {
            unauthorized: Unauthorized::NoCredentials,
            metric_label: "no_credentials",
            kind: AuthFailureKind::Recoverable,
        }
    }

    fn expired_credentials(&self) -> AuthError {
        AuthError {
            unauthorized: Unauthorized::Expired,
            metric_label: "unauthorized",
            kind: AuthFailureKind::Recoverable,
        }
    }

    fn verify(&self, _token: &Token, _now: Timestamp) -> Result<Authenticated, AuthError> {
        Ok(Authenticated {
            caller: CallerId::from(1),
            expires: None,
            changes: None,
            renewal: CredentialRenewal::Current,
        })
    }
}

const SNAPSHOT_EVERY: Duration = Duration::from_secs(60);
/// Not the lifecycle's default, which a lost setting would leave.
const FOLLOW_TIMEOUT: Duration = Duration::from_secs(7);

#[derive(Debug)]
struct TestService {
    store: PathBuf,
    tls: pepa_tls::Tls,
}

impl Service for TestService {
    type App = Counter;
    type Command = CounterCommand;
    type Answer = CounterAnswer;
    type Change = CounterChange;
    type ChangeNote = ();
    type SharedPush = ServiceOnlyPush;
    type ProjectionPart = DummyPart;
    type Frames = RequestOnlyFrames<CounterCommand, CounterAnswer>;
    type Projections = NoopProjections;
    type Standing = ();
    type Inbox = NoInbox;
    type Poller = ();
    type Rooms = NoRooms;
    type ClientsObserver = ();
    type SimulationObserver = ();
    type PortsObserver = ();
    type LifecycleObserver = ();
    type Loaded = ();

    const TABLES: AppTables = AppTables::NONE;
    const RULES_VERSION: RulesVersion = RulesVersion::new(3);

    fn clients_observer(&self) -> Self::ClientsObserver {}
    fn simulation_observer(&self) -> Self::SimulationObserver {}
    fn ports_observer(&self) -> Self::PortsObserver {}
    fn lifecycle_observer(&self) -> Self::LifecycleObserver {}

    fn load_config(&self) -> io::Result<(LoadedConfig, ())> {
        Ok((
            LoadedConfig {
                store: self.store.clone(),
                wal_checkpoints: WalCheckpoints::Sqlite,
                tls: self.tls.clone(),
                listen: SocketAddr::from(([127, 0, 0, 1], 0)),
                snapshot_every: SNAPSHOT_EVERY,
                keep_log: Duration::from_secs(3600),
                handover: HandoverBy::Log,
                follow_timeout: FOLLOW_TIMEOUT,
                clients: ClientLimits::default(),
                metrics: None,
            },
            (),
        ))
    }

    fn build_simulation(&self, (): &(), _clients: &Arc<ClientsOf<Self>>) -> BuiltSimulation<Self> {
        BuiltSimulation {
            initial_app: Counter::default(),
            projections: NoopProjections,
            standing: (),
            inbox: NoInbox,
        }
    }

    fn gate(
        &self,
        (): &(),
        tls: Arc<ServerConfig>,
        _clients: &Arc<ClientsOf<Self>>,
    ) -> Gate<Self::Frames> {
        Gate {
            tls,
            protocol_hash: ProtocolHash::new("0000000000000000"),
            authenticator: Arc::new(DummyAuth),
            welcome: Arc::new(DefaultWelcome),
            frames: Arc::new(RequestOnlyFrames::new()),
            routes: Arc::new(NoRoutes),
            surface: Arc::new(()),
            origin: OriginPolicy::AllowForeign,
            join_wait: None,
        }
    }

    fn poller(&self, (): &()) -> Self::Poller {}

    fn rooms(&self, (): &()) -> Arc<Self::Rooms> {
        Arc::new(NoRooms)
    }
}

fn test_service(dir: &std::path::Path) -> Arc<TestService> {
    let certified =
        rcgen::generate_simple_self_signed(["127.0.0.1".to_owned()]).expect("a certificate");
    let certificate = dir.join("cert.pem");
    let key = dir.join("key.pem");
    std::fs::write(&certificate, certified.cert.pem()).expect("writing the certificate");
    std::fs::write(&key, certified.signing_key.serialize_pem()).expect("writing the key");
    Arc::new(TestService {
        store: dir.join("service.sqlite"),
        tls: pepa_tls::Tls { certificate, key },
    })
}

fn test_ports(
    mode: Mode,
    service: Arc<TestService>,
) -> (RealPorts<TestService>, tokio::sync::mpsc::Receiver<Event>) {
    let (events, received) = tokio::sync::mpsc::channel(16);
    let ports = RealPorts::new(RealPortsArgs {
        service,
        mode,
        handle: Handle::current(),
        queue: Queue(events),
        metrics: Metrics::install(
            &pepa_telemetry::BuildInfo {
                binary: "test",
                labels: &[],
            },
            &[],
        ),
        renewed: tokio::signal::unix::signal(tokio::signal::unix::SignalKind::user_defined1())
            .expect("a signal"),
    });
    (ports, received)
}

#[derive(Debug, Default)]
struct CountingPortsObserver(AtomicUsize);

impl PortsObserver for CountingPortsObserver {
    fn on_metrics_bind_failure(&self) {
        self.0.fetch_add(1, Ordering::Relaxed);
        pepa_test_signals::wake_waiting_tests();
    }
}

#[tokio::test(start_paused = true)]
async fn metrics_whose_address_is_taken_are_served_once_it_is_free() {
    let observer = Arc::new(CountingPortsObserver::default());
    let taken = TcpListener::bind("127.0.0.1:0").expect("binding");
    let address = taken.local_addr().expect("an address");
    let obs = Arc::clone(&observer);
    let binding = tokio::spawn(async move { bind_metrics(address, &*obs).await });
    until("failed to bind", || observer.0.load(Ordering::Relaxed) > 0).await;
    drop(taken);
    let listener = binding.await.expect("bound");
    assert_eq!(listener.local_addr().expect("an address"), address);
}

#[tokio::test(start_paused = true)]
async fn a_service_that_resumes_measures_its_store_again() {
    let _clock = HeldClock::hold();
    let dir = tempfile::tempdir().expect("a directory");
    let (mut ports, _received) = test_ports(Mode::ColdStart, test_service(dir.path()));
    let measured = crate::testing::STORE_MEASURED.mark();
    ports.perform(Effect::LoadConfig);
    ports.perform(Effect::StartAccepting);
    measured.passed(Times(1), "the store measured").await;
    ports.perform(Effect::StopAccepting);
    let measured = crate::testing::STORE_MEASURED.mark();
    ports.perform(Effect::StartAccepting);
    measured.passed(Times(1), "the store measured again").await;
}

/// Points `ports` at a new notification socket and returns systemd's end.
fn fake_systemd(ports: &mut RealPorts<TestService>) -> UnixDatagram {
    use std::os::linux::net::SocketAddrExt;
    use std::os::unix::net::SocketAddr;

    // Each test runs in a process of its own, so the name is free.
    let name = format!("server-ports-notify-{}", std::process::id());
    let address = SocketAddr::from_abstract_name(name.as_bytes()).expect("address");
    let systemd = UnixDatagram::bind_addr(&address).expect("bind");
    ports.set_notify_socket(NotifySocket::new(format!("@{name}")));
    systemd
}

fn recv_with_barrier(systemd: &UnixDatagram) -> (String, Vec<std::os::fd::OwnedFd>) {
    use rustix::net::{RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, recvmsg};
    use std::io::IoSliceMut;
    use std::mem::MaybeUninit;

    let mut buffer = [0; 256];
    let n = systemd.recv(&mut buffer).expect("notification");
    let message = String::from_utf8(buffer[..n].to_vec()).expect("utf-8");
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = RecvAncillaryBuffer::new(&mut space);
    let got = recvmsg(
        systemd,
        &mut [IoSliceMut::new(&mut buffer)],
        &mut control,
        RecvFlags::empty(),
    )
    .expect("barrier");
    assert_eq!(&buffer[..got.bytes], b"BARRIER=1");
    let fds = control
        .drain()
        .flat_map(|cmsg| match cmsg {
            RecvAncillaryMessage::ScmRights(fds) => fds.collect(),
            _ => Vec::new(),
        })
        .collect();
    (message, fds)
}

fn systemd_thread_sleeps() -> bool {
    std::fs::read_dir("/proc/self/task")
        .expect("this process's threads")
        .any(|thread| {
            let stat = thread.expect("a thread").path().join("stat");
            std::fs::read_to_string(stat).is_ok_and(|stat| stat.contains("(systemd) S "))
        })
}

#[tokio::test]
async fn systemd_notifications_run_off_the_driver_thread_while_waiting_for_the_barrier() {
    use pepa_lifecycle::Intake;

    let dir = tempfile::tempdir().expect("a directory");
    let (mut ports, mut received) = test_ports(Mode::Successor, test_service(dir.path()));
    let systemd = fake_systemd(&mut ports);

    ports.perform(Effect::NotifyMainPid);
    ports.perform(Effect::SetIntake(Intake::Accept));

    let (message, barrier_fds) = tokio::task::spawn_blocking(move || recv_with_barrier(&systemd))
        .await
        .expect("received");

    assert_eq!(message, format!("MAINPID={}", std::process::id()));
    assert_eq!(barrier_fds.len(), 1);
    // Having sent the barrier, the thread sleeps only to wait for it to close or
    // for its next job, by when it would have queued the input.
    while !systemd_thread_sleeps() {
        tokio::task::yield_now().await;
    }
    tokio::task::yield_now().await;
    assert!(received.try_recv().is_err());
    drop(barrier_fds);
    assert!(matches!(
        received.recv().await,
        Some(Event::Input(Input::MainPidSent))
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn systemd_orders_ready_before_took_over_and_flushes_both_before_drop_finishes() {
    use std::io::Read;

    let dir = tempfile::tempdir().expect("a directory");
    let (mut ports, _received) = test_ports(Mode::Successor, test_service(dir.path()));
    let (ours, mut predecessor) = UnixStream::pair().expect("peer pair");
    ports.predecessor = Some(
        Link::open(ours, &Handle::current(), ports.queue.clone(), |event| {
            Event::Input(Input::Predecessor(event))
        })
        .expect("open link"),
    );

    let systemd = fake_systemd(&mut ports);

    ports.perform(Effect::Systemd(SystemdNotify::Ready));
    ports.perform(Effect::SendPredecessor(FromSuccessor::TookOver));

    let (systemd, ready_fds) = tokio::task::spawn_blocking(move || {
        let (message, fds) = recv_with_barrier(&systemd);
        assert_eq!(message, "READY=1");
        (systemd, fds)
    })
    .await
    .expect("ready received");

    let (mut predecessor, mut decoder) = tokio::task::spawn_blocking(move || {
        let mut decoder = pepa_runtime::peer::Decoder::<FromSuccessor>::default();
        let mut hello = vec![0; pepa_runtime::peer::hello().len()];
        predecessor.read_exact(&mut hello).expect("peer hello");
        let got = decoder.receive(&hello);
        assert!(got.messages.is_empty() && got.error.is_none());
        predecessor.set_nonblocking(true).expect("nonblocking");
        let mut buffer = [0; 256];
        match predecessor.read(&mut buffer) {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
            other => panic!("unexpected bytes before READY=1 barrier closed: {other:?}"),
        }
        predecessor.set_nonblocking(false).expect("blocking");
        (predecessor, decoder)
    })
    .await
    .expect("hello barrier");

    let observer = std::thread::spawn(move || {
        drop(ready_fds);
        let (message, fds) = recv_with_barrier(&systemd);
        assert_eq!(message, "STOPPING=1");
        drop(fds);
    });
    ports.perform(Effect::Systemd(SystemdNotify::Stopping));
    tokio::task::block_in_place(|| drop(ports));
    observer.join().expect("stopping flushed before drop");

    let took_over = tokio::task::spawn_blocking(move || {
        let mut buffer = [0; 256];
        loop {
            let n = predecessor.read(&mut buffer).expect("read peer");
            assert!(n > 0);
            let got = decoder.receive(&buffer[..n]);
            if let Some(message) = got.messages.into_iter().next() {
                return message;
            }
        }
    })
    .await
    .expect("took over");
    assert_eq!(took_over, FromSuccessor::TookOver);
}

#[tokio::test]
async fn kill_successor_drops_its_link_without_reporting_it_gone() {
    use rustix::event::{PollFd, PollFlags, poll};

    let dir = tempfile::tempdir().expect("a directory");
    let (mut ports, mut received) = test_ports(Mode::ColdStart, test_service(dir.path()));
    let (ours, theirs) = UnixStream::pair().expect("peer pair");
    let attempt = ports.successor_attempt();
    let link = Link::open(
        ours,
        &Handle::current(),
        ports.queue.clone(),
        move |event| Event::Successor { attempt, event },
    )
    .expect("open link");
    ports.successor = Some(Successor {
        link,
        process: Arc::new(Mutex::new(SuccessorProcess::Pending)),
    });

    ports.perform(Effect::KillSuccessor);
    assert!(ports.successor.is_none());

    let eof = tokio::task::spawn_blocking(move || {
        // A hangup needs both halves closed, so the whole link is gone and
        // can report nothing later; a link that only stopped writing isn't.
        let mut fds = [PollFd::new(&theirs, PollFlags::empty())];
        while !fds[0].revents().contains(PollFlags::HUP) {
            match poll(&mut fds, None) {
                Ok(_) | Err(rustix::io::Errno::INTR) => {}
                Err(e) => panic!("poll peer: {e}"),
            }
        }
    });
    eof.await.expect("peer socket closed");
    assert!(received.try_recv().is_err());
}

#[tokio::test]
async fn load_config_hands_the_lifecycle_the_configured_snapshot_and_follow_timings() {
    let dir = tempfile::tempdir().expect("a directory");
    let (mut ports, mut received) = test_ports(Mode::ColdStart, test_service(dir.path()));

    ports.perform(Effect::LoadConfig);
    let Some(Event::Input(Input::ConfigLoaded(settings))) = received.recv().await else {
        panic!("the configuration didn't load");
    };
    assert_eq!(
        settings,
        Settings {
            snapshot_every: SNAPSHOT_EVERY,
            follow_timeout: Some(FOLLOW_TIMEOUT),
        }
    );
}

#[tokio::test]
async fn prepare_fails_without_creating_a_missing_store() {
    let dir = tempfile::tempdir().expect("a directory");
    let (mut ports, mut received) = test_ports(Mode::ColdStart, test_service(dir.path()));

    ports.perform(Effect::LoadConfig);
    assert!(matches!(
        received.recv().await,
        Some(Event::Input(Input::ConfigLoaded(_)))
    ));

    ports.perform(Effect::Prepare);
    assert!(matches!(
        received.recv().await,
        Some(Event::Input(Input::StepFailed(StepFailure::Transient)))
    ));
    assert!(
        !dir.path().join("service.sqlite").exists(),
        "failed Prepare must not create a store before takeover"
    );
}

#[derive(Clone, Default)]
struct CapturedLog(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for CapturedLog {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn load_config_without_passed_socket_binds_and_logs_the_listener_address() {
    let dir = tempfile::tempdir().expect("a directory");
    let (mut ports, mut received) = test_ports(Mode::ColdStart, test_service(dir.path()));

    let captured = CapturedLog::default();
    let writer = captured.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        ports.perform(Effect::LoadConfig);
    });

    assert!(matches!(
        received.recv().await,
        Some(Event::Input(Input::ConfigLoaded(_)))
    ));
    let fd = ports
        .bound_listener()
        .expect("loaded")
        .expect("clone listener fd");
    let bound = TcpListener::from(fd).local_addr().expect("bound address");
    assert_ne!(bound.port(), 0);

    let text = String::from_utf8(
        captured
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone(),
    )
    .expect("utf-8 log");
    let expected_field = format!("address={bound}");
    assert!(
        text.lines()
            .any(|line| line.contains("bound the listener") && line.contains(&expected_field)),
        "expected bound listener log with {expected_field}, got:\n{text}"
    );
}

#[test]
fn a_successor_catches_up_only_from_its_parent_with_its_rules_and_a_peer_version_it_can_follow() {
    const PARENT: u32 = 41;
    let rules = RulesVersion::new(9);
    let passed = |rules: u32, peer: u32| format!("{rules}:{PARENT}:{peer}");
    let current = passed(9, pepa_runtime::peer::VERSION.get());
    let oldest_followed = passed(9, pepa_runtime::peer::MIN_FOLLOW_VERSION.get());
    let newer = passed(9, pepa_runtime::peer::VERSION.get() + 1);
    let too_old = passed(9, pepa_runtime::peer::MIN_FOLLOW_VERSION.get() - 1);
    let other_rules = passed(10, pepa_runtime::peer::VERSION.get());
    let without_version = format!("9:{PARENT}");
    let (log, snapshot) = (HandoverBy::Log, HandoverBy::Snapshot);
    for (handover, passed, parent, expected) in [
        (log, Some(&*current), PARENT, Input::PreparedToCatchUp),
        (
            log,
            Some(&*oldest_followed),
            PARENT,
            Input::PreparedToCatchUp,
        ),
        (log, Some(&*newer), PARENT, Input::PreparedToCatchUp),
        (log, Some(&*without_version), PARENT, Input::Prepared),
        (log, Some(&*too_old), PARENT, Input::Prepared),
        (snapshot, Some(&*current), PARENT, Input::Prepared),
        (log, Some(&*other_rules), PARENT, Input::Prepared),
        (log, None, PARENT, Input::Prepared),
        (log, Some("garbage"), PARENT, Input::Prepared),
        (log, Some(&*current), PARENT + 1, Input::Prepared),
    ] {
        assert_eq!(
            prepared_for_predecessor(handover, rules, passed, parent),
            expected,
            "{handover:?} {passed:?} from parent {parent}"
        );
    }
}
