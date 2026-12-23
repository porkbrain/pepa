//! Minimal standalone [`Counter`] service binary, pushing per-caller totals
//! over a `WebSocket` from a store that outlives the process.
//!
//! ```sh
//! just example-counter init target/counter
//! just example-counter serve target/counter/counter.toml
//! just example-counter add target/counter/counter.toml 7 5
//! ```
//!
//! On `SIGHUP` the process spawns its own command line with `--successor` and
//! passes the listening socket; `systemd` 253+ runs it under:
//!
//! ```ini
//! Type=notify-reload
//! NotifyAccess=all
//! ExecStart=/path/to/counter serve /path/to/counter.toml
//! Restart=on-failure
//! RestartPreventExitStatus=65
//! ExecStop=/bin/sh -c 'kill -TERM $${MAINPID} 2>/dev/null || exit 0; exec tail --pid=$${MAINPID} -s 0.1 -f /dev/null'
//! ```

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::net::SocketAddr;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use hyper::header::{AUTHORIZATION, HeaderMap};
use pepa_example_counter::{
    Counter, CounterAnswer, CounterChange, CounterCommand, CounterDelta, CounterValue,
};
use pepa_frames::{ProtocolHash, Unauthorized};
use pepa_lifecycle::{Epoch, Mode, Timeouts};
use pepa_primitives::{CallerId, Timestamp, Token};
use pepa_runtime::{ConnectionLogged, Envelope, OutboxSeq, ProjectionArgs, Projections, Snapshot};
use pepa_server::{
    AuthError, AuthFailureKind, Authenticated, Authenticator, BuiltSimulation, ClientLimits,
    ClientsOf, CredentialRenewal, DefaultWelcome, Gate, HandoverBy, LoadedConfig, NoInbox, NoRooms,
    NoRoutes, OriginPolicy, Projected, ProjectionPartKey, RequestOnlyFrames, RulesVersion, RunArgs,
    Service, ServiceOnlyPush,
};
use pepa_store::{AppTables, Store, WalCheckpoints, WriteSnapshotArgs};
use pepa_telemetry::{BuildInfo, Log, Metrics, TelemetryConfig, Tracing};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio_rustls::rustls::ServerConfig;

use crate::conf::{DEFAULT_LISTEN, KEEP_LOG, PROTOCOL, SNAPSHOT_EVERY, USAGE, default_metrics};

mod client;
mod conf;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

fn main() -> ExitCode {
    pepa_primitives::abort_on_panic();
    // Printed by hand: returning the error would print its `Debug` form, which
    // for a configuration error holds the whole file.
    run_args(std::env::args().skip(1)).unwrap_or_else(|e| {
        eprintln!("error: {e}");
        ExitCode::FAILURE
    })
}

fn run_args(raw_args: impl IntoIterator<Item = String>) -> Result<ExitCode> {
    let args: Vec<String> = raw_args.into_iter().collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args[..] {
        ["init", dir] => {
            let config = init(Path::new(dir), DEFAULT_LISTEN)?;
            println!("wrote {}", config.display());
            Ok(ExitCode::SUCCESS)
        }
        ["serve", config] => serve(Path::new(config), Mode::ColdStart),
        ["serve", config, "--successor"] => serve(Path::new(config), Mode::Successor),
        ["add", config, caller, delta] => {
            let delta = CounterDelta::new(delta.parse()?);
            client::add(Path::new(config), caller.parse()?, delta)?;
            Ok(ExitCode::SUCCESS)
        }
        _ => Err(USAGE.into()),
    }
}

/// The configuration file `init` writes.
#[derive(Debug, Serialize, Deserialize)]
struct Config {
    listen: SocketAddr,
    store: PathBuf,
    certificate: PathBuf,
    key: PathBuf,
    #[serde(default)]
    telemetry: TelemetryConfig,
}

impl Config {
    fn read(path: &Path) -> io::Result<Self> {
        let named = |e: &dyn fmt::Display| io::Error::other(format!("{}: {e}", path.display()));
        let text = std::fs::read_to_string(path).map_err(|e| named(&e))?;
        toml::from_str(&text).map_err(|e| named(&e))
    }
}

/// Writes a self-signed certificate, the configuration and a store holding an
/// empty counter into `dir`, and returns the configuration's path.
/// Refuses a `dir` that already holds a store.
fn init(dir: &Path, listen: SocketAddr) -> Result<PathBuf> {
    std::fs::create_dir_all(dir)?;
    let dir = dir.canonicalize()?;
    let config = Config {
        listen,
        store: dir.join("counter.sqlite"),
        certificate: dir.join("cert.pem"),
        key: dir.join("key.pem"),
        telemetry: TelemetryConfig {
            metrics: Some(default_metrics(listen.ip())),
            ..TelemetryConfig::default()
        },
    };
    if config.store.exists() {
        return Err(format!("{} already exists", config.store.display()).into());
    }

    let certified = rcgen::generate_simple_self_signed([listen.ip().to_string()])?;
    std::fs::write(&config.certificate, certified.cert.pem())?;
    OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&config.key)?
        .write_all(certified.signing_key.serialize_pem().as_bytes())?;

    // A service only ever continues from a snapshot, so the first one is
    // written here, and a missing store is an error rather than a new start.
    let mut store = Store::open(&config.store, WalCheckpoints::Sqlite, AppTables::NONE)?;
    let Snapshot { at, data } = Envelope::new(Counter::default()).snapshot();
    store.write_snapshot(WriteSnapshotArgs {
        epoch: Epoch::ZERO,
        at,
        data: &data,
        taken_at: Timestamp::MIN,
        keep_log_from: Timestamp::MIN,
    })?;

    let path = dir.join("counter.toml");
    std::fs::write(&path, toml::to_string(&config)?)?;
    Ok(path)
}

/// Believes a client's `Authorization: Bearer <caller>`.
/// A real service verifies a signature or a session here.
#[derive(Debug)]
struct TrustingAuthenticator;

const fn refused(unauthorized: Unauthorized, metric_label: &'static str) -> AuthError {
    AuthError {
        unauthorized,
        metric_label,
        kind: AuthFailureKind::Recoverable,
    }
}

impl Authenticator for TrustingAuthenticator {
    fn tokens(&self, headers: &HeaderMap) -> Vec<Token> {
        headers
            .get(AUTHORIZATION)
            .and_then(|header| header.to_str().ok()?.strip_prefix("Bearer "))
            .map(|token| Token::new(token.to_owned()))
            .into_iter()
            .collect()
    }

    fn missing_credentials(&self) -> AuthError {
        refused(Unauthorized::NoCredentials, "no_credentials")
    }

    fn expired_credentials(&self) -> AuthError {
        refused(Unauthorized::Expired, "expired")
    }

    fn verify(
        &self,
        token: &Token,
        _now: Timestamp,
    ) -> std::result::Result<Authenticated, AuthError> {
        let caller = token.as_str().parse();
        Ok(Authenticated {
            caller: caller.map_err(|_| refused(Unauthorized::Malformed, "malformed"))?,
            changes: None,
            expires: None,
            renewal: CredentialRenewal::Current,
        })
    }
}

/// The parts a caller's view is pushed in, each replacing the last of its kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ViewPart {
    Total,
}

impl ProjectionPartKey for ViewPart {
    type Kind = Self;

    fn kind(self) -> Self {
        self
    }

    fn label(kind: Self) -> &'static str {
        match kind {
            Self::Total => "total",
        }
    }
}

/// Pushes each connected caller their total when their outbox opens or their
/// value changes.
#[derive(Debug)]
struct Totals {
    clients: Arc<ClientsOf<CounterService>>,
    pushed: BTreeMap<CallerId, (OutboxSeq, CounterValue)>,
    next_due: Option<Timestamp>,
}

impl Totals {
    fn new(clients: Arc<ClientsOf<CounterService>>) -> Self {
        Self {
            clients,
            pushed: BTreeMap::new(),
            next_due: None,
        }
    }

    fn push(&mut self, args: &mut ProjectionArgs<'_, Counter>) {
        let counter = args.state.settled(args.now).app();
        self.next_due = counter.next_due();
        self.pushed
            .retain(|caller, &mut (seq, _)| args.online.get(caller) == Some(&seq));
        let mut totals = Vec::new();
        let mut primed = Vec::new();
        for (&caller, &seq) in args.online {
            let value = counter.value(caller);
            match self.pushed.get(&caller) {
                Some(&(last_seq, last_value)) if last_seq == seq && last_value == value => {}
                Some(&(last_seq, _)) if last_seq == seq => {
                    self.pushed.insert(caller, (seq, value));
                    let text = json!({ "total": value }).to_string();
                    totals.push(Projected::from_text(caller, ViewPart::Total, text.into()));
                }
                _ => {
                    self.pushed.insert(caller, (seq, value));
                    let text = json!({ "total": value }).to_string();
                    totals.push(Projected::from_text(caller, ViewPart::Total, text.into()));
                    primed.push(caller);
                }
            }
        }
        self.clients.push_for_online(args.online, totals, primed);
    }
}

impl Projections<Counter> for Totals {
    fn next_due(&self) -> Option<Timestamp> {
        self.next_due
    }

    fn restored(&mut self, mut args: ProjectionArgs<'_, Counter>) {
        self.pushed.clear();
        self.push(&mut args);
    }

    fn started(&mut self, mut args: ProjectionArgs<'_, Counter>) {
        self.push(&mut args);
    }

    fn stopped(&mut self) {
        self.pushed.clear();
        self.next_due = None;
    }

    fn caller_left(&mut self, caller: CallerId, _now: Timestamp) {
        self.pushed.remove(&caller);
    }

    fn push_changed(&mut self, mut args: ProjectionArgs<'_, Counter>) {
        self.push(&mut args);
    }

    fn push_connections(
        &mut self,
        mut args: ProjectionArgs<'_, Counter>,
        _logged: ConnectionLogged,
    ) {
        self.push(&mut args);
    }

    fn push_due(&mut self, mut args: ProjectionArgs<'_, Counter>) {
        self.push(&mut args);
    }
}

/// [`Counter`] as [`pepa_server::run`] serves it, configured by the file at `config`.
#[derive(Debug)]
struct CounterService {
    config: PathBuf,
}

impl Service for CounterService {
    type App = Counter;
    type Command = CounterCommand;
    type Answer = CounterAnswer;
    type Change = CounterChange;
    type ChangeNote = ();

    type ProjectionPart = ViewPart;
    type Projections = Totals;
    type Frames = RequestOnlyFrames<CounterCommand, CounterAnswer>;
    type Loaded = ();

    type SharedPush = ServiceOnlyPush;
    type Standing = ();
    type Inbox = NoInbox;
    type Poller = ();
    type Rooms = NoRooms;
    type ClientsObserver = ();
    type SimulationObserver = ();
    type PortsObserver = ();
    type LifecycleObserver = ();

    const TABLES: AppTables = AppTables::NONE;
    const RULES_VERSION: RulesVersion = RulesVersion::new(1);

    fn clients_observer(&self) {}
    fn simulation_observer(&self) {}
    fn ports_observer(&self) {}
    fn lifecycle_observer(&self) {}

    fn load_config(&self) -> io::Result<(LoadedConfig, ())> {
        let config = Config::read(&self.config)?;
        let loaded = LoadedConfig {
            store: config.store,
            wal_checkpoints: WalCheckpoints::Sqlite,
            tls: pepa_tls::Tls {
                certificate: config.certificate,
                key: config.key,
            },
            listen: config.listen,
            snapshot_every: SNAPSHOT_EVERY,
            keep_log: KEEP_LOG,
            handover: HandoverBy::Log,
            follow_timeout: Timeouts::default().following,
            clients: ClientLimits::default(),
            metrics: config.telemetry.metrics,
        };
        Ok((loaded, ()))
    }

    fn build_simulation(
        &self,
        _loaded: &(),
        clients: &Arc<ClientsOf<Self>>,
    ) -> BuiltSimulation<Self> {
        BuiltSimulation {
            initial_app: Counter::default(),
            projections: Totals::new(Arc::clone(clients)),
            standing: (),
            inbox: NoInbox,
        }
    }

    fn gate(
        &self,
        _loaded: &(),
        tls: Arc<ServerConfig>,
        _clients: &Arc<ClientsOf<Self>>,
    ) -> Gate<Self::Frames> {
        Gate {
            tls,
            protocol_hash: ProtocolHash::new(PROTOCOL),
            authenticator: Arc::new(TrustingAuthenticator),
            welcome: Arc::new(DefaultWelcome),
            frames: Arc::new(RequestOnlyFrames::new()),
            routes: Arc::new(NoRoutes),
            surface: Arc::new(()),
            origin: OriginPolicy::SameOrigin,
            join_wait: None,
        }
    }

    fn poller(&self, _loaded: &()) {}

    fn rooms(&self, _loaded: &()) -> Arc<NoRooms> {
        Arc::new(NoRooms)
    }
}

/// Serves until a signal ends the process or a successor takes over.
fn serve(config: &Path, mode: Mode) -> Result<ExitCode> {
    let telemetry = Config::read(config)?.telemetry;
    let log = Log::start(
        &telemetry,
        Tracing {
            service: "counter",
            always: pepa_server::ALWAYS_TRACED,
            crates: &["counter", "pepa_example_counter"],
        },
    );
    let build = BuildInfo {
        binary: "counter",
        labels: &[],
    };
    let ended = pepa_server::run(RunArgs {
        service: CounterService {
            config: config.to_owned(),
        },
        mode,
        timeouts: Timeouts::default(),
        metrics: Metrics::install(&build, &[]),
    });
    log.finish();
    ended
}

#[cfg(test)]
mod tests {
    use hyper::header::HeaderValue;
    use pepa_primitives::{IdempotencyKey, Limit};
    use pepa_runtime::{Live, Submission};
    use pepa_server::Clients;

    use super::*;

    #[test]
    fn init_writes_a_readable_config_and_refuses_an_existing_store() {
        let dir = tempfile::tempdir().expect("scratch dir");
        let path = init(dir.path(), DEFAULT_LISTEN).expect("initialized");
        let config = Config::read(&path).expect("read config");
        assert_eq!(config.listen, DEFAULT_LISTEN);
        assert_eq!(
            config.telemetry.metrics,
            Some(default_metrics(DEFAULT_LISTEN.ip()))
        );

        let duplicate = init(dir.path(), DEFAULT_LISTEN).expect_err("existing store refused");
        assert!(duplicate.to_string().contains("already exists"));

        let missing = Config::read(&dir.path().join("missing.toml")).expect_err("missing config");
        assert!(missing.to_string().contains("missing.toml"));
    }

    #[test]
    fn invalid_cli_arguments_and_tokens_report_errors() {
        let bad = run_args(["unknown".to_owned()]).expect_err("bad usage");
        assert_eq!(bad.to_string(), USAGE);

        let mut headers = HeaderMap::new();
        assert_eq!(TrustingAuthenticator.tokens(&headers), [] as [Token; 0]);
        headers.insert(AUTHORIZATION, HeaderValue::from_static("Bearer 42"));
        let tokens = TrustingAuthenticator.tokens(&headers);
        assert_eq!(tokens.len(), 1);
        let auth = TrustingAuthenticator
            .verify(&tokens[0], Timestamp::MIN)
            .expect("valid caller id");
        assert_eq!(auth.caller, CallerId::from(42));

        let bad_token = Token::new("not-a-number".to_owned());
        let err = TrustingAuthenticator
            .verify(&bad_token, Timestamp::MIN)
            .expect_err("malformed caller id");
        assert_eq!(err.unauthorized, Unauthorized::Malformed);
        assert_eq!(
            TrustingAuthenticator.missing_credentials().unauthorized,
            Unauthorized::NoCredentials
        );
        assert_eq!(
            TrustingAuthenticator.expired_credentials().unauthorized,
            Unauthorized::Expired
        );
    }

    #[test]
    fn totals_skips_unchanged_callers_and_reprimes_reconnected_outboxes() {
        let clients: Arc<ClientsOf<CounterService>> = Arc::new(Clients::new());
        let c1 = CallerId::from(1);
        let c2 = CallerId::from(2);
        let mut sub1 = clients.register(c1, Limit::new(4)).expect("c1");
        let mut sub2 = clients.register(c2, Limit::new(4)).expect("c2");

        let mut live = Live::new(Counter::default());
        let mut totals = Totals::new(Arc::clone(&clients));
        let online = clients.online_outboxes();
        totals.started(ProjectionArgs {
            now: Timestamp::MIN,
            state: &mut live,
            online: &online,
        });
        assert_eq!(sub1.pushes.drain_ready().expect("c1 initial").len(), 1);
        assert_eq!(sub2.pushes.drain_ready().expect("c2 initial").len(), 1);

        // Mutate only c1; c2 must receive no duplicate push.
        let _ = live.apply_batch(
            Timestamp::MIN,
            &[Submission {
                caller: c1,
                key: IdempotencyKey::v7(Timestamp::MIN, [1; 10]),
                command: CounterCommand::Add(CounterDelta::new(5)),
            }],
        );
        totals.push_changed(ProjectionArgs {
            now: Timestamp::MIN,
            state: &mut live,
            online: &online,
        });
        assert_eq!(sub1.pushes.drain_ready().expect("c1 updated").len(), 1);
        assert!(sub2.pushes.drain_ready().expect("c2 quiet").is_empty());

        // Disconnect and reconnect c2 under a new OutboxSeq: must re-prime.
        drop(sub2);
        totals.caller_left(c2, Timestamp::MIN);
        let mut sub2_again = clients.register(c2, Limit::new(4)).expect("c2 again");
        let online_again = clients.online_outboxes();
        totals.push_connections(
            ProjectionArgs {
                now: Timestamp::MIN,
                state: &mut live,
                online: &online_again,
            },
            ConnectionLogged::No,
        );
        assert!(
            sub1.pushes
                .drain_ready()
                .expect("c1 still quiet")
                .is_empty()
        );
        assert_eq!(
            sub2_again.pushes.drain_ready().expect("c2 reprimed").len(),
            1
        );
    }
}
