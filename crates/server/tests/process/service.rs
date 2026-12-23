//! [`pepa_server::Service`] implementations for `pepa_example_counter::Counter` (both with
//! [`ServedAdditions`] inbox + HTTP route + outside-change poller, and without
//! an inbox via [`pepa_server::NoInbox`]).

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use hyper::body::Incoming as HyperIncoming;
use hyper::header::{ALLOW, CONTENT_TYPE, COOKIE, HeaderMap, HeaderValue};
use hyper::{Method, Request, Response, StatusCode};
use pepa_example_counter::{
    ADDITIONS_INBOX, Addition, AdditionsInbox, Counter, CounterAnswer, CounterChange,
    CounterCommand, CounterFact, CounterValue, TABLES, decode_fact,
};
use pepa_frames::{ProtocolHash, ReqId, Request as FrameRequest, Unauthorized};
use pepa_lifecycle::{FallbackReason, Handover, Mode, Timeouts};
use pepa_primitives::sqlite::WalCheckpoints;
use pepa_primitives::{CallerId, Limit, Timestamp, Token};
use pepa_runtime::{
    ChangeEntry, ConnectionLogged, Folded, Inbox, InboxWriteError, Live, ProjectionArgs,
    Projections,
};
use pepa_server::{
    AuthError, AuthFailureKind, Authenticated, Authenticator, BuiltSimulation, ChangePoller,
    ChangeSink, ClientFrames, ClientLimits, ClientsOf, CredentialRenewal, DecodedFrame,
    DefaultWelcome, FrameDecodeError, Gate, HandoffOwned, HandoverBy, HttpRoutes, ItemCount,
    LifecycleObserver, LoadedConfig, Marked, NoInbox, NoRooms, NoRoutes, NotRead, OriginPolicy,
    PendingMarks, Projected, ProjectionPartKey, PushChanged, PushConnected, Readers,
    RequestOnlyFrames, ResponseBody, RouteFuture, RulesVersion, RunArgs, ServedInbox,
    ServedInboxWiring, Service, ServiceOnlyPush, ShowArgs, ShowError, Shown, StandingSource,
    TakeMark, WireMessage, fallback_reason_label, handover_label, parameter, plain,
};
use pepa_store::rusqlite::{Connection, OptionalExtension, Transaction, params};
use pepa_store::{AppTables, FactNumber, InboxName, Store, StoredFact};
use pepa_telemetry::{BuildInfo, Log, Metrics, TelemetryConfig, Tracing};
use serde::{Deserialize, Serialize, Serializer};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio_rustls::rustls::ServerConfig;

use crate::changes::WireChangePage;
use crate::client;
use crate::rooms::CounterRooms;

pub(crate) const AUTH_COOKIE: &str = "counter_token";
pub(crate) const PROTOCOL_HASH: &str = "counter-v1";
/// Tells whose `/metrics` answered, as a predecessor serves them for a while
/// beside its successor.
pub(crate) const PID_LABEL: &str = "pid";
const TOKEN_PREFIX: &str = "caller-";

const MIGRATION_0002_MARKS: &str = "
CREATE TABLE addition_marks (
    caller_id INTEGER NOT NULL PRIMARY KEY,
    marked_through INTEGER NOT NULL
) STRICT;

CREATE TABLE waiting_addition_marks (
    caller_id INTEGER NOT NULL,
    apply_at INTEGER NOT NULL,
    mark_through INTEGER NOT NULL,
    PRIMARY KEY (caller_id, apply_at)
) STRICT;
";

pub(crate) const SERVED_ADDITIONS_TABLES: AppTables = AppTables {
    migrations: &[TABLES.migrations[0], MIGRATION_0002_MARKS],
    inboxes: &[ADDITIONS_INBOX],
};

/// Inputs written to a `Counter` service's `TOML` configuration file.
pub(crate) struct CounterConfigArgs<'a> {
    pub(crate) dir: &'a Path,
    pub(crate) tables: AppTables,
    pub(crate) listen: SocketAddr,
    pub(crate) snapshot_every: Duration,
    pub(crate) follow_timeout: Duration,
    pub(crate) handover: HandoverBy,
    pub(crate) metrics: SocketAddr,
    pub(crate) changes: Option<SocketAddr>,
}

/// Creates the certificate, configuration file and store in `dir`, and returns
/// the paths of the store and the configuration file.
pub(crate) fn write_counter_config_and_init(
    args: &CounterConfigArgs<'_>,
) -> Result<(PathBuf, PathBuf), String> {
    let store = args.dir.join("counter.sqlite");
    let config_path = args.dir.join("counter.toml");
    let certificate = args.dir.join("cert.pem");
    let key = args.dir.join("key.pem");
    let tls = &*client::TLS;
    std::fs::write(&certificate, &tls.certificate)
        .and_then(|()| std::fs::write(&key, &tls.key))
        .map_err(|e| format!("writing certificate: {e}"))?;
    let config = CounterConfig {
        store: store.clone(),
        listen: args.listen,
        certificate,
        key,
        snapshot_every_ms: whole_millis(args.snapshot_every)?,
        follow_timeout_ms: whole_millis(args.follow_timeout)?,
        handover: args.handover,
        metrics: args.metrics,
        changes: args.changes,
    };
    let toml_text = toml::to_string(&config).map_err(|e| format!("serializing config: {e}"))?;
    std::fs::write(&config_path, toml_text).map_err(|e| format!("writing config: {e}"))?;
    init_store(&store, args.tables)?;
    Ok((store, config_path))
}

fn whole_millis(duration: Duration) -> Result<u64, String> {
    u64::try_from(duration.as_millis()).map_err(|e| format!("{duration:?} overflows: {e}"))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CounterConfig {
    store: PathBuf,
    listen: SocketAddr,
    certificate: PathBuf,
    key: PathBuf,
    snapshot_every_ms: u64,
    follow_timeout_ms: u64,
    #[serde(serialize_with = "serialize_handover")]
    handover: HandoverBy,
    metrics: SocketAddr,
    changes: Option<SocketAddr>,
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde passes the field by reference"
)]
fn serialize_handover<S: Serializer>(
    handover: &HandoverBy,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(match handover {
        HandoverBy::Log => "log",
        HandoverBy::Snapshot => "snapshot",
    })
}

impl CounterConfig {
    fn load(path: &Path) -> io::Result<(LoadedConfig, Self)> {
        let raw = std::fs::read_to_string(path)?;
        let config: Self = toml::from_str(&raw)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        let loaded = LoadedConfig {
            store: config.store.clone(),
            wal_checkpoints: WalCheckpoints::Sqlite,
            tls: pepa_tls::Tls {
                certificate: config.certificate.clone(),
                key: config.key.clone(),
            },
            listen: config.listen,
            snapshot_every: Duration::from_millis(config.snapshot_every_ms),
            keep_log: Duration::from_hours(24),
            handover: config.handover,
            follow_timeout: Duration::from_millis(config.follow_timeout_ms),
            clients: ClientLimits {
                max_connections: Limit::new(128),
                max_handshakes: Limit::new(64),
            },
            metrics: Some(config.metrics),
        };
        Ok((loaded, config))
    }
}

pub(crate) fn token_for(caller: CallerId) -> Token {
    Token::new(format!("{TOKEN_PREFIX}{caller}"))
}

#[derive(Debug)]
struct TokenAuthenticator;

impl Authenticator for TokenAuthenticator {
    fn tokens(&self, headers: &HeaderMap) -> Vec<Token> {
        headers
            .get_all(COOKIE)
            .iter()
            .filter_map(|header| header.to_str().ok())
            .flat_map(|header| header.split(';'))
            .filter_map(|part| {
                let (name, value) = part.trim().split_once('=')?;
                (name == AUTH_COOKIE && !value.is_empty()).then(|| Token::new(value.to_owned()))
            })
            .collect()
    }

    fn missing_credentials(&self) -> AuthError {
        AuthError {
            unauthorized: Unauthorized::NoCredentials,
            kind: AuthFailureKind::Recoverable,
            metric_label: "no_credentials",
        }
    }

    fn expired_credentials(&self) -> AuthError {
        AuthError {
            unauthorized: Unauthorized::Expired,
            kind: AuthFailureKind::Recoverable,
            metric_label: "expired",
        }
    }

    fn verify(&self, token: &Token, _now: Timestamp) -> Result<Authenticated, AuthError> {
        let Some(decimal) = token.as_str().strip_prefix(TOKEN_PREFIX) else {
            return Err(AuthError {
                unauthorized: Unauthorized::Malformed,
                kind: AuthFailureKind::Recoverable,
                metric_label: "malformed",
            });
        };
        let caller: CallerId = decimal.parse().map_err(|_| AuthError {
            unauthorized: Unauthorized::Malformed,
            kind: AuthFailureKind::Recoverable,
            metric_label: "malformed",
        })?;
        Ok(Authenticated {
            caller,
            changes: None,
            expires: None,
            renewal: CredentialRenewal::Current,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum CounterPart {
    Total,
}

impl ProjectionPartKey for CounterPart {
    type Kind = Self;

    fn kind(self) -> Self::Kind {
        self
    }

    fn label(kind: Self::Kind) -> &'static str {
        match kind {
            Self::Total => "total",
        }
    }
}

#[derive(Debug)]
struct CounterProjections<C> {
    clients: Arc<C>,
    last_pushed: BTreeMap<CallerId, CounterValue>,
    next_due: Option<Timestamp>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PrimeOnline {
    All,
    ChangedOnly,
}

trait PushTotal: Send + Sync + 'static {
    fn push_totals(
        &self,
        online: &BTreeMap<CallerId, pepa_runtime::OutboxSeq>,
        projections: Vec<Projected<CounterPart>>,
        primed: Vec<CallerId>,
    );
}

impl<F: ClientFrames> PushTotal for pepa_server::Clients<ServiceOnlyPush, CounterPart, F> {
    fn push_totals(
        &self,
        online: &BTreeMap<CallerId, pepa_runtime::OutboxSeq>,
        projections: Vec<Projected<CounterPart>>,
        primed: Vec<CallerId>,
    ) {
        self.push_for_online(online, projections, primed);
    }
}

impl<C: PushTotal> CounterProjections<C> {
    fn new(clients: Arc<C>) -> Self {
        Self {
            clients,
            last_pushed: BTreeMap::new(),
            next_due: None,
        }
    }

    fn encode_total(caller: CallerId, total: CounterValue) -> Projected<CounterPart> {
        let text = json!({ "total": total.get() }).to_string();
        Projected::from_text(caller, CounterPart::Total, text.into())
    }

    fn sync_online(&mut self, args: &mut ProjectionArgs<'_, Counter>, prime: PrimeOnline) {
        let mut updates = Vec::new();
        let mut primed = Vec::new();
        let app = args.state.settled(args.now).app();
        self.next_due = app.next_due();
        for &caller in args.online.keys() {
            let value = app.value(caller);
            if prime == PrimeOnline::All || self.last_pushed.get(&caller) != Some(&value) {
                self.last_pushed.insert(caller, value);
                updates.push(Self::encode_total(caller, value));
            }
            if prime == PrimeOnline::All {
                primed.push(caller);
            }
        }
        self.clients.push_totals(args.online, updates, primed);
    }
}

impl<C: PushTotal> Projections<Counter> for CounterProjections<C> {
    fn next_due(&self) -> Option<Timestamp> {
        self.next_due
    }

    fn restored(&mut self, mut args: ProjectionArgs<'_, Counter>) {
        self.last_pushed.clear();
        self.sync_online(&mut args, PrimeOnline::All);
    }

    fn started(&mut self, mut args: ProjectionArgs<'_, Counter>) {
        self.sync_online(&mut args, PrimeOnline::All);
    }

    fn stopped(&mut self) {
        self.next_due = None;
    }

    fn caller_left(&mut self, caller: CallerId, _now: Timestamp) {
        self.last_pushed.remove(&caller);
    }

    fn push_changed(&mut self, mut args: ProjectionArgs<'_, Counter>) {
        self.sync_online(&mut args, PrimeOnline::ChangedOnly);
    }

    fn push_connections(
        &mut self,
        mut args: ProjectionArgs<'_, Counter>,
        _logged: ConnectionLogged,
    ) {
        self.sync_online(&mut args, PrimeOnline::All);
    }

    fn push_due(&mut self, mut args: ProjectionArgs<'_, Counter>) {
        self.sync_online(&mut args, PrimeOnline::ChangedOnly);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MarkState {
    Marked,
    Unmarked,
}

/// Wire frame types for the inbox-enabled `Counter` service.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct AdditionItem {
    fact: u64,
    delta: i64,
    marked: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct AdditionsView {
    items: Vec<AdditionItem>,
    marked_through: u64,
    unmarked: usize,
}

impl AdditionsView {
    pub(crate) fn item_count(&self) -> ItemCount {
        ItemCount::new(self.items.len())
    }

    pub(crate) fn unmarked_count(&self) -> ItemCount {
        ItemCount::new(self.unmarked)
    }

    pub(crate) fn marked_through(&self) -> FactNumber {
        FactNumber::new(self.marked_through)
    }

    pub(crate) fn items(&self) -> Vec<(FactNumber, MarkState)> {
        self.items
            .iter()
            .map(|item| {
                let state = if item.marked {
                    MarkState::Marked
                } else {
                    MarkState::Unmarked
                };
                (FactNumber::new(item.fact), state)
            })
            .collect()
    }
}

#[derive(Debug, Deserialize)]
struct MarkAdditionsRequest {
    req_id: ReqId,
    through_fact: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum CounterClientEnvelope {
    Request(FrameRequest<CounterCommand>),
    MarkAdditions(MarkAdditionsRequest),
}

#[derive(Debug, Default, Clone, Copy)]
struct CounterFrames;

impl ClientFrames for CounterFrames {
    type Command = CounterCommand;
    type Reply = CounterAnswer;
    type Mark = FactNumber;
    type MarkSummary = usize;

    const INBOX_PUSH_LABEL: &'static str = "additions";

    fn decode(
        &self,
        text: &str,
    ) -> Result<DecodedFrame<Self::Command, Self::Mark>, FrameDecodeError> {
        match serde_json::from_str::<CounterClientEnvelope>(text).map_err(|_| FrameDecodeError)? {
            CounterClientEnvelope::Request(req) => Ok(DecodedFrame::Command {
                req_id: req.req_id,
                idempotency_key: req.idempotency_key,
                command: req.command,
            }),
            CounterClientEnvelope::MarkAdditions(mark) => Ok(DecodedFrame::InboxMark {
                req_id: mark.req_id,
                mark: FactNumber::new(mark.through_fact),
            }),
        }
    }

    fn encode_inbox_marks(&self, marks: PendingMarks<Self::Mark, Self::MarkSummary>) -> String {
        let facts: Vec<u64> = marks.marks.into_iter().map(FactNumber::get).collect();
        json!({
            "additions_marked": {
                "marks": facts,
                "unmarked": marks.summary,
            }
        })
        .to_string()
    }
}

type CounterClients = pepa_server::Clients<ServiceOnlyPush, CounterPart, CounterFrames>;

/// [`ServedInbox`] wrapper around [`AdditionsInbox`] storing per-caller read
/// marks and waiting marks in `SERVED_ADDITIONS_TABLES`.
#[derive(Debug, Clone, Copy)]
struct ServedAdditions {
    inner: AdditionsInbox,
}

impl ServedAdditions {
    const fn new(additions_per_write: Limit) -> Self {
        Self {
            inner: AdditionsInbox {
                additions_per_write,
            },
        }
    }
}

impl Inbox for ServedAdditions {
    const NAME: InboxName = ADDITIONS_INBOX;
    type Batch = Vec<Addition>;

    fn fold(&self, store: &Store, after: FactNumber, facts: &[StoredFact]) -> Folded<Self::Batch> {
        self.inner.fold(store, after, facts)
    }

    fn write(
        &self,
        tx: &Transaction<'_>,
        through: FactNumber,
        batch: &Self::Batch,
    ) -> Result<(), InboxWriteError> {
        self.inner.write(tx, through, batch)?;
        let due: Vec<(CallerId, u64)> = tx
            .prepare_cached(
                "DELETE FROM waiting_addition_marks
                 WHERE apply_at <= ?1
                 RETURNING caller_id, mark_through",
            )?
            .query_map(params![through.get()], |row| {
                Ok((row.get::<_, CallerId>(0)?, row.get::<_, u64>(1)?))
            })?
            .collect::<pepa_store::rusqlite::Result<_>>()?;
        for (caller, mark_through) in due {
            upsert_mark(tx, caller, mark_through)?;
        }
        Ok(())
    }
}

fn upsert_mark(
    tx: &Transaction<'_>,
    caller: CallerId,
    mark_through: u64,
) -> pepa_store::rusqlite::Result<()> {
    tx.prepare_cached(
        "INSERT INTO addition_marks (caller_id, marked_through)
         VALUES (?1, ?2)
         ON CONFLICT(caller_id) DO UPDATE SET
             marked_through = MAX(addition_marks.marked_through, excluded.marked_through)",
    )?
    .execute(params![caller, mark_through])?;
    Ok(())
}

/// The furthest `caller` marked, applied or waiting for its facts to be folded.
pub(crate) fn persisted_mark(
    conn: &Connection,
    caller: CallerId,
) -> pepa_store::rusqlite::Result<FactNumber> {
    let stored_mark: u64 = conn
        .prepare_cached("SELECT marked_through FROM addition_marks WHERE caller_id = ?1")?
        .query_row(params![caller], |row| row.get(0))
        .optional()?
        .unwrap_or(0);
    let waiting_mark: u64 = conn
        .prepare_cached(
            "SELECT COALESCE(MAX(mark_through), 0)
             FROM waiting_addition_marks
             WHERE caller_id = ?1",
        )?
        .query_row(params![caller], |row| row.get(0))?;
    Ok(FactNumber::new(stored_mark.max(waiting_mark)))
}

fn query_additions_view(
    conn: &Connection,
    caller: CallerId,
    at_most: Limit,
    pending: &[(FactNumber, &pepa_store::Fact)],
    folded: FactNumber,
    stuck: Option<FactNumber>,
) -> Result<AdditionsView, ShowError> {
    let marked_through = persisted_mark(conn, caller)
        .map_err(pepa_store::Error::from)?
        .get();

    let mut rows: Vec<(u64, i64)> = conn
        .prepare_cached("SELECT fact, delta FROM additions WHERE caller_id = ?1 ORDER BY fact ASC")
        .map_err(pepa_store::Error::from)?
        .query_map(params![caller], |row| Ok((row.get(0)?, row.get(1)?)))
        .map_err(pepa_store::Error::from)?
        .collect::<pepa_store::rusqlite::Result<_>>()
        .map_err(pepa_store::Error::from)?;

    let mut stored_unfolded: Vec<(u64, CallerId, Vec<u8>)> = conn
        .prepare_cached(
            "SELECT number, caller_id, data FROM facts WHERE number > ?1 ORDER BY number ASC",
        )
        .map_err(pepa_store::Error::from)?
        .query_map(params![folded.get()], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .map_err(pepa_store::Error::from)?
        .collect::<pepa_store::rusqlite::Result<_>>()
        .map_err(pepa_store::Error::from)?;

    for (number, fact_caller, data) in stored_unfolded.drain(..) {
        if stuck.is_some_and(|at| number >= at.get()) {
            break;
        }
        if fact_caller == caller
            && let Ok(CounterFact::Added(delta)) = decode_fact(&data)
        {
            rows.push((number, delta.get()));
        }
    }

    for &(number, fact) in pending {
        if number <= folded || stuck.is_some_and(|at| number >= at) {
            continue;
        }
        if rows.last().is_some_and(|&(last, _)| number.get() <= last) {
            continue;
        }
        if fact.caller_id == caller
            && let Ok(CounterFact::Added(delta)) = decode_fact(&fact.data)
        {
            rows.push((number.get(), delta.get()));
        }
    }

    let unmarked = rows
        .iter()
        .filter(|&&(fact, _)| fact > marked_through)
        .count();
    let keep_from = rows.len().saturating_sub(at_most.get());
    let items = rows[keep_from..]
        .iter()
        .map(|&(fact, delta)| AdditionItem {
            fact,
            delta,
            marked: fact <= marked_through,
        })
        .collect();
    Ok(AdditionsView {
        items,
        marked_through,
        unmarked,
    })
}

fn encode_additions_snapshot(view: &AdditionsView) -> WireMessage {
    let text = json!({ "additions": view }).to_string();
    WireMessage::new(text.into())
}

impl ServedInbox for ServedAdditions {
    const TABLES: AppTables = SERVED_ADDITIONS_TABLES;
    type Clients = CounterClients;
    type CommandResult = CounterAnswer;
    type Mark = FactNumber;
    type Shown = AdditionsView;
    type Pushed = AdditionsView;
    const PUSHED_AT_MOST: Limit = Limit::new(32);

    fn mark_applied() -> Self::CommandResult {
        CounterAnswer::Value(CounterValue::new(0))
    }

    fn callers_in(batch: &Self::Batch) -> BTreeSet<CallerId> {
        batch.iter().map(|addition| addition.caller_id).collect()
    }

    fn items_in(batch: &Self::Batch) -> ItemCount {
        ItemCount::new(batch.len())
    }

    fn take_mark(&self, store: &mut Store, taken: TakeMark<Self::Mark>) -> pepa_store::Result<()> {
        let apply_at = taken.mark.shown.max(taken.mark.mark);
        store.write_owned(taken.epoch, |tx| {
            let folded: u64 = tx
                .prepare_cached("SELECT facts_folded FROM inboxes WHERE name = ?1")?
                .query_row(params![ADDITIONS_INBOX.as_str()], |row| row.get(0))?;
            if apply_at.get() <= folded {
                upsert_mark(tx, taken.mark.caller, taken.mark.mark.get())?;
            } else {
                tx.prepare_cached(
                    "INSERT INTO waiting_addition_marks (caller_id, apply_at, mark_through)
                     VALUES (?1, ?2, ?3)
                     ON CONFLICT(caller_id, apply_at) DO UPDATE SET
                         mark_through = MAX(waiting_addition_marks.mark_through, excluded.mark_through)",
                )?
                .execute(params![
                    taken.mark.caller,
                    apply_at.get(),
                    taken.mark.mark.get(),
                ])?;
            }
            Ok(())
        })
    }

    fn show(&self, store: &Store, args: ShowArgs<'_>) -> Result<Shown<Self::Shown>, ShowError> {
        let folded = store.facts_folded(ADDITIONS_INBOX)?;
        let stored_head: u64 = store
            .connection()
            .prepare_cached("SELECT COALESCE(MAX(number), 0) FROM facts")
            .map_err(pepa_store::Error::from)?
            .query_row([], |row| row.get(0))
            .map_err(pepa_store::Error::from)?;
        let pending_head = args
            .pending
            .last()
            .map_or(stored_head, |(num, _)| num.get().max(stored_head));
        let through = FactNumber::new(match args.stuck {
            Some(stuck) => pending_head.min(stuck.get().saturating_sub(1)),
            None => pending_head,
        });
        let mut shown = Vec::with_capacity(args.asks.len());
        for &(caller, at_most) in args.asks {
            shown.push(query_additions_view(
                store.connection(),
                caller,
                at_most,
                args.pending,
                folded,
                args.stuck,
            )?);
        }
        Ok(Shown { shown, through })
    }

    fn pushed(shown: Self::Shown) -> Self::Pushed {
        shown
    }

    fn push_changed(&self, clients: &Self::Clients, changed: PushChanged<'_, Self>) {
        clients.push_inbox(
            changed.caller,
            changed.through,
            &encode_additions_snapshot(changed.pushed),
            &changed.pushed.unmarked,
        );
    }

    fn push_connected(&self, clients: &Self::Clients, connected: PushConnected<'_, Self>) {
        let snapshot = encode_additions_snapshot(connected.pushed);
        for &conn_id in connected.connections {
            clients.push_inbox_to(
                conn_id,
                connected.through,
                snapshot.clone(),
                connected.pushed.unmarked,
            );
        }
    }

    fn push_marked(&self, clients: &Self::Clients, marked: Marked<'_, Self>) {
        clients.push_inbox_mark(marked.caller, &marked.mark, &marked.fresh.unmarked);
    }
}

/// Custom `GET /additions` HTTP endpoint backed by [`pepa_server::Readers`].
#[derive(Debug)]
struct AdditionsRoute {
    readers: Arc<Readers>,
}

impl AdditionsRoute {
    fn new(store_path: PathBuf) -> Self {
        Self {
            readers: Readers::new(store_path, SERVED_ADDITIONS_TABLES),
        }
    }
}

impl HttpRoutes for AdditionsRoute {
    fn handles(&self, request: &Request<HyperIncoming>) -> bool {
        request.uri().path() == "/additions"
    }

    fn answer(&self, request: Request<HyperIncoming>, caller: CallerId) -> RouteFuture<'_> {
        if !matches!(*request.method(), Method::GET | Method::HEAD) {
            let mut wrong = plain(StatusCode::METHOD_NOT_ALLOWED, "Only GET or HEAD.");
            wrong
                .headers_mut()
                .insert(ALLOW, HeaderValue::from_static("GET, HEAD"));
            return Box::pin(async move { wrong });
        }
        let at_most = request
            .uri()
            .query()
            .and_then(|q| parameter(q, "limit"))
            .and_then(|raw| raw.parse::<usize>().ok())
            .map_or(Limit::new(32), |n| Limit::new(n.clamp(1, 100)));
        let readers = Arc::clone(&self.readers);
        Box::pin(async move {
            let result = readers
                .read(
                    caller,
                    move |store: &Store| -> Result<AdditionsView, ShowError> {
                        let folded = store.facts_folded(ADDITIONS_INBOX)?;
                        query_additions_view(store.connection(), caller, at_most, &[], folded, None)
                    },
                )
                .await;
            let view = match result {
                Ok(Ok(view)) => view,
                Ok(Err(_)) | Err(NotRead::TooMany | NotRead::Panicked(_)) => {
                    return plain(StatusCode::SERVICE_UNAVAILABLE, "Store read unavailable.");
                }
            };
            let Ok(json_bytes) = serde_json::to_vec(&view) else {
                return plain(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Serializing response failed.",
                );
            };
            let mut response = Response::new(ResponseBody::from_bytes(json_bytes.into()));
            *response.status_mut() = StatusCode::OK;
            response
                .headers_mut()
                .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            response
        })
    }
}

/// What a [`LoggedHandoffs`] logs of a successor that took over by `handover`
/// after `fallback`, once per handoff: who owns the service, then that it timed
/// how long the service took no writes.
pub(crate) fn handoff_lines(handover: Handover, fallback: Option<FallbackReason>) -> [String; 2] {
    let handover = handover_label(Some(handover));
    let reason = fallback_reason_label(fallback);
    [
        format!(
            "{HANDOFF_OWNED} role=successor outcome=took_over handover={handover} reason={reason}"
        ),
        format!("{HANDOFF_TIMED} handover={handover}"),
    ]
}

pub(crate) const HANDOFF_OWNED: &str = "a handoff left this process the owner";
pub(crate) const HANDOFF_TIMED: &str = "timed the handoff";

/// Logs what a service would count, as the tests read the log.
#[derive(Debug, Clone, Copy)]
struct LoggedHandoffs;

impl LifecycleObserver for LoggedHandoffs {
    fn on_handoff_owned(&self, handoff: HandoffOwned) {
        tracing::info!(
            role = %handoff.role.label(),
            outcome = %handoff.outcome.label(),
            handover = %handover_label(handoff.handover),
            reason = %fallback_reason_label(handoff.fallback),
            "{HANDOFF_OWNED}"
        );
    }

    fn on_handoff_unavailable(&self, handover: Option<Handover>, _elapsed: Duration) {
        tracing::info!(handover = %handover_label(handover), "{HANDOFF_TIMED}");
    }
}

/// HTTP outside-change poller fetching [`WireChangePage`] batches from
/// [`pepa_process_harness::ChangeFeed`].
#[derive(Debug, Clone, Copy)]
struct HttpChangePoller {
    address: Option<SocketAddr>,
}

impl ChangePoller<CounterChange> for HttpChangePoller {
    fn spawn(self, sink: ChangeSink<CounterChange>) -> Option<JoinHandle<()>> {
        let address = self.address?;
        Some(tokio::spawn(async move {
            loop {
                let after = sink.applied().get();
                let freeze = match sink.freeze() {
                    pepa_primitives::Freeze::Frozen => "frozen",
                    pepa_primitives::Freeze::Unfrozen => "unfrozen",
                };
                match poll_once(address, after, freeze).await {
                    Ok(page) if !page.changes.is_empty() => {
                        let entries: Vec<ChangeEntry<CounterChange>> = page
                            .changes
                            .into_iter()
                            .map(|entry| ChangeEntry {
                                seq: entry.seq,
                                change: entry.change,
                            })
                            .collect();
                        let span =
                            tracing::info_span!("counter_changes", after, count = entries.len());
                        match sink.apply(entries, span).await {
                            Ok(pepa_server::ChangesOutcome::Applied) => {}
                            Ok(pepa_server::ChangesOutcome::NotRunning) => {
                                tokio::time::sleep(Duration::from_millis(20)).await;
                            }
                            Err(_) => return,
                        }
                    }
                    Ok(_) => {}
                    Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
                }
            }
        }))
    }
}

async fn poll_once(address: SocketAddr, after: u64, freeze: &str) -> io::Result<WireChangePage> {
    let mut stream = TcpStream::connect(address).await?;
    let request = format!(
        "GET /changes?after={after}&freeze={freeze} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await?;
    let text = String::from_utf8(raw).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let (_, body) = text
        .split_once("\r\n\r\n")
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing HTTP body"))?;
    serde_json::from_str(body).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

#[derive(Debug)]
struct CounterWithInboxService {
    config_path: PathBuf,
}

impl Service for CounterWithInboxService {
    type App = Counter;
    type Command = CounterCommand;
    type Answer = CounterAnswer;
    type Change = CounterChange;
    type ChangeNote = ();

    type SharedPush = ServiceOnlyPush;
    type ProjectionPart = CounterPart;
    type Frames = CounterFrames;
    type Projections = CounterProjections<ClientsOf<Self>>;
    type Standing = ();
    type Inbox = ServedInboxWiring<ServedAdditions>;
    type Poller = HttpChangePoller;
    type Rooms = CounterRooms;
    type ClientsObserver = ();
    type SimulationObserver = ();
    type PortsObserver = ();
    type LifecycleObserver = LoggedHandoffs;
    type Loaded = CounterConfig;

    const TABLES: AppTables = SERVED_ADDITIONS_TABLES;
    const RULES_VERSION: RulesVersion = RulesVersion::new(1);

    fn clients_observer(&self) {}
    fn simulation_observer(&self) {}
    fn ports_observer(&self) {}
    fn lifecycle_observer(&self) -> LoggedHandoffs {
        LoggedHandoffs
    }

    fn load_config(&self) -> io::Result<(LoadedConfig, Self::Loaded)> {
        CounterConfig::load(&self.config_path)
    }

    fn build_simulation(
        &self,
        _loaded: &Self::Loaded,
        clients: &Arc<ClientsOf<Self>>,
    ) -> BuiltSimulation<Self> {
        BuiltSimulation {
            initial_app: Counter::default(),
            projections: CounterProjections::new(Arc::clone(clients)),
            standing: (),
            inbox: ServedAdditions::new(Limit::new(16)),
        }
    }

    fn gate(
        &self,
        loaded: &Self::Loaded,
        tls: Arc<ServerConfig>,
        _clients: &Arc<ClientsOf<Self>>,
    ) -> Gate<Self::Frames> {
        Gate {
            tls,
            protocol_hash: ProtocolHash::new(PROTOCOL_HASH),
            authenticator: Arc::new(TokenAuthenticator),
            welcome: Arc::new(DefaultWelcome),
            frames: Arc::new(CounterFrames),
            routes: Arc::new(AdditionsRoute::new(loaded.store.clone())),
            surface: Arc::new(()),
            origin: OriginPolicy::SameOrigin,
            join_wait: None,
        }
    }

    fn poller(&self, loaded: &Self::Loaded) -> Self::Poller {
        HttpChangePoller {
            address: loaded.changes,
        }
    }

    fn rooms(&self, _loaded: &Self::Loaded) -> Arc<Self::Rooms> {
        CounterRooms::new()
    }
}

#[derive(Debug)]
struct CounterNoInboxService {
    config_path: PathBuf,
}

impl Service for CounterNoInboxService {
    type App = Counter;
    type Command = CounterCommand;
    type Answer = CounterAnswer;
    type Change = CounterChange;
    type ChangeNote = ();

    type SharedPush = ServiceOnlyPush;
    type ProjectionPart = CounterPart;
    type Frames = RequestOnlyFrames<CounterCommand, CounterAnswer>;
    type Projections = CounterProjections<ClientsOf<Self>>;
    type Standing = ();
    type Inbox = NoInbox;
    type Poller = ();
    type Rooms = NoRooms;
    type ClientsObserver = ();
    type SimulationObserver = ();
    type PortsObserver = ();
    type LifecycleObserver = LoggedHandoffs;
    type Loaded = CounterConfig;

    const TABLES: AppTables = AppTables::NONE;
    const RULES_VERSION: RulesVersion = RulesVersion::new(1);

    fn clients_observer(&self) {}
    fn simulation_observer(&self) {}
    fn ports_observer(&self) {}
    fn lifecycle_observer(&self) -> LoggedHandoffs {
        LoggedHandoffs
    }

    fn load_config(&self) -> io::Result<(LoadedConfig, Self::Loaded)> {
        CounterConfig::load(&self.config_path)
    }

    fn build_simulation(
        &self,
        _loaded: &Self::Loaded,
        clients: &Arc<ClientsOf<Self>>,
    ) -> BuiltSimulation<Self> {
        BuiltSimulation {
            initial_app: Counter::default(),
            projections: CounterProjections::new(Arc::clone(clients)),
            standing: (),
            inbox: NoInbox,
        }
    }

    fn gate(
        &self,
        _loaded: &Self::Loaded,
        tls: Arc<ServerConfig>,
        _clients: &Arc<ClientsOf<Self>>,
    ) -> Gate<Self::Frames> {
        Gate {
            tls,
            protocol_hash: ProtocolHash::new(PROTOCOL_HASH),
            authenticator: Arc::new(TokenAuthenticator),
            welcome: Arc::new(DefaultWelcome),
            frames: Arc::new(RequestOnlyFrames::new()),
            routes: Arc::new(NoRoutes),
            surface: Arc::new(()),
            origin: OriginPolicy::SameOrigin,
            join_wait: None,
        }
    }

    fn poller(&self, _loaded: &Self::Loaded) -> Self::Poller {}

    fn rooms(&self, _loaded: &Self::Loaded) -> Arc<Self::Rooms> {
        Arc::new(NoRooms)
    }
}

fn init_store(store_path: &Path, tables: AppTables) -> Result<(), String> {
    let mut store =
        Store::open(store_path, WalCheckpoints::Sqlite, tables).map_err(|e| e.to_string())?;
    store
        .write_snapshot(pepa_store::WriteSnapshotArgs {
            epoch: pepa_lifecycle::Epoch::ZERO,
            at: pepa_lifecycle::Seq::ZERO,
            data: &first_snapshot(Counter::default()),
            taken_at: Timestamp::MIN,
            keep_log_from: Timestamp::MIN,
        })
        .map_err(|e| e.to_string())
}

/// The snapshot of a service at `app` before its first log entry.
pub(crate) fn first_snapshot(app: Counter) -> Vec<u8> {
    Live::new(app).logged().snapshot().data
}

pub(crate) fn serve_with_inbox(config_path: PathBuf, mode: Mode) -> ExitCode {
    run_child(CounterWithInboxService { config_path }, mode)
}

pub(crate) fn serve_without_inbox(config_path: PathBuf, mode: Mode) -> ExitCode {
    run_child(CounterNoInboxService { config_path }, mode)
}

fn run_child<Svc: Service>(service: Svc, mode: Mode) -> ExitCode {
    let log = Log::start(
        &TelemetryConfig::default(),
        Tracing {
            service: "counter",
            always: pepa_server::ALWAYS_TRACED,
            crates: &["process"],
        },
    );
    let metrics = Metrics::install(
        &BuildInfo {
            binary: "counter",
            labels: &[(PID_LABEL, &std::process::id().to_string())],
        },
        &[],
    );
    let code = match pepa_server::run(RunArgs {
        service,
        mode,
        timeouts: Timeouts::default(),
        metrics,
    }) {
        Ok(code) => code,
        Err(err) => {
            eprintln!("server run failed: {err}");
            ExitCode::FAILURE
        }
    };
    log.finish();
    code
}

/// Keeps `StandingSource` used in scope check so `()` is verified explicitly.
const fn assert_unit_standing<S: StandingSource<Counter>>() {}
const _: () = assert_unit_standing::<()>();
