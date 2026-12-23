//! The `Counter` service in this test binary, its configuration and its store,
//! as [`pepa_process_harness`] runs them.

use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use pepa_lifecycle::Timeouts;
use pepa_process_harness::{
    ConfiguredService, NotifySocket, RestartPolicy, ServiceCommand, TestWake, Unit, UnitArgs,
};
use pepa_runtime::crash::CrashPoint;
use pepa_server::HandoverBy;

use crate::service::{
    CounterConfigArgs, PID_LABEL, SERVED_ADDITIONS_TABLES, write_counter_config_and_init,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ServeMode {
    WithInbox,
    WithoutInbox,
}

impl ServeMode {
    fn flag(self) -> &'static str {
        match self {
            Self::WithInbox => "--serve",
            Self::WithoutInbox => "--serve-no-inbox",
        }
    }

    fn tables(self) -> pepa_store::AppTables {
        match self {
            Self::WithInbox => SERVED_ADDITIONS_TABLES,
            Self::WithoutInbox => pepa_store::AppTables::NONE,
        }
    }
}

/// What goes wrong in a unit, which then restarts a failed main process.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Trouble {
    /// The unit never restarts: every wait fails at once instead.
    None,
    CrashAt(CrashPoint),
    /// As [`NotifySocket::GoneDuringReload`].
    SystemdGoneDuringReload,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct UnitTuning {
    pub(crate) snapshot_every: Duration,
    pub(crate) follow_timeout: Duration,
}

impl Default for UnitTuning {
    fn default() -> Self {
        Self {
            snapshot_every: Duration::from_millis(15),
            follow_timeout: Timeouts::default().following,
        }
    }
}

#[derive(Debug)]
pub(crate) struct CounterUnitArgs<'a> {
    pub(crate) dir: &'a Path,
    pub(crate) mode: ServeMode,
    pub(crate) handover: HandoverBy,
    pub(crate) trouble: Trouble,
    pub(crate) tuning: UnitTuning,
    pub(crate) changes: Option<SocketAddr>,
    pub(crate) wake: TestWake,
}

impl<'a> CounterUnitArgs<'a> {
    /// A service with an inbox and nothing going wrong, which no outside change
    /// reaches.
    pub(crate) fn new(dir: &'a Path, handover: HandoverBy, wake: &TestWake) -> Self {
        Self {
            dir,
            mode: ServeMode::WithInbox,
            handover,
            trouble: Trouble::None,
            tuning: UnitTuning::default(),
            changes: None,
            wake: wake.clone(),
        }
    }
}

pub(crate) fn counter_unit(args: CounterUnitArgs<'_>) -> Result<Unit, String> {
    let (restart, crash_at, notify_socket) = match args.trouble {
        Trouble::None => (RestartPolicy::Never, None, NotifySocket::Kept),
        Trouble::CrashAt(at) => (RestartPolicy::OnFailure, Some(at), NotifySocket::Kept),
        Trouble::SystemdGoneDuringReload => (
            RestartPolicy::OnFailure,
            None,
            NotifySocket::GoneDuringReload,
        ),
    };
    let unit = UnitArgs {
        handover: args.handover.into(),
        restart,
        crash_at,
        notify_socket,
        wake: args.wake,
    };
    Unit::new(unit, |addresses| {
        configure_counter(
            args.mode,
            &CounterConfigArgs {
                dir: args.dir,
                tables: args.mode.tables(),
                listen: addresses.listen,
                snapshot_every: args.tuning.snapshot_every,
                follow_timeout: args.tuning.follow_timeout,
                handover: args.handover,
                metrics: addresses.metrics,
                changes: args.changes,
            },
        )
    })
}

pub(crate) fn configure_standalone_counter(
    dir: &Path,
    changes: Option<SocketAddr>,
    snapshot_every: Duration,
) -> Result<ConfiguredService, String> {
    let any_port = SocketAddr::from(([127, 0, 0, 1], 0));
    let mode = ServeMode::WithInbox;
    configure_counter(
        mode,
        &CounterConfigArgs {
            dir,
            tables: mode.tables(),
            listen: any_port,
            snapshot_every,
            follow_timeout: UnitTuning::default().follow_timeout,
            handover: HandoverBy::Log,
            metrics: any_port,
            changes,
        },
    )
}

fn configure_counter(
    mode: ServeMode,
    args: &CounterConfigArgs<'_>,
) -> Result<ConfiguredService, String> {
    let (store, config) = write_counter_config_and_init(args)?;
    let binary = std::env::current_exe().map_err(|e| format!("locating test binary: {e}"))?;
    let serve = ServiceCommand::new(binary).arg(mode.flag()).arg(config);
    Ok(ConfiguredService { store, serve })
}

/// Waits until the unit's main process serves `/metrics`, which a predecessor
/// may still do beside it.
pub(crate) fn scrape(unit: &mut Unit) -> Result<String, String> {
    let main = unit.main_pid().ok_or("no main process")?;
    let its_own = format!("{PID_LABEL}=\"{}\"", main.as_raw_nonzero());
    unit.scrape_until("the main process serves /metrics", |text| {
        text.contains(&its_own)
    })
}
