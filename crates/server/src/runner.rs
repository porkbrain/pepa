//! Top-level process runner booting a [`Service`] over `tokio`, Unix signals,
//! [`RealPorts`], [`LifecycleStates`] and [`Driver`].

use std::error::Error;
use std::process::ExitCode;
use std::sync::Arc;

use pepa_lifecycle::{Input, Mode, StepFailure, Timeouts};
use pepa_runtime::Driver;
use pepa_telemetry::Metrics;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::mpsc;

use crate::conf::{EVENTS, EXIT_UNRECOVERABLE, SHUTDOWN_TIMEOUT};
use crate::events::{Event, Queue};
use crate::lifecycle_states::LifecycleStates;
use crate::ports::{RealPorts, RealPortsArgs, Service};

/// Inputs to [`run`].
#[derive(Debug)]
pub struct RunArgs<Svc: Service> {
    pub service: Svc,
    pub mode: Mode,
    pub timeouts: Timeouts,
    pub metrics: Metrics,
}

/// Runs `args.service` until its lifecycle reaches an exit state.
///
/// It installs no panic hook: the service's `main` calls
/// `pepa_primitives::abort_on_panic` first, so a lost thread ends the process.
///
/// # Errors
///
/// Returns an error if building the `tokio` runtime or registering Unix signal
/// handlers fails.
///
/// # Panics
///
/// Panics if the internal lifecycle event channel closes while [`RealPorts`] is
/// still alive.
pub fn run<Svc: Service>(args: RunArgs<Svc>) -> Result<ExitCode, Box<dyn Error>> {
    let RunArgs {
        service,
        mode,
        timeouts,
        metrics,
    } = args;
    // Reserve one core for the busy simulation thread.
    let workers = std::thread::available_parallelism()
        .map_or(2, |n| n.get() - 1)
        .max(2);
    let tokio = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()?;
    let (sender, mut events) = mpsc::channel(EVENTS.get());
    let queue = Queue::new(sender);
    let renewed;
    {
        let _runtime = tokio.enter();
        let mut terminate = signal(SignalKind::terminate())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut hangup = signal(SignalKind::hangup())?;
        renewed = signal(SignalKind::user_defined1())?;
        let queue = queue.clone();
        tokio.spawn(async move {
            loop {
                let input = tokio::select! {
                    _ = terminate.recv() => Input::Terminate,
                    _ = interrupt.recv() => Input::Terminate,
                    _ = hangup.recv() => Input::HandoffRequested,
                };
                queue.send(Event::Input(input)).await;
            }
        });
    }

    let service = Arc::new(service);
    let lifecycle_observer = service.lifecycle_observer();
    let ports = RealPorts::new(RealPortsArgs {
        service,
        mode,
        handle: tokio.handle().clone(),
        queue,
        metrics,
        renewed,
    });
    let mut states = LifecycleStates::with_observer(mode, lifecycle_observer);
    let mut driver = states
        .current()
        .in_scope(|| Driver::new(mode, timeouts, ports));
    let code = loop {
        let input = match events.blocking_recv().expect("the ports hold a sender") {
            Event::Input(input) => input,
            Event::PermanentFailure(reason) => {
                driver.ports().notify_status(reason);
                Input::StepFailed(StepFailure::Permanent)
            }
            Event::Successor { attempt, event } => {
                if attempt != driver.ports().successor_attempt() {
                    continue;
                }
                Input::Successor(event)
            }
        };
        let span = states.span(driver.state(), &input);
        let fed = span.in_scope(|| driver.feed(input.clone()));
        states.fed(&input, fed, driver.state());
        if let Some(code) = fed.exit {
            break code;
        }
    };
    drop(events);
    let core_threads = driver.ports().take_core_threads();
    drop(driver);
    tokio.shutdown_timeout(SHUTDOWN_TIMEOUT);
    if code == pepa_lifecycle::ExitCode::Success
        && let Some(threads) = core_threads
    {
        threads.join();
    }
    Ok(match code {
        pepa_lifecycle::ExitCode::Success => ExitCode::SUCCESS,
        pepa_lifecycle::ExitCode::Failure => ExitCode::FAILURE,
        pepa_lifecycle::ExitCode::Unrecoverable => ExitCode::from(EXIT_UNRECOVERABLE),
    })
}
