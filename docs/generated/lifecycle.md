# Lifecycle state machine

Generated from `crates/lifecycle/src/table.rs` by `just gen`.
Do not edit.

Edges that keep the state are listed in the table only.

```mermaid
stateDiagram-v2
    [*] --> Starting
    Starting --> Preparing: config loaded
    Starting --> Failed: config failed / SIGTERM / predecessor aborted / predecessor gone
    Preparing --> Restoring: cold start
    Preparing --> Standby: handoff, ready sent
    Preparing --> Following: handoff, follow log
    Preparing --> Failed: preparation failed / SIGTERM / predecessor aborted / predecessor gone
    Standby --> Restoring: snapshot at seq N
    Standby --> Failed: timeout / SIGTERM / predecessor aborted / predecessor gone
    Following --> Standby: follow failed, ready for a snapshot / follow timeout, ready for a snapshot
    Following --> Restoring: switch at seq N
    Following --> Failed: standby timeout / SIGTERM / predecessor aborted / predecessor gone
    Restoring --> TakingOver: restored
    Restoring --> Failed: snapshot or head mismatch / restore failed / SIGTERM / predecessor aborted
    TakingOver --> NotifyingMainPid: handoff, took over
    TakingOver --> Running: took over
    TakingOver --> Frozen: took over a frozen service
    TakingOver --> Draining: took over, SIGTERM pending
    TakingOver --> Failed: boot conflict / outcome unknown
    TakingOver --> Exiting: resume conflict
    NotifyingMainPid --> Running: MAINPID sent
    NotifyingMainPid --> Frozen: MAINPID sent, frozen service
    NotifyingMainPid --> Draining: MAINPID sent, SIGTERM pending
    NotifyingMainPid --> Failed: MAINPID unsent
    Running --> Draining: SIGTERM / successor ready / successor caught up
    Running --> Frozen: freeze
    Running --> Failed: log write failed or epoch lost
    Frozen --> Draining: SIGTERM / successor ready / successor caught up
    Frozen --> Running: unfreeze
    Frozen --> Failed: log write failed or epoch lost
    Draining --> Persisting: batch finished
    Draining --> AwaitingSuccessor: batch finished, switch sent
    Draining --> Failed: timeout / log write failed or epoch lost
    Persisting --> AwaitingSuccessor: handoff, snapshot or switch sent / periodic snapshot failed, switch sent
    Persisting --> Exiting: shutdown / shutdown, write failed
    Persisting --> Running: successor lost, resume / handoff, write failed, resume
    Persisting --> Frozen: successor lost, resume frozen / handoff, write failed, resume frozen
    Persisting --> Failed: timeout / log write failed or epoch lost
    AwaitingSuccessor --> Exiting: successor took over
    AwaitingSuccessor --> TakingOver: resume
    Exiting --> Exited: connections closed / successor took over / successor gone / timeout
    Exited --> [*]
    Failed --> [*]
```

| From | Input | To | Note |
|---|---|---|---|
| `Starting` | `ConfigLoaded` | `Preparing` | config loaded |
| `Starting` | `StepFailed` | `Failed` | config failed |
| `Starting` | `Terminate` | `Failed` | SIGTERM |
| `Starting` | `PredecessorAbort` | `Failed` | predecessor aborted |
| `Starting` | `PredecessorGone` | `Failed` | predecessor gone |
| `Preparing` | `Prepared` | `Restoring` | cold start |
| `Preparing` | `Prepared` | `Standby` | handoff, ready sent |
| `Preparing` | `PreparedToCatchUp` | `Following` | handoff, follow log |
| `Preparing` | `StepFailed` | `Failed` | preparation failed |
| `Preparing` | `Terminate` | `Failed` | SIGTERM |
| `Preparing` | `PredecessorAbort` | `Failed` | predecessor aborted |
| `Preparing` | `PredecessorGone` | `Failed` | predecessor gone |
| `Standby` | `PredecessorSnapshotAt` | `Restoring` | snapshot at seq N |
| `Standby` | `TimerFired` | `Failed` | timeout |
| `Standby` | `Terminate` | `Failed` | SIGTERM |
| `Standby` | `PredecessorAbort` | `Failed` | predecessor aborted |
| `Standby` | `PredecessorGone` | `Failed` | predecessor gone |
| `Following` | `CaughtUp` | `Following` | caught up, fingerprint asked |
| `Following` | `PredecessorFingerprint` | `Following` | fingerprint at seq N |
| `Following` | `FingerprintMatched` | `Following` | fingerprint matched, ready to switch |
| `Following` | `FollowFailed` | `Standby` | follow failed, ready for a snapshot |
| `Following` | `TimerFired` | `Standby` | follow timeout, ready for a snapshot |
| `Following` | `PredecessorSwitchAt` | `Restoring` | switch at seq N |
| `Following` | `TimerFired` | `Failed` | standby timeout |
| `Following` | `Terminate` | `Failed` | SIGTERM |
| `Following` | `PredecessorAbort` | `Failed` | predecessor aborted |
| `Following` | `PredecessorGone` | `Failed` | predecessor gone |
| `Restoring` | `Restored` | `TakingOver` | restored |
| `Restoring` | `Restored` | `Failed` | snapshot or head mismatch |
| `Restoring` | `StepFailed` | `Failed` | restore failed |
| `Restoring` | `Terminate` | `Failed` | SIGTERM |
| `Restoring` | `PredecessorAbort` | `Failed` | predecessor aborted |
| `TakingOver` | `TakeoverSucceeded` | `NotifyingMainPid` | handoff, took over |
| `TakingOver` | `TakeoverSucceeded` | `Running` | took over |
| `TakingOver` | `TakeoverSucceeded` | `Frozen` | took over a frozen service |
| `TakingOver` | `TakeoverSucceeded` | `Draining` | took over, SIGTERM pending |
| `TakingOver` | `TakeoverConflict` | `Failed` | boot conflict |
| `TakingOver` | `TakeoverConflict` | `Exiting` | resume conflict |
| `TakingOver` | `StepFailed` | `Failed` | outcome unknown |
| `TakingOver` | `Terminate` | `TakingOver` | SIGTERM remembered |
| `TakingOver` | `SuccessorTookOver` | `TakingOver` | resume, successor took over |
| `TakingOver` | `SuccessorGone` | `TakingOver` | resume, successor gone |
| `NotifyingMainPid` | `MainPidSent` | `Running` | MAINPID sent |
| `NotifyingMainPid` | `MainPidSent` | `Frozen` | MAINPID sent, frozen service |
| `NotifyingMainPid` | `MainPidSent` | `Draining` | MAINPID sent, SIGTERM pending |
| `NotifyingMainPid` | `MainPidUnsent` | `Failed` | MAINPID unsent |
| `NotifyingMainPid` | `Terminate` | `NotifyingMainPid` | SIGTERM remembered |
| `Running` | `Terminate` | `Draining` | SIGTERM |
| `Running` | `HandoffRequested` | `Running` | successor spawned |
| `Running` | `SuccessorAskFingerprint` | `Running` | successor asked for fingerprint |
| `Running` | `SuccessorReady` | `Draining` | successor ready |
| `Running` | `SuccessorReadyToSwitch` | `Draining` | successor caught up |
| `Running` | `SuccessorAbort` | `Running` | successor aborted |
| `Running` | `SuccessorGone` | `Running` | successor gone |
| `Running` | `TimerFired` | `Running` | successor too slow, or snapshot due |
| `Running` | `SnapshotWritten` | `Running` | periodic snapshot written |
| `Running` | `SnapshotFailed` | `Running` | periodic snapshot failed |
| `Running` | `FreezeApplied` | `Frozen` | freeze |
| `Running` | `Fatal` | `Failed` | log write failed or epoch lost |
| `Frozen` | `Terminate` | `Draining` | SIGTERM |
| `Frozen` | `HandoffRequested` | `Frozen` | successor spawned |
| `Frozen` | `SuccessorAskFingerprint` | `Frozen` | successor asked for fingerprint |
| `Frozen` | `SuccessorReady` | `Draining` | successor ready |
| `Frozen` | `SuccessorReadyToSwitch` | `Draining` | successor caught up |
| `Frozen` | `SuccessorAbort` | `Frozen` | successor aborted |
| `Frozen` | `SuccessorGone` | `Frozen` | successor gone |
| `Frozen` | `TimerFired` | `Frozen` | successor too slow, or snapshot due |
| `Frozen` | `SnapshotWritten` | `Frozen` | periodic snapshot written |
| `Frozen` | `SnapshotFailed` | `Frozen` | periodic snapshot failed |
| `Frozen` | `UnfreezeApplied` | `Running` | unfreeze |
| `Frozen` | `Fatal` | `Failed` | log write failed or epoch lost |
| `Draining` | `SimulationStopped` | `Persisting` | batch finished |
| `Draining` | `SimulationStopped` | `AwaitingSuccessor` | batch finished, switch sent |
| `Draining` | `SnapshotWritten` | `Draining` | periodic snapshot written |
| `Draining` | `SnapshotFailed` | `Draining` | periodic snapshot failed |
| `Draining` | `TimerFired` | `Failed` | timeout |
| `Draining` | `Terminate` | `Draining` | SIGTERM remembered |
| `Draining` | `SuccessorAbort` | `Draining` | successor aborted |
| `Draining` | `SuccessorGone` | `Draining` | successor gone |
| `Draining` | `FreezeApplied` | `Draining` | freeze in last batch |
| `Draining` | `UnfreezeApplied` | `Draining` | unfreeze in last batch |
| `Draining` | `Fatal` | `Failed` | log write failed or epoch lost |
| `Persisting` | `SnapshotWritten` | `Persisting` | periodic snapshot written, final one next |
| `Persisting` | `SnapshotFailed` | `Persisting` | periodic snapshot failed, final one next |
| `Persisting` | `SnapshotWritten` | `AwaitingSuccessor` | handoff, snapshot or switch sent |
| `Persisting` | `SnapshotFailed` | `AwaitingSuccessor` | periodic snapshot failed, switch sent |
| `Persisting` | `SnapshotWritten` | `Exiting` | shutdown |
| `Persisting` | `SnapshotWritten` | `Running` | successor lost, resume |
| `Persisting` | `SnapshotWritten` | `Frozen` | successor lost, resume frozen |
| `Persisting` | `SnapshotFailed` | `Exiting` | shutdown, write failed |
| `Persisting` | `SnapshotFailed` | `Running` | handoff, write failed, resume |
| `Persisting` | `SnapshotFailed` | `Frozen` | handoff, write failed, resume frozen |
| `Persisting` | `TimerFired` | `Failed` | timeout |
| `Persisting` | `Terminate` | `Persisting` | SIGTERM remembered |
| `Persisting` | `SuccessorAbort` | `Persisting` | successor aborted |
| `Persisting` | `SuccessorGone` | `Persisting` | successor gone |
| `Persisting` | `Fatal` | `Failed` | log write failed or epoch lost |
| `AwaitingSuccessor` | `SuccessorTookOver` | `Exiting` | successor took over |
| `AwaitingSuccessor` | `SuccessorAbort` | `TakingOver` | resume |
| `AwaitingSuccessor` | `SuccessorGone` | `TakingOver` | resume |
| `AwaitingSuccessor` | `TimerFired` | `TakingOver` | resume |
| `AwaitingSuccessor` | `Terminate` | `AwaitingSuccessor` | SIGTERM remembered |
| `Exiting` | `ConnectionsClosed` | `Exited` | connections closed |
| `Exiting` | `ConnectionsClosed` | `Exiting` | closed, successor unheard |
| `Exiting` | `SuccessorTookOver` | `Exiting` | successor took over, closing |
| `Exiting` | `SuccessorTookOver` | `Exited` | successor took over |
| `Exiting` | `SuccessorGone` | `Exited` | successor gone |
| `Exiting` | `SuccessorGone` | `Exiting` | successor gone, closing |
| `Exiting` | `TimerFired` | `Exited` | timeout |
