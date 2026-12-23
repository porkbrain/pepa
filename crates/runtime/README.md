# pepa-runtime

A service process without its I/O: the `Driver`, the `Ports` it hands effects to, the `App`, `Projections` and `Inbox` traits with `Envelope` and `Live`, the steps that real and test ports share, the peer protocol and crash points.
It has no tokio and no wall clock, and follows the workspace determinism lints.

- **The driver** owns the `Lifecycle` and the ports.
  `feed(input)` steps the machine, traces the edge and performs the effects in order.
  It is synchronous, so `pepa-example-counter`'s simulation calls it directly and proptest keeps shrinking.
- **`Ports::perform` never blocks**.
  A step effect starts work elsewhere, and its result comes back later as an input.
- **The envelope** (`envelope.rs`, `recent.rs`) wraps any deterministic `App` with its log position, freeze state, monotonic clock, recent command answers (`RecentCommands`, capped per caller by `MAX_RECENT_PER_CALLER` in `conf.rs`), last outside change and pending facts, handling admission, snapshots and deterministic tail replay.
- **The live wrapper** (`live.rs`) pairs the logged `Envelope` with a cached settled copy that advances between entries and promotes on the next logged entry at or after its clock.
- **The projections boundary** (`projections.rs`) defines `Projections<A>`, `ProjectionArgs`, `ConnectionLogged` and `OutboxSeq`, telling an app's projection cache who is online and when the service starts, stops, restores or comes due without naming any app type.
  Type parameters stop at the simulation-thread channel so connections, HTTP routes and the inbox stay concrete.
- **The steps** (`steps.rs`) turn store results into inputs.
  The binary and `pepa-example-counter`'s simulation share them, so the simulation tests the real mapping on the real store.
- **Inbox folding** (`inbox.rs`) defines the `Inbox` trait and runs one fold round (`read_batch`, `write_batch`, `fold_once`), reading a page under the owning epoch, committing the batch with the inbox's position, and classifying retries, lost epochs and unrecoverable stops.
- **The peer protocol** (`peer.rs`) runs over a socketpair the successor inherits, so there is no socket file and a dead peer always closes the connection.
  Old and new binaries speak it to each other, so versions only add, and `SnapshotAt` / `SwitchAt` carry optional hex-encoded `RoomHandover` bytes when open rooms cross a handoff.
- **Crash points** (`crash.rs`, armed in debug builds, refused in release builds) abort right after a chosen edge, for the process tests.
