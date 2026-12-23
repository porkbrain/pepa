# pepa

A Rust framework for services that keep their state in memory over a SQLite command log and hand over to a new build.
The root `README.md` says what it is and lists the crates and the example.

## Rules

- **All tasks go through `just`.**
  Run `just --list` to see recipes.
  Do not call `cargo` or other tools directly for anything a recipe covers; if a task has no recipe, add one.
- **Checks:** while iterating, run the narrowest recipe that covers your edit: `just test-crate <crate> -E 'test(/…/)'` for the tests you're working on, and `just lint`.
  Run `just check` once at the end, before handing over; it runs every test.
- All code and documentation is in English.
- The crates name no app built on them: say "service", "app" and "caller".
- No raw scalars in anything `pub` or `pub(crate)`: use newtypes (`Seq`, `CallerId`, `Timestamp`) and `Duration`.
  Convert to plain numbers only where they are stored or sent.
- The determinism rules (root `README.md`) and their lints in `clippy.toml` apply to the whole workspace.
  Only crates that genuinely need wall-clock time opt out, with their own `clippy.toml`.
- A test never sleeps a fixed time and then asserts, nor asserts an upper bound on real elapsed time.
  It waits for the event, promise or state it asserts (`pepa-test-signals`), and proves absence with a barrier the code must pass first.
- Test names may be descriptive, with one behavior or invariant per test.
- A crate's `README.md` is its crate documentation (`#![doc = include_str!("../README.md")]`).
  READMEs say what the code can't, as a tree with the module docs, and never restate constants, recipes or metric names.
  No README over 1,800 words or 350 lines (`just docs-budget`), and no other document over 500 lines.
  Markdown puts each sentence on its own line.
- Every dependency names its minimum version (`x.y.z`) in the root manifest and builds run `--locked` against `Cargo.lock`; never update or widen one unasked.
- `otlp` on `pepa-telemetry` is the one cargo feature that changes what a service does; `sqlite` and `schemars` on `pepa-primitives` only add implementations and helpers.
  Add no other; `testing` features are for tests alone.
- Comment only a non-obvious why: an invariant, a race, a reason.
- Generated files are committed and never edited by hand; `just gen` rewrites them, after a change to `crates/lifecycle/src/table.rs` or `diagram.rs`.
- Rust reads no checkout path at compile time (`env!("CARGO_MANIFEST_DIR")` and the like), so builds are shared across worktrees; a test reads it as it runs.

## Layout

- `crates/`: the 11 packages a service builds on; `test-signals` and `process-harness` are test-only.
- `examples/counter/`: the example app, its simulation tests and the program that serves it; the crates take it as a dev-dependency only.
- `docs/patterns/`: recurring service design patterns, checked against code and tests by `just patterns-check`.
- `docs/generated/`: generated documentation.
- `just/`, `justfile`: the recipes and their check scripts.
- `TROUBLESHOOTING.md`: traps of running a pepa service, each a symptom, its cause, the fix and where that is in code.
  Add one when an external quirk takes real digging.
  A trap of writing tests goes beside the helper it concerns instead: in its doc or its crate's `README.md`.
