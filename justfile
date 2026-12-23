set shell := ["bash", "-euo", "pipefail", "-c"]
set script-interpreter := ["bash", "-euo", "pipefail"]

import 'just/checks.just'

cargo_metadata := "cargo metadata --locked --no-deps --offline --format-version 1"
# Property tests draw the same cases on every run, except in `soak`.
proptest_seed := "PROPTEST_RNG_SEED=20261006"
# What `cargo nextest` builds and runs: each bench once.
test_targets := "--lib --bins --tests --benches"
# Keep `examples/counter` in coverage reports while excluding tests, benches,
# crate example targets and toolchain sources.
cov_ignore := '(/rustc/|/\.rustup/|/\.cargo/|/tests/|/tests\.rs$|/benches/|/crates/[^/]+/examples/)'
cov_filter := "--no-default-ignore-filename-regex --ignore-filename-regex '" + cov_ignore + "'"
generated_lifecycle := "docs/generated/lifecycle.md"

[private]
_default:
    @just --list

# Run every check required before a change lands.
check: fmt-check lint lint-plain docs-budget patterns-check deps-check doc-links test telemetry-without-otlp

# Print extended docs for `just check`.
check-help:
    @echo "Runs formatting, clippy, plain-crate lints, doc budgets, pattern checks, dependency checks, rustdoc links, every test and telemetry without OTLP."
    @echo "Slow-test and hang timeouts live in .config/nextest.toml."
    @echo "While iterating, run \`just lint\` and \`just test-crate <crate> [nextest args]\`, then \`just check\` once before handing over."

alias b := build
# Build every crate and target.
build: _check-sccache
    cargo build --locked --workspace --all-targets

# Format all code.
fmt:
    cargo fmt --all

# Verify all code is formatted.
fmt-check:
    cargo fmt --all --check

# Lint every crate and target with warnings as errors.
lint: _lint-checkout-paths _check-sccache
    cargo clippy --locked --workspace --all-targets -- -D warnings

# Fail on Rust that compiles a checkout path into a binary, keeping builds reusable across worktrees.
[private]
[script]
_lint-checkout-paths: _check-python3
    status=0
    files=$(git grep -l --untracked 'env!' -- '*.rs') || status=$?
    [ "$status" -le 1 ] || exit "$status"
    [ -z "$files" ] || xargs -d '\n' python3 -IB just/lint-checkout-paths.py <<< "$files"

# Lint each crate alone, without test targets or test-only features, as a dependent builds it.
[script]
lint-plain: _check-python3 _check-sccache
    crates=$({{cargo_metadata}} | python3 -IB just/deps.py list)
    for crate in $crates; do
        cargo clippy --locked -p "$crate" -- -D warnings
    done

# Lint and test `pepa-telemetry` without its default `otlp` feature.
telemetry-without-otlp: _check-nextest _check-sccache
    cargo clippy --locked -p pepa-telemetry --no-default-features --all-targets -- -D warnings
    {{proptest_seed}} cargo nextest run --locked -p pepa-telemetry --no-default-features {{test_targets}}
    cargo test --locked --doc -p pepa-telemetry --no-default-features

# Fail on broken rustdoc links, private items included.
doc-links: _check-sccache
    RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --no-deps --document-private-items

# Verify Markdown word, line and sentence budgets.
docs-budget: _check-python3
    python3 -IB just/docs-budget.py

# Verify `docs/patterns/` index links, required sections, file paths and test names.
patterns-check: _check-python3
    python3 -IB just/patterns.py

# Verify workspace dependency boundaries, feature isolation and metric-recording rules.
deps-check: _check-python3
    {{cargo_metadata}} | python3 -IB just/deps.py

alias t := test
# Run every test of every crate, doc tests included.
test: _check-nextest _check-sccache
    {{proptest_seed}} cargo nextest run --locked --workspace {{test_targets}}
    cargo test --locked --doc --workspace

# Run one crate's tests (excluding doctests) without building the rest of the workspace.
[positional-arguments]
test-crate crate *args: _check-nextest _check-sccache
    {{proptest_seed}} cargo nextest run --locked -p "$1" {{test_targets}} "${@:2}"

# Print the crate names accepted by `just test-crate`.
test-crate-list: _crates

# Run the property tests with freshly drawn cases under the optimized `soak` profile.
soak cases="20000": _check-nextest _check-sccache
    PROPTEST_CASES="{{cases}}" NEXTEST_PROFILE=soak cargo nextest run --locked --workspace --cargo-profile soak

# Print extended docs for `just soak`.
soak-help:
    @echo "Runs the workspace under --cargo-profile soak (optimized with debug assertions and overflow checks)."
    @echo "Run after changing pepa-lifecycle, pepa-store or pepa-runtime's envelope."

# Measure workspace test coverage, writing HTML to `target/llvm-cov/html`.
cov: _cov-run
    cargo llvm-cov report {{cov_filter}} --html
    cargo llvm-cov report {{cov_filter}} --summary-only

# Fail on any crate's line coverage below its floor in `just/coverage-floors.toml`, else ratchet floors up.
cov-floors: _check-python3 _cov-run
    @mkdir -p target/llvm-cov
    cargo llvm-cov report {{cov_filter}} --json --summary-only --output-path target/llvm-cov/summary.json
    python3 -IB just/coverage-floors.py just/coverage-floors.toml target/llvm-cov/summary.json

# Print extended docs for `just cov-floors`.
cov-floors-help:
    @echo "Checks each workspace package's line coverage against just/coverage-floors.toml and ratchets floors up to 90%."
    @echo "Not part of \`just check\` because full instrumented runs are slow."

# Run every workspace test under coverage instrumentation for `just cov` and `just cov-floors`.
[private]
_cov-run: _check-llvm-cov _check-nextest _check-sccache
    @cargo llvm-cov clean --workspace
    {{proptest_seed}} NEXTEST_PROFILE=coverage cargo llvm-cov nextest --locked --workspace {{test_targets}} --no-report
    NEXTEST_PROFILE=coverage cargo llvm-cov nextest --locked -p pepa-telemetry --no-default-features --no-report

# Measure one crate's test coverage by file.
cov-crate crate: _check-llvm-cov _check-nextest _check-sccache
    @cargo llvm-cov clean --workspace
    {{proptest_seed}} NEXTEST_PROFILE=coverage cargo llvm-cov nextest --locked -p {{crate}} {{test_targets}} {{cov_filter}} --summary-only

# Print the crate names accepted by `just cov-crate`.
cov-crate-list: _crates

# Install pinned `cargo-llvm-cov`, used by `just cov`, `just cov-floors` and `just cov-crate`.
cov-install: _check-sccache
    cargo install cargo-llvm-cov --locked --version =0.9.1

[private]
_crates: _check-python3
    @{{cargo_metadata}} | python3 -IB just/deps.py list

# Run the example service (`init <dir>`, `serve <config>` or `add <config> <caller> <delta>`).
[positional-arguments]
example-counter +args: _check-sccache
    cargo run --locked -q -p pepa-example-counter --bin counter -- "$@"

# Print the subcommands accepted by `just example-counter`.
example-counter-list:
    @printf '%s\n' init serve add

# Regenerate all generated files.
[script]
gen: _check-sccache
    # Left untouched when unchanged, and never half-written.
    mkdir -p target/gen
    tmp=$(mktemp target/gen/out.XXXXXX)
    trap 'rm -f "$tmp"' EXIT
    chmod 644 "$tmp"
    cargo run --locked -q -p pepa-lifecycle --example gen_doc > "$tmp"
    cmp -s "$tmp" {{generated_lifecycle}} || mv "$tmp" {{generated_lifecycle}}

# Install pinned `sccache`, which every cargo build here runs through.
[script]
sccache-install:
    version=v0.20.1
    sha256=c9f6c5a3ae84d9da0956b28c357a365827bda33f3383647fc0b67484c74a5ea9
    name="sccache-$version-x86_64-unknown-linux-musl"
    bin="${CARGO_HOME:-$HOME/.cargo}/bin"
    if [ "$(uname -sm)" != "Linux x86_64" ]; then
        echo "error: only x86_64 Linux has a pinned build: see https://github.com/mozilla/sccache/releases" >&2
        exit 1
    fi
    download=$(mktemp -d)
    trap 'rm -rf "$download"' EXIT
    curl -sSfL -o "$download/$name.tar.gz" "https://github.com/mozilla/sccache/releases/download/$version/$name.tar.gz"
    echo "$sha256  $download/$name.tar.gz" | sha256sum --check --quiet
    tar -xzf "$download/$name.tar.gz" -C "$download"
    install -D -m 755 "$download/$name/sccache" "$bin/sccache"
    "$bin/sccache" --version
    [ "$(command -v sccache)" = "$bin/sccache" ] || echo "warning: $bin is not first on PATH for sccache" >&2

# Install pinned `cargo-nextest`, which runs the test suite.
nextest-install: _check-sccache
    cargo install cargo-nextest --locked --version =0.9.137
