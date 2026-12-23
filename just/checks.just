# Checks that recipes depend on, so each runs once per `just` invocation.

# Verify sccache, which .cargo/config.toml shares compiled crates across worktrees with, is on PATH.
[private]
_check-sccache:
    @command -v sccache > /dev/null || { echo "error: run \`just sccache-install\` first" >&2; exit 1; }

# Verify python3, which the check scripts in just/ run on, is on PATH.
[private]
_check-python3:
    @command -v python3 > /dev/null || { echo "error: python3 is not installed: apt install python3, or brew install python3" >&2; exit 1; }

# Verify cargo-nextest is installed.
[private]
_check-nextest:
    @command -v cargo-nextest > /dev/null || { echo "error: run \`just nextest-install\` first" >&2; exit 1; }

# Verify cargo-llvm-cov is installed.
[private]
_check-llvm-cov:
    @command -v cargo-llvm-cov > /dev/null || { echo "error: run \`just cov-install\` first" >&2; exit 1; }
