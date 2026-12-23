"""Backs `just lint`: fails on Rust that compiles a checkout path into a binary.

`lint-checkout-paths.py <file>...` flags any `env!` or `option_env!` call naming
a Cargo checkout or target path variable (`CARGO_MANIFEST_DIR`,
`CARGO_MANIFEST_PATH`, `CARGO_BIN_EXE_*` or `CARGO_TARGET_TMPDIR`), so sccache
artifacts stay reusable across worktrees.
"""

import re
import sys

BLOCK_COMMENT = re.compile(r"/\*.*?\*/", re.DOTALL)
LINE_COMMENT = re.compile(r"//[^\n]*")
COMPILED_IN_PATH = re.compile(
    r'(?<!\w)(?:option_)?env!\s*[(\[{]\s*"(CARGO_MANIFEST_DIR|CARGO_MANIFEST_PATH|CARGO_BIN_EXE_[^"]*|CARGO_TARGET_TMPDIR)"'
)


def strip_comments(code: str) -> str:
    without_blocks = BLOCK_COMMENT.sub(
        lambda m: "\n" * m.group(0).count("\n"),
        code,
    )
    return LINE_COMMENT.sub("", without_blocks)


found = False
for name in sys.argv[1:]:
    with open(name, encoding="utf-8") as file:
        code = strip_comments(file.read())
    for match in COMPILED_IN_PATH.finditer(code):
        line = code.count("\n", 0, match.start()) + 1
        print(f"{name}:{line}: {match.group(1)}")
        found = True

if found:
    print(
        "Do not bake checkout paths in at compile time: read CARGO_MANIFEST_DIR"
        " at runtime in tests (via std::env::var), and locate test binaries"
        " relative to std::env::current_exe().",
        file=sys.stderr,
    )
    sys.exit(1)
