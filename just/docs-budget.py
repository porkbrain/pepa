"""Checks documentation word, line and sentence budgets (`just docs-budget`).

Fails on any `*README.md` exceeding `HARD_WORDS` or `HARD_LINES` or any other
Markdown doc (excluding `docs/generated/`) exceeding `HARD_OTHER_DOC_LINES`,
and prints soft warnings above `SOFT_WORDS` or `SOFT_SENTENCE_WORDS`.
"""

import pathlib
import re
import subprocess
import sys

HARD_WORDS = 1800
SOFT_WORDS = 1500
HARD_LINES = 350
HARD_OTHER_DOC_LINES = 500
SOFT_SENTENCE_WORDS = 65

FENCE = re.compile(r"^\s*(`{3,}|~{3,})(.*)$")
SENTENCE_SPLIT = re.compile(r"(?<=[.!?])\s+(?=[A-Z`*\"(\[])")


def check_sentences(rel: str, lines: list[str]) -> None:
    fence: tuple[str, int] | None = None
    for lineno, line in enumerate(lines, 1):
        m = FENCE.match(line)
        if m:
            marker, info = m.group(1), m.group(2).strip()
            if fence is None:
                if not (marker[0] == "`" and "`" in info):
                    fence = (marker[0], len(marker))
            elif marker[0] == fence[0] and len(marker) >= fence[1] and not info:
                fence = None
            continue
        if fence is not None:
            continue
        stripped = line.strip()
        if stripped.startswith("|"):
            continue
        for sentence in SENTENCE_SPLIT.split(stripped):
            words = len(sentence.split())
            if words > SOFT_SENTENCE_WORDS:
                print(
                    f"warning: {rel}:{lineno}: {words}-word sentence, over {SOFT_SENTENCE_WORDS}-word soft budget",
                    file=sys.stderr,
                )


def main() -> int:
    readmes = subprocess.check_output(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard", "--", "*README.md"],
        text=True,
    ).splitlines()
    status = 0
    for rel in readmes:
        path = pathlib.Path(rel)
        if not path.is_file():
            continue
        text = path.read_text(encoding="utf-8")
        words = len(text.split())
        lines = text.splitlines()
        line_count = len(lines)
        if words > HARD_WORDS or line_count > HARD_LINES:
            print(
                f"{rel}: {words} words, {line_count} lines, over {HARD_WORDS:,} words or {HARD_LINES} lines",
                file=sys.stderr,
            )
            status = 1
        elif words > SOFT_WORDS:
            print(
                f"warning: {rel}: {words} words, over {SOFT_WORDS}-word soft budget",
                file=sys.stderr,
            )
        check_sentences(rel, lines)

    readme_set = set(readmes)
    other_docs = subprocess.check_output(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard", "--", "*.md"],
        text=True,
    ).splitlines()
    for rel in other_docs:
        if rel in readme_set or rel.startswith("docs/generated/"):
            continue
        path = pathlib.Path(rel)
        if not path.is_file():
            continue
        lines = path.read_text(encoding="utf-8").splitlines()
        line_count = len(lines)
        if line_count > HARD_OTHER_DOC_LINES:
            print(
                f"{rel}: {line_count} lines, over {HARD_OTHER_DOC_LINES} lines",
                file=sys.stderr,
            )
            status = 1
        check_sentences(rel, lines)

    return status


if __name__ == "__main__":
    sys.exit(main())
