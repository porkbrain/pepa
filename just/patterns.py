"""Backs `just patterns-check`; checks `docs/patterns/` index, sections, paths and tests."""

import importlib.util
import pathlib
import re
import sys

PATTERNS = pathlib.Path("docs/patterns")
INDEX = PATTERNS / "README.md"
REQUIRED_HEADINGS = (
    "## Problem",
    "## How to recognise it",
    "## Pick",
    "## Rejected",
    "## Example",
)
LINK = re.compile(r"\[[^\]]+\]\(([^)#]+)(?:#[^)]*)?\)")
CODE_SPAN = re.compile(r"`([^`\n]+)`")
FENCE = re.compile(r"^\s*(`{3,}|~{3,})")
REPO_ROOTS = (
    "crates/",
    "docs/",
    "examples/",
    "just/",
)
TEST_REF = re.compile(r"^([^\s:]+)::(\w+)$")


def load_test_finder():
    path = pathlib.Path(__file__).with_name("test-finder.py")
    spec = importlib.util.spec_from_file_location("test_finder", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"could not load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def non_fenced_lines(path, text, faults):
    fence = None
    opened_at = 0
    for number, line in enumerate(text.splitlines(), 1):
        match = FENCE.match(line)
        if match:
            marker = match.group(1)
            rest = line[match.end() :]
            if fence is None:
                fence = (marker[0], len(marker))
                opened_at = number
            elif marker[0] == fence[0] and len(marker) >= fence[1] and not rest.strip():
                fence = None
            continue
        if fence is None:
            yield number, line
    if fence is not None:
        faults.append(f"{path}:{opened_at}: unclosed code fence")


def looks_like_repo_path(token):
    return token.startswith(REPO_ROOTS) and " " not in token


def check_index(pattern_files):
    faults = []
    if not INDEX.is_file():
        return [f"{INDEX}: missing patterns index"]
    text = INDEX.read_text(encoding="utf-8")
    linked = set()
    for number, line in non_fenced_lines(INDEX, text, faults):
        for target in LINK.findall(CODE_SPAN.sub("", line)):
            if target.startswith(("http://", "https://", "mailto:")):
                continue
            resolved = (INDEX.parent / target).resolve()
            if not resolved.exists():
                faults.append(f"{INDEX}:{number}: link target `{target}` does not exist")
            else:
                linked.add(resolved)
    for path in pattern_files:
        if path.resolve() not in linked:
            faults.append(f"{INDEX}: does not link `{path.name}`")
    return faults


def check_pattern(path, functions):
    faults = []
    text = path.read_text(encoding="utf-8")
    headings = set()
    paths_checked = 0
    tests_checked = 0
    for number, line in non_fenced_lines(path, text, faults):
        stripped = line.strip()
        if stripped.startswith("## "):
            headings.add(stripped)
        for span in CODE_SPAN.findall(line):
            if "::" in span:
                left = span.split("::", 1)[0]
                if "/" in left:
                    test_match = TEST_REF.match(span)
                    if not test_match:
                        faults.append(f"{path}:{number}: malformed test reference `{span}`")
                        continue
                    file, name = test_match.groups()
                    tests_checked += 1
                    names = functions(file)
                    if names is None:
                        faults.append(f"{path}:{number}: test names `{file}`, which doesn't exist")
                    elif name not in names:
                        faults.append(f"{path}:{number}: `{span}` matches no test in `{file}`")
                    continue
            if looks_like_repo_path(span):
                paths_checked += 1
                if not pathlib.Path(span).exists():
                    faults.append(f"{path}:{number}: path `{span}` does not exist")
    for heading in REQUIRED_HEADINGS:
        if heading not in headings:
            faults.append(f"{path}: missing required section `{heading}`")
    if paths_checked == 0:
        faults.append(f"{path}: names no code path")
    if tests_checked == 0:
        faults.append(f"{path}: names no test")
    return faults


def main():
    if not PATTERNS.is_dir():
        print(f"{PATTERNS}: directory missing", file=sys.stderr)
        return 1
    test_finder = load_test_finder()
    functions = test_finder.functions_in()
    pattern_files = sorted(path for path in PATTERNS.glob("*.md") if path.name != "README.md")
    faults = check_index(pattern_files)
    for path in pattern_files:
        faults.extend(check_pattern(path, functions))
    for fault in faults:
        print(fault, file=sys.stderr)
    return 1 if faults else 0


if __name__ == "__main__":
    sys.exit(main())
