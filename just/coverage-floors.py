"""Backs `just cov-floors`: holds each workspace crate's line coverage to its floor.

`coverage-floors.py <floors.toml> <llvm-cov summary.json>` sums the lines of each
workspace crate from `cargo-llvm-cov`'s JSON summary and prints them from the
least covered up. A crate below its floor fails the run, listing its files that
miss the most lines, and leaves the floors unchanged. Otherwise each floor rises
to its coverage rounded down to a whole percent, capped at `RATCHET_CAP`, and
the file records the day it was measured on.
"""

from datetime import date
import json
import math
from pathlib import Path
import re
import subprocess
import sys

FILES_SHOWN_PER_FAILING_CRATE = 5
FILES_SHOWN_TO_EXTEND = 10
RATCHET_CAP = 90
CRATE_ROW = re.compile(r'^"([^"]+)"\s*=\s*(\d+)$')
MEASURED_ON_ROW = re.compile(r"^measured_on\s*=\s*(\d{4}-\d{2}-\d{2})$")

HEADER = """\
# Each workspace crate's lowest line coverage, in whole percent, that
# `just cov-floors` accepts. The recipe raises floors up to 90% as coverage
# rises and records the day it measured on.
# Lower a floor by hand only when a change removes well-tested code or adds
# code no test run can execute, and say why in its commit.
"""


def parse_floors_toml(path):
    """Parse `measured_on` and `[crates]` without requiring Python 3.11's `tomllib`."""
    if not path.exists():
        return {}
    section = None
    crates = {}
    seen_measured_on = False
    for lineno, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        line = raw.split("#", 1)[0].strip()
        if not line:
            continue
        if line.startswith("["):
            if line != "[crates]":
                raise ValueError(
                    f"{path}:{lineno}: unknown section {line}; expected `[crates]`"
                )
            section = "crates"
            continue
        if section is None:
            if not MEASURED_ON_ROW.match(line):
                raise ValueError(
                    f"{path}:{lineno}: unknown top-level entry `{line}`; expected `measured_on = YYYY-MM-DD`"
                )
            if seen_measured_on:
                raise ValueError(f"{path}:{lineno}: duplicate `measured_on`")
            seen_measured_on = True
            continue
        matched = CRATE_ROW.match(line)
        if not matched:
            raise ValueError(f"{path}:{lineno}: invalid floor entry `{line}`")
        crate, floor = matched.group(1), int(matched.group(2))
        if crate in crates:
            raise ValueError(f"{path}:{lineno}: duplicate floor for `{crate}`")
        crates[crate] = floor
    return crates


def workspace_crates():
    metadata = json.loads(
        subprocess.run(
            ["cargo", "metadata", "--locked", "--no-deps", "--offline", "--format-version", "1"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout
    )
    directories = {
        Path(package["manifest_path"]).parent: package["name"]
        for package in metadata["packages"]
    }
    return sorted(directories.items(), key=lambda item: len(item[0].parts), reverse=True)


def crate_of(file_path, directories):
    for directory, crate in directories:
        if file_path.is_relative_to(directory):
            return crate
    return None


def read_crates(summary, directories):
    crates = {}
    for file in summary["data"][0]["files"]:
        file_path = Path(file["filename"])
        crate = crate_of(file_path, directories)
        lines = file["summary"]["lines"]
        count, covered = lines["count"], lines["covered"]
        if crate is None or count == 0:
            continue
        entry = crates.setdefault(crate, {"lines": 0, "covered": 0, "files": []})
        entry["lines"] += count
        entry["covered"] += covered
        entry["files"].append((count - covered, count, file_path))
    return crates


def percent(entry):
    return 100.0 * entry["covered"] / entry["lines"]


def relative(file_path):
    try:
        return file_path.relative_to(Path.cwd())
    except ValueError:
        return file_path


def print_files(files):
    for missed, lines, file_path in files:
        print(f"    {relative(file_path)}: {missed} of {lines} lines untested")


def print_table(crates, old_floors):
    print(f"{'crate':<24} {'lines':>7} {'covered':>8} {'floor':>6}")
    failing = []
    for crate, entry in sorted(crates.items(), key=lambda item: percent(item[1])):
        covered = percent(entry)
        floor = old_floors.get(crate)
        below = floor is not None and covered < floor
        if below:
            failing.append(crate)
        shown_floor = "new" if floor is None else str(floor)
        mark = "  BELOW" if below else ""
        print(f"{crate:<24} {entry['lines']:>7} {covered:>7.2f}% {shown_floor:>6}{mark}")
    print()
    return failing


def raised_floors(crates, old_floors):
    return {
        crate: max(old_floors.get(crate, 0), min(math.floor(percent(entry)), RATCHET_CAP))
        for crate, entry in crates.items()
    }


def print_changes(new_floors, old_floors):
    raised = [
        f"{crate} {old_floors[crate]} to {floor}"
        for crate, floor in sorted(new_floors.items())
        if crate in old_floors and floor > old_floors[crate]
    ]
    added = sorted(set(new_floors) - set(old_floors))
    dropped = sorted(set(old_floors) - set(new_floors))
    if raised:
        print("Raised crate floors: " + ", ".join(raised) + ".")
    if added:
        print("New crate floors: " + ", ".join(f"{crate} {new_floors[crate]}" for crate in added) + ".")
    if dropped:
        print("Dropped crate floors, as none has the name now: " + ", ".join(dropped) + ".")


def write_floors(floors_path, crate_floors):
    body = "".join(f'"{crate}" = {floor}\n' for crate, floor in sorted(crate_floors.items()))
    Path(floors_path).write_text(
        f"{HEADER}measured_on = {date.today().isoformat()}\n\n[crates]\n{body}",
        encoding="utf-8",
    )


def main(floors_path, rust_summary_path):
    directories = workspace_crates()
    crates = read_crates(json.loads(Path(rust_summary_path).read_text(encoding="utf-8")), directories)
    if not crates:
        print("No file of the summary is in a workspace crate.", file=sys.stderr)
        return 1

    try:
        old_crate_floors = parse_floors_toml(Path(floors_path))
    except ValueError as err:
        print(err, file=sys.stderr)
        return 1

    crate_names = {crate for _, crate in directories}
    unmeasured = sorted(
        crate for crate in old_crate_floors if crate in crate_names and crate not in crates
    )
    if unmeasured:
        print(
            "No lines measured in crates that have floors: "
            + ", ".join(unmeasured)
            + "; remove the floor by hand if that's meant.",
            file=sys.stderr,
        )
        return 1

    failing = print_table(crates, old_crate_floors)
    if failing:
        for crate in failing:
            print(
                f"The crate {crate} fell below its floor of {old_crate_floors[crate]}%; its files missing the most:"
            )
            files = sorted(crates[crate]["files"], key=lambda file: file[0], reverse=True)
            print_files(files[:FILES_SHOWN_PER_FAILING_CRATE])
        print(f"\nThe floors in {floors_path} are unchanged.", file=sys.stderr)
        return 1

    new_crate_floors = raised_floors(crates, old_crate_floors)
    write_floors(floors_path, new_crate_floors)
    print_changes(new_crate_floors, old_crate_floors)

    print("\nThe files with the most lines no test runs:")
    every_file = sorted(
        (file for entry in crates.values() for file in entry["files"]),
        key=lambda file: file[0],
        reverse=True,
    )
    print_files(every_file[:FILES_SHOWN_TO_EXTEND])
    return 0


if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("usage: coverage-floors.py <floors.toml> <llvm-cov summary.json>", file=sys.stderr)
        sys.exit(2)
    sys.exit(main(sys.argv[1], sys.argv[2]))
