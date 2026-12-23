"""Backs `just deps-check` and crate listing: enforces workspace dependency rules.

`cargo metadata --no-deps --format-version 1 | deps.py` inspects workspace
manifests without building and exits 1 when:

- a shipping crate takes a `NOT_SHIPPED` crate as a non-optional dependency or
  enables a `NOT_SHIPPED` crate or another crate's `testing` feature outside
  its own `testing` feature;
- a crate depends on `pepa-telemetry` with default features or enables `otlp`,
  which would force `otlp` onto every downstream service;
- `NOT_SHIPPED` names a crate missing from the workspace; or
- a crate other than `pepa-telemetry` records a metric (`counter!`, `gauge!` or
  `histogram!`), bypassing a downstream service's metric-description check.

Dev-dependencies may name any crate.
`deps.py list` reads the same metadata and prints workspace crate names one per line.
"""

import importlib.util
import json
from pathlib import Path
import re
import sys

NOT_SHIPPED = {"pepa-example-counter", "pepa-process-harness", "pepa-test-signals"}

METRIC_RECORDED = re.compile(r"(?<!\w)(counter|gauge|histogram)!\s*[(\[{]")


def load_mask_rust_non_code():
    path = Path(__file__).with_name("test-finder.py")
    spec = importlib.util.spec_from_file_location("test_finder", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"could not load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module._mask_rust_non_code


def main() -> int:
    metadata = json.load(sys.stdin)
    workspace_root = Path(metadata["workspace_root"])
    packages = {package["name"]: package for package in metadata["packages"]}
    if sys.argv[1:] == ["list"]:
        print(*sorted(packages), sep="\n")
        return 0
    mask_rust_non_code = load_mask_rust_non_code()
    failures = [
        f"{name}: listed in NOT_SHIPPED in just/deps.py but no workspace crate; fix or remove the name"
        for name in sorted(NOT_SHIPPED - set(packages))
    ]
    for name, package in sorted(packages.items()):
        dep_by_key = {}
        for dependency in package["dependencies"]:
            depended_on = dependency["name"]
            if "path" not in dependency or depended_on not in packages or dependency["kind"] == "dev":
                continue
            key = dependency.get("rename") or depended_on
            dep_by_key[key] = depended_on
            if name not in NOT_SHIPPED and "testing" in dependency["features"]:
                failures.append(
                    f"{name}: turns on `{depended_on}`'s `testing` feature for every service; "
                    "only its own `testing` feature or a dev-dependency may"
                )
            if depended_on in NOT_SHIPPED and name not in NOT_SHIPPED and not dependency["optional"]:
                failures.append(
                    f"{name}: depends on `{depended_on}`, which no service ships; make it optional "
                    "behind a `testing` feature, or a dev-dependency"
                )
            if depended_on == "pepa-telemetry" and (
                dependency["uses_default_features"]
                or {"default", "otlp"} & set(dependency["features"])
            ):
                failures.append(
                    f"{name}: takes `pepa-telemetry` with `otlp` on; set `default-features = false` "
                    "and name neither `default` nor `otlp`, so the service chooses"
                )
        if name not in NOT_SHIPPED:
            for feature, turns_on in sorted(package["features"].items()):
                if feature == "testing":
                    continue
                for entry in turns_on:
                    raw_target = entry.removeprefix("dep:").split("/")[0].removesuffix("?")
                    target = dep_by_key.get(raw_target, raw_target)
                    if target in NOT_SHIPPED or entry.split("/")[-1] == "testing":
                        failures.append(
                            f"{name}: feature `{feature}` turns on `{entry}`; only `testing` may "
                            "reach a crate no service ships"
                        )
        for feature, turns_on in sorted(package["features"].items()):
            for entry in turns_on:
                if "/" not in entry:
                    continue
                raw_target, enabled_feat = entry.split("/", 1)
                raw_target = raw_target.removeprefix("dep:").removesuffix("?")
                target = dep_by_key.get(raw_target, raw_target)
                if target == "pepa-telemetry" and enabled_feat in {"default", "otlp"}:
                    failures.append(
                        f"{name}: feature `{feature}` turns on `{entry}`; the service chooses `otlp` "
                        "in its own dependency on `pepa-telemetry`"
                    )
        if name == "pepa-telemetry":
            continue
        crate_dir = Path(package["manifest_path"]).parent
        for path in sorted(crate_dir.rglob("*.rs")):
            masked = mask_rust_non_code(path.read_text(encoding="utf-8"))
            for recorded in METRIC_RECORDED.finditer(masked):
                line_no = masked.count("\n", 0, recorded.start()) + 1
                failures.append(
                    f"{path.relative_to(workspace_root)}:{line_no}: `{name}` records a metric with "
                    f"`{recorded[1]}!`, which a service's check for undescribed metrics can't see; "
                    "report it through an observer trait, so the service records it"
                )
    for failure in failures:
        print(failure, file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
