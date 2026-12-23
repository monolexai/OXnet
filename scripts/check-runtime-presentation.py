#!/usr/bin/env python3
"""Check the OXnet runtime entry points and shared painter bundle."""

from pathlib import Path
import argparse
import json
import shlex
import subprocess
import sys
import tomllib


ROOT = Path(__file__).resolve().parent.parent
EXPECTED_OSOX_SHA = "38f3c6ab3bbf8d1778dc5fcd838e22364dfd5409"
OBSOLETE = {"oxv1-runtime-tui", "tui", "crossterm", "monolex-tui"}
EXPECTED_BUILDS = {
    ("$ox_repo/oxnet-runtime/Cargo.toml", None, "oxnet-runtime"),
    ("$ox_repo/vendor/OSOX/Cargo.toml", "ox-tui", "ox"),
    ("$ox_repo/client/Cargo.toml", None, None),
}
EXPECTED_BUNDLE = {
    "$ox_bundle/oxnet-runtime": "$ox_repo/oxnet-runtime/target/release/oxnet-runtime",
    "$ox_bundle/ox-tui": "$ox_repo/vendor/OSOX/target/release/ox",
    "$ox_bundle/oxv1-client": "$ox_repo/client/target/release/oxv1-client",
}


def runtime_shape(raw: bytes) -> tuple[set[str], set[str], set[str]]:
    manifest = tomllib.loads(raw.decode())
    bins = {target["name"] for target in manifest.get("bin", [])}
    features = set(manifest.get("features", {}))
    dependencies = set(manifest.get("dependencies", {}))
    return bins, features, dependencies


def release_builds(raw: str) -> set[tuple[str | None, str | None, str | None]]:
    builds = set()
    for line in raw.splitlines():
        words = shlex.split(line, comments=True)
        if words[:2] != ["cargo", "build"] or "--release" not in words:
            continue
        value = lambda flag: words[words.index(flag) + 1] if flag in words else None
        builds.add((value("--manifest-path"), value("-p"), value("--bin")))
    return builds


def bundle_installs(raw: str) -> dict[str, str]:
    installs = {}
    for line in raw.splitlines():
        words = shlex.split(line, comments=True)
        if words[:3] != ["install", "-m", "755"] or len(words) != 5:
            continue
        source, destination = words[3:]
        if destination.startswith("$ox_bundle/"):
            installs[destination] = source
    return installs


def check_negative_fixture() -> None:
    fixture = b'''\
[[bin]]
name = "oxv1-runtime"
path = "src/main.rs"
[[bin]]
name = "oxv1-runtime-tui"
path = "src/bin/oxv1-runtime-tui.rs"
required-features = ["tui"]
[features]
default = []
tui = ["dep:crossterm", "dep:monolex-tui"]
[dependencies]
crossterm = { version = "0.28", optional = true }
monolex-tui = { path = "crates/monolex-tui", optional = true }
'''
    bins, features, dependencies = runtime_shape(fixture)
    found = (bins | features | dependencies) & OBSOLETE
    assert found == OBSOLETE, f"negative fixture did not expose all obsolete names: {found}"


def cargo_gates() -> None:
    manifest = ROOT / "oxnet-runtime/Cargo.toml"
    metadata = subprocess.run(
        ["cargo", "metadata", "--manifest-path", str(manifest), "--no-deps", "--format-version", "1"],
        check=True,
        capture_output=True,
        text=True,
    )
    package = next(
        item for item in json.loads(metadata.stdout)["packages"]
        if item["name"] == "oxnet-runtime"
    )
    targets = {
        (target["name"], target["src_path"], tuple(target["kind"]))
        for target in package["targets"]
        if target["kind"] == ["bin"]
    }
    source = str((ROOT / "oxnet-runtime/src/main.rs").resolve())
    expected = {(name, source, ("bin",)) for name in ("oxnet-runtime", "oxv1-runtime")}
    assert targets == expected, f"runtime metadata targets changed: {sorted(targets)}"
    assert "tui" not in package["features"], package["features"]
    assert not ({dependency["name"] for dependency in package["dependencies"]} & {"crossterm", "monolex-tui"})

    subprocess.run(
        ["cargo", "check", "--manifest-path", str(manifest), "--all-targets", "-j1"],
        check=True,
    )
    retired = subprocess.run(
        ["cargo", "check", "--manifest-path", str(manifest), "--features", "tui", "-j1"],
        capture_output=True,
        text=True,
    )
    assert retired.returncode != 0, "retired tui feature was silently accepted"
    assert "does not contain this feature" in retired.stderr and "tui" in retired.stderr, retired.stderr


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--cargo",
        action="store_true",
        help="run serialized Cargo gates only after the parent grants the Cargo lane",
    )
    args = parser.parse_args()
    submodule = subprocess.run(
        ["git", "-C", str(ROOT / "vendor/OSOX"), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    assert submodule == EXPECTED_OSOX_SHA, f"OSOX checkout changed: {submodule}"
    for relative in (
        "client/Cargo.toml",
        "oxv1-json/Cargo.toml",
        "oxnet-runtime/Cargo.toml",
        "oxv1-wire/Cargo.toml",
    ):
        manifest = tomllib.loads((ROOT / relative).read_text())
        pins = {
            dependency["rev"]
            for dependency in manifest.get("dependencies", {}).values()
            if isinstance(dependency, dict)
            and dependency.get("git") == "https://github.com/monolexai/OSOX.git"
        }
        assert pins == {EXPECTED_OSOX_SHA}, f"OSOX pins changed in {relative}: {sorted(pins)}"
    check_negative_fixture()
    bins, features, dependencies = runtime_shape(
        (ROOT / "oxnet-runtime/Cargo.toml").read_bytes()
    )
    assert bins == {"oxnet-runtime", "oxv1-runtime"}, f"runtime bins changed: {sorted(bins)}"
    found = (bins | features | dependencies) & OBSOLETE
    assert not found, f"obsolete runtime presentation remains: {sorted(found)}"

    build_script = (ROOT / "scripts/build-ox1.sh").read_text()
    builds = release_builds(build_script)
    assert builds == EXPECTED_BUILDS, f"official release builds changed: {sorted(builds)}"
    installs = bundle_installs(build_script)
    assert installs == EXPECTED_BUNDLE, f"official bundle changed: {installs}"

    if args.cargo:
        cargo_gates()
    print("PASS runtime bin=oxv1-runtime features=default bundle=oxv1-runtime,ox-tui,oxv1-client")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (AssertionError, KeyError, IndexError, tomllib.TOMLDecodeError) as error:
        print(f"FAIL {error}", file=sys.stderr)
        raise SystemExit(1)
