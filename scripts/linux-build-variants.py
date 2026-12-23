#!/usr/bin/env python3
"""Build isolated Linux qualification artifacts; never install or publish them."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys

TARGET = "x86_64-unknown-linux-gnu"
SCHEMA = "ox.linux-build-variant.v1"


def call(args, cwd=None, env=None):
    return subprocess.check_output(args, cwd=cwd, env=env, text=True).strip()


def digest(path):
    h = hashlib.sha256()
    with open(path, "rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def source(root):
    root = Path(root).resolve(strict=True)
    if call(["git", "rev-parse", "--show-toplevel"], root) != str(root):
        raise ValueError("source must be an exact Git checkout root")
    if call(["git", "status", "--porcelain", "--untracked-files=normal"], root):
        raise ValueError("source changes and untracked inputs must be resolved before qualification")
    return {"root": str(root), "commit": call(["git", "rev-parse", "HEAD"], root)}


def components(ox, helper, fixture):
    return [
        {"name": "runtime", "root": ox, "manifest": "oxnet-runtime/Cargo.toml", "bin": "oxnet-runtime", "features": ["linux-vendored-openssl"]},
        {"name": "client", "root": ox, "manifest": "client/Cargo.toml", "bin": "oxv1-client", "features": []},
        {"name": "helper", "root": helper, "manifest": "rust-src/monosystem/Cargo.toml", "bin": "monosystem",
         "features": ["ox-native-pair-test-support"] if fixture else []},
    ]


def command(component, variant, target_dir):
    cmd = ["cargo", "build" if variant == "modern" else "zigbuild", "--release", "--locked",
           "--target", TARGET if variant == "modern" else TARGET + ".2.31",
           "--manifest-path", str(Path(component["root"]) / component["manifest"]),
           "--target-dir", str(target_dir), "--bin", component["bin"]]
    if component["features"]:
        cmd += ["--features", ",".join(component["features"])]
    return cmd


def parse_needs(text):
    needs = []
    active = False
    for line in text.splitlines():
        if line.startswith("Version needs section"):
            active = True
        elif line.startswith("Version "):
            active = False
        if not active:
            continue
        match = re.search(r"Name: (\S+)\s+Flags: (\S+)", line)
        if match:
            needs.append({"name": match[1], "weak": match[2] == "WEAK"})
    return sorted(needs, key=lambda item: (item["name"], item["weak"]))


def abi_refusals(needs, variant):
    bad = []
    for need in needs:
        name = need["name"]
        if not name.startswith("GLIBC_"):
            continue
        version = (2, 36) if name == "GLIBC_ABI_DT_RELR" else None
        if re.fullmatch(r"GLIBC_\d+(?:\.\d+)+", name):
            version = tuple(map(int, name[6:].split(".")))
        if version is None or (variant == "gnu231" and not need["weak"] and version > (2, 31)):
            bad.append(name)
    return bad


def audit(binary, variant, evidence):
    with binary.open("rb") as stream:
        magic = stream.read(4)
    if magic != b"\x7fELF":
        raise ValueError("expected an ELF artifact: " + str(binary))
    reports = {}
    for name, options in [("versions", ["--version-info", "--wide"]),
                          ("dynamic", ["--dynamic", "--wide"]),
                          ("program", ["--program-headers", "--wide"]),
                          ("symbols", ["--dyn-syms", "--wide"])]:
        reports[name] = call(["readelf"] + options + [str(binary)])
        (evidence / (binary.name + "." + name + ".txt")).write_text(reports[name] + "\n")
    needs = parse_needs(reports["versions"])
    refused = abi_refusals(needs, variant)
    if refused:
        raise ValueError("ABI qualification refused: " + ", ".join(refused))
    return {"sha256": digest(binary), "bytes": binary.stat().st_size,
            "glibc_needs": [need for need in needs if need["name"].startswith("GLIBC_")],
            "abi_needs": needs,
            "needed": re.findall(r"Shared library: \[([^]]+)\]", reports["dynamic"]),
            "interpreter": re.findall(r"Requesting program interpreter: ([^]]+)", reports["program"]),
            "runtime_qualified": False}


def dependency_contract(metadata):
    nodes = {node["id"]: node for node in metadata["resolve"]["nodes"]}
    packages = []
    for package in metadata["packages"]:
        packages.append({"name": package["name"], "version": package["version"],
                         "source": package["source"],
                         "features": sorted(nodes.get(package["id"], {}).get("features", []))})
    return sorted(packages, key=lambda p: (p["name"], p["version"], p["source"] or ""))


def compare(left, right):
    for value in (left, right):
        if value.get("schema") != SCHEMA or value.get("status") != "built":
            raise ValueError("both receipts must describe completed variant builds")
    if {left["variant"], right["variant"]} != {"modern", "gnu231"}:
        raise ValueError("comparison requires one modern and one gnu231 receipt")
    if left["contract"] != right["contract"]:
        raise ValueError("source, compiler, dependency or feature contracts differ")
    return {"schema": "ox.linux-build-comparison.v1", "same_build_contract": True,
            "runtime_qualified": False}


def reuse_cache(receipt, variant):
    if receipt.get("schema") != SCHEMA or receipt.get("status") not in ("built", "failed"):
        raise ValueError("cache reuse requires a completed or failed qualification receipt")
    if receipt.get("variant") != variant or receipt["contract"].get("target") != TARGET:
        raise ValueError("cache reuse cannot cross ABI variants or target architectures")
    return Path(receipt.get("cache", str(Path(receipt["output"]) / "target"))).resolve()


def ambient_overrides(env):
    return sorted(key for key, value in env.items() if value and
                  (key in ("RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS", "RUSTC", "RUSTC_WRAPPER", "RUSTC_WORKSPACE_WRAPPER", "CC", "CXX", "CFLAGS", "CXXFLAGS", "LDFLAGS")
                   or key.startswith(("PKG_CONFIG", "OPENSSL_", "X86_64_UNKNOWN_LINUX_GNU_OPENSSL_", "CARGO_TARGET_", "CARGO_PROFILE_", "CARGO_BUILD_RUST", "CARGO_FEATURE_", "CC_", "CXX_", "CFLAGS_", "CXXFLAGS_"))))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--variant", choices=["modern", "gnu231"])
    parser.add_argument("--helper-source", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--pair-fixture", action="store_true")
    parser.add_argument("--run", action="store_true")
    parser.add_argument("--reuse-cache-from", type=Path, help="reuse only this same-variant receipt's derived Cargo target directories")
    parser.add_argument("--compare", nargs=2, type=Path, metavar=("MODERN", "GNU231"))
    args = parser.parse_args()
    if args.compare:
        if args.run or args.variant or args.helper_source or args.output or args.pair_fixture or args.reuse_cache_from:
            parser.error("--compare cannot be combined with build options")
        print(json.dumps(compare(*(json.loads(p.read_text()) for p in args.compare)), indent=2))
        return
    if not args.variant or not args.helper_source or not args.output:
        parser.error("--variant, --helper-source and --output are required")
    ox = source(Path(__file__).resolve().parent.parent)
    helper = source(args.helper_source)
    output = args.output.resolve()
    if any(part in ("tmp", "private/tmp") for part in output.parts):
        raise ValueError("qualification output must use persistent storage")
    if output.exists():
        raise ValueError("output must be unused; retained attempts are never overwritten")
    if any(output.is_relative_to(Path(s["root"])) for s in (ox, helper)):
        raise ValueError("qualification output must be outside the source checkouts")
    target_root = output / "target"
    if args.reuse_cache_from:
        target_root = reuse_cache(json.loads(args.reuse_cache_from.read_text()), args.variant)
        if target_root.is_symlink() or not target_root.is_dir() or "tmp" in target_root.parts:
            raise ValueError("cache must be a retained persistent target directory")
        if any(target_root.is_relative_to(Path(s["root"])) for s in (ox, helper)):
            raise ValueError("qualification cache must be outside source checkouts")
    entries = components(ox["root"], helper["root"], args.pair_fixture)
    contract = {"target": TARGET, "profile": "pair-fixture" if args.pair_fixture else "production",
                "sources": {"oxv1": ox["commit"], "helper": helper["commit"]}, "components": {}}
    for entry in entries:
        manifest = Path(entry["root"]) / entry["manifest"]
        lock = manifest.parent / "Cargo.lock"
        contract["components"][entry["name"]] = {"manifest_sha256": digest(manifest), "lock_sha256": digest(lock),
                                                     "features": entry["features"], "default_features": True}
    plan = {"schema": SCHEMA, "variant": args.variant, "status": "planned", "contract": contract,
            "output": str(output), "cache": str(target_root),
            "reuse_receipt_sha256": digest(args.reuse_cache_from) if args.reuse_cache_from else None,
            "commands": [command(c, args.variant, target_root / c["name"]) for c in entries],
            "runtime_qualified": False}
    if not args.run:
        print(json.dumps(plan, indent=2))
        return
    if platform.system() != "Linux" or platform.machine() not in ("x86_64", "amd64"):
        raise ValueError("execute this qualification on a Linux x86_64 build host")
    overrides = ambient_overrides(os.environ)
    if overrides:
        raise ValueError("ambient toolchain overrides require an explicit reviewed build recipe: " + ", ".join(sorted(overrides)))
    output.mkdir(parents=True, mode=0o700)
    evidence = output / "evidence"
    artifacts = output / "files"
    evidence.mkdir(); artifacts.mkdir()
    receipt = output / "build.json"
    receipt.write_text(json.dumps(plan, indent=2) + "\n")
    lock = None
    try:
        import fcntl
        target_root.mkdir(parents=True, exist_ok=True)
        lock = (target_root / ".ox-qualification.lock").open("a+")
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        contract["rustc"] = call(["rustc", "-Vv"])
        plan["tools"] = {"cargo": call(["cargo", "--version"]),
                         "cc": call(["cc", "--version"]), "cxx": call(["c++", "--version"]),
                         "readelf": call(["readelf", "--version"]),
                         "build_host_glibc": call(["getconf", "GNU_LIBC_VERSION"]),
                         "build_host_kernel": platform.release()}
        if args.variant == "gnu231":
            plan["tools"].update(zig=call(["zig", "version"]), zigbuild=call(["cargo-zigbuild", "--version"]))
        plan["artifacts"] = {}
        for entry, cmd in zip(entries, plan["commands"]):
            metadata_cmd = ["cargo", "metadata", "--locked", "--format-version", "1", "--filter-platform", TARGET,
                            "--manifest-path", str(Path(entry["root"]) / entry["manifest"])]
            if entry["features"]:
                metadata_cmd += ["--features", ",".join(entry["features"])]
            metadata = json.loads(call(metadata_cmd, cwd=entry["root"]))
            contract["components"][entry["name"]]["dependencies"] = dependency_contract(metadata)
            with (evidence / (entry["name"] + ".build.log")).open("w") as log:
                subprocess.run(cmd, cwd=entry["root"], stdout=log, stderr=subprocess.STDOUT, check=True)
            binary = target_root / entry["name"] / TARGET / "release" / entry["bin"]
            target = artifacts / entry["bin"]
            shutil.copy2(binary, target)
            plan["artifacts"][entry["name"]] = audit(target, args.variant, evidence)
        if source(ox["root"]) != ox or source(helper["root"]) != helper:
            raise ValueError("source changed while building; artifacts are not qualified")
        plan["status"] = "built"
    except Exception as error:
        plan["status"] = "failed"
        plan["error"] = str(error)
        raise
    finally:
        receipt.write_text(json.dumps(plan, indent=2) + "\n")
        if lock is not None:
            lock.close()
    print(json.dumps({"receipt": str(receipt), "status": plan["status"], "runtime_qualified": False}))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.CalledProcessError, KeyError) as error:
        print("Error: " + str(error), file=sys.stderr)
        sys.exit(1)
