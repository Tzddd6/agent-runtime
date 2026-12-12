#!/usr/bin/env python3
"""Run the N3 side-by-side diagnostic inside a proven delegated cgroup layout."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bench", type=Path, required=True)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--label", required=True)
    parser.add_argument("--aiosd", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--diagnostic-root", type=Path, default=Path("/var/tmp/nn-bcae/diagnostic"))
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--blocks", type=int, default=6)
    return parser.parse_args(argv)


def validate(args):
    if not re.fullmatch(r"[A-Za-z0-9_-]+", args.label):
        raise ValueError("invalid label")
    if not 1 <= args.workers <= 32 or not 1 <= args.blocks <= 20:
        raise ValueError("workers or blocks outside the diagnostic bounds")
    if not args.source.is_dir() or not args.bench.is_file() or not args.aiosd.is_file():
        raise ValueError("source, bench or aiosd is missing")
    out = args.out.resolve()
    root = args.diagnostic_root.resolve()
    if not out.is_relative_to(root) or out == root:
        raise ValueError("output must be a new child of the diagnostic root")
    if out.exists():
        raise ValueError("output already exists")
    return out


def command(args, out):
    return [
        str(args.bench), "-I", "-B",
        str(args.source / "benchmarks_v2/nn/n3_side_by_side.py"), "run",
        "--label", args.label, "--source", str(args.source),
        "--aiosd", str(args.aiosd), "--cgroup-root", str(Path(os.environ["N3_LEAF"])),
        "--out", str(out), "--count", "160", "--workers", str(args.workers),
        "--blocks", str(args.blocks), "--warmup-blocks", "1",
        "--cooldown-s", "2", "--round-timeout-s", "120", "--route", "/api/status",
    ]


def remove_group(group: Path):
    if not group.exists():
        return
    groups = sorted([group, *(path for path in group.rglob("*") if path.is_dir())],
                    key=lambda item: len(item.parts), reverse=True)
    for scope in groups:
        kill = scope / "cgroup.kill"
        if kill.exists():
            try:
                kill.write_text("1")
            except OSError:
                pass
    expiry = time.monotonic() + 15
    while True:
        pending = []
        for scope in groups:
            events = scope / "cgroup.events"
            populated = None
            if events.exists():
                for line in events.read_text().splitlines():
                    if line.startswith("populated "):
                        populated = int(line.split()[1])
                        break
            if populated not in (None, 0):
                pending.append(scope)
        if not pending:
            break
        for scope in pending:
            try:
                (scope / "cgroup.kill").write_text("1")
            except OSError:
                pass
        if time.monotonic() >= expiry:
            raise OSError(f"cgroup {group} stayed populated: {pending}")
        time.sleep(.05)
    expiry = time.monotonic() + 5
    while True:
        try:
            for scope in groups:
                scope.rmdir()
            return
        except OSError:
            if time.monotonic() >= expiry:
                raise
            time.sleep(.05)


def cleanup(root: Path, original_subtree: str, coordinator: Path, leaf: Path,
            warning_path: Path | None = None):
    errors = []
    warnings = []
    try:
        if leaf.exists():
            remove_group(leaf)
    except OSError as exc:
        errors.append(f"leaf: {exc}")
    coordinator_remaining = False
    try:
        (root / "cgroup.procs").write_text(str(os.getpid()))
        if coordinator.exists():
            try:
                remove_group(coordinator)
            except OSError as exc:
                if "stayed populated" in str(exc):
                    errors.append(f"coordinator: {exc}")
                else:
                    # The measurement is complete and the transient systemd
                    # unit owns final cgroup teardown. Keep an empty-but-busy
                    # coordinator as an explicit warning, not a failed run.
                    warnings.append(f"coordinator: {exc}")
                    coordinator_remaining = True
        if coordinator_remaining:
            warnings.append("root subtree_control left unchanged for systemd unit teardown")
        else:
            (root / "cgroup.subtree_control").write_text(original_subtree)
    except OSError as exc:
        errors.append(f"coordinator: {exc}")
    if warnings and warning_path is not None:
        warning_path.write_text(json.dumps({"kind": "development-diagnostic",
                                            "warnings": warnings}, indent=2) + "\n")
    if errors:
        raise RuntimeError("; ".join(errors))


def main(argv=None):
    args = parse_args(argv)
    out = validate(args)
    sys.path.insert(0, str(args.source / "benchmarks_v2"))
    from isolation import prepare_delegation, process_cgroup

    root = process_cgroup("self")
    original_subtree = (root / "cgroup.subtree_control").read_text().strip()
    coordinator = root / "coordinator"
    leaf = root / "n3-aiosd"
    child = None
    try:
        prepare_delegation()
        if leaf.exists():
            raise RuntimeError("n3-aiosd already exists")
        leaf.mkdir()
        (leaf / "cgroup.subtree_control").write_text("+cpu +memory +pids")
        enabled = set((leaf / "cgroup.subtree_control").read_text().split())
        if not {"cpu", "memory", "pids"}.issubset(enabled):
            raise RuntimeError("n3-aiosd controllers were not enabled")
        os.environ["N3_LEAF"] = str(leaf)
        child = subprocess.Popen(command(args, out), cwd=args.source, start_new_session=True)
        return child.wait()
    finally:
        if child is not None and child.poll() is None:
            os.killpg(child.pid, signal.SIGKILL)
            child.wait()
        cleanup(root, original_subtree, coordinator, leaf, out / "cleanup-warning.json")


if __name__ == "__main__":
    raise SystemExit(main())
