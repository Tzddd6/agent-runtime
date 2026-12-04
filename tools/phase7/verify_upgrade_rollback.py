"""Offline, process-isolated Phase 7 compatibility and rollback matrix."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import zipfile

from backup import MANIFEST, create_backup, preflight_direct_rollback, restore_backup, verify_backup
from fault_checks import direct_python, run_faults
from release_probe import verify_release


PHASE1 = "340efa30ee272a261e854bddb0fa706ca253b9cb"
R6 = "db1aff9aacad0b57a0abe3843b8eef55d80c6d64"
HERE = Path(__file__).resolve().parent


class Blocked(RuntimeError):
    """An input or platform capability required for this cell is absent."""


def sha256(path):
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def clean_env(backend):
    names = ("PATH", "SYSTEMROOT", "WINDIR", "COMSPEC", "TEMP", "TMP", "TMPDIR",
             "LANG", "LC_ALL", "LD_LIBRARY_PATH", "AIOS_WORKER_BIN", "AIOS_MODEL_SERVICE_BIN")
    inherited = {name: os.environ[name] for name in names if name in os.environ}
    inherited.update(AIOS_BACKEND=backend, PYTHONUTF8="1", PYTHONDONTWRITEBYTECODE="1")
    return inherited


def identity(record):
    """Persist stable record identifiers instead of complete application responses."""
    return {key: record[key] for key in ("generation", "chat_id", "zip", "attachment",
                                         "knowledge", "contexts", "lsfs", "nested_jobs", "workflow")
            if key in record}


class Matrix:
    def __init__(self, args):
        self.args = args
        self.cells = {}
        self.run_dir = args.work
        self.evidence_dir = args.out
        self.command_number = 0
        self.redactions = [(str(args.r6_root), "<r6-root>"), (str(args.current_root), "<current-root>"),
                           (str(args.work), "<work>"), (str(args.out), "<evidence>"),
                           (str(Path.home()), "<home>"), (sys.executable, "<python>"),
                           (sys.prefix, "<python-environment>")]
        for path in (args.wheel, args.aiosd, args.cgroup_root):
            if path:
                self.redactions.append((str(path), "<" + path.name + ">"))
        for name in ("AIOS_WORKER_BIN", "AIOS_MODEL_SERVICE_BIN"):
            if os.environ.get(name):
                self.redactions.append((os.environ[name], "<" + name.lower() + ">"))

    def redact(self, value):
        if isinstance(value, str):
            for actual, token in sorted(self.redactions, key=lambda row: -len(row[0])):
                value = value.replace(actual, token).replace(actual.replace("\\", "/"), token)
            return value
        if isinstance(value, dict):
            return {k: self.redact(v) for k, v in value.items()}
        if isinstance(value, (list, tuple)):
            return [self.redact(item) for item in value]
        return value

    def cell(self, name, action):
        start = time.monotonic()
        try:
            result = action()
            row = {"status": "pass", "details": self.redact(result)}
        except Blocked as exc:
            row = {"status": "blocked", "reason": self.redact(str(exc))}
        except Exception as exc:
            row = {"status": "fail", "reason": self.redact(f"{type(exc).__name__}: {exc}")}
        row["seconds"] = round(time.monotonic() - start, 6)
        self.cells[name] = row
        print(f"{row['status']:7s} {name}", flush=True)
        return result if row["status"] == "pass" else None

    def probe(self, target, action, data_root, *, generation=None, records=None):
        root, backend = target
        self.command_number += 1
        stem = f"{self.command_number:02d}-{action}"
        command = [sys.executable, "-B", "-s", str(HERE / "version_probe.py"),
                   "--project-root", str(root), "--data-root", str(data_root),
                   "--backend", backend, "--action", action]
        if self.cells["final.cgroup"]["status"] == "pass" and root == self.args.current_root:
            command += ["--cgroup-root", str(self.args.cgroup_root)]
        if generation:
            command += ["--generation", generation]
        if records is not None:
            expected = self.run_dir / f"{stem}-expected.json"
            write_json(expected, records)
            command += ["--expected", str(expected)]
        start = time.monotonic()
        logname = self.evidence_dir / f"{stem}.json"
        try:
            process = subprocess.run(command, cwd=root, env=clean_env(backend),
                                     capture_output=True, encoding="utf-8", errors="replace", timeout=120)
        except subprocess.TimeoutExpired:
            write_json(logname, {"command": self.redact(command), "exit_code": None, "timeout_s": 120})
            raise
        output = {"command": self.redact(command), "exit_code": process.returncode,
                  "seconds": round(time.monotonic() - start, 6), "stderr": self.redact(process.stderr)}
        if process.returncode:
            output["stdout"] = self.redact(process.stdout)
            write_json(logname, output)
            raise RuntimeError(f"{backend} {action} exited {process.returncode}, see {logname.name}")
        try:
            result = json.loads(process.stdout.strip().splitlines()[-1])
        except (IndexError, ValueError):
            output["stdout"] = self.redact(process.stdout)
            write_json(logname, output)
            raise RuntimeError(f"No JSON result in {logname.name}") from None
        output["probe"] = self.redact(result)
        write_json(logname, output)
        return result

    def snapshot(self, source, backup, point):
        start = time.monotonic()
        create_backup(source, backup, recovery_point=point)
        manifest = verify_backup(backup)
        write_json(self.evidence_dir / f"{point}-manifest.json", self.redact(manifest))
        return {"backup": backup.name, "recovery_point": point,
                "manifest_sha256": sha256(backup / MANIFEST),
                "seconds": round(time.monotonic() - start, 6)}

    def arm(self, label, target, old_backup, old_record, r6):
        if old_record is None or old_backup is None:
            self.cell(label + ".upgrade", missing("R6 recovery point failed"))
            self.cell(label + ".direct_rollback", missing("Upgrade did not finish"))
            self.cell(label + ".backup_rollback", missing("Upgrade did not finish"))
            return
        upgraded = self.run_dir / (label + "-upgrade")
        readback = self.run_dir / (label + "-upgraded-archive")
        state = {}

        def upgrade():
            restore_backup(old_backup, upgraded)
            before = self.probe(target, "verify", upgraded, records=[old_record])
            new_record = self.probe(target, "seed", upgraded, generation=label)["record"]
            observations = [self.probe(target, "verify", upgraded, records=[old_record, new_record])
                            for _ in range(2)]
            point = self.snapshot(upgraded, readback, label + "-after-upgrade")
            state["record"] = new_record
            return {"old_generation": identity(old_record), "new_generation": identity(new_record),
                    "independent_readback": [before, *observations], "preserved_upgrade": point}

        def direct():
            require(state.get("record"), "Upgrade did not finish")
            clone = self.run_dir / (label + "-direct-rollback")
            restore_backup(readback, clone)
            gate = preflight_direct_rollback(clone)
            if not gate["allowed"]:
                raise RuntimeError(f"Compatible fixture rejected: {gate['issues']}")
            pair = [old_record, state["record"]]
            before = self.probe(r6, "verify", clone, records=pair)
            old_write = self.probe(r6, "seed", clone, generation=label + "r6")["record"]
            after = self.probe(target, "verify", clone, records=[*pair, old_write])
            return {"preflight": gate, "r6_readback": before, "r6_write": identity(old_write),
                    "current_readback": after}

        def backup():
            require(state.get("record"), "Upgrade did not finish")
            preserved = verify_backup(readback)
            checks = []
            for attempt in (1, 2):
                clone = self.run_dir / f"{label}-restore-{attempt}"
                start = time.monotonic()
                restore_backup(old_backup, clone)
                elapsed = round(time.monotonic() - start, 6)
                paths = state["record"]["paths"]
                if any(os.path.lexists(clone / name) for name in paths.values()):
                    raise AssertionError("Restored recovery point contains an upgrade-only artifact")
                checks.append({"restore_seconds": elapsed, "restarts": [
                    self.probe(r6, "verify", clone, records=[old_record]) for _ in range(2)]})
                if attempt == 2:
                    checks[-1]["reupgrade"] = self.probe(target, "verify", clone, records=[old_record])
            return {"recovery_point": "r6-before-upgrade", "restores": checks,
                    "upgrade_only_generation": identity(state["record"]), "upgrade_only_count": 1,
                    "upgrade_preserved_archive": readback.name,
                    "upgrade_preserved_manifest_sha256": sha256(readback / MANIFEST),
                    "archive_file_count": len(preserved["files"])}

        self.cell(label + ".upgrade", upgrade)
        self.cell(label + ".direct_rollback", direct)
        self.cell(label + ".backup_rollback", backup)

    def run(self):
        self.cell("final.cgroup", self.cgroup_identity)
        r6 = self.args.r6_root, "python"
        current = self.args.current_root, "python"
        rust = self.args.current_root, "rust"
        original = self.run_dir / "original"
        old_backup = self.run_dir / "original-backup"
        old_record = self.cell("r6.seed", lambda: self.probe(r6, "seed", original, generation="r6base"))
        if old_record:
            old_record = old_record["record"]
        snapshot = self.cell("r6.recovery_point",
                             lambda: self.snapshot(original, old_backup, "r6-before-upgrade")
                             if old_record else missing("R6 seed failed")())
        self.arm("python", current, old_backup if snapshot else None, old_record, r6)

        native = self.cell("rust.identity", lambda: self.native_identity(rust))
        if native is None:
            for operation in ("upgrade", "direct_rollback", "backup_rollback"):
                self.cell(f"rust.{operation}", missing("Phase 1 native extension unavailable or unbound"))
        else:
            self.arm("rust", rust, old_backup if snapshot else None, old_record, r6)

        def fault_matrix():
            rows = run_faults(work=self.run_dir / "faults", r6_root=self.args.r6_root,
                              current_root=self.args.current_root, backend="rust" if native else "python")
            for name, row in rows.items():
                key = f"fault.{name}"
                self.cells[key] = self.redact(row)
                print(f"{row['status']:7s} {key}", flush=True)
            return {"recorded_cells": len(rows)}

        self.cell("fault_driver", fault_matrix)

        self.cell("final.wheel_binding",
                  lambda: {"wheel_sha256": sha256(self.args.wheel)}
                  if native and self.args.wheel else missing("Pass the matching release --wheel")())
        self.cell("final.aiosd", lambda: self.release_matrix(old_backup, old_record, r6))
        self.cell("final.workflow_wal", lambda: self.workflow_gate(native))

    def native_identity(self, target):
        check = [sys.executable, "-B", "-s", "-c",
                 "import importlib.util; print(int(importlib.util.find_spec('_aios_native') is not None))"]
        result = subprocess.run(check, cwd=target[0], env=clean_env("rust"),
                                capture_output=True, text=True, check=True, timeout=10)
        if result.stdout.strip() != "1":
            raise Blocked("Current Python has no _aios_native extension")
        row = self.probe(target, "version", self.run_dir / "native-probe")
        if self.args.wheel:
            with zipfile.ZipFile(self.args.wheel) as wheel:
                modules = [name for name in wheel.namelist()
                           if Path(name).name.startswith("_aios_native")
                           and Path(name).suffix in {".pyd", ".so", ".dylib"}]
                if len(modules) != 1:
                    raise RuntimeError("Wheel must contain exactly one native extension")
                digest = hashlib.sha256(wheel.read(modules[0])).hexdigest()
            reported = row["entry"]["native_extension"]["sha256"]
            if digest != reported:
                raise RuntimeError("Loaded extension SHA-256 differs from wheel member")
            row.update(wheel_sha256=sha256(self.args.wheel), wheel_extension_sha256=reported)
        return row

    def cgroup_identity(self):
        root = self.args.cgroup_root
        if sys.platform != "linux" or not root:
            raise Blocked("Requires Linux and an explicit delegated cgroup v2 subtree")
        if not root.is_relative_to(Path("/sys/fs/cgroup")) or root == Path("/sys/fs/cgroup"):
            raise ValueError("Use a dedicated subtree below /sys/fs/cgroup")
        enabled = set((root / "cgroup.subtree_control").read_text().split())
        if not {"cpu", "memory", "pids"} <= enabled or not (root / "cgroup.kill").is_file():
            raise ValueError("Expected cpu, memory, pids, and cgroup.kill in delegated subtree")
        if any(path.is_dir() for path in root.iterdir()) or (root / "cgroup.procs").read_text().strip():
            raise ValueError("Use an empty delegated subtree reserved for this run")
        return {"enabled_controllers": sorted(enabled), "cgroup_kill": True}

    def release_matrix(self, old_backup, old_record, r6):
        require(self.args.aiosd, "Pass the actual release binary with --aiosd")
        require(self.cells["final.cgroup"]["status"] == "pass", "Delegated cgroup v2 not ready")
        require(old_record, "R6 recovery point failed")
        return verify_release(self, old_backup, old_record, r6)

    def workflow_gate(self, native):
        require(native, "Native backend unavailable")
        require(self.cells["final.cgroup"]["status"] == "pass", "Delegated cgroup v2 not ready")
        return self.probe_integrated_wal()

    def probe_integrated_wal(self):
        target = self.args.current_root, "rust"
        data = self.run_dir / "integrated-wal"
        log = self.run_dir / "workflow-crash.raw.log"
        executable, env = direct_python(clean_env("rust"))
        command = [executable, "-B", "-s", str(HERE / "version_probe.py"),
                   "--project-root", str(target[0]), "--data-root", str(data), "--backend", "rust",
                   "--action", "workflow-crash", "--generation", "walphase",
                   "--cgroup-root", str(self.args.cgroup_root)]
        ready = None
        with log.open("xb") as output:
            child = subprocess.Popen(command, cwd=target[0], env=env,
                                     stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT)
            with_child = time.monotonic() + 45
            try:
                while child.poll() is None and time.monotonic() < with_child:
                    for line in log.read_text(encoding="utf-8", errors="replace").splitlines():
                        try:
                            event = json.loads(line)
                        except ValueError:
                            continue
                        if (isinstance(event, dict) and event.get("ready") == "workflow_effect_durable"
                                and event.get("pid") == child.pid):
                            ready = event
                            break
                    if ready:
                        break
                    time.sleep(0.05)
            finally:
                if child.poll() is None:
                    child.kill()
                child.wait(5)
                write_json(self.evidence_dir / "integrated-wal-crash.json",
                           self.redact({"command": command, "exit_code": child.returncode,
                                        "pid": child.pid, "ready": ready,
                                        "output": log.read_text(encoding="utf-8", errors="replace")}))
        if not ready or not child.returncode:
            raise RuntimeError("No clean evidence of a terminated active workflow")
        logs = sorted(data.glob("storage_checkpoints/*_checkpoint.wal"))
        logs = [path for path in logs if path.stat().st_size]
        require(logs, "No live native workflow WAL produced at the interruption boundary")
        decision = preflight_direct_rollback(data)
        if decision["allowed"] or not any(
            item["kind"] == "unfolded_workflow_wal" for item in decision["issues"]
        ):
            raise AssertionError("R6 preflight did not block an unfolded native workflow WAL")
        archived = self.snapshot(data, self.run_dir / "integrated-wal-archive", "integrated-wal-crash")
        resumed = self.probe(target, "workflow-recover", data, generation="walphase")
        complete = self.run_dir / "integrated-wal-folded"
        baseline = self.probe(target, "seed", complete, generation="walfold")["record"]
        folded = preflight_direct_rollback(complete)
        if not folded["allowed"]:
            raise AssertionError(f"Completed native checkpoints cannot be read by R6: {folded['issues']}")
        legacy = self.probe((self.args.r6_root, "python"), "verify", complete, records=[baseline])
        return {"running_wal": [path.name for path in logs], "r6_block": decision,
                "archived": archived, "reconciled_native": resumed, "folded_r6": legacy}


def require(value, reason):
    if not value:
        raise Blocked(reason)


def missing(reason):
    def blocked():
        raise Blocked(reason)
    return blocked


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("r6-root", "current-root", "work", "out"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--wheel", type=Path, help="Wheel used to bind the imported native extension")
    parser.add_argument("--require-final", action="store_true")
    parser.add_argument("--aiosd", type=Path)
    parser.add_argument("--cgroup-root", type=Path)
    parser.add_argument("--candidate-commit", help="Git commit for an integrated release under test")
    args = parser.parse_args()
    for field in ("r6_root", "current_root", "work", "out", "wheel", "aiosd", "cgroup_root"):
        if path := getattr(args, field):
            setattr(args, field, path.resolve())
    sources = (args.r6_root, args.current_root)
    if len(set(sources)) != 2 or any(not (root / "runtime/web.py").is_file() for root in sources):
        parser.error("Use separate, valid R6 and current source roots")
    if args.work.is_relative_to(args.out) or args.out.is_relative_to(args.work):
        parser.error("--work and --out must be separate directories")
    for path in (args.work, args.out):
        if any(path.is_relative_to(source) or source.is_relative_to(path) for source in sources):
            parser.error("Keep output areas separate from the two source trees")
        if path.exists():
            parser.error(f"Choose a new directory: {path.name}")
    for path in (args.wheel, args.aiosd):
        if path is not None and not path.is_file():
            parser.error(f"Expected an existing file: {path.name}")
    return args


def main():
    args = parse_args()
    args.work.mkdir(parents=True)
    args.out.mkdir(parents=True)
    matrix = Matrix(args)
    matrix.run()
    matrix.cell("final.candidate_identity", lambda: candidate_identity(args))
    cells = matrix.cells
    fail = any(row["status"] == "fail" for row in cells.values())
    blocked = any(row["status"] == "blocked" for row in cells.values())
    status = "fail" if fail else "blocked" if blocked else "pass"
    final_rows = {key: row for key, row in cells.items() if not key.startswith("final.")}
    normal_status = ("fail" if fail else "partial" if any(r["status"] == "blocked"
                                                        for r in final_rows.values()) else "pass")
    exit_code = 1 if fail or args.require_final and blocked else 0
    write_json(args.out / "matrix.json", {"phase": 7, "r6_commit": R6, "phase1_commit": PHASE1,
                                          "candidate_commit": args.candidate_commit,
                                          "python": sys.version.split()[0], "platform": sys.platform,
                                          "mode": "final" if args.require_final else "independent",
                                          "status": status if args.require_final else normal_status,
                                          "exit_code": exit_code, "paid_model_calls": 0, "cells": cells})
    lines = ["# Phase 7 upgrade and rollback", "", f"Mode: {'final' if args.require_final else 'independent'}",
             f"Exit code: {exit_code}", "", "| Cell | Status |", "| --- | --- |"]
    lines.extend(f"| {name} | {row['status']} |" for name, row in cells.items())
    (args.out / "SUMMARY.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return exit_code


def candidate_identity(args):
    commit = args.candidate_commit
    if not commit:
        raise Blocked("Provide the integrated release commit with --candidate-commit")
    if len(commit) != 40 or any(c not in "0123456789abcdef" for c in commit):
        raise ValueError("Candidate commit must be a full 40-digit git object ID")
    if commit == PHASE1:
        raise Blocked("Phase 1 is the independent compatibility baseline")
    result = subprocess.run(["git", "-C", str(args.current_root), "rev-parse", "HEAD"],
                            capture_output=True, text=True, timeout=10)
    if result.returncode or result.stdout.strip() != commit:
        raise Blocked("Candidate source must be a checkout at the supplied commit")
    status = subprocess.check_output(["git", "-C", str(args.current_root), "status",
                                      "--porcelain", "--untracked-files=no", "--", "."],
                                     encoding="utf-8", timeout=10)
    if status.strip():
        raise ValueError("Candidate checkout has tracked changes")
    return {"integrated_git_commit": commit, "source_runtime_web_sha256": sha256(args.current_root / "runtime/web.py")}


if __name__ == "__main__":
    raise SystemExit(main())
