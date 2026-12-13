#!/usr/bin/env python3
"""Read-only M5 probe for the existing aios-worker Python zygote entry point.

The probe must run in a fresh delegated systemd user unit, for example:

    systemd-run --user --wait --pipe --collect -p Delegate=yes \
        python3 -I -B tools/nn/zygote_python_probe.py --help

It never imports project code.  The only project operation requested from the
worker is the trusted bounded ``math.calculate`` operation with ``2+2``.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import select
import socket
import statistics
import subprocess
import sys
import time
from typing import Any, BinaryIO, Iterable


CONTROL_MAX_BYTES = 8192
SOCKET_MAX_BYTES = 2 * 1024 * 1024
SPAWN_COUNT = 20
REQUIRED_CONTROLLERS = {"cpu", "memory", "pids"}
ATTEMPT_LIMITS = {
    "cpu.max": "40000 100000",
    "memory.max": "134217728",
    "pids.max": "8",
}
OPTIONAL_ATTEMPT_LIMITS = {
    "memory.swap.max": "0",
}
SOURCE_INPUTS = (
    "aios/tool/worker.py",
    "aios/tool/engineering.py",
    "aios/tool/mcp_server.py",
    "aios/backend.py",
    "rust/crates/aios-worker/src/bin/aios-worker.rs",
    "rust/crates/aios-worker/src/bin/aios-worker-v3.rs",
    "rust/crates/aios-worker/src/zygote.rs",
    "rust/crates/aios-worker/src/zygote/controller.rs",
    "rust/crates/aios-worker/src/zygote/python.rs",
    "rust/crates/aios-worker/src/zygote/python_resident.py",
)


class ProbeError(RuntimeError):
    """A failed observation; callers keep it as an error instead of a zero."""


def worker_environment() -> dict[str, str]:
    """Production-shaped minimal worker environment.

    ``AIOS_SANDBOX_POLICY`` is deliberately absent: the real worker then uses
    ``SandboxPolicy::default()``.  No provider keys, proxy settings, PYTHONPATH,
    or caller-selected backend can cross this boundary.
    """

    return {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "LANG": "C.UTF-8",
        "PYTHONDONTWRITEBYTECODE": "1",
        "AIOS_BACKEND": "python",
    }


def children_cpu_ms() -> float:
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return (usage.ru_utime + usage.ru_stime) * 1000.0


def encode_frame(value: dict[str, Any]) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n"


def parse_frame(raw: bytes, max_bytes: int = CONTROL_MAX_BYTES) -> dict[str, Any]:
    if not raw:
        raise ProbeError("empty protocol frame")
    if len(raw) > max_bytes:
        raise ProbeError(f"protocol frame exceeds {max_bytes} bytes")
    if not raw.endswith(b"\n"):
        raise ProbeError("incomplete protocol frame")
    try:
        value = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ProbeError(f"invalid JSON protocol frame: {error}") from error
    if not isinstance(value, dict):
        raise ProbeError("protocol frame must be a JSON object")
    return value


class FrameReader:
    """Bound NDJSON/SOCKS-like newline frames and enforce a read deadline."""

    def __init__(self, fd: int, max_bytes: int):
        self.fd = fd
        self.max_bytes = max_bytes
        self._buffer = bytearray()

    def read_frame(self, timeout: float) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        while True:
            newline = self._buffer.find(b"\n")
            if newline >= 0:
                if newline + 1 > self.max_bytes:
                    raise ProbeError(f"protocol frame exceeds {self.max_bytes} bytes")
                raw = bytes(self._buffer[: newline + 1])
                del self._buffer[: newline + 1]
                return parse_frame(raw, self.max_bytes)
            if len(self._buffer) > self.max_bytes:
                raise ProbeError(f"protocol frame exceeds {self.max_bytes} bytes")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ProbeError("timed out waiting for protocol frame")
            readable, _, _ = select.select([self.fd], [], [], remaining)
            if not readable:
                raise ProbeError("timed out waiting for protocol frame")
            chunk = os.read(self.fd, min(65536, self.max_bytes + 1 - len(self._buffer)))
            if not chunk:
                raise ProbeError("protocol channel closed before a complete frame")
            self._buffer.extend(chunk)


def write_frame(stream: BinaryIO, value: dict[str, Any]) -> None:
    stream.write(encode_frame(value))
    stream.flush()


def validate_ready(frame: dict[str, Any], pid: int, mechanism: str) -> dict[str, Any]:
    ready = frame.get("ready")
    if type(ready) is not int or ready <= 0 or ready != pid:
        raise ProbeError(f"Ready pid mismatch: expected {pid}, observed {ready!r}")
    if frame.get("mechanism") != mechanism:
        raise ProbeError(
            f"unexpected Ready mechanism: expected {mechanism!r}, "
            f"observed {frame.get('mechanism')!r}"
        )
    return frame


def validate_threads(threads: Any) -> int:
    if type(threads) is not int:
        raise ProbeError(f"Threads observation is missing or invalid: {threads!r}")
    if threads != 1:
        raise ProbeError(f"zygote template must be single-threaded before fork, observed {threads}")
    return threads


def validate_ping(frame: dict[str, Any], pid: int) -> dict[str, Any]:
    if frame.get("ok") is not True:
        raise ProbeError(f"ping failed: {frame.get('error')!r}")
    if frame.get("pid") != pid:
        raise ProbeError(f"ping pid mismatch: expected {pid}, observed {frame.get('pid')!r}")
    return frame


def validate_math(frame: dict[str, Any], pid: int) -> dict[str, Any]:
    if frame.get("ok") is not True:
        raise ProbeError(f"math.calculate failed: {frame.get('error')!r}")
    if frame.get("pid") != pid:
        raise ProbeError(f"math pid mismatch: expected {pid}, observed {frame.get('pid')!r}")
    result = frame.get("result")
    value = result.get("result") if isinstance(result, dict) else None
    if type(value) not in (int, float) or value != 4:
        raise ProbeError(f"math.calculate result is not 4: {result!r}")
    return frame


def validate_shutdown(frame: dict[str, Any]) -> dict[str, Any]:
    if frame.get("ok") is not True or frame.get("bye") is not True:
        raise ProbeError(f"shutdown failed: {frame!r}")
    return frame


def validate_exit_code(code: Any) -> int:
    if type(code) is not int:
        raise ProbeError(f"exit code was not collected: {code!r}")
    if code != 0:
        raise ProbeError(f"worker exited unsuccessfully: {code}")
    return code


def parse_proc_cgroup(text: str) -> str:
    for line in text.splitlines():
        if line.startswith("0::"):
            value = line[3:]
            if not value.startswith("/") or ".." in Path(value).parts:
                raise ProbeError(f"invalid cgroup v2 path: {value!r}")
            return value
    raise ProbeError("process has no cgroup v2 membership")


def read_process_metrics(pid: int, clock_ticks: int) -> dict[str, Any]:
    status_path = Path(f"/proc/{pid}/status")
    stat_path = Path(f"/proc/{pid}/stat")
    try:
        status: dict[str, str] = {}
        for line in status_path.read_text().splitlines():
            if ":" in line:
                key, value = line.split(":", 1)
                status[key] = value.strip()
        stat = stat_path.read_text()
    except (OSError, ValueError) as error:
        raise ProbeError(f"cannot read /proc metrics for pid {pid}: {error}") from error
    try:
        fields = stat.rsplit(")", 1)[1].split()
        cpu_ms = (int(fields[11]) + int(fields[12])) * 1000.0 / clock_ticks
        vm_rss_kb = int(status["VmRSS"].split()[0])
        threads = int(status["Threads"])
    except (KeyError, ValueError, IndexError) as error:
        raise ProbeError(f"malformed /proc metrics for pid {pid}: {error}") from error
    return {
        "cpu_ms": cpu_ms,
        "vm_rss_kb": vm_rss_kb,
        "vm_rss_bytes": vm_rss_kb * 1024,
        "threads": threads,
    }


def read_process_cgroup(pid: int) -> str:
    try:
        return parse_proc_cgroup(Path(f"/proc/{pid}/cgroup").read_text())
    except OSError as error:
        raise ProbeError(f"cannot read cgroup membership for pid {pid}: {error}") from error


def sha256_file(path: Path) -> dict[str, Any]:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return {"sha256": digest.hexdigest(), "bytes": path.stat().st_size}


def hash_source_inputs(source_root: Path) -> dict[str, Any]:
    files: dict[str, Any] = {}
    combined = hashlib.sha256()
    for relative in SOURCE_INPUTS:
        path = source_root / relative
        if not path.is_file():
            raise ProbeError(f"missing frozen source input: {path}")
        info = sha256_file(path)
        files[relative] = info["sha256"]
        combined.update(relative.encode("utf-8") + b"\0")
        combined.update(bytes.fromhex(info["sha256"]))
    # The bounded resident imports the aios package.  Hash every Python input in
    # that package as well, without importing or executing it.
    for path in sorted((source_root / "aios").rglob("*.py")):
        relative = path.relative_to(source_root).as_posix()
        if relative in files:
            continue
        info = sha256_file(path)
        files[relative] = info["sha256"]
        combined.update(relative.encode("utf-8") + b"\0")
        combined.update(bytes.fromhex(info["sha256"]))
    return {"combined_sha256": combined.hexdigest(), "files": files}


def interpreter_identity(python: Path) -> dict[str, Any]:
    script = (
        "import json,sys;"
        "print(json.dumps({'version':sys.version,'executable':sys.executable,"
        "'implementation':sys.implementation.name,'version_info':list(sys.version_info),"
        "'prefix':sys.prefix,'flags':{'isolated':sys.flags.isolated,"
        "'no_site':sys.flags.no_site,'dont_write_bytecode':sys.flags.dont_write_bytecode}}))"
    )
    try:
        completed = subprocess.run(
            [str(python), "-I", "-S", "-B", "-c", script],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=15,
            check=False,
            env=worker_environment(),
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise ProbeError(f"cannot query interpreter identity: {error}") from error
    if completed.returncode != 0:
        raise ProbeError(
            "interpreter identity command failed: "
            + completed.stderr.decode("utf-8", errors="replace")[-1000:]
        )
    try:
        identity = json.loads(completed.stdout)
    except json.JSONDecodeError as error:
        raise ProbeError(f"invalid interpreter identity response: {error}") from error
    if not isinstance(identity, dict):
        raise ProbeError("interpreter identity response is not an object")
    return identity


def collect_identity(binary: Path, source_root: Path, libpython: Path, python: Path) -> dict[str, Any]:
    binary = binary.resolve(strict=True)
    source_root = source_root.resolve(strict=True)
    libpython = libpython.resolve(strict=True)
    python = python.absolute()
    companion = binary.with_name("aios-worker-v3")
    for path, label in ((binary, "binary"), (companion, "worker companion"), (source_root, "source root")):
        if not path.exists():
            raise ProbeError(f"missing {label}: {path}")
    if not binary.is_file() or not companion.is_file():
        raise ProbeError("aios-worker and aios-worker-v3 must be regular files")
    if not source_root.is_dir() or not libpython.is_file() or not python.is_file():
        raise ProbeError("source root, libpython, and python paths are invalid")
    identity: dict[str, Any] = {
        "kind": "development-diagnostic",
        "binary": {"requested": str(binary), **sha256_file(binary)},
        "worker_companion": {"path": str(companion), **sha256_file(companion)},
        "source": {
            "root": str(source_root),
            "inputs": hash_source_inputs(source_root),
            "files_sha256": None,
            "source_sha256": None,
        },
        "interpreter": {
            "requested_python": str(python),
            "resolved_python": str(python.resolve(strict=True)),
            "python_file": sha256_file(python),
            "libpython": {"path": str(libpython), **sha256_file(libpython)},
            "identity": interpreter_identity(python),
        },
        "child_environment": worker_environment(),
        "sandbox_policy_mode": "default (AIOS_SANDBOX_POLICY omitted)",
    }
    for key, path in (
        ("files_sha256", source_root / "FILES.sha256"),
        ("source_sha256", source_root.parent / "source.sha256"),
    ):
        if path.is_file():
            identity["source"][key] = {"path": str(path), **sha256_file(path)}
    return identity


def prepare_output(diagnostic_root: Path, out: Path) -> tuple[Path, Path]:
    try:
        root = diagnostic_root.resolve(strict=True)
    except OSError as error:
        raise ProbeError(f"invalid diagnostic root: {error}") from error
    if not root.is_dir():
        raise ProbeError("diagnostic root is not a directory")
    if any(part.lower() == "formal" for part in root.parts):
        raise ProbeError("formal/ output is refused")
    out = Path(os.path.abspath(out))
    try:
        parent = out.parent.resolve(strict=True)
    except OSError as error:
        raise ProbeError(f"invalid output parent: {error}") from error
    candidate = parent / out.name
    try:
        resolved = candidate.resolve(strict=False)
    except OSError as error:
        raise ProbeError(f"cannot resolve output path: {error}") from error
    if candidate == root or not resolved.is_relative_to(root):
        raise ProbeError("output must be a new subdirectory under the diagnostic root")
    if any(part.lower() == "formal" for part in candidate.parts):
        raise ProbeError("formal/ output is refused")
    if candidate.is_symlink():
        raise ProbeError("output path must not be a symlink")
    if candidate.exists():
        if not candidate.is_dir() or any(candidate.iterdir()):
            raise ProbeError("output directory already exists and is not empty")
    else:
        candidate.mkdir(mode=0o700)
    return root, candidate


def write_json(path: Path, value: Any) -> None:
    temporary = path.with_name(path.name + ".tmp")
    with temporary.open("w", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2, sort_keys=True)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(path)


def read_key_values(path: Path) -> dict[str, int] | None:
    try:
        lines = path.read_text().splitlines()
    except OSError:
        return None
    values: dict[str, int] = {}
    try:
        for line in lines:
            key, value = line.split()
            values[key] = int(value)
    except ValueError:
        return None
    return values


def cgroup_snapshot(group: Path) -> dict[str, Any]:
    def integer(name: str) -> int | None:
        try:
            return int((group / name).read_text().strip())
        except (OSError, ValueError):
            return None

    return {
        "cpu_stat": read_key_values(group / "cpu.stat"),
        "memory_peak_bytes": integer("memory.peak"),
        "pids_peak": integer("pids.peak"),
        "memory_events": read_key_values(group / "memory.events"),
        "pids_events": read_key_values(group / "pids.events"),
    }


def cpu_usage_usec(snapshot: dict[str, Any]) -> int | None:
    counter = snapshot.get("cpu_stat")
    return counter.get("usage_usec") if isinstance(counter, dict) else None


def summarize_values(values: Iterable[Any]) -> dict[str, Any]:
    numbers = [value for value in values if type(value) in (int, float) and math.isfinite(value)]
    if not numbers:
        return {"n": 0, "median": None, "p95": None}
    ordered = sorted(numbers)
    p95 = ordered[max(0, math.ceil(0.95 * len(ordered)) - 1)]
    return {"n": len(numbers), "median": statistics.median(ordered), "p95": p95}


class DelegatedCgroups:
    """Create and reclaim only descendants of the current delegated unit."""

    def __init__(self, mount: Path = Path("/sys/fs/cgroup")):
        self.mount = mount
        self.root: Path | None = None
        self.self_group: Path | None = None
        self.attempts: list[Path] = []
        self.known_pids: set[int] = set()
        self._created_groups: set[Path] = set()
        self._original_subtree_control: set[str] | None = None
        self._self_created = False
        self._moved_self = False
        self._enabled_controllers = False

    def register_pid(self, pid: int) -> None:
        if type(pid) is not int or pid <= 0:
            raise ProbeError(f"invalid pid registration: {pid!r}")
        self.known_pids.add(pid)

    def setup(self) -> Path:
        try:
            membership = parse_proc_cgroup(Path("/proc/self/cgroup").read_text())
        except OSError as error:
            raise ProbeError(f"cannot derive delegated cgroup: {error}") from error
        root = self.mount / membership.lstrip("/")
        try:
            root = root.resolve(strict=True)
        except OSError as error:
            raise ProbeError(f"delegated cgroup does not exist: {error}") from error
        if root == self.mount.resolve(strict=True) or not root.name.endswith(".service"):
            raise ProbeError("run inside a fresh systemd-run --user -p Delegate=yes unit")
        if not root.is_relative_to(self.mount.resolve(strict=True)):
            raise ProbeError("delegated cgroup escaped the cgroup mount")
        try:
            available = set((root / "cgroup.controllers").read_text().split())
            processes = set((root / "cgroup.procs").read_text().split())
        except OSError as error:
            raise ProbeError(f"cannot validate delegated cgroup: {error}") from error
        missing = REQUIRED_CONTROLLERS - available
        if missing:
            raise ProbeError(f"delegated cgroup lacks controllers: {', '.join(sorted(missing))}")
        if processes != {str(os.getpid())}:
            raise ProbeError("probe coordinator must be the only process in the delegated root")
        self.root = root
        self.self_group = root / f"m5-probe-self-{os.getpid()}-{os.urandom(4).hex()}"
        try:
            self.self_group.mkdir(mode=0o700)
            self._self_created = True
            self._created_groups.add(self.self_group)
            (self.self_group / "cgroup.procs").write_text(str(os.getpid()))
            if read_process_cgroup(os.getpid()) != "/" + str(self.self_group.relative_to(self.mount)):
                raise ProbeError("failed to move probe coordinator into its private cgroup")
            self._moved_self = True
            self._original_subtree_control = set((root / "cgroup.subtree_control").read_text().split())
            self._enabled_controllers = True
            (root / "cgroup.subtree_control").write_text("+cpu +memory +pids")
            enabled = set((root / "cgroup.subtree_control").read_text().split())
            if not REQUIRED_CONTROLLERS.issubset(enabled):
                raise ProbeError("cpu/memory/pids delegation did not become active")
        except (OSError, ProbeError):
            self.cleanup()
            raise
        return root

    def create_attempt(self, name: str) -> Path:
        if self.root is None or not self._enabled_controllers:
            raise ProbeError("delegated cgroup is not active")
        if not name or "/" in name or name in {".", ".."}:
            raise ProbeError("invalid attempt cgroup name")
        group = self.root / name
        group.mkdir(mode=0o700)
        self.attempts.append(group)
        self._created_groups.add(group)
        try:
            for control, value in ATTEMPT_LIMITS.items():
                (group / control).write_text(value)
            for control, expected in ATTEMPT_LIMITS.items():
                observed = (group / control).read_text().strip()
                if observed != expected:
                    raise ProbeError(f"{control} readback mismatch: expected {expected!r}, got {observed!r}")
            for control, value in OPTIONAL_ATTEMPT_LIMITS.items():
                path = group / control
                if not path.exists():
                    continue
                path.write_text(value)
                observed = path.read_text().strip()
                if observed != value:
                    raise ProbeError(f"{control} readback mismatch: expected {value!r}, got {observed!r}")
        except Exception as error:
            try:
                self._kill_and_remove(group)
                if group in self.attempts:
                    self.attempts.remove(group)
            except Exception as cleanup_error:
                raise ProbeError(f"{error}; attempt cleanup failed: {cleanup_error}") from error
            raise
        return group

    @staticmethod
    def _group_pids(group: Path) -> list[int] | None:
        try:
            return [int(value) for value in (group / "cgroup.procs").read_text().split()]
        except (OSError, ValueError):
            return None

    def _kill_and_remove(self, group: Path) -> None:
        if not group.exists():
            return
        try:
            (group / "cgroup.kill").write_text("1")
        except OSError as error:
            raise ProbeError(f"cannot kill cgroup {group}: {error}") from error
        deadline = time.monotonic() + 5
        while True:
            pids = self._group_pids(group)
            if pids == []:
                break
            if pids is None:
                raise ProbeError(f"cannot read cgroup.procs for {group}")
            if time.monotonic() >= deadline:
                raise ProbeError(f"cgroup still has processes after kill: {group}: {pids}")
            time.sleep(0.02)
        group.rmdir()

    def remove_attempt(self, group: Path) -> None:
        self._kill_and_remove(group)
        if group in self.attempts:
            self.attempts.remove(group)

    @staticmethod
    def _pid_exists(pid: int) -> bool:
        return Path(f"/proc/{pid}").exists()

    @staticmethod
    def _pid_cgroup(pid: int) -> str | None:
        try:
            return read_process_cgroup(pid)
        except ProbeError:
            return None

    def _audit_delegated_root(self, leftovers: list[dict[str, Any]], errors: list[str]) -> None:
        """Fail closed on unknown/escaped processes and unknown cgroup dirs."""

        if self.root is None:
            return
        root_pids = self._group_pids(self.root)
        if root_pids is None:
            leftovers.append(
                {"kind": "unreadable_root", "path": str(self.root), "pids": None,
                 "reason": "cannot read delegated root cgroup.procs"}
            )
            errors.append("cannot read delegated root cgroup.procs")
        elif set(root_pids) != {os.getpid()}:
            unknown = sorted(set(root_pids) - {os.getpid()})
            leftovers.append(
                {"kind": "unknown_root_process", "path": str(self.root), "pids": unknown,
                 "reason": "delegated root contains processes other than the probe coordinator"}
            )
            errors.append(f"unknown delegated-root processes: {unknown}")
        seen: set[tuple[str, int]] = set()
        for procs in self.root.rglob("cgroup.procs"):
            if procs.parent == self.root:
                continue
            pids = self._group_pids(procs)
            if pids is None:
                continue
            for pid in pids:
                if pid == os.getpid() or (str(procs.parent), pid) in seen:
                    continue
                seen.add((str(procs.parent), pid))
                leftovers.append(
                    {"kind": "residual_process", "path": str(procs.parent), "pids": [pid],
                     "reason": "process remains in the delegated cgroup tree"}
                )
                errors.append(f"residual process {pid} in {procs.parent}")
        for path in self.root.rglob("*"):
            if path.is_dir() and path not in self._created_groups:
                leftovers.append(
                    {"kind": "unknown_cgroup", "path": str(path), "pids": self._group_pids(path),
                     "reason": "cgroup directory was not created by this probe"}
                )
                errors.append(f"unknown cgroup directory: {path}")
        for pid in sorted(self.known_pids):
            if self._pid_exists(pid):
                leftovers.append(
                    {"kind": "known_process_alive", "path": f"/proc/{pid}", "pids": [pid],
                     "cgroup": self._pid_cgroup(pid),
                     "reason": "worker/controller pid still exists after cleanup"}
                )
                errors.append(f"known pid {pid} still exists after cleanup")

    def cleanup(self) -> dict[str, Any]:
        leftovers: list[dict[str, Any]] = []
        errors: list[str] = []

        def leftover(path: Path, error: Exception) -> None:
            pids = self._group_pids(path)
            leftovers.append({"path": str(path), "pids": pids, "reason": str(error)})
            errors.append(str(error))

        for group in reversed(list(self.attempts)):
            try:
                self._kill_and_remove(group)
            except (OSError, ProbeError) as error:
                leftover(group, error)
        self.attempts.clear()
        if self.root is not None and self._enabled_controllers and self._original_subtree_control is not None:
            try:
                current = set((self.root / "cgroup.subtree_control").read_text().split())
                to_remove = sorted(current - self._original_subtree_control)
                to_add = sorted(self._original_subtree_control - current)
                commands = [f"-{name}" for name in to_remove] + [f"+{name}" for name in to_add]
                if commands:
                    (self.root / "cgroup.subtree_control").write_text(" ".join(commands))
                self._enabled_controllers = False
            except OSError as error:
                errors.append(f"cannot restore cgroup.subtree_control: {error}")
        if self.root is not None and self.self_group is not None and self._self_created:
            try:
                if self._moved_self:
                    (self.root / "cgroup.procs").write_text(str(os.getpid()))
                    if read_process_cgroup(os.getpid()) != "/" + str(self.root.relative_to(self.mount)):
                        raise ProbeError("probe coordinator did not return to delegated root")
                self.self_group.rmdir()
                self._self_created = False
                self._moved_self = False
            except (OSError, ProbeError) as error:
                leftover(self.self_group, error)
        self._audit_delegated_root(leftovers, errors)
        return {"passed": not leftovers and not errors, "leftovers": leftovers, "errors": errors}


class ControlClient:
    def __init__(
        self,
        process: subprocess.Popen[bytes],
        stderr_stream: BinaryIO,
        rusage_before_ms: float,
    ):
        self.process = process
        self.stderr_stream = stderr_stream
        self.rusage_before_ms = rusage_before_ms
        self.reader = FrameReader(process.stdout.fileno(), CONTROL_MAX_BYTES) if process.stdout else None
        if self.reader is None or process.stdin is None:
            raise ProbeError("worker control pipes were not created")

    @classmethod
    def launch(cls, command: list[str], stderr_path: Path) -> "ControlClient":
        stderr_stream = stderr_path.open("wb")
        rusage_before_ms = children_cpu_ms()
        try:
            process = subprocess.Popen(
                command,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=stderr_stream,
                bufsize=0,
                env=worker_environment(),
            )
        except Exception:
            stderr_stream.close()
            raise
        try:
            return cls(process, stderr_stream, rusage_before_ms)
        except Exception:
            process.kill()
            process.wait(timeout=5.0)
            for stream in (process.stdin, process.stdout):
                if stream is not None:
                    stream.close()
            stderr_stream.close()
            raise

    def read_ready(self, timeout: float, mechanism: str) -> tuple[dict[str, Any], dict[str, Any]]:
        if self.reader is None:
            raise ProbeError("control reader is unavailable")
        frame = self.reader.read_frame(timeout)
        validate_ready(frame, self.process.pid, mechanism)
        metrics = read_process_metrics(self.process.pid, os.sysconf("SC_CLK_TCK"))
        rusage_after_ready_ms = children_cpu_ms()
        metrics["rusage_children_before_ms"] = self.rusage_before_ms
        metrics["rusage_children_after_ready_ms"] = rusage_after_ready_ms
        metrics["startup_rusage_children_ms"] = rusage_after_ready_ms - self.rusage_before_ms
        metrics["cpu_source"] = "/proc stat; RUSAGE_CHILDREN snapshots retained (live child is not waited yet)"
        return frame, metrics

    def request(self, value: dict[str, Any], timeout: float = 8.0) -> dict[str, Any]:
        if self.reader is None or self.process.stdin is None:
            raise ProbeError("control channel is unavailable")
        try:
            self.process.stdin.write(encode_frame(value))
            self.process.stdin.flush()
        except OSError as error:
            raise ProbeError(f"cannot write control request: {error}") from error
        return self.reader.read_frame(timeout)

    def spawn(self, group: Path, socket_path: Path) -> tuple[int, dict[str, Any]]:
        reply = self.request({"op": "spawn", "cgroup": str(group), "socket": str(socket_path)})
        if reply.get("ok") is not True:
            raise ProbeError(f"Spawn failed: {reply.get('error')!r} (errno={reply.get('errno')!r})")
        pid = reply.get("pid")
        if type(pid) is not int or pid <= 0:
            raise ProbeError(f"Spawn returned invalid pid: {pid!r}")
        return pid, reply

    def poll(self, pid: int, timeout: float = 5.0) -> tuple[int, int, dict[str, Any]]:
        deadline = time.monotonic() + timeout
        attempts = 0
        while True:
            attempts += 1
            reply = self.request({"op": "poll", "pid": pid}, timeout=max(0.1, deadline - time.monotonic()))
            if reply.get("ok") is not True:
                raise ProbeError(f"Poll failed: {reply.get('error')!r}")
            code = reply.get("exit")
            if code is not None:
                return validate_exit_code(code), attempts, reply
            if time.monotonic() >= deadline:
                raise ProbeError(f"Poll did not collect exit code for pid {pid}")
            time.sleep(0.01)

    def stop(self, timeout: float = 3.0) -> dict[str, Any]:
        result: dict[str, Any] = {"shutdown_reply": None, "exit_code": None, "errors": []}
        try:
            reply = self.request({"op": "shutdown"}, timeout=1.0)
            result["shutdown_reply"] = reply
            if reply.get("ok") is not True:
                raise ProbeError(f"Shutdown failed: {reply!r}")
        except Exception as error:
            result["errors"].append(f"shutdown: {error}")
        try:
            result["exit_code"] = self.process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            result["errors"].append("controller did not exit after shutdown")
            try:
                self.process.terminate()
                result["exit_code"] = self.process.wait(timeout=1.0)
            except subprocess.TimeoutExpired:
                self.process.kill()
                result["exit_code"] = self.process.wait(timeout=2.0)
        finally:
            result["rusage_children_total_ms"] = children_cpu_ms() - self.rusage_before_ms
            for stream in (self.process.stdin, self.process.stdout):
                if stream is not None:
                    stream.close()
            self.stderr_stream.close()
        return result


def socket_path_for(out: Path, arm: str, index: int) -> Path:
    path = out / "run" / f"{arm}-{index:02d}.sock"
    if len(os.fsencode(path)) >= 108:
        raise ProbeError(f"Unix socket path is too long: {path}")
    return path


def exercise_socket(
    path: Path,
    pid: int,
    timeout: float = 5.0,
    receipt: dict[str, Any] | None = None,
) -> dict[str, Any]:
    channel = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    reader: FrameReader | None = None

    def observe(**values: Any) -> None:
        if receipt is not None:
            receipt.update(values)

    try:
        channel.settimeout(timeout)
        connected_at = time.monotonic()
        channel.connect(str(path))
        observe(connected_at=connected_at)
        reader = FrameReader(channel.fileno(), SOCKET_MAX_BYTES)
        ping_sent_at = time.monotonic()
        observe(ping_sent_at=ping_sent_at)
        channel.sendall(encode_frame({"op": "ping"}))
        ping = validate_ping(reader.read_frame(timeout), pid)
        ping_done_at = time.monotonic()
        observe(ping=ping, ping_done_at=ping_done_at, ping_ms=(ping_done_at - ping_sent_at) * 1000.0)
        channel.sendall(
            encode_frame(
                {
                    "op": "exec",
                    "operation": "math.calculate",
                    "params": {"expression": "2+2"},
                }
            )
        )
        math_reply = validate_math(reader.read_frame(timeout), pid)
        math_done_at = time.monotonic()
        observe(math=math_reply, math_done_at=math_done_at, math_ms=(math_done_at - ping_done_at) * 1000.0)
        channel.sendall(encode_frame({"op": "shutdown"}))
        shutdown = validate_shutdown(reader.read_frame(timeout))
        shutdown_done_at = time.monotonic()
        observe(shutdown=shutdown, shutdown_done_at=shutdown_done_at)
        return {
            "connected_at": connected_at,
            "ping_sent_at": ping_sent_at,
            "ping_done_at": ping_done_at,
            "math_done_at": math_done_at,
            "shutdown_done_at": shutdown_done_at,
            "ping": ping,
            "math": math_reply,
            "shutdown": shutdown,
            "ping_ms": (ping_done_at - ping_sent_at) * 1000.0,
            "math_ms": (math_done_at - ping_done_at) * 1000.0,
        }
    finally:
        if reader is not None:
            reader._buffer.clear()
        channel.close()


def attempt_receipt(arm: str, index: int) -> dict[str, Any]:
    return {
        "arm": arm,
        "index": index,
        "ok": False,
        "error": None,
        "attempt_cgroup": None,
        "socket": None,
        "pid": None,
        "ready": None,
        "spawn_reply": None,
        "poll_reply": None,
        "template": None,
        "threads_before_fork": None,
        "swap_limit_applied": None,
        "process_cpu_ms": None,
        "process_cpu_source": None,
        "rusage_children_before_ms": None,
        "rusage_children_after_ms": None,
        "connected_at": None,
        "ping_sent_at": None,
        "ping_done_at": None,
        "math_done_at": None,
        "shutdown_done_at": None,
        "spawn_started_at": None,
        "spawn_ready_at": None,
        "spawn_to_ready_ms": None,
        "ready_to_ping_ms": None,
        "spawn_to_first_work_ms": None,
        "ping_ms": None,
        "math_ms": None,
        "ping": None,
        "math": None,
        "shutdown": None,
        "exit_code": None,
        "exit_code_source": None,
        "poll_attempts": None,
        "cgroup_before": None,
        "cgroup_after": None,
        "cgroup_cpu_usec": None,
        "cgroup_memory_peak_bytes": None,
        "cgroup_pids_peak": None,
    }


def record_cgroup_observation(receipt: dict[str, Any], before: dict[str, Any], after: dict[str, Any]) -> None:
    receipt["cgroup_before"] = before
    receipt["cgroup_after"] = after
    before_cpu = cpu_usage_usec(before)
    after_cpu = cpu_usage_usec(after)
    receipt["cgroup_cpu_usec"] = (
        after_cpu - before_cpu if before_cpu is not None and after_cpu is not None else None
    )
    receipt["cgroup_memory_peak_bytes"] = after.get("memory_peak_bytes")
    receipt["cgroup_pids_peak"] = after.get("pids_peak")


def run_cow_arm(
    binary: Path,
    source_root: Path,
    libpython: Path,
    python: Path,
    root: Path,
    out: Path,
    cgroups: DelegatedCgroups,
    emit: Any,
) -> dict[str, Any]:
    command = [
        str(binary),
        "--zygote-python",
        str(root),
        str(libpython),
        str(python),
        str(source_root),
    ]
    arm: dict[str, Any] = {
        "command": command,
        "child_environment": worker_environment(),
        "ready": None,
        "template_startup": None,
        "stats": None,
        "shutdown": None,
        "receipts": [],
        "errors": [],
        "fatal_error": None,
    }
    client: ControlClient | None = None
    try:
        client = ControlClient.launch(command, out / "cow-controller.stderr.log")
        cgroups.register_pid(client.process.pid)
        ready, metrics = client.read_ready(15.0, "python_cow_clone3")
        arm["ready"] = ready
        arm["template_startup"] = metrics
        for index in range(SPAWN_COUNT):
            receipt = attempt_receipt("cow", index)
            arm["receipts"].append(receipt)
            group: Path | None = None
            started: float | None = None
            ready_at: float | None = None
            try:
                template = read_process_metrics(client.process.pid, os.sysconf("SC_CLK_TCK"))
                receipt["template"] = template
                receipt["threads_before_fork"] = validate_threads(template.get("threads"))
                socket_path = socket_path_for(out, "cow", index)
                receipt["socket"] = str(socket_path)
                group = cgroups.create_attempt(f"m5-cow-{index:02d}")
                receipt["attempt_cgroup"] = str(group)
                receipt["swap_limit_applied"] = (group / "memory.swap.max").exists()
                before = cgroup_snapshot(group)
                started = time.monotonic()
                receipt["spawn_started_at"] = started
                pid, spawn_reply = client.spawn(group, socket_path)
                ready_at = time.monotonic()
                receipt["spawn_ready_at"] = ready_at
                receipt["pid"] = pid
                receipt["spawn_reply"] = spawn_reply
                receipt["spawn_to_ready_ms"] = (ready_at - started) * 1000.0
                cgroups.register_pid(pid)
                membership = read_process_cgroup(pid)
                expected = "/" + str(group.relative_to(cgroups.mount))
                if membership != expected:
                    raise ProbeError(f"child cgroup mismatch: expected {expected}, observed {membership}")
                exercise_socket(socket_path, pid, receipt=receipt)
                code, attempts, poll_reply = client.poll(pid)
                receipt["exit_code"] = code
                receipt["exit_code_source"] = "poll"
                receipt["poll_attempts"] = attempts
                receipt["poll_reply"] = poll_reply
                record_cgroup_observation(receipt, before, cgroup_snapshot(group))
                receipt["ok"] = True
            except Exception as error:
                receipt["error"] = f"{type(error).__name__}: {error}"
                arm["errors"].append(f"spawn {index}: {receipt['error']}")
            finally:
                if (
                    started is not None
                    and ready_at is not None
                    and receipt.get("ping_done_at") is not None
                ):
                    receipt["ready_to_ping_ms"] = (receipt["ping_done_at"] - ready_at) * 1000.0
                    receipt["spawn_to_first_work_ms"] = (receipt["ping_done_at"] - started) * 1000.0
                if group is not None:
                    try:
                        cgroups.remove_attempt(group)
                    except Exception as error:
                        receipt["ok"] = False
                        receipt["error"] = receipt["error"] or f"cgroup cleanup: {error}"
                        arm["errors"].append(f"spawn {index} cleanup: {error}")
                emit(receipt)
        try:
            stats = client.request({"op": "stats"})
            if stats.get("ok") is not True:
                raise ProbeError(f"Stats failed: {stats!r}")
            arm["stats"] = stats
        except Exception as error:
            arm["errors"].append(f"stats: {error}")
    except Exception as error:
        arm["fatal_error"] = f"{type(error).__name__}: {error}"
        arm["errors"].append(arm["fatal_error"])
    finally:
        if client is not None:
            try:
                arm["shutdown"] = client.stop()
                if arm["shutdown"]["errors"]:
                    arm["errors"].extend(arm["shutdown"]["errors"])
            except Exception as error:
                arm["shutdown"] = {"shutdown_reply": None, "exit_code": None,
                                   "errors": [f"{type(error).__name__}: {error}"]}
                arm["errors"].extend(arm["shutdown"]["errors"])
    return arm


def run_cold_arm(
    binary: Path,
    source_root: Path,
    libpython: Path,
    python: Path,
    root: Path,
    out: Path,
    cgroups: DelegatedCgroups,
    emit: Any,
) -> dict[str, Any]:
    arm: dict[str, Any] = {
        "child_environment": worker_environment(),
        "receipts": [],
        "errors": [],
        "fatal_error": None,
    }
    for index in range(SPAWN_COUNT):
        receipt = attempt_receipt("cold", index)
        arm["receipts"].append(receipt)
        group: Path | None = None
        process: subprocess.Popen[bytes] | None = None
        stderr_stream: BinaryIO | None = None
        started: float | None = None
        ready_at: float | None = None
        try:
            socket_path = socket_path_for(out, "cold", index)
            receipt["socket"] = str(socket_path)
            group = cgroups.create_attempt(f"m5-cold-{index:02d}")
            receipt["attempt_cgroup"] = str(group)
            receipt["swap_limit_applied"] = (group / "memory.swap.max").exists()
            before = cgroup_snapshot(group)
            command = [
                str(binary),
                "--cold-resident-python",
                str(root),
                str(group),
                str(socket_path),
                str(libpython),
                str(python),
                str(source_root),
            ]
            receipt["command"] = command
            stderr_path = out / f"cold-{index:02d}.stderr.log"
            stderr_stream = stderr_path.open("wb")
            started = time.monotonic()
            receipt["spawn_started_at"] = started
            receipt["rusage_children_before_ms"] = children_cpu_ms()
            process = subprocess.Popen(
                command,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=stderr_stream,
                bufsize=0,
                env=worker_environment(),
            )
            cgroups.register_pid(process.pid)
            reader = FrameReader(process.stdout.fileno(), CONTROL_MAX_BYTES)
            ready = reader.read_frame(15.0)
            ready_at = time.monotonic()
            receipt["spawn_ready_at"] = ready_at
            validate_ready(ready, process.pid, "python_cold_exec_cgroup_migration")
            metrics = read_process_metrics(process.pid, os.sysconf("SC_CLK_TCK"))
            receipt["pid"] = process.pid
            receipt["ready"] = ready
            receipt["template"] = metrics
            receipt["spawn_to_ready_ms"] = (ready_at - started) * 1000.0
            membership = read_process_cgroup(process.pid)
            expected = "/" + str(group.relative_to(cgroups.mount))
            if membership != expected:
                raise ProbeError(f"cold worker cgroup mismatch: expected {expected}, observed {membership}")
            exercise_socket(socket_path, process.pid, receipt=receipt)
            try:
                code = process.wait(timeout=5.0)
            except subprocess.TimeoutExpired as error:
                raise ProbeError("cold worker did not exit after shutdown") from error
            receipt["rusage_children_after_ms"] = children_cpu_ms()
            receipt["process_cpu_ms"] = receipt["rusage_children_after_ms"] - receipt["rusage_children_before_ms"]
            receipt["process_cpu_source"] = "RUSAGE_CHILDREN (complete process, including pre-migration)"
            receipt["exit_code"] = validate_exit_code(code)
            receipt["exit_code_source"] = "waitpid"
            record_cgroup_observation(receipt, before, cgroup_snapshot(group))
            receipt["ok"] = True
        except Exception as error:
            receipt["error"] = f"{type(error).__name__}: {error}"
            arm["errors"].append(f"spawn {index}: {receipt['error']}")
        finally:
            if (
                started is not None
                and ready_at is not None
                and receipt.get("ping_done_at") is not None
            ):
                receipt["ready_to_ping_ms"] = (receipt["ping_done_at"] - ready_at) * 1000.0
                receipt["spawn_to_first_work_ms"] = (receipt["ping_done_at"] - started) * 1000.0
            if process is not None and process.poll() is None:
                process.kill()
                process.wait(timeout=5.0)
            for stream in (process.stdin if process else None, process.stdout if process else None):
                if stream is not None:
                    stream.close()
            if stderr_stream is not None:
                stderr_stream.close()
            if group is not None:
                try:
                    cgroups.remove_attempt(group)
                except Exception as error:
                    receipt["ok"] = False
                    receipt["error"] = receipt["error"] or f"cgroup cleanup: {error}"
                    arm["errors"].append(f"spawn {index} cleanup: {error}")
            emit(receipt)
    return arm


def summarize_arm(arm: dict[str, Any]) -> dict[str, Any]:
    receipts = arm.get("receipts", [])
    successful = [receipt for receipt in receipts if receipt.get("ok") is True]
    failed = [receipt for receipt in receipts if receipt.get("ok") is not True]
    metric_names = (
        "spawn_to_ready_ms",
        "spawn_to_first_work_ms",
        "ping_ms",
        "math_ms",
        "process_cpu_ms",
        "cgroup_cpu_usec",
        "cgroup_memory_peak_bytes",
    )
    return {
        "ready": arm.get("ready"),
        "template_startup": arm.get("template_startup"),
        "child_environment": arm.get("child_environment"),
        "total": len(receipts),
        "successful": len(successful),
        "failed": len(failed),
        "results_4": sum(
            1
            for receipt in successful
            if isinstance(receipt.get("math"), dict)
            and isinstance(receipt["math"].get("result"), dict)
            and receipt["math"]["result"].get("result") == 4
        ),
        "exit_codes_collected": sum(type(receipt.get("exit_code")) is int for receipt in receipts),
        "thread_checks_passed": sum(receipt.get("threads_before_fork") == 1 for receipt in receipts),
        "errors": arm.get("errors", []),
        "fatal_error": arm.get("fatal_error"),
        "stats": arm.get("stats"),
        "shutdown": arm.get("shutdown"),
        "metrics": {name: summarize_values(receipt.get(name) for receipt in successful) for name in metric_names},
        "failure_metrics": {
            name: summarize_values(receipt.get(name) for receipt in failed) for name in metric_names
        },
    }


def compare_arms(cow: dict[str, Any], cold: dict[str, Any]) -> dict[str, Any]:
    comparison: dict[str, Any] = {}
    for name in (
        "spawn_to_ready_ms",
        "spawn_to_first_work_ms",
        "ping_ms",
        "math_ms",
        "process_cpu_ms",
        "cgroup_cpu_usec",
        "cgroup_memory_peak_bytes",
    ):
        cow_value = cow["metrics"][name]["median"]
        cold_value = cold["metrics"][name]["median"]
        comparison[name] = {
            "cow": cow_value,
            "cold": cold_value,
            "cow_minus_cold": (
                cow_value - cold_value
                if cow_value is not None and cold_value is not None
                else None
            ),
        }
    return comparison


def build_summary(
    identity: dict[str, Any] | None,
    cgroup_root: Path | None,
    cow: dict[str, Any] | None,
    cold: dict[str, Any] | None,
    cleanup: dict[str, Any],
    fatal_error: str | None,
) -> dict[str, Any]:
    cow_summary = summarize_arm(cow or {"receipts": []})
    cold_summary = summarize_arm(cold or {"receipts": []})
    cow_gate_passed = bool(
        identity is not None
        and fatal_error is None
        and cleanup.get("passed") is True
        and cow_summary["fatal_error"] is None
        and cow_summary["ready"] is not None
        and cow_summary["ready"].get("mechanism") == "python_cow_clone3"
        and cow_summary["total"] == SPAWN_COUNT
        and cow_summary["successful"] == SPAWN_COUNT
        and cow_summary["results_4"] == SPAWN_COUNT
        and cow_summary["exit_codes_collected"] == SPAWN_COUNT
        and cow_summary["thread_checks_passed"] == SPAWN_COUNT
        and cow_summary["stats"] is not None
        and not cow_summary["errors"]
        and (cow_summary["shutdown"] or {}).get("exit_code") == 0
    )
    cold_comparison_valid = bool(
        cold_summary["fatal_error"] is None
        and cold_summary["total"] == SPAWN_COUNT
        and cold_summary["successful"] == SPAWN_COUNT
        and cold_summary["results_4"] == SPAWN_COUNT
        and cold_summary["exit_codes_collected"] == SPAWN_COUNT
        and not cold_summary["errors"]
    )
    return {
        "kind": "development-diagnostic",
        "step": "M5",
        "spawn_count_required": SPAWN_COUNT,
        "cgroup_root": str(cgroup_root) if cgroup_root is not None else None,
        "identity": identity,
        "cow": cow_summary,
        "cold": cold_summary,
        "comparison": compare_arms(cow_summary, cold_summary),
        "cleanup": cleanup,
        "fatal_error": fatal_error,
        "cow_gate_passed": cow_gate_passed,
        "cold_comparison_valid": cold_comparison_valid,
        "comparison_complete": cow_gate_passed and cold_comparison_valid,
        "r2_r4_eligible": cow_gate_passed,
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Read-only M5 probe for aios-worker --zygote-python. "
            "Run inside systemd-run --user -p Delegate=yes; output must be a new "
            "subdirectory under --diagnostic-root (never formal/)."
        )
    )
    parser.add_argument("--binary", required=True, type=Path, help="frozen aios-worker binary")
    parser.add_argument("--source-root", required=True, type=Path, help="frozen source root")
    parser.add_argument("--libpython", required=True, type=Path, help="target libpython shared library")
    parser.add_argument("--python", required=True, type=Path, help="target Python executable")
    parser.add_argument("--diagnostic-root", required=True, type=Path, help="caller diagnostic root")
    parser.add_argument("--out", required=True, type=Path, help="new/empty output subdirectory")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    out: Path | None = None
    identity: dict[str, Any] | None = None
    identity_error: str | None = None
    cgroups = DelegatedCgroups()
    cleanup: dict[str, Any] = {"passed": True, "leftovers": [], "errors": []}
    fatal_error: str | None = None
    cow: dict[str, Any] | None = None
    cold: dict[str, Any] | None = None
    cgroup_root: Path | None = None
    try:
        _, out = prepare_output(args.diagnostic_root, args.out)
        (out / "run").mkdir(mode=0o700)
        try:
            identity = collect_identity(args.binary, args.source_root, args.libpython, args.python)
        except Exception as error:
            identity_error = f"{type(error).__name__}: {error}"
            fatal_error = identity_error
        write_json(out / "identity.json", identity or {"kind": "development-diagnostic", "error": identity_error})
        if fatal_error is None:
            with (out / "receipts.jsonl").open("w", encoding="utf-8") as receipts:
                def emit(receipt: dict[str, Any]) -> None:
                    receipts.write(json.dumps(receipt, ensure_ascii=False, sort_keys=True) + "\n")
                    receipts.flush()
                    os.fsync(receipts.fileno())

                try:
                    try:
                        cgroup_root = cgroups.setup()
                    except Exception as error:
                        fatal_error = f"{type(error).__name__}: {error}"
                    if fatal_error is None:
                        try:
                            cow = run_cow_arm(
                                args.binary.resolve(strict=True),
                                args.source_root.resolve(strict=True),
                                args.libpython.resolve(strict=True),
                                args.python.absolute(),
                                cgroup_root,
                                out,
                                cgroups,
                                emit,
                            )
                        except Exception as error:
                            cow = {
                                "child_environment": worker_environment(),
                                "receipts": [],
                                "errors": [f"{type(error).__name__}: {error}"],
                                "fatal_error": f"{type(error).__name__}: {error}",
                            }
                        try:
                            cold = run_cold_arm(
                                args.binary.resolve(strict=True),
                                args.source_root.resolve(strict=True),
                                args.libpython.resolve(strict=True),
                                args.python.absolute(),
                                cgroup_root,
                                out,
                                cgroups,
                                emit,
                            )
                        except Exception as error:
                            cold = {
                                "child_environment": worker_environment(),
                                "receipts": [],
                                "errors": [f"{type(error).__name__}: {error}"],
                                "fatal_error": f"{type(error).__name__}: {error}",
                            }
                finally:
                    cleanup = cgroups.cleanup()
        else:
            (out / "receipts.jsonl").write_text("", encoding="utf-8")
        summary = build_summary(identity, cgroup_root, cow, cold, cleanup, fatal_error)
        write_json(out / "summary.json", summary)
        print(json.dumps({"out": str(out), "summary": str(out / "summary.json"), "r2_r4_eligible": summary["r2_r4_eligible"]}))
        return 0 if summary["r2_r4_eligible"] else 1
    except Exception as error:
        print(f"zygote-python-probe: {type(error).__name__}: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
