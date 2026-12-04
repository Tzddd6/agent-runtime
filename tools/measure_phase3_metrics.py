#!/usr/bin/env python3
"""Phase 3 native worker metrics: peak RSS, cold start and SIGKILL recovery.

The tool measures a *resident* ``aios-worker`` over the same NDJSON stdio protocol the
Python reference worker already speaks (``aios/os_kernel/worker_supervisor.py``), so the
rust and python backends are measured through one code path:

    {"op":"ping"}                                    -> {"ok":true,"pid":N,"rss_bytes":N}
    {"op":"exec","operation":"text.stats","params":{}} -> {"ok":true,"result":{...},"pid":N}
    {"op":"shutdown"}                                -> {"ok":true,"bye":true}

Measured metrics (raw samples are always kept in the JSON report):

  1. ``peak_rss``          worker high-water RSS.
                           Linux : ``VmHWM`` from ``/proc/<pid>/status`` and, with
                                   ``--cgroup-root``, the cgroup ``memory.peak`` counter.
                           Windows: Win32 Job Object ``PeakProcessMemoryUsed`` /
                                   ``PeakJobMemoryUsed`` and ``GetProcessMemoryInfo``
                                   ``PeakWorkingSetSize`` (keys are platform-tagged).
  2. ``cold_start``        spawn -> first successful ``ping`` (criterion recorded).
  3. ``sigkill_recovery``  kill -9 (Windows: ``TerminateProcess``) -> replacement worker
                           answers ``ping``; ``--rounds`` raw samples + median.

Targets: worker peak RSS <= 4 MiB, cold start <= 15 ms, recovery <= 15 ms
(plan §2 items 5/6/8). Targets are reported as booleans; the process exits 0 when the
measurement completed, unless ``--strict`` is passed (then a missed target exits 1).
A missing native binary is reported as ``status: "unavailable"`` with exit code 0 so the
file is safe to run on Windows before the Rust workspace is built.

CLI contract::

    python -B tools/measure_phase3_metrics.py --backend rust \
        --worker-bin rust/target/release/aios-worker \
        --out "$ART/n2_phase3_metrics.json" --rounds 10

    python -B tools/measure_phase3_metrics.py --backend python --rounds 3
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import queue
import shutil
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SCHEMA = "aios.phase3_metrics.v1"
MIB = 1024 * 1024

DEFAULT_RSS_TARGET_BYTES = 4 * MIB
DEFAULT_LATENCY_TARGET_MS = 15.0

FIRST_READY_CRITERION = (
    "wall clock from subprocess spawn to the first successful NDJSON "
    "{'op':'ping'} reply whose ok field is true"
)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _monotonic_ms() -> float:
    return time.perf_counter() * 1000.0


# --------------------------------------------------------------------------------------
# Win32 Job Object / process memory accounting (keys are platform-tagged)
# --------------------------------------------------------------------------------------
class WindowsJob:
    """Best-effort Job Object accounting: peak memory + kill-on-close.

    Only used when running on Windows; all failures degrade to a recorded error string
    instead of aborting the measurement.
    """

    KILL_ON_JOB_CLOSE = 0x0000_2000
    JOB_OBJECT_EXTENDED_LIMIT_INFORMATION = 9
    PROCESS_TERMINATE = 0x0001
    PROCESS_SET_QUOTA = 0x0100
    PROCESS_QUERY_INFORMATION = 0x0400

    def __init__(self) -> None:
        import ctypes
        import ctypes.wintypes as wt

        self.ctypes = ctypes
        self.wt = wt
        self.error: Optional[str] = None
        self.handle = None
        self._info_type = None

        class IO_COUNTERS(ctypes.Structure):
            _fields_ = [
                ("ReadOperationCount", ctypes.c_uint64),
                ("WriteOperationCount", ctypes.c_uint64),
                ("OtherOperationCount", ctypes.c_uint64),
                ("ReadTransferCount", ctypes.c_uint64),
                ("WriteTransferCount", ctypes.c_uint64),
                ("OtherTransferCount", ctypes.c_uint64),
            ]

        class JOBOBJECT_BASIC_LIMIT_INFORMATION(ctypes.Structure):
            _fields_ = [
                ("PerProcessUserTimeLimit", ctypes.c_int64),
                ("PerJobUserTimeLimit", ctypes.c_int64),
                ("LimitFlags", ctypes.c_uint32),
                ("MinimumWorkingSetSize", ctypes.c_size_t),
                ("MaximumWorkingSetSize", ctypes.c_size_t),
                ("ActiveProcessLimit", ctypes.c_uint32),
                ("Affinity", ctypes.c_size_t),
                ("PriorityClass", ctypes.c_uint32),
                ("SchedulingClass", ctypes.c_uint32),
            ]

        class JOBOBJECT_EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
            _fields_ = [
                ("BasicLimitInformation", JOBOBJECT_BASIC_LIMIT_INFORMATION),
                ("IoInfo", IO_COUNTERS),
                ("ProcessMemoryLimit", ctypes.c_size_t),
                ("JobMemoryLimit", ctypes.c_size_t),
                ("PeakProcessMemoryUsed", ctypes.c_size_t),
                ("PeakJobMemoryUsed", ctypes.c_size_t),
            ]

        class PROCESS_MEMORY_COUNTERS(ctypes.Structure):
            _fields_ = [
                ("cb", ctypes.c_uint32),
                ("PageFaultCount", ctypes.c_uint32),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            ]

        self._extended = JOBOBJECT_EXTENDED_LIMIT_INFORMATION
        self._pmc = PROCESS_MEMORY_COUNTERS
        try:
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            job = kernel32.CreateJobObjectW(None, None)
            if not job:
                raise OSError(ctypes.get_last_error(), "CreateJobObjectW failed")
            info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
            info.BasicLimitInformation.LimitFlags = self.KILL_ON_JOB_CLOSE
            ok = kernel32.SetInformationJobObject(
                job,
                self.JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
                self.ctypes.byref(info),
                self.ctypes.sizeof(info),
            )
            if not ok:
                raise OSError(ctypes.get_last_error(), "SetInformationJobObject failed")
            self.handle = job
        except Exception as exc:  # noqa: BLE001 - degrade, never abort
            self.handle = None
            self.error = f"{type(exc).__name__}: {exc}"

    def assign(self, pid: int) -> Optional[str]:
        if self.handle is None:
            return self.error or "job object unavailable"
        try:
            kernel32 = self.ctypes.WinDLL("kernel32", use_last_error=True)
            access = self.PROCESS_SET_QUOTA | self.PROCESS_TERMINATE | self.PROCESS_QUERY_INFORMATION
            process = kernel32.OpenProcess(access, False, pid)
            if not process:
                raise OSError(self.ctypes.get_last_error(), f"OpenProcess({pid}) failed")
            try:
                if not kernel32.AssignProcessToJobObject(self.handle, process):
                    raise OSError(self.ctypes.get_last_error(), "AssignProcessToJobObject failed")
            finally:
                kernel32.CloseHandle(process)
            return None
        except Exception as exc:  # noqa: BLE001
            self.error = f"{type(exc).__name__}: {exc}"
            return self.error

    def peak(self, pid: int) -> Dict[str, Any]:
        result: Dict[str, Any] = {
            "source": "job_object",
            "job_object_peak_process_bytes": None,
            "job_object_peak_job_bytes": None,
            "psapi_peak_working_set_bytes": None,
            "error": self.error,
        }
        if self.handle is not None:
            try:
                ctypes = self.ctypes
                kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
                info = self._extended()
                returned = ctypes.c_uint32(0)
                ok = kernel32.QueryInformationJobObject(
                    self.handle,
                    self.JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
                    ctypes.byref(info),
                    ctypes.sizeof(info),
                    ctypes.byref(returned),
                )
                if ok:
                    result["job_object_peak_process_bytes"] = int(info.PeakProcessMemoryUsed)
                    result["job_object_peak_job_bytes"] = int(info.PeakJobMemoryUsed)
                else:
                    result["error"] = f"QueryInformationJobObject errno={ctypes.get_last_error()}"
            except Exception as exc:  # noqa: BLE001
                result["error"] = f"{type(exc).__name__}: {exc}"
        try:
            ctypes = self.ctypes
            psapi = ctypes.WinDLL("psapi", use_last_error=True)
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            process = kernel32.OpenProcess(self.PROCESS_QUERY_INFORMATION, False, pid)
            if process:
                try:
                    counters = self._pmc()
                    counters.cb = ctypes.sizeof(counters)
                    if psapi.GetProcessMemoryInfo(process, ctypes.byref(counters), counters.cb):
                        result["psapi_peak_working_set_bytes"] = int(counters.PeakWorkingSetSize)
                finally:
                    kernel32.CloseHandle(process)
        except Exception as exc:  # noqa: BLE001
            result.setdefault("psapi_error", f"{type(exc).__name__}: {exc}")
        candidates = [
            result.get("job_object_peak_process_bytes"),
            result.get("psapi_peak_working_set_bytes"),
        ]
        usable = [value for value in candidates if isinstance(value, int) and value > 0]
        result["bytes"] = max(usable) if usable else None
        return result

    def close(self) -> None:
        if self.handle is not None:
            try:
                self.ctypes.WinDLL("kernel32", use_last_error=True).CloseHandle(self.handle)
            except Exception:  # noqa: BLE001
                pass
            self.handle = None


# --------------------------------------------------------------------------------------
# resident worker over NDJSON stdio
# --------------------------------------------------------------------------------------
class StdioWorker:
    """One resident worker process speaking the AIOS NDJSON protocol on stdio."""

    def __init__(
        self,
        command: Sequence[str],
        cwd: Path,
        env: Dict[str, str],
        job: Optional[WindowsJob] = None,
        request_timeout: float = 20.0,
    ) -> None:
        self.command = list(command)
        self.cwd = Path(cwd)
        self.env = env
        self.job = job
        self.request_timeout = request_timeout
        self.proc: Optional[subprocess.Popen] = None
        self.spawn_error: Optional[str] = None
        self._queue: "queue.Queue[str]" = queue.Queue()
        self._pump_thread: Optional[threading.Thread] = None

    def start(self) -> Optional[subprocess.Popen]:
        try:
            self.proc = subprocess.Popen(
                self.command,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                bufsize=1,
                cwd=str(self.cwd),
                env=self.env,
            )
        except OSError as exc:
            self.spawn_error = f"{type(exc).__name__}: {exc}"
            self.proc = None
            return None
        if self.job is not None:
            self.job.assign(self.proc.pid)
        self._pump_thread = threading.Thread(
            target=self._pump, name="aios-worker-stdout", daemon=True
        )
        self._pump_thread.start()
        return self.proc

    def _pump(self) -> None:
        try:
            assert self.proc is not None and self.proc.stdout is not None
            for line in self.proc.stdout:
                self._queue.put(line)
        except (OSError, ValueError):
            pass

    # -- protocol ---------------------------------------------------------------------
    def request(self, payload: Dict[str, Any], timeout: Optional[float] = None) -> Dict[str, Any]:
        if self.proc is None or self.proc.stdin is None:
            raise RuntimeError(self.spawn_error or "worker not started")
        if self.proc.poll() is not None:
            raise RuntimeError(f"worker exited with code {self.proc.returncode} before request")
        self.proc.stdin.write(json.dumps(payload, ensure_ascii=False) + "\n")
        self.proc.stdin.flush()
        wait = self.request_timeout if timeout is None else timeout
        deadline = time.monotonic() + wait
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"worker did not answer {payload.get('op')!r} in {wait}s")
            try:
                line = self._queue.get(timeout=remaining)
            except queue.Empty as exc:
                raise TimeoutError(
                    f"worker did not answer {payload.get('op')!r} in {wait}s"
                ) from exc
            if not line.strip():
                continue
            return json.loads(line)

    def wait_ready(self, timeout: float) -> Dict[str, Any]:
        deadline = time.monotonic() + timeout
        last: Optional[BaseException] = None
        while time.monotonic() < deadline:
            try:
                reply = self.request({"op": "ping"}, timeout=max(0.05, deadline - time.monotonic()))
                if reply.get("ok"):
                    return reply
                last = RuntimeError(f"ping not ok: {reply!r}")
            except (TimeoutError, RuntimeError, json.JSONDecodeError, OSError) as exc:
                last = exc
            time.sleep(0.001)
        raise TimeoutError(f"worker never became ready: {last}")

    def exec(self, operation: str, params: Dict[str, Any], timeout: float = 20.0) -> Dict[str, Any]:
        reply = self.request(
            {"op": "exec", "operation": operation, "params": params}, timeout=timeout
        )
        if not reply.get("ok"):
            raise RuntimeError(reply.get("error") or "worker execution failed")
        return reply["result"]

    # -- lifecycle --------------------------------------------------------------------
    def peak_rss(self, linux_cgroup_root: Optional[Path] = None) -> Dict[str, Any]:
        if self.proc is None:
            return {"source": "unavailable", "bytes": None, "error": self.spawn_error}
        pid = self.proc.pid
        result: Dict[str, Any] = {"pid": pid}
        if platform.system() == "Windows":
            detail = self.job.peak(pid) if self.job is not None else {
                "source": "unavailable",
                "bytes": None,
                "error": "job object not created",
            }
            result.update(detail)
            result["platform"] = "windows"
            return result
        result["platform"] = platform.system().lower()
        result["source"] = "procfs"
        result["vm_hwm_bytes"] = _read_vm_hwm(pid)
        result["memory_peak_bytes"] = None
        if linux_cgroup_root is not None:
            result["memory_peak_bytes"] = self._cgroup_memory_peak(linux_cgroup_root)
        if result["vm_hwm_bytes"] is not None:
            result["bytes"] = result["vm_hwm_bytes"]
            result["source"] = "vm_hwm"
        elif result["memory_peak_bytes"] is not None:
            result["bytes"] = result["memory_peak_bytes"]
            result["source"] = "memory.peak"
        else:
            result["bytes"] = None
            result["source"] = "unavailable"
        return result

    def _cgroup_memory_peak(self, cgroup_root: Path) -> Optional[int]:
        """Attach the live worker to a throwaway child cgroup and read memory.peak."""
        if self.proc is None:
            return None
        name = f"metrics_{os.getpid()}_{self.proc.pid}"
        path = Path(cgroup_root) / name
        try:
            path.mkdir()
        except OSError:
            return None
        peak: Optional[int] = None
        try:
            try:
                (path / "cgroup.procs").write_text(str(self.proc.pid), encoding="utf-8")
            except OSError:
                return None
            try:
                self.exec("text.stats", {"text": "rss probe"})
            except Exception:  # noqa: BLE001 - probe only
                pass
            try:
                raw = (path / "memory.peak").read_text(encoding="utf-8").strip()
                peak = int(raw)
            except (OSError, ValueError):
                peak = None
            return peak
        finally:
            try:
                (path / "cgroup.kill").write_text("1", encoding="utf-8")
            except OSError:
                pass
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                try:
                    if (path / "cgroup.events").read_text(encoding="utf-8").strip().endswith(
                        "populated 0"
                    ):
                        break
                except OSError:
                    break
                time.sleep(0.01)
            try:
                path.rmdir()
            except OSError:
                pass

    def shutdown(self, timeout: float = 3.0) -> None:
        if self.proc is None:
            return
        if self.proc.poll() is None:
            try:
                self.request({"op": "shutdown"}, timeout=timeout)
            except (OSError, RuntimeError, TimeoutError, ValueError):
                pass
        try:
            self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.kill()
        finally:
            self._close_pipes()

    def kill(self) -> Optional[float]:
        """Hard kill. Returns milliseconds from signal to process exit."""
        if self.proc is None:
            return None
        if self.proc.poll() is None:
            started = _monotonic_ms()
            try:
                if platform.system() == "Windows":
                    self.proc.kill()
                else:
                    os.kill(self.proc.pid, 9)  # SIGKILL
            except (ProcessLookupError, OSError):
                pass
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                try:
                    self.proc.kill()
                    self.proc.wait(timeout=2)
                except (OSError, subprocess.TimeoutExpired):
                    pass
            elapsed = _monotonic_ms() - started
        else:
            elapsed = 0.0
        self._close_pipes()
        return elapsed

    def _close_pipes(self) -> None:
        for stream_name in ("stdin", "stdout", "stderr"):
            stream = getattr(self.proc, stream_name, None) if self.proc else None
            if stream is not None:
                try:
                    stream.close()
                except (OSError, ValueError):
                    pass


def _read_vm_hwm(pid: int) -> Optional[int]:
    try:
        for line in Path(f"/proc/{pid}/status").read_text(encoding="utf-8").splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        return None
    return None


# --------------------------------------------------------------------------------------
# command resolution
# --------------------------------------------------------------------------------------
def _resolve_worker_command(args: argparse.Namespace) -> Dict[str, Any]:
    system = platform.system()
    if args.worker_bin:
        candidate = Path(args.worker_bin)
        if not candidate.is_absolute():
            candidate = (Path.cwd() / candidate).resolve()
        if not candidate.is_file():
            return {
                "available": False,
                "reason": f"worker binary not found: {candidate}",
                "command": [],
            }
        return {"available": True, "command": [str(candidate), "--stdio"], "kind": "native"}

    binary = shutil.which("aios-worker")
    if not binary:
        for relative in (
            "rust/target/release/aios-worker",
            "rust/target/release/aios-worker.exe",
            "rust/target/debug/aios-worker",
            "rust/target/debug/aios-worker.exe",
        ):
            candidate = PROJECT_ROOT / relative
            if candidate.is_file():
                binary = str(candidate)
                break
    if binary:
        return {"available": True, "command": [binary, "--stdio"], "kind": "native"}

    if args.backend == "python":
        return {
            "available": True,
            "command": [
                sys.executable,
                "-B",
                "-m",
                "aios.os_kernel.worker_supervisor",
                "pipe",
                "stdio",
            ],
            "kind": "python",
        }
    return {
        "available": False,
        "reason": (
            "no aios-worker binary found (pass --worker-bin, set AIOS_WORKER_BIN or "
            "build rust/target/release/aios-worker); use --backend python to measure "
            "the R6.2.1 reference worker instead"
        ),
        "command": [],
        "system": system,
    }


def _worker_env(kind: str) -> Dict[str, str]:
    env = {
        "PATH": os.defpath,
        "LANG": "C.UTF-8",
        "PYTHONDONTWRITEBYTECODE": "1",
        "AIOS_BACKEND": "python" if kind == "python" else "rust",
    }
    if kind == "python":
        env["PYTHONPATH"] = str(PROJECT_ROOT)
    if os.name == "nt" and os.environ.get("SystemRoot"):
        env["SystemRoot"] = os.environ["SystemRoot"]
    return env


# --------------------------------------------------------------------------------------
# statistics helpers
# --------------------------------------------------------------------------------------
def _median(values: List[float]) -> Optional[float]:
    if not values:
        return None
    ordered = sorted(values)
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[middle]
    return (ordered[middle - 1] + ordered[middle]) / 2.0


def _summarize(samples: List[float]) -> Dict[str, Any]:
    if not samples:
        return {"count": 0, "median": None, "min": None, "max": None}
    return {
        "count": len(samples),
        "median": round(_median(samples), 3),
        "min": round(min(samples), 3),
        "max": round(max(samples), 3),
    }


# --------------------------------------------------------------------------------------
# measurement phases
# --------------------------------------------------------------------------------------
def measure_cold_start(
    command: Sequence[str],
    env: Dict[str, str],
    samples: int,
    job: Optional[WindowsJob],
    cgroup_root: Optional[Path],
    ready_timeout: float,
) -> Dict[str, Any]:
    latencies: List[float] = []
    rss_samples: List[Dict[str, Any]] = []
    errors: List[str] = []
    for index in range(samples):
        worker = StdioWorker(command, PROJECT_ROOT, env, job=job, request_timeout=ready_timeout)
        started = _monotonic_ms()
        proc = worker.start()
        if proc is None:
            errors.append(worker.spawn_error or "spawn failed")
            continue
        try:
            worker.wait_ready(ready_timeout)
            latencies.append(_monotonic_ms() - started)
            try:
                worker.exec("text.stats", {"text": "cold start probe"})
            except (RuntimeError, TimeoutError, OSError):
                pass
            rss = worker.peak_rss(cgroup_root)
            rss["sample"] = index
            rss_samples.append(rss)
        except (TimeoutError, RuntimeError, OSError, ValueError) as exc:
            errors.append(f"sample {index}: {type(exc).__name__}: {exc}")
        finally:
            worker.shutdown()
    return {
        "samples_ms": [round(value, 3) for value in latencies],
        "summary_ms": _summarize(latencies),
        "rss_samples": rss_samples,
        "errors": errors,
        "criterion": FIRST_READY_CRITERION,
        "command": list(command),
    }


def measure_sigkill_recovery(
    command: Sequence[str],
    env: Dict[str, str],
    rounds: int,
    job: Optional[WindowsJob],
    ready_timeout: float,
) -> Dict[str, Any]:
    latencies: List[float] = []
    kill_latencies: List[float] = []
    restarts: List[Dict[str, Any]] = []
    errors: List[str] = []
    signal_name = "TerminateProcess" if platform.system() == "Windows" else "SIGKILL"
    worker = StdioWorker(command, PROJECT_ROOT, env, job=job, request_timeout=ready_timeout)
    if worker.start() is None:
        return {
            "samples_ms": [],
            "summary_ms": _summarize([]),
            "signal": signal_name,
            "errors": [worker.spawn_error or "spawn failed"],
            "criterion": "wall clock from hard kill to replacement worker answering ping",
        }
    try:
        worker.wait_ready(ready_timeout)
        for index in range(rounds):
            old_pid = worker.proc.pid if worker.proc else None
            started = _monotonic_ms()
            kill_ms = worker.kill()
            if kill_ms is not None:
                kill_latencies.append(kill_ms)
            replacement = StdioWorker(
                command, PROJECT_ROOT, env, job=job, request_timeout=ready_timeout
            )
            try:
                if replacement.start() is None:
                    errors.append(f"round {index}: {replacement.spawn_error}")
                    worker = replacement
                    continue
                replacement.wait_ready(ready_timeout)
                latencies.append(_monotonic_ms() - started)
                restarts.append(
                    {
                        "round": index,
                        "old_pid": old_pid,
                        "new_pid": replacement.proc.pid if replacement.proc else None,
                        "recovery_ms": round(latencies[-1], 3),
                        "kill_ms": None if kill_ms is None else round(kill_ms, 3),
                    }
                )
            except (TimeoutError, RuntimeError, OSError, ValueError) as exc:
                errors.append(f"round {index}: {type(exc).__name__}: {exc}")
            worker = replacement
    finally:
        worker.shutdown()
    return {
        "samples_ms": [round(value, 3) for value in latencies],
        "summary_ms": _summarize(latencies),
        "kill_to_exit_samples_ms": [round(value, 3) for value in kill_latencies],
        "kill_to_exit_summary_ms": _summarize(kill_latencies),
        "restarts": restarts,
        "signal": signal_name,
        "errors": errors,
        "criterion": (
            "wall clock from hard kill (SIGKILL/TerminateProcess) to a replacement "
            "worker answering the first successful ping"
        ),
    }


# --------------------------------------------------------------------------------------
# main
# --------------------------------------------------------------------------------------
def _write_report(out: Optional[str], report: Dict[str, Any]) -> None:
    if not out:
        return
    path = Path(out)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Measure AIOS Phase 3 worker peak RSS, cold start and SIGKILL recovery."
    )
    parser.add_argument(
        "--backend",
        choices=("rust", "python", "auto"),
        default="auto",
        help="rust: require the native aios-worker binary; python: R6.2.1 reference worker",
    )
    parser.add_argument(
        "--worker-bin", help="Path to the native aios-worker binary (implies --backend rust)"
    )
    parser.add_argument("--out", help="Write the JSON report (raw samples included) to this path")
    parser.add_argument("--rounds", type=int, default=10, help="SIGKILL recovery rounds (default 10)")
    parser.add_argument(
        "--cold-start-samples", type=int, default=10, help="Cold-start samples (default 10)"
    )
    parser.add_argument(
        "--cgroup-root",
        help="Optional delegated cgroup v2 root used to read cgroup memory.peak (Linux only)",
    )
    parser.add_argument(
        "--rss-target-mib", type=float, default=4.0, help="Peak RSS target in MiB (default 4)"
    )
    parser.add_argument(
        "--latency-target-ms", type=float, default=15.0, help="Latency target in ms (default 15)"
    )
    parser.add_argument("--ready-timeout", type=float, default=20.0, help="Readiness timeout seconds")
    parser.add_argument(
        "--strict", action="store_true", help="Exit 1 when a target is missed (default: exit 0)"
    )
    args = parser.parse_args(argv)

    if args.backend == "auto":
        args.backend = "rust" if (args.worker_bin or _native_candidate_exists()) else "python"

    resolved = _resolve_worker_command(args)
    if not resolved["available"]:
        report = {
            "schema": SCHEMA,
            "generated_at": _now(),
            "status": "unavailable",
            "reason": resolved.get("reason"),
            "backend": args.backend,
            "platform": platform.platform(),
            "python": platform.python_version(),
            "targets": {
                "peak_rss_mib": args.rss_target_mib,
                "latency_ms": args.latency_target_ms,
            },
        }
        _write_report(args.out, report)
        print(
            "PHASE3_METRICS_UNAVAILABLE "
            + json.dumps({"status": "unavailable", "reason": report["reason"]}, ensure_ascii=False),
            flush=True,
        )
        return 0

    kind = resolved["kind"]
    env = _worker_env(kind)
    command = resolved["command"]
    cgroup_root: Optional[Path] = None
    if args.cgroup_root and platform.system().lower() == "linux":
        candidate = Path(args.cgroup_root)
        if candidate.is_dir() and str(candidate.resolve()).startswith("/sys/fs/cgroup/"):
            cgroup_root = candidate

    job: Optional[WindowsJob] = None
    if platform.system() == "Windows":
        job = WindowsJob()

    started = time.monotonic()
    report: Dict[str, Any] = {
        "schema": SCHEMA,
        "generated_at": _now(),
        "status": "measured",
        "backend": args.backend,
        "worker_kind": kind,
        "platform": platform.platform(),
        "system": platform.system(),
        "kernel": platform.release(),
        "python": platform.python_version(),
        "command": command,
        "worker_env_allowlist": sorted(env.keys()),
        "targets": {
            "peak_rss_bytes": int(args.rss_target_mib * MIB),
            "peak_rss_mib": args.rss_target_mib,
            "latency_ms": args.latency_target_ms,
        },
        "sampling": {
            "scope": "resident aios-worker over NDJSON stdio (ping/exec/shutdown)",
            "cold_start_samples": args.cold_start_samples,
            "sigkill_rounds": args.rounds,
            "first_ready_criterion": FIRST_READY_CRITERION,
            "recovery_criterion": (
                "hard kill -> replacement worker answers the first successful ping"
            ),
            "rss_source": (
                "JobObject PeakProcessMemoryUsed / GetProcessMemoryInfo PeakWorkingSetSize"
                if platform.system() == "Windows"
                else "VmHWM from /proc/<pid>/status, cgroup memory.peak when --cgroup-root is usable"
            ),
            "cgroup_root": None if cgroup_root is None else str(cgroup_root),
        },
    }
    try:
        cold = measure_cold_start(
            command, env, args.cold_start_samples, job, cgroup_root, args.ready_timeout
        )
        recovery = measure_sigkill_recovery(command, env, args.rounds, job, args.ready_timeout)
    finally:
        if job is not None:
            job.close()

    rss_bytes = [
        sample["bytes"]
        for sample in cold["rss_samples"]
        if isinstance(sample.get("bytes"), int) and sample["bytes"] > 0
    ]
    peak_rss = {
        "samples_bytes": rss_bytes,
        "max_bytes": max(rss_bytes) if rss_bytes else None,
        "max_mib": round(max(rss_bytes) / MIB, 3) if rss_bytes else None,
        "median_mib": round(_median([value / MIB for value in rss_bytes]), 3) if rss_bytes else None,
        "count": len(rss_bytes),
        "platform_detail": [
            {
                key: sample.get(key)
                for key in (
                    "platform",
                    "source",
                    "vm_hwm_bytes",
                    "memory_peak_bytes",
                    "job_object_peak_process_bytes",
                    "job_object_peak_job_bytes",
                    "psapi_peak_working_set_bytes",
                    "error",
                )
                if key in sample
            }
            for sample in cold["rss_samples"]
        ],
    }
    cold_summary = dict(cold["summary_ms"])
    recovery_summary = dict(recovery["summary_ms"])
    targets = report["targets"]
    report.update(
        {
            "peak_rss": peak_rss,
            "cold_start": {
                "samples_ms": cold["samples_ms"],
                "summary_ms": cold_summary,
                "criterion": cold["criterion"],
                "errors": cold["errors"],
            },
            "sigkill_recovery": {
                "samples_ms": recovery["samples_ms"],
                "summary_ms": recovery_summary,
                "kill_to_exit_samples_ms": recovery["kill_to_exit_samples_ms"],
                "kill_to_exit_summary_ms": recovery["kill_to_exit_summary_ms"],
                "restarts": recovery["restarts"],
                "signal": recovery["signal"],
                "criterion": recovery["criterion"],
                "errors": recovery["errors"],
            },
            "targets_met": {
                "peak_rss": None
                if peak_rss["max_bytes"] is None
                else peak_rss["max_bytes"] <= targets["peak_rss_bytes"],
                "cold_start": None
                if cold_summary["median"] is None
                else cold_summary["median"] <= targets["latency_ms"],
                "sigkill_recovery": None
                if recovery_summary["median"] is None
                else recovery_summary["median"] <= targets["latency_ms"],
            },
            "elapsed_seconds": round(time.monotonic() - started, 3),
        }
    )
    booleans = [value for value in report["targets_met"].values() if value is not None]
    report["passed"] = bool(booleans) and all(booleans)
    report["status"] = "passed" if report["passed"] else "measured"
    _write_report(args.out, report)

    summary = {
        "status": report["status"],
        "backend": args.backend,
        "peak_rss_mib": peak_rss["max_mib"],
        "cold_start_median_ms": cold_summary["median"],
        "sigkill_recovery_median_ms": recovery_summary["median"],
        "samples": {
            "cold_start": cold_summary["count"],
            "sigkill_recovery": recovery_summary["count"],
        },
        "targets_met": report["targets_met"],
        "out": args.out,
    }
    print("PHASE3_METRICS " + json.dumps(summary, ensure_ascii=False), flush=True)
    if args.strict and report["status"] != "passed":
        return 1
    return 0


def _native_candidate_exists() -> bool:
    if shutil.which("aios-worker"):
        return True
    for relative in (
        "rust/target/release/aios-worker",
        "rust/target/release/aios-worker.exe",
        "rust/target/debug/aios-worker",
        "rust/target/debug/aios-worker.exe",
    ):
        if (PROJECT_ROOT / relative).is_file():
            return True
    return bool(os.environ.get("AIOS_WORKER_BIN"))


if __name__ == "__main__":
    sys.exit(main())
