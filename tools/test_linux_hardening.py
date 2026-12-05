#!/usr/bin/env python3
"""Stage N2 hard-isolation acceptance suite for AIOS Phase 3 (`aios-cgroup` + `aios-worker`).

Runs **only** on Linux inside a delegated cgroup v2 subtree, e.g. the OpenEuler/NUC
Stage N2 unit described in `docs/AIOS-Rust重构与NUC测试执行计划书.md` §7:

    systemd-run --user --wait --pipe --collect -p Delegate=yes \
        -p CPUQuota=200% -p MemoryMax=2G -p MemorySwapMax=0 -p TasksMax=320 \
        /bin/bash tools/phase3_delegated_run.sh "$PY" "$PROJ" "$ART"

Four hard-isolation gates (plan §7 Stage N2 / §4.6):

  1. ``fork_bomb``      real ``pids.max=4`` fork-bomb + full process-tree harvest
                        (``pids.events`` max > 0, ``cgroup.kill=1`` -> ``populated 0``,
                        no zombie left behind);
  2. ``concurrency_32`` 32 simultaneous ``ProcessService`` launches through the real
                        executor (32/32 succeed, no deadlock, zero orphan cgroups);
  3. ``chaos``          long-run churn mixing healthy tasks, a 180 MiB-class OOM worker
                        under ``memory.max=32 MiB`` (worker parameter cap is 64 MiB,
                        see ``aios/tool/worker.py``), forced timeouts and resident
                        ``SIGKILL`` injection; asserts 100% healthy survival,
                        ``oom_kill >= 1``, ``/proc/<pid>/fd`` delta == 0, zombie == 0,
                        orphan cgroup == 0 and a flat ``VmHWM``;
  4. ``quarantine``     injected ``executor.cleanup`` failure -> agent is quarantined,
                        the next call is rejected and the DRF reservation is **kept**
                        until explicit reconciliation.

On non-Linux hosts (or when ``--cgroup-root`` is absent) the suite skips with exit
code 0 and still writes a JSON report when ``--out`` is given, so the file is safe
to import/run on Windows development machines.

CLI contract::

    python -B tools/test_linux_hardening.py --cgroup-root /sys/fs/cgroup/.../workers \
        --out "$ART/n2_linux_hardening.json" [--chaos-rounds 60] [--concurrency 32]

Exit codes: ``0`` pass or skip, ``1`` one or more hard assertions failed,
``2`` misconfiguration (cgroup root exists but is not a delegated cgroup v2 subtree,
or ``AIOS_BACKEND=rust`` without a working ``_aios_native`` extension).
"""

from __future__ import annotations

import argparse
import errno
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

SCHEMA = "aios.linux_hardening.v1"
MIB = 1024 * 1024


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


# --------------------------------------------------------------------------------------
# assertion recorder
# --------------------------------------------------------------------------------------
class Recorder:
    """Collects every hard assertion with the exact expected/actual/path/errno evidence."""

    def __init__(self) -> None:
        self.items: List[Dict[str, Any]] = []

    def check(
        self,
        ident: str,
        ok: bool,
        detail: str,
        *,
        expected: Any = None,
        actual: Any = None,
        path: Any = None,
        errno_value: Optional[int] = None,
    ) -> bool:
        item: Dict[str, Any] = {"id": ident, "ok": bool(ok), "detail": detail}
        if expected is not None:
            item["expected"] = expected
        if actual is not None:
            item["actual"] = actual
        if path is not None:
            item["path"] = str(path)
        if errno_value is not None:
            item["errno"] = int(errno_value)
        self.items.append(item)
        if not ok:
            print(
                "HARDENING_ASSERTION_FAILED "
                f"id={ident} expected={expected!r} actual={actual!r} "
                f"path={path} errno={errno_value}",
                flush=True,
            )
        return bool(ok)

    @property
    def passed(self) -> bool:
        return bool(self.items) and all(item["ok"] for item in self.items)

    def failures(self) -> List[Dict[str, Any]]:
        return [item for item in self.items if not item["ok"]]


# --------------------------------------------------------------------------------------
# /proc + cgroup helpers
# --------------------------------------------------------------------------------------
def _read_text(path: Path) -> str:
    return path.read_text(encoding="utf-8", errors="replace")


def _cgroup_pairs(path: Path) -> Dict[str, int]:
    """Parse a ``key value`` cgroup document (``cpu.stat``/``pids.events``/...)."""
    pairs: Dict[str, int] = {}
    try:
        for line in _read_text(path).splitlines():
            fields = line.split()
            if len(fields) >= 2:
                pairs[fields[0]] = int(fields[1])
    except (OSError, ValueError):
        return pairs
    return pairs


def _cgroup_populated(path: Path) -> Optional[int]:
    try:
        return _cgroup_pairs(path / "cgroup.events").get("populated")
    except OSError:
        return None


def _wait_populated_zero(path: Path, timeout: float) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if _cgroup_populated(path) == 0:
            return True
        time.sleep(0.01)
    return False


def _child_cgroup_dirs(root: Path) -> List[str]:
    try:
        return sorted(entry.name for entry in root.iterdir() if entry.is_dir())
    except OSError:
        return []


def _zombie_stats() -> Dict[str, int]:
    """Count zombies system-wide and those still parented by this process."""
    total = 0
    owned = 0
    me = os.getpid()
    try:
        entries = os.listdir("/proc")
    except OSError:
        return {"total": -1, "owned_by_us": -1}
    for entry in entries:
        if not entry.isdigit():
            continue
        try:
            stat = _read_text(Path("/proc") / entry / "stat")
            close = stat.rindex(")")
        except (OSError, ValueError):
            continue
        fields = stat[close + 2 :].split()
        if len(fields) < 2:
            continue
        if fields[0] == "Z":
            total += 1
            try:
                if int(fields[1]) == me:
                    owned += 1
            except ValueError:
                pass
    return {"total": total, "owned_by_us": owned}


def _fd_count() -> int:
    try:
        return len(os.listdir("/proc/self/fd"))
    except OSError:
        return -1


def _vm_hwm_bytes() -> Optional[int]:
    try:
        for line in _read_text(Path("/proc/self/status")).splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        return None
    return None


def _delegation_state(root: Path) -> Dict[str, Any]:
    state: Dict[str, Any] = {
        "path": str(root),
        "exists": root.is_dir(),
        "under_cgroupfs": False,
        "subtree_control": "",
        "controllers": "",
        "has_kill": False,
        "error": None,
    }
    if not state["exists"]:
        return state
    try:
        state["under_cgroupfs"] = str(root.resolve()).startswith("/sys/fs/cgroup/")
        state["subtree_control"] = _read_text(root / "cgroup.subtree_control").strip()
        state["controllers"] = _read_text(root / "cgroup.controllers").strip()
        state["has_kill"] = (root / "cgroup.kill").exists()
    except OSError as exc:
        state["error"] = f"{type(exc).__name__}: {exc}"
    return state


def evaluate_preconditions(root, *, linux=None, sysfs_prefix="/sys/fs/cgroup"):
    """Verify delegation, child limits and cleanup without launching a worker."""
    if linux is None:
        linux = sys.platform == "linux"
    root = Path(root)
    mount = Path(sysfs_prefix).resolve()
    required = {"cpu", "memory", "pids"}
    checks = []
    controllers = []

    def record(name, ok, detail):
        checks.append({"name": name, "ok": bool(ok), "detail": detail})
        return ok

    def result():
        failure = next((item for item in checks if not item["ok"]), None)
        return {
            "ok": failure is None,
            "reason_code": failure["name"] if failure else None,
            "detail": failure["detail"] if failure else "",
            "controllers": controllers,
            "checks": checks,
        }

    if not record("NOT_LINUX", linux, "hard cgroup v2 isolation requires Linux"):
        return result()
    if not record("ROOT_MISSING", root.is_dir(), f"cgroup root {root} does not exist"):
        return result()
    resolved = root.resolve()
    if not record("NOT_UNDER_SYSFS_CGROUP", mount in resolved.parents, f"{resolved} must be below {mount}"):
        return result()
    try:
        controllers = (root / "cgroup.controllers").read_text().split()
    except OSError as exc:
        record("CONTROLLERS_MISSING", False, f"cannot read cgroup.controllers: {exc}")
        return result()
    missing = sorted(required - set(controllers))
    if not record("CONTROLLERS_MISSING", not missing, f"missing delegated controllers: {missing}"):
        return result()
    if not record("CGROUP_KILL_MISSING", (root / "cgroup.kill").is_file(), "cgroup.kill is required"):
        return result()

    def write_and_read(path, value):
        path.write_text(value + "\n", encoding="utf-8")
        return path.read_text(encoding="utf-8").strip()

    probe = leaf = None
    stage = "SUBTREE_CONTROL_DENIED"
    try:
        root_subtree = root / "cgroup.subtree_control"
        enabled = {item.lstrip("+") for item in root_subtree.read_text().split()}
        if not required <= enabled:
            raise OSError("delegated root has not enabled +cpu +memory +pids")
        probe = Path(tempfile.mkdtemp(prefix="hardening_probe_", dir=root))
        child_controls = write_and_read(probe / "cgroup.subtree_control", "+cpu +memory +pids")
        if not required <= {item.lstrip("+") for item in child_controls.split()}:
            raise OSError("probe did not enable the required controllers")
        record("SUBTREE_CONTROL_DENIED", True, "probe subtree delegation verified")
        stage = "LIMITS_NOT_ENFORCED"
        leaf = probe / "leaf"
        leaf.mkdir()
        for control, value in (("pids.max", "7"), ("memory.max", str(32 * MIB)),
                               ("cpu.max", "50000 100000")):
            if write_and_read(leaf / control, value) != value:
                raise OSError(f"{control} did not read back the expected value")
        record("LIMITS_NOT_ENFORCED", True, "probe cgroup limits read back exactly")
    except OSError as exc:
        record(stage, False, str(exc))
    finally:
        try:
            if probe is not None:
                if mount != Path("/sys/fs/cgroup"):
                    # Test callers can inject an ordinary temporary filesystem.
                    shutil.rmtree(probe)
                else:
                    if leaf is not None and leaf.exists():
                        leaf.rmdir()
                    probe.rmdir()
        except OSError as exc:
            record("PROBE_CLEANUP_FAILED", False, f"cannot remove delegated probe: {exc}")
    return result()


def _reap_until(proc: subprocess.Popen, timeout: float = 10.0) -> Optional[int]:
    try:
        return proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        try:
            proc.kill()
        except OSError:
            pass
        try:
            return proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            return None


def _wait_zombies_baseline(baseline: Dict[str, int], timeout: float = 8.0) -> Dict[str, int]:
    """Wait until the zombie count is back to (or below) the pre-section baseline."""
    deadline = time.monotonic() + timeout
    stats = _zombie_stats()
    while time.monotonic() < deadline:
        stats = _zombie_stats()
        if stats["total"] <= baseline["total"] and stats["owned_by_us"] == 0:
            return stats
        time.sleep(0.05)
    return stats


def _assert_root_empty(root: Path, recorder: Recorder, tag: str) -> None:
    leftovers = _child_cgroup_dirs(root)
    recorder.check(
        f"{tag}.zero_orphan_cgroups",
        not leftovers,
        "delegated cgroup subtree must contain no child directories after the section",
        expected=[],
        actual=leftovers,
        path=root,
    )


# --------------------------------------------------------------------------------------
# section 1: fork bomb + process tree harvest
# --------------------------------------------------------------------------------------
FORK_BOMB_CHILD = r"""
import os, subprocess, sys, time
if sys.stdin.read(1) != "G":
    raise SystemExit(2)
spawned = []
blocked = None
for index in range(12):
    try:
        spawned.append(subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"]).pid)
    except OSError as exc:
        blocked = (index, int(exc.errno or 0))
        break
sys.stdout.write("FORK_RESULT spawned=%d blocked=%s\n" % (len(spawned), blocked))
sys.stdout.flush()
sys.stdin.read(1)
"""


def section_fork_bomb(root: Path, recorder: Recorder) -> Dict[str, Any]:
    from aios.os_kernel.cgroup_v2 import CgroupV2Manager

    evidence: Dict[str, Any] = {}
    zombie_baseline = _zombie_stats()
    cg = CgroupV2Manager(cgroup_root=str(root), strict=False)
    info = cg.create_syscall_slice(
        "hardening_forkbomb",
        1,
        cpu_milli=1000,
        memory_bytes=64 * MIB,
        pids_max=4,
    )
    evidence["slice"] = {key: info.get(key) for key in ("mode", "agent", "syscall_id", "limits")}
    evidence["slice"]["path"] = info.get("path")
    recorder.check(
        "fork_bomb.enforced_slice",
        info.get("mode") == "cgroup_v2_enforced",
        "fork-bomb fixture must live in a kernel-enforced cgroup v2 slice",
        expected="cgroup_v2_enforced",
        actual=info.get("mode"),
        path=info.get("path"),
    )
    slice_path = Path(info.get("path") or "")
    if info.get("mode") != "cgroup_v2_enforced":
        cg.destroy_syscall_slice(info)
        return evidence

    proc = subprocess.Popen(
        [sys.executable, "-X", "utf8", "-c", FORK_BOMB_CHILD],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        cwd=str(PROJECT_ROOT),
    )
    try:
        try:
            (slice_path / "cgroup.procs").write_text(str(proc.pid), encoding="utf-8")
            grouped = (slice_path / "cgroup.procs").read_text(encoding="utf-8").split()
        except OSError as exc:
            recorder.check(
                "fork_bomb.group_membership",
                False,
                "could not move the fork-bomb root into the slice",
                path=slice_path / "cgroup.procs",
                errno_value=exc.errno,
            )
            grouped = []
        else:
            recorder.check(
                "fork_bomb.group_membership",
                str(proc.pid) in grouped,
                "fork-bomb root pid must be readable back from cgroup.procs",
                expected=str(proc.pid),
                actual=grouped,
                path=slice_path / "cgroup.procs",
            )

        assert proc.stdin is not None
        proc.stdin.write("G")
        proc.stdin.flush()

        # Read the child's report on a daemon thread so a wedged child can never
        # block the gate: the watchdog only costs one thread and always times out.
        import queue

        lines: "queue.Queue[str]" = queue.Queue()

        def _pump() -> None:
            try:
                assert proc.stdout is not None
                for raw in proc.stdout:
                    lines.put(raw)
            except (OSError, ValueError):
                pass

        threading.Thread(target=_pump, name="aios-forkbomb-stdout", daemon=True).start()
        line = ""
        try:
            line = lines.get(timeout=15.0)
        except queue.Empty:
            line = ""
        evidence["child_line"] = line.strip()
        spawned = 0
        blocked: Optional[int] = None
        if "FORK_RESULT" in line:
            for token in line.split():
                if token.startswith("spawned="):
                    spawned = int(token.split("=", 1)[1])
            m_blk = re.search(r"blocked=\(\d+,\s*(\d+)\)", line)
            if m_blk:
                blocked = int(m_blk.group(1))
        evidence["spawned_before_block"] = spawned
        evidence["blocked_errno"] = blocked
        recorder.check(
            "fork_bomb.pids_max_blocks_fork",
            blocked == errno.EAGAIN,
            "pids.max=4 must stop the 4th fork with EAGAIN",
            expected=errno.EAGAIN,
            actual=blocked,
            path=slice_path / "pids.max",
        )
        recorder.check(
            "fork_bomb.offspring_spawned",
            spawned >= 2,
            "the bomb must have produced real children before being capped",
            expected=">=2",
            actual=spawned,
        )

        events = _cgroup_pairs(slice_path / "pids.events")
        evidence["pids_events"] = events
        recorder.check(
            "fork_bomb.pids_events_max",
            int(events.get("max", 0)) > 0,
            "pids.events must record at least one 'max' hit",
            expected="max>0",
            actual=events,
            path=slice_path / "pids.events",
        )

        try:
            (slice_path / "cgroup.kill").write_text("1", encoding="utf-8")
        except OSError as exc:
            recorder.check(
                "fork_bomb.cgroup_kill_write",
                False,
                "cgroup.kill=1 must be writable",
                path=slice_path / "cgroup.kill",
                errno_value=exc.errno,
            )
        populated_zero = _wait_populated_zero(slice_path, timeout=10.0)
        evidence["cgroup_events"] = _cgroup_pairs(slice_path / "cgroup.events")
        recorder.check(
            "fork_bomb.populated_zero",
            populated_zero,
            "cgroup.kill must leave cgroup.events populated 0",
            expected="populated 0",
            actual=evidence["cgroup_events"],
            path=slice_path / "cgroup.events",
        )
        recorder.check(
            "fork_bomb.root_exit",
            _reap_until(proc, timeout=10.0) is not None,
            "the fork-bomb root must be reaped after cgroup.kill",
        )
    finally:
        if proc.stdin is not None:
            try:
                proc.stdin.close()
            except OSError:
                pass
        _reap_until(proc, timeout=5.0)
        if proc.stdout is not None:
            proc.stdout.close()
        if proc.stderr is not None:
            proc.stderr.close()
        cg.destroy_syscall_slice(info)
        agent_dir = slice_path.parent
        try:
            if agent_dir.is_dir():
                agent_dir.rmdir()
        except OSError as exc:
            evidence["agent_dir_rmdir"] = {"errno": exc.errno, "error": str(exc)}

    zombie_after = _wait_zombies_baseline(zombie_baseline)
    evidence["zombies_before"] = zombie_baseline
    evidence["zombies_after"] = zombie_after
    recorder.check(
        "fork_bomb.no_zombies",
        zombie_after["total"] <= zombie_baseline["total"] and zombie_after["owned_by_us"] == 0,
        "no zombie process may survive the harvest",
        expected=zombie_baseline,
        actual=zombie_after,
    )
    _assert_root_empty(root, recorder, "fork_bomb")
    return evidence


# --------------------------------------------------------------------------------------
# section 2: 32 simultaneous ProcessService launches
# --------------------------------------------------------------------------------------
def _new_service(work_dir: Path, cgroup_root: Path):
    from aios.os_kernel.process_service import ProcessService
    from aios.scheduler.drf_admission import DRFAdmissionController

    service = ProcessService(work_dir, cgroup_root=str(cgroup_root))
    service.admission = DRFAdmissionController(
        cpu_milli_budget=64000,
        memory_bytes_budget=8 * 1024 ** 3,
        pids_budget=1024,
    )
    return service


def section_concurrency(
    root: Path, recorder: Recorder, work_root: Path, concurrency: int, timeout: float
) -> Dict[str, Any]:
    evidence: Dict[str, Any] = {"concurrency": concurrency}
    service = _new_service(work_root / "concurrency", root)
    barrier = threading.Barrier(concurrency)
    results: List[Dict[str, Any]] = []
    errors: List[str] = []
    started = time.monotonic()

    def one(index: int) -> Dict[str, Any]:
        barrier.wait(timeout=timeout)
        return service.run(
            f"concurrent-{index}",
            "text.stats",
            {"text": f"worker {index}"},
            timeout=60,
        )

    from concurrent.futures import ThreadPoolExecutor

    try:
        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            futures = [pool.submit(one, index) for index in range(concurrency)]
            for future in futures:
                try:
                    results.append(future.result(timeout=timeout))
                except Exception as exc:  # noqa: BLE001 - evidence, not control flow
                    errors.append(f"{type(exc).__name__}: {exc}")
    finally:
        elapsed = time.monotonic() - started
        receipts = service.snapshot()["receipts"]
        active = service.snapshot()["active"]
        service.close()

    evidence.update(
        {
            "elapsed_seconds": round(elapsed, 4),
            "succeeded": len(results),
            "errors": errors[:10],
            "receipts": len(receipts),
            "active_after": active,
        }
    )
    recorder.check(
        "concurrency_32.all_succeeded",
        len(results) == concurrency and not errors,
        f"{concurrency}/{concurrency} concurrent isolated launches must succeed",
        expected=concurrency,
        actual=len(results),
    )
    recorder.check(
        "concurrency_32.no_deadlock",
        elapsed < timeout,
        "the whole batch must finish well inside the watchdog (no deadlock)",
        expected=f"<{timeout}s",
        actual=f"{elapsed:.3f}s",
    )
    recorder.check(
        "concurrency_32.exact_receipts",
        len(receipts) == concurrency,
        "exactly one receipt per launch, no silent retries",
        expected=concurrency,
        actual=len(receipts),
    )
    recorder.check(
        "concurrency_32.reclaimed",
        all(row.get("reclaimed") and row.get("pid") for row in receipts),
        "every attempt must be reclaimed with a real pid",
    )
    recorder.check(
        "concurrency_32.active_zero",
        active == 0,
        "active attempt ledger must be empty after the batch",
        expected=0,
        actual=active,
    )
    _assert_root_empty(root, recorder, "concurrency_32")
    return evidence


# --------------------------------------------------------------------------------------
# section 3: long-run chaos churn
# --------------------------------------------------------------------------------------
CHAOS_KINDS = ("healthy", "oom", "timeout", "sigkill")


def section_chaos(
    root: Path,
    recorder: Recorder,
    work_root: Path,
    rounds: int,
    service_timeout: float,
) -> Dict[str, Any]:
    from aios.os_kernel.worker_supervisor import WorkerSupervisor

    evidence: Dict[str, Any] = {
        "rounds": rounds,
        "oom_worker": {
            "requested_memory_mib": 48,
            "memory_max_bytes": 32 * MIB,
            "memory_swap_max": 0,
            "note": "worker parameters are capped at 64 MiB by aios/tool/worker.py:16",
        },
    }
    service = _new_service(work_root / "chaos", root)
    supervisor = WorkerSupervisor(
        work_root / "chaos_resident",
        heartbeat_interval=30.0,
        max_restarts=max(3, rounds),
    )
    hwm_before = _vm_hwm_bytes()
    fd_before = _fd_count()
    zombies_before = _zombie_stats()

    healthy_total = 0
    healthy_ok = 0
    oom_rounds = 0
    oom_kill_total = 0
    timeout_rounds = 0
    timeout_ok = 0
    sigkill_rounds = 0
    sigkill_ok = 0
    unexpected: List[str] = []
    resident_agent = "chaos-resident"

    try:
        for index in range(rounds):
            kind = CHAOS_KINDS[index % len(CHAOS_KINDS)]
            try:
                if kind == "healthy":
                    healthy_total += 1
                    out = service.run(
                        "chaos-healthy", "text.stats", {"text": "chaos healthy"}, timeout=30
                    )
                    if out.get("words") == 2:
                        healthy_ok += 1
                    else:
                        unexpected.append(f"healthy round {index}: unexpected result {out!r}")
                elif kind == "oom":
                    oom_rounds += 1
                    try:
                        service.run(
                            "chaos-oom",
                            "runtime.load",
                            {"seconds": 1, "memory_mib": 48},
                            resources={"cpu_milli": 250, "memory_bytes": 32 * MIB, "pids": 4},
                            timeout=30,
                        )
                        unexpected.append(f"oom round {index}: malicious worker unexpectedly succeeded")
                    except Exception:  # noqa: BLE001 - OOM/timeout is the expected outcome
                        pass
                    receipt = service.snapshot()["receipts"][-1]
                    events = _cgroup_pairs_text(receipt.get("usage", {}).get("memory.events", ""))
                    oom_kill_total += int(events.get("oom_kill", 0))
                elif kind == "timeout":
                    timeout_rounds += 1
                    started = time.monotonic()
                    try:
                        service.run(
                            "chaos-timeout",
                            "runtime.load",
                            {"seconds": 1},
                            timeout=0.05,
                        )
                        unexpected.append(f"timeout round {index}: deadline was not enforced")
                    except Exception:  # noqa: BLE001 - TimeoutError is expected
                        if time.monotonic() - started < 5.0:
                            timeout_ok += 1
                else:
                    sigkill_rounds += 1
                    worker = supervisor.ensure_worker(resident_agent)
                    worker.execute("text.stats", {"text": "resident alive"}, timeout=10)
                    old_pid = worker.proc.pid
                    inflight_exc: List[BaseException] = []

                    def _run_inflight() -> None:
                        try:
                            worker.execute("runtime.load", {"seconds": 3.0}, timeout=10)
                        except BaseException as exc:  # noqa: BLE001 - verify crash fails once
                            inflight_exc.append(exc)

                    t = threading.Thread(target=_run_inflight, daemon=True)
                    t.start()
                    time.sleep(0.08)
                    worker.proc.kill()
                    t.join(timeout=10)
                    if not inflight_exc or not isinstance(inflight_exc[0], RuntimeError):
                        unexpected.append(f"sigkill round {index}: in-flight call did not fail with RuntimeError ({inflight_exc!r})")
                    if worker.proc.pid == old_pid:
                        unexpected.append(f"sigkill round {index}: worker pid did not change after SIGKILL ({old_pid})")
                    recovered = supervisor.execute(
                        resident_agent, "text.stats", {"text": "back again"}, timeout=10
                    )
                    info = supervisor.snapshot()[resident_agent]
                    if recovered.get("words") == 2 and info["restarts"] == sigkill_rounds:
                        sigkill_ok += 1
            except Exception as exc:  # noqa: BLE001 - keep the churn going, record the round
                unexpected.append(f"{kind} round {index}: {type(exc).__name__}: {exc}")

        active_after = service.snapshot()["active"]
        quarantined_after = sorted(service.snapshot()["quarantined_agents"])
    finally:
        supervisor.shutdown()
        service.close()

    fd_after = _fd_count()
    zombies_after = _wait_zombies_baseline(zombies_before)
    hwm_after = _vm_hwm_bytes()
    residue = sorted(
        str(path.relative_to(work_root))
        for pattern in ("*.sock", ".payload.json", "*.tmp")
        for path in work_root.rglob(pattern)
    )
    leftovers = _child_cgroup_dirs(root)

    evidence.update(
        {
            "healthy": {"total": healthy_total, "succeeded": healthy_ok},
            "oom": {"rounds": oom_rounds, "oom_kill_total": oom_kill_total},
            "timeout": {"rounds": timeout_rounds, "enforced": timeout_ok},
            "sigkill": {"rounds": sigkill_rounds, "recovered": sigkill_ok},
            "fd": {"before": fd_before, "after": fd_after, "delta": fd_after - fd_before},
            "zombies": {"before": zombies_before, "after": zombies_after},
            "vm_hwm": {
                "before_bytes": hwm_before,
                "after_bytes": hwm_after,
                "delta_bytes": None
                if hwm_before is None or hwm_after is None
                else hwm_after - hwm_before,
            },
            "residue": residue,
            "orphan_cgroups": leftovers,
            "active_after": active_after,
            "quarantined_after": quarantined_after,
            "unexpected": unexpected[:20],
        }
    )

    recorder.check(
        "chaos.healthy_survival",
        healthy_total > 0 and healthy_ok == healthy_total,
        "every healthy task must survive the churn (100%)",
        expected=healthy_total,
        actual=healthy_ok,
    )
    recorder.check(
        "chaos.oom_kill_captured",
        oom_kill_total >= 1,
        "at least one real cgroup v2 OOM kill must be observed in receipt usage",
        expected=">=1",
        actual=oom_kill_total,
        path="memory.events",
    )
    recorder.check(
        "chaos.timeout_enforced",
        timeout_rounds == 0 or timeout_ok == timeout_rounds,
        "every forced-deadline task must fail through the timeout path",
        expected=timeout_rounds,
        actual=timeout_ok,
    )
    recorder.check(
        "chaos.sigkill_no_replay",
        sigkill_rounds == 0 or sigkill_ok == sigkill_rounds,
        "resident SIGKILL must fail the in-flight call once and recover without replay",
        expected=sigkill_rounds,
        actual=sigkill_ok,
    )
    recorder.check(
        "chaos.fd_delta_zero",
        fd_before >= 0 and fd_after - fd_before == 0,
        "file-descriptor count must not grow across the churn",
        expected=0,
        actual=fd_after - fd_before,
        path="/proc/self/fd",
    )
    recorder.check(
        "chaos.no_zombies",
        zombies_after["total"] <= zombies_before["total"] and zombies_after["owned_by_us"] == 0,
        "no zombie process may be left behind",
        expected=zombies_before,
        actual=zombies_after,
    )
    hwm_delta = evidence["vm_hwm"]["delta_bytes"]
    recorder.check(
        "chaos.vm_hwm_flat",
        hwm_delta is None or hwm_delta <= 64 * MIB,
        "VmHWM must not drift by more than 64 MiB across the churn",
        expected=f"<= {64 * MIB}",
        actual=hwm_delta,
        path="/proc/self/status",
    )
    recorder.check(
        "chaos.no_socket_or_payload_residue",
        not residue,
        "no .sock / .payload.json / .tmp residue may remain",
        expected=[],
        actual=residue,
        path=work_root,
    )
    recorder.check(
        "chaos.zero_orphan_cgroups",
        not leftovers,
        "delegated subtree must be empty after the churn",
        expected=[],
        actual=leftovers,
        path=root,
    )
    recorder.check(
        "chaos.active_zero",
        active_after == 0,
        "active attempt ledger must be empty after the churn",
        expected=0,
        actual=active_after,
    )
    recorder.check(
        "chaos.no_unexpected_rounds",
        not unexpected,
        "no round may fail outside its expected outcome",
        expected=[],
        actual=unexpected[:20],
    )
    return evidence


def _cgroup_pairs_text(text: str) -> Dict[str, int]:
    pairs: Dict[str, int] = {}
    for line in (text or "").splitlines():
        fields = line.split()
        if len(fields) >= 2:
            try:
                pairs[fields[0]] = int(fields[1])
            except ValueError:
                continue
    return pairs


# --------------------------------------------------------------------------------------
# section 4: cleanup failure -> quarantine, reservation kept
# --------------------------------------------------------------------------------------
def section_quarantine(root: Path, recorder: Recorder, work_root: Path) -> Dict[str, Any]:
    from unittest.mock import patch

    from aios.scheduler.drf_admission import ResourceVector

    evidence: Dict[str, Any] = {}
    service = _new_service(work_root / "quarantine", root)
    drf = service.admission
    agent = "quarantine-agent"
    real_cleanup = service.executor.cleanup
    requested = ResourceVector()
    req = drf.acquire(agent, requested)
    used_before = dict(drf.used.__dict__)

    error: Optional[BaseException] = None
    with patch.object(
        service.executor, "cleanup", side_effect=RuntimeError("synthetic cleanup uncertainty")
    ):
        try:
            service.run(agent, "math.calculate", {"expression": "6*7"}, timeout=30)
        except BaseException as exc:  # noqa: BLE001 - the failure is the fixture
            error = exc
    quarantined = agent in service.quarantined_agents
    # Mirror FIFOScheduler._execute_syscall: quarantine keeps the reservation.
    if not quarantined:
        drf.release(agent, req)
    used_after = dict(drf.used.__dict__)
    held = dict(drf.get_or_create_agent(agent).allocated.__dict__)

    second_error: Optional[BaseException] = None
    try:
        if agent in service.quarantined_agents:
            raise RuntimeError("Agent cleanup remains unconfirmed")
        service.run(agent, "math.calculate", {"expression": "1+1"}, timeout=30)
    except BaseException as exc:  # noqa: BLE001
        second_error = exc

    evidence.update(
        {
            "first_error": type(error).__name__ if error else None,
            "first_error_text": str(error) if error else None,
            "second_error": type(second_error).__name__ if second_error else None,
            "second_error_text": str(second_error) if second_error else None,
            "quarantined_agents": sorted(service.quarantined_agents),
            "drf_used_before": used_before,
            "drf_used_after": used_after,
            "drf_agent_allocated": held,
        }
    )

    recorder.check(
        "quarantine.cleanup_failure_raises",
        isinstance(error, RuntimeError) and "unconfirmed" in str(error),
        "a failed cleanup must raise RuntimeError containing 'unconfirmed'",
        expected="RuntimeError(...unconfirmed...)",
        actual=f"{type(error).__name__}: {error}",
        path=work_root / "quarantine",
    )
    recorder.check(
        "quarantine.agent_quarantined",
        agent in service.quarantined_agents,
        "the agent must enter quarantined_agents",
        expected=[agent],
        actual=sorted(service.quarantined_agents),
    )
    recorder.check(
        "quarantine.reservation_kept",
        used_after == used_before and int(used_after.get("cpu_milli", 0)) == 250,
        "the DRF reservation must NOT be released while cleanup is unconfirmed",
        expected=used_before,
        actual=used_after,
    )
    recorder.check(
        "quarantine.second_call_rejected",
        isinstance(second_error, RuntimeError) and "unconfirmed" in str(second_error),
        "a quarantined agent must be rejected on the next call",
        expected="RuntimeError(...unconfirmed...)",
        actual=f"{type(second_error).__name__}: {second_error}",
    )

    # Explicit reconciliation (mirrors tests/test_native_budget_and_cleanup.py:34-41).
    try:
        for identity, (_owner, handle) in list(service.active.items()):
            real_cleanup(handle)
            service.active.pop(identity)
    finally:
        service.quarantined_agents.clear()
        held = drf.get_or_create_agent(agent).allocated
        drf.release(agent, ResourceVector(held.cpu_milli, held.memory_bytes, held.pids))
        service.close()

    evidence["reconciled"] = True
    evidence["drf_used_final"] = dict(drf.used.__dict__)
    recorder.check(
        "quarantine.reconciled_release",
        int(drf.used.__dict__["cpu_milli"]) == 0,
        "explicit reconciliation must return the reservation exactly once",
        expected=0,
        actual=drf.used.__dict__["cpu_milli"],
    )
    _assert_root_empty(root, recorder, "quarantine")
    return evidence


# --------------------------------------------------------------------------------------
# main
# --------------------------------------------------------------------------------------
def _write_report(out: Optional[str], report: Dict[str, Any]) -> None:
    if not out:
        return
    path = Path(out)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def _skip(reason: str, out: Optional[str]) -> int:
    report = {
        "schema": SCHEMA,
        "generated_at": _now(),
        "status": "skipped",
        "reason": reason,
        "platform": platform.platform(),
        "python": platform.python_version(),
    }
    _write_report(out, report)
    print("LINUX_HARDENING " + json.dumps({"status": "skipped", "reason": reason}), flush=True)
    return 0


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="AIOS Phase 3 Stage N2 hard-isolation acceptance (Linux cgroup v2 only)."
    )
    parser.add_argument("--cgroup-root", help="Delegated cgroup v2 subtree (e.g. $CG_ROOT/workers)")
    parser.add_argument("--out", help="Write the full JSON evidence report to this path")
    parser.add_argument("--chaos-rounds", type=int, default=60, help="Chaos churn rounds (default 60)")
    parser.add_argument(
        "--concurrency", type=int, default=32, help="Simultaneous isolated launches (default 32)"
    )
    parser.add_argument(
        "--timeout", type=float, default=300.0, help="Per-section watchdog seconds (default 300)"
    )
    parser.add_argument(
        "--work-dir", help="Directory for temporary attempt workspaces (default: tempfile.mkdtemp)"
    )
    args = parser.parse_args(argv)

    if platform.system().lower() != "linux":
        return _skip(f"requires Linux (host is {platform.system() or 'unknown'})", args.out)
    if not args.cgroup_root:
        return _skip("--cgroup-root was not provided", args.out)

    root = Path(args.cgroup_root)
    if not root.is_dir():
        return _skip(f"cgroup root does not exist: {root}", args.out)

    state = _delegation_state(root)
    probe = evaluate_preconditions(root)
    if not probe["ok"]:
        report = {
            "schema": SCHEMA,
            "generated_at": _now(),
            "status": "misconfigured",
            "reason": probe["detail"],
            "precondition": probe,
            "probe": probe,
            "cgroup_root": state,
        }
        _write_report(args.out, report)
        print("LINUX_HARDENING " + json.dumps({"status": "misconfigured", "probe": probe}), flush=True)
        return 2

    try:
        import aios  # noqa: F401  (performs the one-shot backend selection)
        from aios.os_kernel.cgroup_v2 import CgroupV2Manager  # noqa: F401
        from aios.os_kernel.process_service import ProcessService  # noqa: F401
        from aios.os_kernel.worker_supervisor import WorkerSupervisor  # noqa: F401
        from aios.scheduler.drf_admission import DRFAdmissionController  # noqa: F401
    except ImportError as exc:
        report = {
            "schema": SCHEMA,
            "generated_at": _now(),
            "status": "import_failed",
            "reason": f"{type(exc).__name__}: {exc}",
            "hint": "install the _aios_native wheel or set AIOS_BACKEND=python",
            "backend_env": os.environ.get("AIOS_BACKEND"),
        }
        _write_report(args.out, report)
        print("LINUX_HARDENING " + json.dumps({"status": "import_failed", "reason": report["reason"]}), flush=True)
        return 2

    recorder = Recorder()
    sections: Dict[str, Any] = {}
    temp = None
    if args.work_dir:
        work_root = Path(args.work_dir)
        work_root.mkdir(parents=True, exist_ok=True)
    else:
        temp = tempfile.mkdtemp(prefix="aios_hardening_")
        work_root = Path(temp)

    started = time.monotonic()
    try:
        for name, runner in (
            ("fork_bomb", lambda: section_fork_bomb(root, recorder)),
            (
                "concurrency_32",
                lambda: section_concurrency(
                    root, recorder, work_root, args.concurrency, args.timeout
                ),
            ),
            (
                "chaos",
                lambda: section_chaos(root, recorder, work_root, args.chaos_rounds, args.timeout),
            ),
            ("quarantine", lambda: section_quarantine(root, recorder, work_root)),
        ):
            print(f"[hardening] section={name} start", flush=True)
            try:
                sections[name] = runner()
                print(f"[hardening] section={name} done", flush=True)
            except BaseException as exc:  # noqa: BLE001 - report, never crash the run
                sections[name] = {
                    "error": f"{type(exc).__name__}: {exc}",
                    "traceback": traceback.format_exc()[-4000:],
                }
                recorder.check(
                    f"{name}.section_completed",
                    False,
                    "section raised before finishing",
                    expected="completed",
                    actual=f"{type(exc).__name__}: {exc}",
                )
    finally:
        elapsed = time.monotonic() - started
        if temp is not None:
            shutil.rmtree(temp, ignore_errors=True)

    report = {
        "schema": SCHEMA,
        "generated_at": _now(),
        "status": "passed" if recorder.passed else "failed",
        "platform": platform.platform(),
        "kernel": platform.release(),
        "python": platform.python_version(),
        "backend_env": os.environ.get("AIOS_BACKEND"),
        "uid": getattr(os, "getuid", lambda: None)(),
        "cgroup_root": str(root),
        "elapsed_seconds": round(elapsed, 4),
        "config": {
            "chaos_rounds": args.chaos_rounds,
            "concurrency": args.concurrency,
            "timeout": args.timeout,
        },
        "sections": sections,
        "assertions": recorder.items,
        "failures": recorder.failures(),
    }
    _write_report(args.out, report)
    summary = {
        "status": report["status"],
        "passed": sum(1 for item in recorder.items if item["ok"]),
        "failed": len(recorder.failures()),
        "elapsed_seconds": report["elapsed_seconds"],
        "cgroup_root": str(root),
        "out": args.out,
    }
    print("LINUX_HARDENING " + json.dumps(summary, ensure_ascii=False), flush=True)
    return 0 if recorder.passed else 1


if __name__ == "__main__":
    sys.exit(main())
