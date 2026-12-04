"""Stage N2 Linux hard-isolation acceptance: four cgroup v2 checks (pids fork-bomb, 32-way spawn, chaos soak, cleanup quarantine).

Runs only on Linux inside a delegated cgroup v2 root (--cgroup-root). Preconditions fail closed with exit 4,
a machine-readable reason_code on stderr and the JSON report still written. Everything the tool creates lives
under one own subtree <root>/hardening_<pid>_<utc>, every spawned child has a hard lifetime cap
(--child-lifetime) so a crashed parent cannot leave a fork bomb, and teardown (cgroup.kill + rmdir of the own
subtree) runs in finally; the report records orphans_after and zero_orphan_cgroups.
"""
from __future__ import annotations

import argparse
import os
import platform
import signal
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from types import SimpleNamespace
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from tools.acceptance_common import (  # noqa: E402  (path fix above precedes this import)
    git_binding,
    parse_cgroup_events,
    parse_cpu_stat,
    parse_memory_events,
    parse_pids_events,
    read_cgroup_file,
    read_json,
    read_vm_hwm_kib,
    resolve_backend,
    scan_and_redact,
    scrubbed_env,
    utc_now,
    write_json,
)

__all__ = [
    'evaluate_preconditions', 'main',
    'parse_cpu_stat', 'parse_memory_events', 'parse_pids_events', 'parse_cgroup_events',
]

TEST_IDS = ('fork_bomb_pids_max', 'concurrent_spawn_32', 'chaos_stability_600', 'cleanup_failure_quarantine')
TEST_TITLES = {
    'fork_bomb_pids_max': 'Real pids.max fork bomb with bounded children and whole-tree reaping',
    'concurrent_spawn_32': 'Concurrent worker launches through the real ProcessService launcher',
    'chaos_stability_600': 'Mixed fault soak: healthy + OOM + timeout + resident SIGKILL, zero leaks',
    'cleanup_failure_quarantine': 'Unconfirmed cleanup quarantines the agent and holds the DRF quota',
}
TEST_ALIASES = {
    'fork_bomb': 'fork_bomb_pids_max',
    'concurrent_spawn': 'concurrent_spawn_32',
    'chaos_stability': 'chaos_stability_600',
    'quarantine': 'cleanup_failure_quarantine',
}

PIDS_MAX = 4
FORK_ATTEMPTS_PER_CHILD = 3
OOM_ALLOC_MIB = 180
OOM_LEAF_MEMORY_BYTES = 32 * 1024 * 1024
VM_HWM_GROWTH_LIMIT_KIB = 32768
QUERY_RESOURCES = {'cpu_milli': 250, 'memory_bytes': 64 * 1024 * 1024, 'pids': 4}

# Each fork child waits for one stdin byte ('G') until enrolled, then for 'F' before forking, so no
# child can fork before it is inside the leaf. Grandchildren are finite-lifetime via SIGALRM.
FORK_CHILD_CODE = r'''
import json, os, signal, sys, time
result_path, attempts, lifetime = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
signal.alarm(max(1, lifetime))

def finish(payload):
    tmp_path = result_path + '.tmp'
    with open(tmp_path, 'w', encoding='utf-8') as handle:
        json.dump(payload, handle)
    os.replace(tmp_path, result_path)

if sys.stdin.buffer.read(1) != b'G':
    finish({'enrolled': False, 'fork_success': 0, 'fork_rejected': 0})
    os._exit(0)
if sys.stdin.buffer.read(1) != b'F':
    finish({'enrolled': True, 'fork_success': 0, 'fork_rejected': 0})
    os._exit(0)
success = rejected = 0
for _ in range(attempts):
    try:
        pid = os.fork()
    except OSError:
        rejected += 1
        continue
    success += 1
    if pid == 0:
        signal.alarm(max(1, lifetime // 2))
        time.sleep(min(2.0, max(0.2, lifetime / 4.0)))
        os._exit(0)
    os.waitpid(pid, 0)
finish({'enrolled': True, 'fork_success': success, 'fork_rejected': rejected})
# Stay alive in the leaf until the parent has seen all result files and closes stdin,
# so earlier children cannot exit and free pids.max slots while peers are still forking.
sys.stdin.buffer.read(1)
os._exit(0)
'''

# OOM worker: runtime.load semantics, allocating beyond the leaf's memory.max with swap disabled.
OOM_CHILD_CODE = r'''
import json, os, signal, sys
marker, budget_mib, lifetime = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
signal.alarm(max(1, lifetime))
if sys.stdin.buffer.read(1) != b'G':
    os._exit(2)
block = bytearray()
chunk = bytes(1024 * 1024)
touched = 0
try:
    while len(block) < budget_mib * 1024 * 1024:
        block.extend(chunk)
        for offset in range(len(block) - len(chunk), len(block), 4096):
            block[offset] = 1
            touched += 1
    payload = {'survived': True, 'touched': touched}
except MemoryError:
    payload = {'survived': False, 'memory_error': True}
with open(marker, 'w', encoding='utf-8') as handle:
    json.dump(payload, handle)
'''


class PreconditionFailure(RuntimeError):
    def __init__(self, reason_code: str, detail: str):
        super().__init__(detail)
        self.reason_code = reason_code
        self.detail = detail


def _write_control(path: Path, value: str) -> str:
    """Write a cgroup control file and return the stripped readback for verification."""
    path = Path(path)
    path.write_text(value if value.endswith('\n') else value + '\n', encoding='utf-8')
    return (read_cgroup_file(path) or '').strip()


def _controller_names(text: str) -> set:
    """Controller tokens from a controllers/subtree_control readback, tolerating the '+name' form.

    Real cgroupfs normalises '+cpu +memory +pids' to 'cpu memory pids' on readback; plain-file
    fixtures (Windows self-tests) return the literal written text.
    """
    return {token.lstrip('+') for token in (text or '').split()}


def _remove_group(path: Path | None) -> bool:
    """Remove an own group; plain-file fixtures need their control files unlinked, cgroupfs does not."""
    if path is None or not Path(path).exists():
        return True
    for child in sorted(Path(path).rglob('*'), reverse=True):
        try:
            if child.is_dir():
                child.rmdir()
            else:
                child.unlink()
        except OSError:
            pass  # cgroupfs control files are kernel-provided and cannot be unlinked
    try:
        Path(path).rmdir()
        return True
    except OSError:
        return not Path(path).exists()


def _kill_and_wait(group: Path | None, timeout: float = 10.0) -> bool:
    """cgroup.kill the whole group subtree and wait for populated 0 (bounded polling like executor.py)."""
    if group is None or not group.is_dir():
        return False
    try:
        kill = group / 'cgroup.kill'
        if kill.exists():
            kill.write_text('1', encoding='utf-8')
        deadline = time.monotonic() + timeout
        events = group / 'cgroup.events'
        while 'populated 1' in (read_cgroup_file(events) or ''):
            if time.monotonic() >= deadline:
                return False
            time.sleep(0.02)
    except OSError:
        return False
    return True


def _enroll(group: Path, pid: int) -> bool:
    """Move one pid into the group and verify the readback, mirroring executor.py."""
    try:
        (group / 'cgroup.procs').write_text(str(pid), encoding='utf-8')
        return str(pid) in (group / 'cgroup.procs').read_text(encoding='utf-8').split()
    except OSError:
        return False


def _count_zombies() -> int | None:
    """Zombie processes whose parent is this tool (they must all have been reaped)."""
    if sys.platform != 'linux':
        return None
    mine = os.getpid()
    count = 0
    for entry in os.listdir('/proc'):
        if not entry.isdigit():
            continue
        try:
            raw = Path(f'/proc/{entry}/stat').read_text(encoding='utf-8')
            fields = raw.rsplit(')', 1)[1].split()
            if fields[0] == 'Z' and int(fields[1]) == mine:
                count += 1
        except (OSError, IndexError, ValueError):
            continue
    return count


def _count_open_fds() -> int | None:
    if sys.platform != 'linux':
        return None
    return len(os.listdir('/proc/self/fd'))


def _count_dirs(base: Path | None) -> int | None:
    if base is None:
        return None
    return sum(1 for path in Path(base).rglob('*') if path.is_dir())


def _count_files(base: Path | None, patterns: list[str]) -> int | None:
    if base is None:
        return None
    return sum(1 for pattern in patterns for path in Path(base).rglob(pattern) if path.is_file())


def _child_env(actual_backend: str | None) -> dict:
    extra = {'PATH': os.defpath, 'LANG': 'C.UTF-8', 'PYTHONDONTWRITEBYTECODE': '1',
             'AIOS_BACKEND': actual_backend or 'python'}
    env, _removed = scrubbed_env(base={}, extra=extra)
    return env


def _spawn_child(code: str, argv: list[Any], env: dict, cwd: Path, log_path: Path):
    """Spawn a gated helper child; returns (Popen, log handle to close after reaping)."""
    log = open(log_path, 'ab')
    try:
        proc = subprocess.Popen(
            [sys.executable, '-B', '-X', 'utf8', '-c', code, *[str(item) for item in argv]],
            stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=log,
            env=env, cwd=str(cwd))
    except BaseException:
        log.close()
        raise
    return proc, log


def _gate(proc: subprocess.Popen, byte: bytes) -> bool:
    try:
        proc.stdin.write(byte)
        proc.stdin.flush()
        return True
    except (OSError, ValueError):
        return False


def _assertion(name: str, expected: Any, actual: Any, passed: bool | None = None) -> dict:
    if passed is None:
        passed = actual == expected
    return {'name': name, 'expected': expected, 'actual': actual, 'pass': bool(passed)}


def _test_record(test_id: str, status: str, assertions: list[dict], metrics: dict, seconds: float) -> dict:
    return {'id': test_id, 'title': TEST_TITLES[test_id], 'status': status,
            'assertions': assertions, 'metrics': metrics, 'seconds': round(seconds, 3)}


def _not_run_record(test_id: str, reason: str) -> dict:
    return _test_record(test_id, 'not_run', [], {'reason': reason}, 0.0)


def evaluate_preconditions(root, *, linux=None, sysfs_prefix='/sys/fs/cgroup'):
    """Fail-closed precondition evaluation in contract order, importable and testable off-Linux.

    With linux=True and sysfs_prefix pointing at a plain temp directory, a fake cgroup tree built from
    regular files is enough: the probe subtree <root>/hardening_probe_<pid> is created and removed again.
    """
    if linux is None:
        linux = sys.platform == 'linux'
    checks: list[dict] = []
    controllers: list[str] = []
    state = {'reason_code': None, 'detail': ''}

    def record(name: str, ok: bool, why: str) -> bool:
        checks.append({'name': name, 'ok': bool(ok), 'detail': why})
        if not ok and state['reason_code'] is None:
            state['reason_code'], state['detail'] = name, why
        return bool(ok)

    def finish() -> dict:
        return {'ok': state['reason_code'] is None, 'reason_code': state['reason_code'],
                'detail': state['detail'], 'controllers': controllers, 'checks': checks}

    if not record('NOT_LINUX', bool(linux),
                  f'sys.platform is {sys.platform!r}; hard cgroup v2 isolation requires Linux'):
        return finish()
    root = Path(root)
    if not record('ROOT_MISSING', root.is_dir(), f'cgroup root {root} does not exist'):
        return finish()
    resolved = Path(os.path.realpath(root))
    base = Path(os.path.realpath(sysfs_prefix))
    under = base != resolved and base in resolved.parents
    if not record('NOT_UNDER_SYSFS_CGROUP', under,
                  f'resolved root {resolved} is not strictly below the cgroup2 mount {base}'):
        return finish()
    raw = read_cgroup_file(root / 'cgroup.controllers')
    controllers = raw.split() if raw else []
    missing = sorted({'cpu', 'memory', 'pids'} - set(controllers))
    if not record('CONTROLLERS_MISSING', not missing,
                  f'root cgroup.controllers lists {controllers or "nothing"}; missing {missing}' if missing
                  else f'root cgroup.controllers lists {controllers}'):
        return finish()
    kill_file = root / 'cgroup.kill'
    kill_ok = kill_file.is_file()
    if not record('CGROUP_KILL_MISSING', kill_ok,
                  f'{kill_file} is absent (kernel < 5.14 or subtree not delegated)' if not kill_ok
                  else f'{kill_file} present'):
        return finish()

    # Probe: verify/enable +cpu +memory +pids on root subtree_control, create own subtree,
    # enable +cpu +memory +pids downward, then verify a leaf reads back written
    # pids.max / memory.max / cpu.max. The probe is removed again before returning.
    probe = root / f'hardening_probe_{os.getpid()}'
    note = ''
    stage = 'subtree'
    try:
        root_subtree = root / 'cgroup.subtree_control'
        if not root_subtree.is_file():
            raise OSError(f'{root_subtree} is missing or not a regular file')
        root_enabled = _write_control(root_subtree, '+cpu +memory +pids')
        if not {'cpu', 'memory', 'pids'} <= _controller_names(root_enabled):
            raise OSError(f'root cgroup.subtree_control read back {root_enabled!r}')
        probe.mkdir()
        enabled = _write_control(probe / 'cgroup.subtree_control', '+cpu +memory +pids')
        if not {'cpu', 'memory', 'pids'} <= _controller_names(enabled):
            raise OSError(f'cgroup.subtree_control read back {enabled!r}')
        stage = 'limits'
        leaf = probe / 'leaf'
        leaf.mkdir()
        for control, value in (('pids.max', '7'), ('memory.max', str(OOM_LEAF_MEMORY_BYTES)),
                               ('cpu.max', '50000 100000')):
            readback = _write_control(leaf / control, value)
            if readback != value:
                raise OSError(f'{control} was written {value!r} but reads back {readback!r}')
        _remove_group(leaf)
        record('SUBTREE_CONTROL_DENIED', True, 'probe subtree created and +cpu +memory +pids enabled')
        record('LIMITS_NOT_ENFORCED', True, 'probe leaf read back pids.max, memory.max and cpu.max')
    except OSError as exc:
        if stage == 'limits':
            record('LIMITS_NOT_ENFORCED', False, f'probe leaf did not enforce written limits: {exc}')
        else:
            record('SUBTREE_CONTROL_DENIED', False,
                   f'cannot create probe subtree or enable +cpu +memory +pids under {root}: {exc}')
    finally:
        _remove_group(probe / 'leaf')
        if not _remove_group(probe):
            note = f' (probe subtree {probe} could not be fully removed)'
    if note:
        checks[-1]['detail'] += note
        if state['reason_code'] is None:
            state['detail'] += note
    return finish()


class HardeningWorkspace:
    """Owns the single cgroup subtree every group and process of this run lives in."""

    def __init__(self, root: Path):
        self.root = Path(root)
        self.path: Path | None = None

    def setup(self) -> Path:
        stem = f"hardening_{os.getpid()}_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}"
        candidate = self.root / stem
        for attempt in range(100):
            try:
                candidate.mkdir()
                break
            except FileExistsError:
                candidate = self.root / f'{stem}_{attempt + 2}'
        else:
            raise PreconditionFailure('SUBTREE_CONTROL_DENIED', 'cannot allocate a unique own subtree name')
        try:
            enabled = _write_control(candidate / 'cgroup.subtree_control', '+cpu +memory +pids')
        except OSError as exc:
            _remove_group(candidate)
            raise PreconditionFailure('SUBTREE_CONTROL_DENIED',
                                      f'cannot enable controllers on own subtree: {exc}') from exc
        if not {'cpu', 'memory', 'pids'} <= _controller_names(enabled):
            _remove_group(candidate)
            raise PreconditionFailure('SUBTREE_CONTROL_DENIED',
                                      f'own subtree control read back {enabled!r}')
        self.path = candidate
        return candidate

    def make_leaf(self, name: str, limits: dict[str, str]) -> Path:
        """Create a leaf under the own subtree with readback-verified limits."""
        leaf = self.path / name
        leaf.mkdir()
        for control, value in limits.items():
            try:
                readback = _write_control(leaf / control, value)
            except OSError as exc:
                raise RuntimeError(f'leaf control {control} write failed: {exc}') from exc
            if readback != value:
                raise RuntimeError(f'leaf control {control} read back {readback!r}, wrote {value!r}')
        return leaf

    def make_inner_root(self, name: str) -> Path:
        """Prepare an empty intermediate root (ProcessService/Executor demands enabled subtree control)."""
        group = self.path / name
        group.mkdir()
        try:
            enabled = _write_control(group / 'cgroup.subtree_control', '+cpu +memory +pids')
        except OSError as exc:
            raise RuntimeError(f'inner root {name} subtree control failed: {exc}') from exc
        if not {'cpu', 'memory', 'pids'} <= _controller_names(enabled):
            raise RuntimeError(f'inner root {name} control read back {enabled!r}')
        return group

    def teardown(self) -> dict:
        if self.path is None:
            return {'cgroups': 0, 'sockets': None, 'temp_files': None}
        self.kill_tree(timeout=10.0)
        for path in sorted((p for p in self.path.rglob('*') if p.is_dir()), reverse=True):
            _remove_group(path)
        removed = _remove_group(self.path)
        leftover = _count_dirs(self.path) or 0
        return {'cgroups': 0 if (removed and leftover == 0) else max(1, leftover),
                'sockets': None, 'temp_files': None}

    def kill_tree(self, timeout: float) -> bool:
        return _kill_and_wait(self.path, timeout=timeout)


class RunContext:
    """Shared per-run state handed to every test runner."""

    def __init__(self, args: argparse.Namespace, ws: HardeningWorkspace, temp: Path,
                 overall_deadline: float | None, backend_actual: str | None, probe_error: str | None):
        self.args = args
        self.ws = ws
        self.temp = temp
        self.overall_deadline = overall_deadline
        self.backend_actual = backend_actual
        self.probe_error = probe_error
        self.env = _child_env(backend_actual)
        self.residue: dict[str, int | None] = {}
        self._runtime: SimpleNamespace | None = None

    def deadline_for(self, base_seconds: float) -> float:
        caps = [time.monotonic() + base_seconds]
        if self.overall_deadline is not None:
            caps.append(self.overall_deadline)
        return min(caps)

    def check_deadline(self) -> None:
        if self.overall_deadline is not None and time.monotonic() >= self.overall_deadline:
            raise RuntimeError('overall --timeout deadline exceeded')

    def import_runtime(self) -> SimpleNamespace:
        """Import the real launcher stack lazily; the backend decision happens before any import."""
        if self._runtime is None:
            from aios.os_kernel.process_service import ProcessService
            from aios.os_kernel.worker_supervisor import WorkerSupervisor
            from aios.scheduler.drf_admission import DRFAdmissionController, ResourceVector
            from cerebrum.tool.apis import ToolQuery
            from runtime.launch import AIOSKernelRuntime
            self._runtime = SimpleNamespace(
                AIOSKernelRuntime=AIOSKernelRuntime, ProcessService=ProcessService,
                WorkerSupervisor=WorkerSupervisor, DRFAdmissionController=DRFAdmissionController,
                ResourceVector=ResourceVector, ToolQuery=ToolQuery)
        return self._runtime


def run_fork_bomb(ctx: RunContext) -> dict:
    """pids.max=4 leaf: bounded children fork grandchildren; the parent reaps everything."""
    started = time.monotonic()
    deadline = ctx.deadline_for(120 + ctx.args.child_lifetime)
    assertions: list[dict] = []
    metrics: dict[str, Any] = {}
    leaf: Path | None = None
    children: list[tuple[subprocess.Popen, Any]] = []
    try:
        leaf = ctx.ws.make_leaf('fork_leaf', {'pids.max': str(PIDS_MAX)})
        metrics['pids_max'] = PIDS_MAX
        metrics['fork_attempts_per_child'] = FORK_ATTEMPTS_PER_CHILD
        results_dir = ctx.temp / 'fork_results'
        results_dir.mkdir()
        for index in range(ctx.args.fork_children):
            proc, log = _spawn_child(FORK_CHILD_CODE,
                                     [results_dir / f'child_{index}.json', FORK_ATTEMPTS_PER_CHILD,
                                      ctx.args.child_lifetime],
                                     ctx.env, results_dir, results_dir / f'child_{index}.log')
            children.append((proc, log))
        # Phase 1: enroll each child, then give it its enrolled/rejected gate byte.
        enrolled: list[bool] = []
        for proc, _log in children:
            ok = _enroll(leaf, proc.pid)
            enrolled.append(ok)
            _gate(proc, b'G' if ok else b'X')
        metrics['enrolled'] = sum(enrolled)
        metrics['enrollment_rejected'] = ctx.args.fork_children - sum(enrolled)
        # Phase 2: only now may enrolled children start forking; the leaf is already at capacity.
        for proc, ok in zip((proc for proc, _ in children), enrolled):
            if ok:
                _gate(proc, b'F')
        # Keep stdin open until every enrolled child has written its result file so peers
        # cannot exit early and free pids.max slots before all fork attempts complete.
        expected_files = [results_dir / f'child_{index}.json' for index in range(ctx.args.fork_children)]
        while time.monotonic() < deadline:
            if all(path.is_file() or proc.poll() is not None
                   for path, (proc, _log) in zip(expected_files, children)):
                break
            time.sleep(0.02)
        for proc, _log in children:
            try:
                proc.stdin.close()
            except (OSError, ValueError):
                pass
        while any(proc.poll() is None for proc, _ in children):
            if time.monotonic() >= deadline:
                break
            time.sleep(0.05)
        still_alive = [proc for proc, _ in children if proc.poll() is None]
        if still_alive:
            # Hard lifetime cap exceeded: kill the whole leaf, then any straggler outside it.
            _kill_and_wait(leaf, timeout=5.0)
        for proc, _log in children:
            if proc.poll() is None:
                try:
                    proc.kill()
                except OSError:
                    pass
            try:
                proc.wait(timeout=5)
            except (OSError, subprocess.TimeoutExpired):
                pass
        for _proc, log in children:
            try:
                log.close()
            except OSError:
                pass

        fork_success = fork_rejected = reported_enrolled = 0
        for index in range(ctx.args.fork_children):
            try:
                payload = __import__('json').loads(
                    (results_dir / f'child_{index}.json').read_text(encoding='utf-8'))
            except (OSError, ValueError):
                continue
            reported_enrolled += 1 if payload.get('enrolled') else 0
            fork_success += int(payload.get('fork_success') or 0)
            fork_rejected += int(payload.get('fork_rejected') or 0)
        enrollment_rejected = metrics['enrollment_rejected']
        rejected_total = enrollment_rejected + fork_rejected
        metrics.update(fork_success=fork_success, fork_rejected=fork_rejected,
                       rejected_total=rejected_total, children_reported_enrolled=reported_enrolled)

        pids_events = parse_pids_events(read_cgroup_file(leaf / 'pids.events') or '')
        max_rejections = int(pids_events.get('max', 0))
        metrics['pids_events'] = pids_events
        peak_raw = read_cgroup_file(leaf / 'pids.peak')
        try:
            metrics['pids_peak'] = int(peak_raw) if peak_raw else None
        except ValueError:
            metrics['pids_peak'] = None

        expected_rejected = (max(0, ctx.args.fork_children - PIDS_MAX)
                             + min(ctx.args.fork_children, PIDS_MAX) * FORK_ATTEMPTS_PER_CHILD)
        metrics['expected_rejected'] = expected_rejected
        assertions.append(_assertion('pids_events_max_positive', '> 0', max_rejections,
                                     max_rejections > 0))
        if ctx.args.fork_children > PIDS_MAX:
            # Deterministic regime: exactly (children - max) enrollments plus every fork attempt fail.
            assertions.append(_assertion('rejected_matches_overflow', expected_rejected, rejected_total))
        else:
            assertions.append(_assertion('rejected_matches_overflow', '> 0', rejected_total,
                                         rejected_total > 0))

        killed = _kill_and_wait(leaf, timeout=10.0)
        populated = int(parse_cgroup_events(read_cgroup_file(leaf / 'cgroup.events') or '').get('populated', 1))
        zombies = _count_zombies()
        alive_after = sum(1 for proc, _ in children if proc.poll() is None)
        removed = _remove_group(leaf)
        leaf = None
        assertions.extend([
            _assertion('populated_zero_after_kill', 0, populated, killed and populated == 0),
            _assertion('zero_zombies', 0, zombies),
            _assertion('no_children_alive_after_reaping', 0, alive_after),
            _assertion('leaf_removed', True, removed),
        ])
    except Exception as exc:  # noqa: BLE001 - surfaced as test status "error"
        _kill_and_wait(leaf, timeout=5.0)
        for proc, log in children:
            if proc.poll() is None:
                try:
                    proc.kill()
                    proc.wait(timeout=5)
                except (OSError, subprocess.TimeoutExpired):
                    pass
            try:
                log.close()
            except (OSError, AttributeError):
                pass
        return _test_record('fork_bomb_pids_max', 'error', assertions,
                            {**metrics, 'error': f'{type(exc).__name__}: {exc}'[:400]},
                            time.monotonic() - started)
    status = 'pass' if assertions and all(item['pass'] for item in assertions) else 'fail'
    return _test_record('fork_bomb_pids_max', status, assertions, metrics, time.monotonic() - started)


def run_concurrent_spawn(ctx: RunContext) -> dict:
    """32 concurrent launches through the project's real ProcessService under the selected backend."""
    started = time.monotonic()
    runtime = ctx.import_runtime()
    assertions: list[dict] = []
    metrics: dict[str, Any] = {}
    cg_root: Path | None = None
    service = None
    try:
        deadline = ctx.deadline_for(180 + ctx.args.concurrency * 2 + ctx.args.child_lifetime)
        fs_root = ctx.temp / 'spawn_fs'
        fs_root.mkdir()
        cg_root = ctx.ws.make_inner_root('spawn_root')
        service = runtime.ProcessService(fs_root, cgroup_root=str(cg_root))
        service.admission = runtime.DRFAdmissionController()
        total = ctx.args.concurrency
        successful = 0
        failures: list[str] = []

        def launch_one(index: int) -> str:
            if index % 2 == 0:
                operation, params, expected = 'math.calculate', {'expression': f'{index} * 37 + 5'}, index * 37 + 5
            else:
                operation, params, expected = 'text.stats', {'text': 'a ' * index}, index
            result = service.run(f'spawn-{index}', operation, params,
                                 resources=dict(QUERY_RESOURCES), timeout=10)
            if operation == 'math.calculate':
                if result.get('result') != expected:
                    raise RuntimeError(f'math mismatch: {result!r}')
            elif result.get('words') != expected:
                raise RuntimeError(f'text.stats mismatch: {result!r}')
            return operation

        deadlock = False
        with service.capture_receipts() as receipts:
            with ThreadPoolExecutor(max_workers=total) as pool:
                futures = {pool.submit(launch_one, index): index for index in range(total)}
                pending = set(futures)
                try:
                    for future in as_completed(futures, timeout=max(60.0, deadline - time.monotonic())):
                        pending.discard(future)
                        index = futures[future]
                        try:
                            future.result()
                            successful += 1
                        except Exception as exc:  # noqa: BLE001
                            failures.append(f'spawn-{index}: {type(exc).__name__}: {exc}'[:200])
                except TimeoutError:
                    deadlock = True
                    for future in pending:
                        failures.append(f'spawn-{futures[future]}: not completed before deadline')
        metrics.update(concurrency=total, successful=successful,
                       failed=total - successful, deadlock=deadlock)
        metrics['failures'] = failures[:8]

        enforcements = sorted({str(receipt.get('enforcement')) for receipt in receipts})
        observed_methods = sorted({str(receipt.get('launch_method') or receipt.get('method'))
                                   for receipt in receipts
                                   if receipt.get('launch_method') or receipt.get('method')})
        if len(observed_methods) == 1:
            method = observed_methods[0]
        elif enforcements == ['cgroup_v2']:
            method = 'cgroup_procs_enroll'
        elif enforcements == ['process_group']:
            method = 'posix_spawn'
        else:
            method = 'unknown'
        peaks = []
        for receipt in receipts:
            raw = (receipt.get('usage') or {}).get('pids.peak')
            try:
                peaks.append(int(str(raw).strip()))
            except (TypeError, ValueError):
                pass
        pids_peak = max(peaks) if peaks else None
        metrics.update(pids_peak=pids_peak, enforcement=enforcements,
                       launcher={'backend': ctx.backend_actual, 'method': method},
                       receipt_count=len(receipts))

        try:
            service.close()
            close_error = None
        except Exception as exc:  # noqa: BLE001
            close_error = f'{type(exc).__name__}: {exc}'[:300]
        metrics['close_error'] = close_error
        service = None
        leftover = _count_dirs(cg_root) or 0
        metrics['leftover_groups'] = leftover
        _remove_group(cg_root)
        cg_root = None
        assertions.extend([
            _assertion('correct_results', total, successful),
            _assertion('bounded_no_deadlock', True, not deadlock and close_error is None,
                       not deadlock and close_error is None),
            _assertion('zero_leftover_groups', 0, leftover),
            _assertion('pids_peak_recorded', True, pids_peak is not None and pids_peak > 0,
                       pids_peak is not None and pids_peak > 0),
            _assertion('launcher_method_identified', True, method != 'unknown', method != 'unknown'),
        ])
    except Exception as exc:  # noqa: BLE001
        return _test_record('concurrent_spawn_32', 'error', assertions,
                            {**metrics, 'error': f'{type(exc).__name__}: {exc}'[:400]},
                            time.monotonic() - started)
    finally:
        if service is not None:
            try:
                service.close()
            except Exception:  # noqa: BLE001
                pass
        if cg_root is not None:
            _kill_and_wait(cg_root, timeout=5.0)
            _remove_group(cg_root)
    status = 'pass' if assertions and all(item['pass'] for item in assertions) else 'fail'
    return _test_record('concurrent_spawn_32', status, assertions, metrics, time.monotonic() - started)


def run_chaos(ctx: RunContext) -> dict:
    """Mixed fault soak: healthy tasks, one OOM worker, one timeout task, periodic resident SIGKILL."""
    started = time.monotonic()
    runtime = ctx.import_runtime()
    assertions: list[dict] = []
    metrics: dict[str, Any] = {}
    kernel = None
    supervisor = None
    kernel_cg: Path | None = None
    try:
        rounds = ctx.args.rounds
        interval = max(1, rounds // 12)
        deadline = ctx.deadline_for(rounds * 8 + 300)
        kernel_cg = ctx.ws.make_inner_root('kernel_chaos')
        kernel = runtime.AIOSKernelRuntime(
            storage_root=str(ctx.temp / 'chaos_store'), cgroup_root=str(kernel_cg)).start()
        supervisor = runtime.WorkerSupervisor(ctx.temp / 'resident_workers',
                                              max_restarts=(rounds + interval - 1) // interval + 5)
        fd_before = _count_open_fds()
        hwm_before = read_vm_hwm_kib()
        healthy_ok = healthy_total = timeout_caught = injections = recovered = 0
        oom_attempts = oom_kills = 0
        resident = None
        sig = getattr(signal, 'SIGKILL', 9)

        with kernel.task_scope('chaos-context-agent') as scope:
            for rnd in range(1, rounds + 1):
                ctx.check_deadline()
                if time.monotonic() >= deadline:
                    raise RuntimeError('chaos test deadline exceeded')
                # Healthy task alternates math.calculate / text.stats through the real scheduler path.
                if rnd % 2 == 0:
                    params, expected = {'expression': f'{rnd} * 31 + 7'}, rnd * 31 + 7
                else:
                    params, expected = {'text': 'a ' * rnd}, rnd
                operation = 'math.calculate' if rnd % 2 == 0 else 'text.stats'
                out = kernel.execute_request('chaos-healthy', runtime.ToolQuery(
                    tool_calls=[{'name': operation, 'parameters': params}], resources=dict(QUERY_RESOURCES)))
                response = out['response']
                value = response.response_message
                good = response.status_code == 200 and isinstance(value, dict) and (
                    value.get('result') == expected if rnd % 2 == 0 else value.get('words') == expected)
                healthy_total += 1
                healthy_ok += 1 if good else 0
                if response.status_code != 200 and len(metrics.get('healthy_failures', [])) < 20:
                    metrics.setdefault('healthy_failures', []).append(f'round {rnd}: {str(value)[:160]}')

                # OOM worker: own leaf memory.max=32MiB, swap 0, allocating 180 MiB; read oom_kill before reaping.
                leaf = ctx.ws.make_leaf(f'oom_{rnd}', {'memory.max': str(OOM_LEAF_MEMORY_BYTES),
                                                       'memory.swap.max': '0'})
                marker = ctx.temp / f'oom_{rnd}.json'
                proc, log = _spawn_child(OOM_CHILD_CODE, [marker, OOM_ALLOC_MIB, ctx.args.child_lifetime],
                                         ctx.env, ctx.temp, ctx.temp / f'oom_{rnd}.log')
                try:
                    enrolled = _enroll(leaf, proc.pid)
                    _gate(proc, b'G' if enrolled else b'X')
                    try:
                        proc.stdin.close()
                    except (OSError, ValueError):
                        pass
                    try:
                        proc.wait(timeout=ctx.args.child_lifetime + 15)
                    except subprocess.TimeoutExpired:
                        pass
                    events = parse_memory_events(read_cgroup_file(leaf / 'memory.events') or '')
                    killed_round = int(events.get('oom_kill', 0)) if 'oom_kill' in events else 0
                    oom_attempts += 1
                    if killed_round >= 1:
                        oom_kills += 1
                    if proc.poll() is None:
                        _kill_and_wait(leaf, timeout=5.0)
                    try:
                        proc.wait(timeout=5)
                    except (OSError, subprocess.TimeoutExpired):
                        pass
                finally:
                    try:
                        log.close()
                    except (OSError, AttributeError):
                        pass
                    _kill_and_wait(leaf, timeout=5.0)
                    _remove_group(leaf)
                    try:
                        marker.unlink(missing_ok=True)
                    except OSError:
                        pass
                    (ctx.temp / f'oom_{rnd}.log').unlink(missing_ok=True)

                # Timeout task: worker deadline shorter than the busy loop, must be caught, not leaked.
                out = kernel.execute_request('chaos-timeout', runtime.ToolQuery(
                    tool_calls=[{'name': 'runtime.load', 'parameters': {'seconds': 2}}],
                    resources=dict(QUERY_RESOURCES), execution_timeout=1.0))
                timeout_caught += 1 if out['response'].status_code >= 400 else 0

                # Resident-worker SIGKILL injection every N rounds; recovery must replace, never replay.
                if rnd % interval == 0:
                    if resident is None:
                        resident = supervisor.ensure_worker('chaos-resident')
                    else:
                        resident.execute('math.calculate', {'expression': '2+2'}, timeout=10)
                    os.kill(resident.proc.pid, sig)
                    try:
                        resident.proc.wait(timeout=5)
                    except (OSError, subprocess.TimeoutExpired):
                        pass
                    try:
                        result = resident.execute('math.calculate', {'expression': '3+3'}, timeout=10)
                        recovered += 1 if result.get('result') == 6 else 0
                    except RuntimeError:
                        pass
                    injections += 1

                scope.put_context({'round': rnd, 'agent': 'chaos-context-agent'})

        expected_injections = rounds // interval
        residual = int(kernel.context_store.stats().get('unique_objects', -1))
        if supervisor is not None:
            supervisor.shutdown()
            supervisor = None
        kernel.stop()
        kernel = None
        _remove_group(kernel_cg)
        kernel_cg = None

        fd_after = _count_open_fds()
        hwm_after = read_vm_hwm_kib()
        zombies = _count_zombies()
        fd_delta = (fd_after - fd_before) if None not in (fd_before, fd_after) else None
        hwm_growth = max(0, hwm_after - hwm_before) if None not in (hwm_before, hwm_after) else None
        socket_residue = _count_files(ctx.temp, ['*.sock'])
        temp_residue = _count_files(ctx.temp, ['*.payload.json', '*.tmp'])
        orphan_cgroups = _count_dirs(ctx.ws.path) or 0
        ctx.residue.update(sockets=socket_residue, temp_files=temp_residue)
        healthy_pct = round(100.0 * healthy_ok / max(1, healthy_total), 2)
        oom_pct = round(100.0 * oom_kills / max(1, oom_attempts), 2)
        metrics.update(rounds=rounds, healthy_total=healthy_total, healthy_ok=healthy_ok,
                       oom_attempts=oom_attempts, oom_kills=oom_kills,
                       timeout_caught=timeout_caught, injections=injections,
                       expected_injections=expected_injections, recovered=recovered,
                       fd_before=fd_before, fd_after=fd_after,
                       vm_hwm_before_kib=hwm_before, vm_hwm_after_kib=hwm_after,
                       zombies=zombies, socket_residue=socket_residue,
                       temp_file_residue=temp_residue, orphan_cgroups=orphan_cgroups,
                       contextstore_unique_objects=residual, sigkill_interval_rounds=interval)
        assertions.extend([
            _assertion('healthy_survival_pct', 100, healthy_pct),
            _assertion('oom_caught_pct', 100, oom_pct, oom_attempts > 0 and oom_pct == 100),
            _assertion('fd_delta', 0, fd_delta),
            _assertion('zombies', 0, zombies),
            _assertion('socket_residue', 0, socket_residue),
            _assertion('temp_file_residue', 0, temp_residue),
            _assertion('orphan_cgroups', 0, orphan_cgroups),
            _assertion('vm_hwm_growth_kib', f'<= {VM_HWM_GROWTH_LIMIT_KIB}', hwm_growth,
                       hwm_growth is not None and hwm_growth <= VM_HWM_GROWTH_LIMIT_KIB),
            _assertion('contextstore_residual_objects', 0, residual),
            _assertion('resident_recovery', expected_injections, recovered),
        ])
    except Exception as exc:  # noqa: BLE001
        if supervisor is not None:
            try:
                supervisor.shutdown()
            except Exception:  # noqa: BLE001
                pass
        if kernel is not None:
            try:
                kernel.stop()
            except Exception:  # noqa: BLE001
                pass
        _kill_and_wait(kernel_cg, timeout=5.0)
        _remove_group(kernel_cg)
        return _test_record('chaos_stability_600', 'error', assertions,
                            {**metrics, 'error': f'{type(exc).__name__}: {exc}'[:400]},
                            time.monotonic() - started)
    status = 'pass' if assertions and all(item['pass'] for item in assertions) else 'fail'
    return _test_record('chaos_stability_600', status, assertions, metrics, time.monotonic() - started)


def run_quarantine(ctx: RunContext) -> dict:
    """Inject a cleanup failure through the executor seam: quarantine, rejection, held DRF quota."""
    started = time.monotonic()
    runtime = ctx.import_runtime()
    assertions: list[dict] = []
    metrics: dict[str, Any] = {}
    kernel = None
    kernel_cg: Path | None = None
    agent = 'quarantine-agent'
    from unittest.mock import patch
    try:
        kernel_cg = ctx.ws.make_inner_root('kernel_quarantine')
        kernel = runtime.AIOSKernelRuntime(
            storage_root=str(ctx.temp / 'quarantine_store'), cgroup_root=str(kernel_cg)).start()
        service, drf = kernel.process_service, kernel.scheduler.drf_controller
        real_cleanup = service.executor.cleanup
        query = runtime.ToolQuery(tool_calls=[{'name': 'math.calculate', 'parameters': {'expression': '6*7'}}])
        second_rejected = False
        first_status = None
        with patch.object(service.executor, 'cleanup', side_effect=RuntimeError('synthetic cleanup uncertainty')):
            out = kernel.execute_request(agent, query)
            first_status = int(out['response'].status_code)
        quarantined = agent in service.quarantined_agents
        held_cpu_milli = int(drf.used.cpu_milli)
        try:
            kernel.execute_request(agent, query)
        except RuntimeError as exc:
            second_rejected = 'unconfirmed' in str(exc)
        assertions.extend([
            _assertion('first_call_failed', True, first_status is not None and first_status >= 400,
                       first_status is not None and first_status >= 400),
            _assertion('agent_quarantined', True, quarantined),
            _assertion('second_call_rejected', True, second_rejected),
            _assertion('drf_quota_held', QUERY_RESOURCES['cpu_milli'], held_cpu_milli),
        ])
        metrics.update(first_status=first_status, quarantined=quarantined,
                       second_call_rejected=second_rejected, held_cpu_milli=held_cpu_milli)

        # Explicit reconciliation exactly like tests/test_native_budget_and_cleanup.py.
        for identity, (_owner, handle) in list(service.active.items()):
            real_cleanup(handle)
            with service.lock:
                service.active.pop(identity, None)
        service.quarantined_agents.clear()
        held = drf.get_or_create_agent(agent).allocated
        drf.release(agent, runtime.ResourceVector(held.cpu_milli, held.memory_bytes, held.pids))
        used_after = dict(drf.used.__dict__)
        active_after = len(service.active)
        kernel.stop()
        kernel = None
        leftover = _count_dirs(kernel_cg) or 0
        _remove_group(kernel_cg)
        kernel_cg = None
        metrics.update(used_after_reconciliation=used_after, active_after=active_after, leftover=leftover)
        assertions.extend([
            _assertion('quota_released_after_reconciliation', 0, used_after.get('memory_bytes')),
            _assertion('no_active_workers', 0, active_after),
            _assertion('no_leftover_groups', 0, leftover),
        ])
    except Exception as exc:  # noqa: BLE001
        if kernel is not None:
            try:
                svc = kernel.process_service
                for identity, (_owner, handle) in list(svc.active.items()):
                    try:
                        real_cleanup(handle)
                    except Exception:  # noqa: BLE001
                        pass
                    with svc.lock:
                        svc.active.pop(identity, None)
            except Exception:  # noqa: BLE001
                pass
            try:
                kernel.stop()
            except Exception:  # noqa: BLE001
                pass
        _kill_and_wait(kernel_cg, timeout=5.0)
        _remove_group(kernel_cg)
        return _test_record('cleanup_failure_quarantine', 'error', assertions,
                            {**metrics, 'error': f'{type(exc).__name__}: {exc}'[:400]},
                            time.monotonic() - started)
    status = 'pass' if assertions and all(item['pass'] for item in assertions) else 'fail'
    return _test_record('cleanup_failure_quarantine', status, assertions, metrics, time.monotonic() - started)


RUNNERS = {
    'fork_bomb_pids_max': run_fork_bomb,
    'concurrent_spawn_32': run_concurrent_spawn,
    'chaos_stability_600': run_chaos,
    'cleanup_failure_quarantine': run_quarantine,
}


def _int_range(name: str, low: int, high: int):
    def parse(text: str) -> int:
        try:
            value = int(text)
        except ValueError as exc:
            raise argparse.ArgumentTypeError(f'{name} must be an integer') from exc
        if not low <= value <= high:
            raise argparse.ArgumentTypeError(f'{name} must be within [{low}, {high}]')
        return value
    return parse


def _tests_value(text: str) -> list[str]:
    if text.strip() == 'all':
        return list(TEST_IDS)
    chosen: list[str] = []
    for part in text.split(','):
        key = part.strip()
        test_id = TEST_ALIASES.get(key, key)
        if test_id not in TEST_IDS:
            raise argparse.ArgumentTypeError(
                f'unknown test {part!r}; expected one of: all, {", ".join(TEST_ALIASES)}')
        if test_id not in chosen:
            chosen.append(test_id)
    if not chosen:
        raise argparse.ArgumentTypeError('--tests selected nothing')
    return chosen


def _parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--cgroup-root', required=True,
                        help='Delegated cgroup v2 root, strictly below /sys/fs/cgroup')
    parser.add_argument('--out', required=True, help='Path of the JSON report')
    parser.add_argument('--rounds', type=_int_range('--rounds', 1, 100000), default=600,
                        help='Chaos soak rounds (default 600)')
    parser.add_argument('--concurrency', type=_int_range('--concurrency', 1, 256), default=32,
                        help='Concurrent worker launches for concurrent_spawn_32 (default 32)')
    parser.add_argument('--fork-children', type=_int_range('--fork-children', 1, 64), default=8,
                        help='Children started inside the pids.max=4 leaf (default 8)')
    parser.add_argument('--child-lifetime', type=_int_range('--child-lifetime', 1, 600), default=30,
                        help='Hard lifetime cap in seconds for every spawned child (default 30)')
    parser.add_argument('--backend', choices=('rust', 'python'), default='rust',
                        help='Backend requested for the real ProcessService launcher (default rust)')
    parser.add_argument('--tests', type=_tests_value, default=list(TEST_IDS),
                        help='all | comma list of fork_bomb,concurrent_spawn,chaos_stability,quarantine')
    parser.add_argument('--timeout', type=_int_range('--timeout', 0, 86400), default=0,
                        help='Overall wall-clock cap in seconds, 0 = unlimited')
    return parser.parse_args(argv)


def _skeleton(args: argparse.Namespace, probe: dict, selected: list[str]) -> dict:
    return {
        'schema': 'aios.linux_hardening.v1',
        # Contract C1: enforcement is claimed only after the delegated root validated (set in main()).
        'enforcement': None,
        'generated_at_utc': utc_now(),
        'git': git_binding(PROJECT_ROOT),
        'environment': {'kernel_release': platform.release(),
                        'cgroup_root': str(Path(os.path.realpath(args.cgroup_root))),
                        'controllers': []},
        'backend': {'declared': args.backend, 'actual': probe.get('selected_backend'),
                    'error': probe.get('error')},
        'parameters': {
            'rounds': args.rounds, 'concurrency': args.concurrency,
            'fork_children': args.fork_children, 'child_lifetime_seconds': args.child_lifetime,
            'fork_attempts_per_child': FORK_ATTEMPTS_PER_CHILD, 'pids_max': PIDS_MAX,
            'oom_alloc_mib': OOM_ALLOC_MIB, 'oom_leaf_memory_bytes': OOM_LEAF_MEMORY_BYTES,
            'sigkill_interval_rounds': max(1, args.rounds // 12),
            'vm_hwm_growth_limit_kib': VM_HWM_GROWTH_LIMIT_KIB,
            'tests_selected': selected, 'timeout_seconds': args.timeout or None,
        },
        'tests': [_not_run_record(test_id, 'not selected') for test_id in TEST_IDS],
        'orphans_after': {'cgroups': None, 'sockets': None, 'temp_files': None},
        'zero_orphan_cgroups': None,
        'status': 'failed',
        'precondition': None,
        'credentials': None,
    }


def _finish(report: dict, out_path: str, stderr_line: str | None) -> int:
    """Write the report, credential-scan it, and map status to the contract exit code."""
    write_json(out_path, report)
    credentials = scan_and_redact([out_path])
    if credentials.get('findings'):
        try:
            report = read_json(out_path)
        except ValueError:
            pass
        report['status'] = 'failed'
    report['credentials'] = credentials
    write_json(out_path, report)
    if credentials.get('findings'):
        scan_and_redact([out_path])
    if stderr_line:
        print(stderr_line, file=sys.stderr)
    if report['status'] == 'passed':
        exit_code = 0
    elif report['status'] == 'precondition_failed':
        exit_code = 4
    else:
        exit_code = 1
    print(f"HARDENING_STATUS {report['status']} exit={exit_code} report={out_path}", flush=True)
    return exit_code


def main(argv=None) -> int:
    args = _parse_args(argv)
    # Every child of this tool only ever sees a scrubbed environment: scrub once at startup.
    env, _removed = scrubbed_env()
    os.environ.clear()
    os.environ.update(env)
    os.environ['AIOS_BACKEND'] = args.backend

    probe_env, _ = scrubbed_env(extra={'AIOS_BACKEND': args.backend})
    probe = resolve_backend(probe_env, project_root=PROJECT_ROOT)
    backend_ok = probe.get('selected_backend') == args.backend

    selected = [test_id for test_id in TEST_IDS if test_id in set(args.tests)]
    report = _skeleton(args, probe, selected)

    pre = evaluate_preconditions(args.cgroup_root)
    report['environment']['controllers'] = pre['controllers']
    if not pre['ok']:
        report['status'] = 'precondition_failed'
        report['precondition'] = {'reason_code': pre['reason_code'], 'detail': pre['detail']}
        return _finish(report, args.out, f"PRECONDITION_FAILED {pre['reason_code']}: {pre['detail']}")

    workspace = HardeningWorkspace(Path(os.path.realpath(args.cgroup_root)))
    try:
        workspace.setup()
    except PreconditionFailure as exc:
        report['status'] = 'precondition_failed'
        report['precondition'] = {'reason_code': exc.reason_code, 'detail': exc.detail}
        return _finish(report, args.out,
                       f'PRECONDITION_FAILED {exc.reason_code}: {exc.detail}')
    report['enforcement'] = 'cgroup_v2'

    residue: dict[str, int | None] = {}
    records = {test_id: _not_run_record(test_id, 'not selected') for test_id in TEST_IDS}
    try:
        with tempfile.TemporaryDirectory(prefix='aios-hardening-') as raw_temp:
            ctx = RunContext(args, workspace, Path(raw_temp),
                             time.monotonic() + args.timeout if args.timeout else None,
                             probe.get('selected_backend'), probe.get('error'))
            for test_id in selected:
                if test_id != 'fork_bomb_pids_max' and not backend_ok:
                    # The requested backend is unavailable: report it explicitly, never fall back silently.
                    records[test_id] = _not_run_record(
                        test_id, f"backend {args.backend} unavailable: {probe.get('error')}")
                    continue
                started = time.monotonic()
                try:
                    records[test_id] = RUNNERS[test_id](ctx)
                except Exception as exc:  # noqa: BLE001 - one broken test must not kill the others
                    records[test_id] = _test_record(
                        test_id, 'error', [], {'error': f'{type(exc).__name__}: {exc}'[:400]},
                        time.monotonic() - started)
            residue.update(ctx.residue)
    except Exception as exc:  # noqa: BLE001 - fixture-level failure
        print(f'HARDENING_FIXTURE_ERROR {type(exc).__name__}: {exc}', file=sys.stderr)
    finally:
        orphans = workspace.teardown()
        orphans['sockets'] = residue.get('sockets')
        orphans['temp_files'] = residue.get('temp_files')
        report['tests'] = [records[test_id] for test_id in TEST_IDS]
        report['orphans_after'] = orphans
        report['zero_orphan_cgroups'] = orphans['cgroups'] == 0

    selected_records = [records[test_id] for test_id in selected]
    passed = (bool(selected_records)
              and all(record['status'] == 'pass' for record in selected_records)
              and report['zero_orphan_cgroups'] is True)
    report['status'] = 'passed' if passed else 'failed'
    if not backend_ok and any(test_id != 'fork_bomb_pids_max' for test_id in selected):
        print(f"BACKEND_UNAVAILABLE requested={args.backend} error={probe.get('error')}",
              file=sys.stderr)
    return _finish(report, args.out, None)


if __name__ == '__main__':
    raise SystemExit(main())
