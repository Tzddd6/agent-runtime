"""Three-arm fair interleaved ABBA benchmark: Rust AIOS vs Python AIOS vs Direct Loop (Stage N4).

Each arm runs in a dedicated child process (the hidden --_run-arm mode of this script) so the
import-time backend selection of aios.backend is honest and VmHWM is per arm. Arms: R
(AIOS_BACKEND=rust), P (AIOS_BACKEND=python), D (direct isolated ProcessService loop, no
kernel; AIOS_BACKEND is removed so the default backend resolves exactly like the original
two-arm tool). Odd rounds execute the requested arms in the given order, even rounds in
reverse. Matrix 4A declares python workers for every arm; matrix 4B declares native spawning
for arm R via the worker-mode env (default AIOS_WORKER_MODE). The observed worker kind always
comes from the run's ProcessService receipts - an explicit command field in the receipt, or
the coordinator child's own spawn observation keyed by receipt PID - never from the env var.

Durability evidence per run: SQLite header journal modes (bytes 18/19 == 2 -> wal) of every
*.sqlite3/*.db the run created, the effective PRAGMA synchronous traced at the first commit of
each connection (python_pragma_trace), _aios_native.storage_durability() when the extension
exposes it (native_reported), or strace -f -c -e trace=fsync,fdatasync counts (strace_counts,
Linux only). verified requires synchronous == FULL from a direct source or fsync/fdatasync > 0
under strace.

In cgroup_v2 mode every run gets its own leaf <root>/abba_<run_id> under --cgroup-root (or
AIOS_TEST_CGROUP_ROOT): the child waits for one stdin gate byte until the parent has enrolled
the child PID, memory.peak / cpu.stat / memory.events / pids.peak / pids.events are read after
exit, then cgroup.kill=1 plus rmdir. No group the tool creates is ever left behind and
pre-existing entries of the delegated root are never touched.

Offline only, zero API cost. Children receive scrubbed environments; every written file is
credential-scanned before the report is final. Exit 0 valid, 1 ran-but-invalid/failed,
2 usage, 4 precondition (reason code on stderr and in the report).
"""
import argparse
import json
import os
import platform as platform_mod
import re
import shutil
import statistics
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SCRIPT_PATH = Path(__file__).resolve()
TOOL_DIR = Path(__file__).resolve().parent
if str(TOOL_DIR) not in sys.path:
    sys.path.insert(0, str(TOOL_DIR))
import acceptance_common as ac  # noqa: E402  (stdlib-only shared module)

SCHEMA = "aios.three_arm_abba.v1"
ARMS = ("R", "P", "D")
ARM_CODES = {"R": "AIOS_RUNTIME_RUST", "P": "AIOS_RUNTIME_PYTHON", "D": "DIRECT_LOOP"}
ARM_BACKEND = {"R": "rust", "P": "python", "D": None}
MATRICES = ("4A", "4B")
MODES = ("process_group", "cgroup_v2")
GROUP_ORDER = (("4A", "process_group"), ("4A", "cgroup_v2"),
               ("4B", "process_group"), ("4B", "cgroup_v2"))
# Must stay identical to tools/benchmark_interleaved_runtime_vs_direct.py.
BENCH_PROJECTS = ("order_service", "pricing", "intervals", "text_normalization")
MODEL_BUDGET = {"calls": 2, "output_tokens": 8192}
DEFAULT_WORKER_MODE_ENV = "AIOS_WORKER_MODE"
SYNC_NAMES = {0: "OFF", 1: "NORMAL", 2: "FULL", 3: "EXTRA"}
SYNC_SET_RE = re.compile(r"(?i)^\s*PRAGMA\s+synchronous\s*=")
UNITS = {"vm_hwm": "KiB", "memory_peak": "bytes", "cpu_stat": "usec"}
CGROUP_CONTROLLERS = ("cpu", "memory", "pids")
INJECT_EXIT_CODE = 70
# Receipt keys a backend may use to report the exact spawn command of a worker.
RECEIPT_COMMAND_KEYS = ("command", "cmdline", "worker_command")
DECLARED_WORKER_MODE = {("R", "4A"): "python_worker", ("R", "4B"): "native"}


# ---------------------------------------------------------------------------
# Pure helpers (importable by tests without touching the project stack)
# ---------------------------------------------------------------------------

def classify_worker_kind(command):
    """Classify a spawned worker command per the Stage N4 contract."""
    if not command:
        return "unknown"
    text = str(command)
    tokens = text.split()
    if "-m" in tokens and "aios.tool.worker" in tokens:
        return "python_tool_worker"
    if "aios-worker" in text:
        return "native_aios_worker"
    if "-c" in tokens or "unittest" in text:
        return "leaf_unittest"
    return "unknown"


def classify_receipt(receipt, spawn_commands=None):
    """Observed worker kind of one ProcessService receipt.

    An explicit command field in the receipt wins; otherwise the coordinator's own spawn
    observation (PID -> argv, recorded inside the arm child) identifies what that receipt PID
    was. The reference Python ProcessService spawns its worker inside the same coordinator
    process, so its receipts are always observable there; a backend whose receipts carry no
    command and whose spawns happen outside the coordinator classifies as unknown.
    """
    spawn_commands = spawn_commands or {}
    command = None
    for key in RECEIPT_COMMAND_KEYS:
        value = receipt.get(key)
        if isinstance(value, str) and value.strip():
            command = value
            break
    if command is None:
        argv = receipt.get("argv")
        if isinstance(argv, (list, tuple)) and argv:
            command = " ".join(str(item) for item in argv)
    if command is None:
        args = spawn_commands.get(receipt.get("pid"))
        if args:
            command = " ".join(str(item) for item in args)
    return classify_worker_kind(command)


def expected_kinds(arm, matrix):
    """Worker kinds consistent with the declared mode of an arm in a matrix."""
    if arm in ("P", "D"):
        return {"python_tool_worker"}
    if matrix == "4A":
        return {"python_tool_worker"}
    return {"native_aios_worker", "leaf_unittest"}


def worker_binding(arm, matrix, receipts, spawn_commands=None):
    """{declared_mode, observed, consistent} from the receipts of one run."""
    declared = "python_worker" if arm in ("P", "D") or matrix == "4A" else "native"
    observed = []
    for receipt in receipts or []:
        kind = classify_receipt(receipt, spawn_commands)
        if kind not in observed:
            observed.append(kind)
    consistent = None if not observed else all(kind in expected_kinds(arm, matrix) for kind in observed)
    return {"declared_mode": declared, "observed": observed, "consistent": consistent}


def receipt_kinds(receipts, spawn_commands=None):
    """Per-receipt observed kind, aligned with the ProcessService receipt order."""
    return [{"pid": receipt.get("pid"), "operation": receipt.get("operation"),
             "kind": classify_receipt(receipt, spawn_commands)}
            for receipt in receipts or []]


def native_leaf_observed(run_records):
    """True when every R run observed direct leaf unittest spawning for project.test/project.patch_check."""
    records = list(run_records or [])
    if not records:
        return False
    for record in records:
        operations = set()
        for entry in record.get("receipt_kinds") or []:
            operation = entry.get("operation")
            if operation in ("project.test", "project.patch_check"):
                operations.add(operation)
                if entry.get("kind") != "leaf_unittest":
                    return False
        if not {"project.test", "project.patch_check"} <= operations:
            return False
    return True


def _median(values):
    values = [value for value in values if value is not None]
    return statistics.median(values) if values else None


def _journal_mode_set(modes):
    """Distinct journal modes whether ``db_journal_modes`` is a dict (never only its keys) or a list."""
    if isinstance(modes, dict):
        return {value for value in modes.values() if value is not None}
    if isinstance(modes, (list, tuple)):
        return {value for value in modes if value is not None}
    return set()


def _persists(durability):
    """Amendment B1 applicability: created a SQLite file or issued SQLite PRAGMAs.

    ``applicable`` wins when present; absent evidence of journal modes implies persistence
    for records written before the field existed.
    """
    if not isinstance(durability, dict):
        return False
    if durability.get("applicable") is not None:
        return durability.get("applicable") is True
    modes = durability.get("db_journal_modes")
    if isinstance(modes, dict) and modes:
        return True
    if isinstance(modes, (list, tuple)) and modes:
        return True
    return False


def pair_checks(run_records):
    """Pure per-round pair checks over run records (arm, round, status, input_sha256s, durability).

    Amendments B2/B3: same_prompt_hash_by_pair[i] is null iff a requested arm did not run
    (not_run); false when a requested arm ran but failed or the flattened input_sha256
    sequences differ; otherwise true. same_durability_by_pair[i] considers the arms that ran;
    null when a requested arm did not run or no ran arm persists (durability.applicable);
    true iff every persisting arm is verified and they share the same set of distinct journal
    modes; else false. durability_arms_compared_by_pair lists the persisting arms per round.
    """
    records = list(run_records or [])
    rounds = sorted({record.get("round") for record in records})
    hash_checks, durability_checks, compared_lists, durability_lists = [], [], [], []
    for index in rounds:
        round_records = [record for record in records if record.get("round") == index]
        compared = [record["arm"] for record in round_records if record.get("status") == "succeeded"]
        compared_lists.append(compared)
        if any(record.get("status") == "not_run" for record in round_records):
            hash_checks.append(None)
            durability_checks.append(None)
            durability_lists.append([])
            continue
        sequences = [list(record.get("input_sha256s") or []) for record in round_records]
        all_succeeded = all(record.get("status") == "succeeded" for record in round_records)
        hash_checks.append(bool(all_succeeded and sequences
                                and all(sequence == sequences[0] for sequence in sequences)))
        persisting = [record for record in round_records if _persists(record.get("durability"))]
        durability_lists.append([record["arm"] for record in persisting])
        if not persisting:
            durability_checks.append(None)
            continue
        journal_sets = [_journal_mode_set(record.get("durability", {}).get("db_journal_modes"))
                        for record in persisting]
        durability_checks.append(bool(all(record.get("durability", {}).get("verified") is True
                                          for record in persisting)
                                      and all(modes == journal_sets[0] for modes in journal_sets)))
    return {"same_prompt_hash_by_pair": hash_checks,
            "same_durability_by_pair": durability_checks,
            "arms_compared_by_pair": compared_lists,
            "durability_arms_compared_by_pair": durability_lists}


# ---------------------------------------------------------------------------
# Arm child: durability trace, spawn observation, journal-mode scan
# ---------------------------------------------------------------------------

_TRACE = {"connections": [], "pragma_statements": 0}
_SPAWN_COMMANDS = {}


def _install_spawn_recorder():
    """Record PID -> argv for every child spawned by the coordinator (receipt evidence)."""

    class RecordingPopen(subprocess.Popen):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            try:
                command = self.args
                if isinstance(command, str):
                    command = [command]
                _SPAWN_COMMANDS[self.pid] = [str(item) for item in (command or [])]
            except Exception:
                pass

    subprocess.Popen = RecordingPopen


class TracedConnection(sqlite3.Connection):
    """Records PRAGMA synchronous=... statements and the effective value at first commit().

    Both ``commit()`` and ``__exit__`` are hooked: the sqlite3 C-level ``with db:`` exit does
    not dispatch to a Python ``commit()`` override (RuntimeDatabase relies on ``with db:``).
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._abba_path = None
        self._abba_statements = []
        self._abba_effective = None
        self._abba_checked = False

    def execute(self, sql, *args, **kwargs):
        try:
            if isinstance(sql, str) and SYNC_SET_RE.match(sql):
                self._abba_statements.append(" ".join(sql.split()))
                _TRACE["pragma_statements"] += 1
        except Exception:
            pass
        return super().execute(sql, *args, **kwargs)

    def _abba_record(self):
        if self._abba_checked:
            return
        self._abba_checked = True
        try:
            row = sqlite3.Connection.execute(self, "PRAGMA synchronous").fetchone()
            self._abba_effective = SYNC_NAMES.get(row[0]) if row else None
        except sqlite3.Error:
            self._abba_effective = None
        _TRACE["connections"].append({"file": self._abba_path,
                                      "synchronous_statements": list(self._abba_statements),
                                      "synchronous_effective": self._abba_effective})

    def commit(self):
        self._abba_record()
        return super().commit()

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._abba_record()
        return super().__exit__(exc_type, exc_val, exc_tb)


def _install_sqlite_trace():
    real_connect = sqlite3.connect

    def traced_connect(database=None, *args, **kwargs):
        if kwargs.get("factory") is not None:  # honour exotic factories without tracing them
            return real_connect(database, *args, **kwargs)
        connection = real_connect(database, *args, factory=TracedConnection, **kwargs)
        try:
            connection._abba_path = str(database)
        except Exception:
            pass
        return connection

    sqlite3.connect = traced_connect


def _native_storage_durability():
    try:
        import _aios_native
        reporter = getattr(_aios_native, "storage_durability", None)
        if callable(reporter):
            reported = reporter()
            if isinstance(reported, dict) and reported.get("synchronous"):
                return reported
    except Exception:
        pass
    return None


def _scan_sqlite_headers(root):
    """Journal mode from the file header (bytes 18/19 == 2 -> wal) before the temp dir dies."""
    entries = []
    for pattern in ("*.sqlite3", "*.db"):
        entries.extend(path for path in root.rglob(pattern) if path.is_file())
    files = []
    for path in sorted(set(entries), key=lambda item: str(item)):
        try:
            with path.open("rb") as handle:
                header = handle.read(20)
        except OSError:
            header = b""
        if not header:
            mode = "unknown"
        else:
            mode = "wal" if len(header) >= 20 and header[18] == 2 and header[19] == 2 else "rollback"
        files.append({"file": str(path), "journal_mode": mode})
    return files


def _durability_from_trace(journal_files):
    """Contract durability block; ``applicable`` follows amendment B1.

    An arm that created no SQLite file and issued no SQLite PRAGMA records applicable=false,
    synchronous=null, verified=false and is excluded from the durability pair check.
    """
    connections = [entry for entry in _TRACE["connections"]
                   if entry.get("file") not in (None, "", ":memory:")]
    applicable = bool(journal_files) or bool(connections) or _TRACE["pragma_statements"] > 0
    native = None
    note = None
    if not applicable:
        synchronous, source = None, None
        note = ("no SQLite database file created and no SQLite PRAGMA issued: the arm does not "
                "persist through SQLite, so there is no durability evidence to collect (B1)")
    elif connections:
        effective = {entry["synchronous_effective"] for entry in connections}
        synchronous = effective.pop() if len(effective) == 1 else "MIXED"
        source = "python_pragma_trace"
    else:
        native = _native_storage_durability()
        if native:
            synchronous, source = native.get("synchronous"), "native_reported"
            note = ("reported by _aios_native.storage_durability(); the run created SQLite files "
                    "but its connections are not visible to the Python sqlite3 trace")
        else:
            synchronous, source = None, None
            note = ("SQLite files were created but no connection committed under the traced "
                    "sqlite3.connect and _aios_native.storage_durability() is unavailable")
    verified = bool(applicable and synchronous == "FULL"
                    and source in ("python_pragma_trace", "native_reported"))
    return {"applicable": bool(applicable),
            "db_journal_modes": [entry["journal_mode"] for entry in journal_files],
            "synchronous": synchronous,
            "synchronous_evidence": {"source": source,
                                     "note": note,
                                     "connections": connections,
                                     "native_reported": native,
                                     "journal_files": journal_files},
            "fsync_count": None,
            "fdatasync_count": None,
            "strace": {"used": False, "output": None, "fsync": None, "fdatasync": None,
                       "reason": "strace disabled or unavailable on this platform"},
            "verified": verified}


def _base_resources(mode):
    if sys.platform != "linux":
        return _empty_resources("unavailable_non_linux")
    if mode == "process_group":
        return _empty_resources("unavailable_in_process_group_mode")
    return _empty_resources("cgroup_v2")


def _empty_resources(status):
    return {"vm_hwm_kib": None, "memory_peak_bytes": None, "cpu_stat": None,
            "memory_events": None, "pids_peak": None, "pids_events": None,
            "units": dict(UNITS), "source": None, "status": status}


# ---------------------------------------------------------------------------
# Arm child: the round itself (mirrors tools/benchmark_interleaved_runtime_vs_direct.py)
# ---------------------------------------------------------------------------

def _run_arm_round(arm, round_idx, matrix, mode, projects, cgroup_root):
    sys.path.insert(0, str(PROJECT_ROOT))
    from tools import benchmark_interleaved_runtime_vs_direct as bench
    from cerebrum.llm.apis import LLMResponse
    from runtime.launch import AIOSKernelRuntime
    from runtime.web import NativeConsole

    use_stub = True
    start = time.perf_counter()
    cpu = time.process_time()
    rows, receipts, error = [], [], None
    with TemporaryDirectory(prefix="aios_abba_") as folder:
        if arm in ("R", "P"):
            with AIOSKernelRuntime(storage_root=str(Path(folder) / "store"), log_mode="silent",
                                   cgroup_root=cgroup_root) as kernel:
                console = NativeConsole(kernel, Path(folder) / "jobs")
                try:
                    for project in projects:
                        records = []

                        def model(query):
                            text, inp, out = bench._record_call(records, query.messages,
                                lambda: bench._provider_call(query.messages, project, use_stub, "",
                                                             bad_patch=False))
                            usage = {} if inp is None or out is None else \
                                {"prompt_tokens": inp, "completion_tokens": out}
                            return LLMResponse(response_message=text, usage=usage)

                        console.model_service.complete = model
                        turn = console.conversations.submit({"conversation_id": uuid4().hex,
                                                             "request_id": uuid4().hex,
                                                             "mode": "engineering", "project": project,
                                                             "prompt": "Repair " + project,
                                                             "use_memory": False, "use_knowledge": False,
                                                             "allow_repair_round_2": True,
                                                             "model_budget": dict(MODEL_BUDGET)})
                        if turn["status"] != "succeeded":
                            raise RuntimeError("Runtime verification failed")
                        console.download_zip(turn["job_id"])
                        rows.append(bench._project_row(project, json.loads(turn["answer"]), records))
                    receipts = kernel.process_service.snapshot()["receipts"]
                except Exception as exc:
                    error = type(exc).__name__
                    rows.append({"project": project, "success": False, "error_type": error,
                                 "calls": records})
                    receipts = kernel.process_service.snapshot()["receipts"]
                finally:
                    console.close()
        else:
            service = bench.ProcessService(Path(folder) / "workers", cgroup_root=cgroup_root)
            service.admission = bench.DRFAdmissionController()
            service.admission.register_agent("tester_agent",
                                             resource_limit=bench.ResourceVector(500, 128 * 1024 * 1024, 8))
            try:
                for project in projects:
                    records = []
                    rows.append(bench._run_direct_loop_single_project(project, use_stub, "",
                                                                      service=service, records=records))
                receipts = service.snapshot()["receipts"]
            except Exception as exc:
                error = type(exc).__name__
                rows.append({"project": project, "success": False, "error_type": error,
                             "calls": records})
                receipts = service.snapshot()["receipts"]
            finally:
                service.close()
        journal_files = _scan_sqlite_headers(Path(folder))
    calls = [call for row in rows for call in row.get("calls", [])]
    vm_hwm = ac.read_vm_hwm_kib() if sys.platform == "linux" else None
    record = {"arm": arm, "arm_code": ARM_CODES[arm], "round": round_idx,
              "status": "failed" if error else "succeeded", "error_type": error,
              "elapsed_ms": (time.perf_counter() - start) * 1000,
              "coordinator_cpu_seconds": time.process_time() - cpu,
              "projects_passed": sum(1 for row in rows if row.get("success")),
              "projects_total": len(projects),
              "repair_success_rate": (sum(1 for row in rows if row.get("success")) / len(projects))
                                     if projects else 0.0,
              "model_calls": len(calls),
              "input_tokens": sum(call["input_tokens"] for call in calls)
              if calls and all(call.get("input_tokens") is not None for call in calls) else None,
              "output_tokens": sum(call["output_tokens"] for call in calls)
              if calls and all(call.get("output_tokens") is not None for call in calls) else None,
              "token_metric_kind": "estimated_char_div_4_stub",
              "peak_rss_kib": vm_hwm,
              "resource_note": "VmHWM from /proc/self/status of the dedicated arm child; cgroup "
                               "counters from the per-run leaf group when mode is cgroup_v2.",
              "worker_receipts": receipts,
              "receipt_kinds": receipt_kinds(receipts, _SPAWN_COMMANDS),
              "projects": rows,
              "input_sha256s": [call["input_sha256"] for row in rows for call in row.get("calls", [])
                                if call.get("input_sha256")],
              "matrix": matrix, "mode": mode,
              "worker_binding": worker_binding(arm, matrix, receipts, _SPAWN_COMMANDS),
              "resources": _base_resources(mode),
              "durability": _durability_from_trace(journal_files)}
    record["resources"]["vm_hwm_kib"] = vm_hwm
    return record


def _failed_child_record(args, exc, started):
    record = {"arm": args.run_arm, "arm_code": ARM_CODES[args.run_arm], "round": args.round_child,
              "status": "failed", "error_type": type(exc).__name__,
              "elapsed_ms": (time.perf_counter() - started) * 1000,
              "coordinator_cpu_seconds": None, "projects_passed": 0,
              "projects_total": len((args.projects_child or "").split(",")),
              "repair_success_rate": 0.0, "model_calls": 0, "input_tokens": None,
              "output_tokens": None, "token_metric_kind": "estimated_char_div_4_stub",
              "peak_rss_kib": ac.read_vm_hwm_kib() if sys.platform == "linux" else None,
              "resource_note": "Arm child failed before or during the round; partial evidence only.",
              "worker_receipts": [], "receipt_kinds": [], "projects": [], "input_sha256s": [],
              "matrix": args.matrix_child, "mode": args.mode_child,
              "worker_binding": worker_binding(args.run_arm, args.matrix_child, []),
              "resources": _base_resources(args.mode_child),
              "durability": _durability_from_trace([])}
    record["resources"]["vm_hwm_kib"] = record["peak_rss_kib"]
    return record


def run_arm_child(args):
    """Child path: gate byte, then import the project stack and run one arm round."""
    started = time.perf_counter()
    gate = sys.stdin.buffer.read(1)
    if gate != b"G":
        sys.stderr.write(f"bad gate byte: {gate!r}\n")
        return 3
    if args.inject_failure_child:
        sys.stderr.write(f"injected fault for arm {args.run_arm}; exiting {INJECT_EXIT_CODE}\n")
        sys.stderr.flush()
        return INJECT_EXIT_CODE
    _install_spawn_recorder()
    _install_sqlite_trace()
    try:
        cgroup_root = os.environ.get("AIOS_TEST_CGROUP_ROOT") if args.mode_child == "cgroup_v2" else None
        projects = [name for name in (args.projects_child or "").split(",") if name]
        record = _run_arm_round(args.run_arm, args.round_child, args.matrix_child, args.mode_child,
                                projects, cgroup_root)
    except BaseException as exc:  # construction/import failures still leave a run record behind
        record = _failed_child_record(args, exc, started)
    ac.write_json(args.record_child, record)
    print(f"RUN_RECORD {record['status']} elapsed_ms={record['elapsed_ms']:.0f}", flush=True)
    return 0 if record["status"] == "succeeded" else 1


# ---------------------------------------------------------------------------
# Parent: arm environments, cgroup leaf lifecycle, strace
# ---------------------------------------------------------------------------

def _arm_env(scrubbed, arm, matrix, worker_mode_env, cgroup_workers):
    env = dict(scrubbed)
    env.pop("AIOS_BACKEND", None)  # arm D resolves the default backend like the original tool
    env.pop("AIOS_TEST_CGROUP_ROOT", None)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    if arm in ("R", "P"):
        env["AIOS_BACKEND"] = ARM_BACKEND[arm]
    if arm == "R":
        env[worker_mode_env] = "python_worker" if matrix == "4A" else "native"
    if cgroup_workers:
        env["AIOS_TEST_CGROUP_ROOT"] = str(cgroup_workers)
    return env


def _kill_tree(proc):
    try:
        if os.name == "nt":
            subprocess.run(["taskkill", "/PID", str(proc.pid), "/T", "/F"],
                           capture_output=True, timeout=30)
        elif hasattr(os, "killpg"):
            os.killpg(proc.pid, 9)
    except (OSError, subprocess.SubprocessError):
        pass
    try:
        proc.kill()
    except OSError:
        pass
    try:
        proc.wait(timeout=30)
    except subprocess.TimeoutExpired:
        pass


def _cgroup_read_int(path):
    try:
        text = Path(path).read_text(encoding="utf-8").strip()
        return int(text) if text.isdigit() else None
    except (OSError, ValueError):
        return None


def _cgroup_read_text(path):
    try:
        return Path(path).read_text(encoding="utf-8")
    except OSError:
        return None


def _validate_cgroup_root(root):
    """Contract CGROUP_ROOT_INVALID checks, in order; never touches pre-existing entries."""
    if sys.platform != "linux":
        return False, "not linux", []
    try:
        resolved = Path(root).resolve()
    except OSError as exc:
        return False, f"cannot resolve cgroup root: {exc}", []
    if not str(resolved).startswith("/sys/fs/cgroup/"):
        return False, "not under /sys/fs/cgroup/", []
    if not resolved.is_dir():
        return False, f"cgroup root does not exist: {resolved}", []
    controllers_path = resolved / "cgroup.controllers"
    try:
        controllers = controllers_path.read_text(encoding="utf-8").split() if controllers_path.is_file() else []
    except OSError as exc:
        return False, f"cannot read cgroup.controllers: {exc}", []
    missing = [name for name in CGROUP_CONTROLLERS if name not in controllers]
    if missing:
        return False, "controllers not delegated: " + ",".join(missing), controllers
    try:
        (resolved / "cgroup.subtree_control").write_text("+" + " +".join(CGROUP_CONTROLLERS),
                                                         encoding="utf-8")
    except OSError as exc:
        return False, f"subtree control cannot be enabled: {exc}", controllers
    probe = resolved / f"abba_probe_{os.getpid()}"
    try:
        probe.mkdir()
    except OSError as exc:
        return False, f"cannot create probe leaf: {exc}", controllers
    try:
        if not (probe / "cgroup.kill").exists():
            return False, "cgroup.kill missing", controllers
        try:
            (probe / "cgroup.subtree_control").write_text("+" + " +".join(CGROUP_CONTROLLERS),
                                                          encoding="utf-8")
        except OSError as exc:
            return False, f"subtree control cannot be enabled: {exc}", controllers
    finally:
        try:
            probe.rmdir()
        except OSError:
            pass
    return True, None, controllers


def _prepare_leaf(root, run_id):
    """<root>/abba_<run_id> with a coordinator leaf and an empty workers subtree for the executor.

    Linux cgroup v2 enforces the no-internal-processes rule: a group with controllers enabled in
    cgroup.subtree_control cannot contain PIDs directly. Enrolling the arm child in
    <leaf>/coordinator keeps <leaf> purely non-leaf while <leaf>/memory.peak, cpu.stat, and
    cgroup.kill cover both coordinator and workers.
    """
    leaf = root / f"abba_{run_id}"
    leaf.mkdir()
    try:
        (leaf / "cgroup.subtree_control").write_text("+" + " +".join(CGROUP_CONTROLLERS),
                                                     encoding="utf-8")
        coordinator = leaf / "coordinator"
        coordinator.mkdir()
        workers = leaf / "workers"
        workers.mkdir()
        (workers / "cgroup.subtree_control").write_text("+" + " +".join(CGROUP_CONTROLLERS),
                                                        encoding="utf-8")
    except OSError:
        for path in sorted((item for item in leaf.rglob("*") if item.is_dir()),
                           key=lambda item: len(item.parts), reverse=True) + [leaf]:
            try:
                path.rmdir()
            except OSError:
                pass
        raise
    return leaf, coordinator, workers


def _teardown_leaf(leaf):
    killed = populated_zero = False
    leftovers = []
    try:
        (leaf / "cgroup.kill").write_text("1", encoding="utf-8")
        killed = True
    except OSError:
        pass
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        events = ac.parse_cgroup_events(_cgroup_read_text(leaf / "cgroup.events") or "")
        if events.get("populated") == 0:
            populated_zero = True
            break
        time.sleep(0.02)
    dirs = sorted((path for path in leaf.rglob("*") if path.is_dir()),
                  key=lambda path: len(path.parts), reverse=True)
    for directory in dirs + [leaf]:
        try:
            directory.rmdir()
        except OSError:
            leftovers.append(str(directory))
    return {"killed": killed, "populated_zero": populated_zero, "leftovers": leftovers}


def _parse_strace_counts(text):
    """Parse ``strace -f -c`` summary rows (``% time seconds usecs/call calls [errors] syscall``)."""
    counts = {"fsync": None, "fdatasync": None}
    for line in text.splitlines():
        tokens = line.split()
        if len(tokens) >= 5 and tokens[-1] in counts and tokens[3].isdigit():
            counts[tokens[-1]] = int(tokens[3])
        elif len(tokens) == 2 and tokens[0] in counts and tokens[1].isdigit():
            counts[tokens[0]] = int(tokens[1])
    return counts


def _resolve_strace(spec):
    """Return (path, detail). auto degrades silently; an explicit PATH must exist (Linux only)."""
    if spec == "no":
        return None, None
    if spec == "auto":
        if sys.platform == "linux":
            found = shutil.which("strace")
            if found:
                return found, None
        return None, None
    if sys.platform != "linux":
        return None, "not linux"
    found = shutil.which(spec) or (spec if os.path.isfile(spec) and os.access(spec, os.X_OK) else None)
    if not found:
        return None, f"strace binary not found or not executable: {spec}"
    return found, None


# ---------------------------------------------------------------------------
# Parent: one arm run
# ---------------------------------------------------------------------------

def _base_durability(note):
    return {"applicable": False,
            "db_journal_modes": [], "synchronous": None,
            "synchronous_evidence": {"source": None, "note": note, "connections": [],
                                     "native_reported": None, "journal_files": []},
            "fsync_count": None, "fdatasync_count": None,
            "strace": {"used": False, "output": None, "fsync": None, "fdatasync": None,
                       "reason": note},
            "verified": False}


def _synthesize_record(args, arm, matrix, mode, round_idx, elapsed_ms, error_type, bindings, note,
                       status="failed"):
    return {"arm": arm, "arm_code": ARM_CODES[arm], "round": round_idx,
            "status": status, "error_type": error_type,
            "elapsed_ms": elapsed_ms, "coordinator_cpu_seconds": None,
            "projects_passed": 0, "projects_total": len(args.projects),
            "repair_success_rate": 0.0, "model_calls": 0, "input_tokens": None,
            "output_tokens": None, "token_metric_kind": "estimated_char_div_4_stub",
            "peak_rss_kib": None,
            "resource_note": note,
            "worker_receipts": [], "receipt_kinds": [], "projects": [], "input_sha256s": [],
            "matrix": matrix, "mode": mode,
            "worker_binding": worker_binding(arm, matrix, []),
            "resources": _base_resources(mode),
            "backend": dict(bindings.get(arm) or {}),
            "durability": _base_durability(note)}


def _execute_arm_run(args, scrubbed, bindings, arm, matrix, mode, round_idx, position,
                     strace_path, logs_dir, records_dir):
    run_id = f"{matrix}-{mode}-r{round_idx}-{arm}-{uuid4().hex[:8]}"
    log_path = logs_dir / f"{run_id}.log"
    record_path = records_dir / f"{run_id}.json"
    strace_out = logs_dir / f"{run_id}.strace"
    leaf = None
    coordinator_leaf = None
    workers_env = None
    if mode == "cgroup_v2":
        try:
            leaf, coordinator_leaf, workers_env = _prepare_leaf(args.cgroup_root, run_id)
        except OSError as exc:
            now = ac.utc_now()
            return _synthesize_record(args, arm, matrix, mode, round_idx, 0.0, "CgroupSetupFailed",
                                      bindings, f"leaf setup failed: {exc}"), \
                {"round": round_idx, "position": position, "arm": arm, "matrix": matrix,
                 "mode": mode, "started_at_utc": now, "elapsed_ms": 0.0, "status": "failed"}, \
                {"log": log_path, "record": record_path, "strace": strace_out if strace_path else None}
    argv = [sys.executable, "-B", str(SCRIPT_PATH),
            "--_run-arm", arm, "--_round-child", str(round_idx),
            "--_matrix-child", matrix, "--_mode-child", mode,
            "--_projects-child", ",".join(args.projects),
            "--_record-child", str(record_path),
            "--_worker-mode-env", args.worker_mode_env]
    if arm == "R":
        argv += ["--_worker-mode", "python_worker" if matrix == "4A" else "native"]
    if args.inject_failure == arm:
        argv += ["--_inject-failure"]
    env = _arm_env(scrubbed, arm, matrix, args.worker_mode_env, workers_env)
    if strace_path:
        argv = [strace_path, "-f", "-c", "-e", "trace=fsync,fdatasync", "-o", str(strace_out)] + argv
    started_at = ac.utc_now()
    start = time.monotonic()
    timed_out = False
    enrol_error = None
    proc = None
    cleanup = None
    try:
        log_handle = open(log_path, "ab")
        popen_kwargs = {} if os.name == "nt" else {"start_new_session": True}
        try:
            proc = subprocess.Popen(argv, cwd=str(PROJECT_ROOT), env=env, stdin=subprocess.PIPE,
                                    stdout=log_handle, stderr=subprocess.STDOUT, **popen_kwargs)
            if coordinator_leaf is not None:
                try:
                    (coordinator_leaf / "cgroup.procs").write_text(str(proc.pid), encoding="utf-8")
                    if str(proc.pid) not in (coordinator_leaf / "cgroup.procs").read_text(encoding="utf-8").split():
                        raise RuntimeError("cgroup enrolment verification failed")
                except (OSError, RuntimeError) as exc:
                    enrol_error = str(exc)
            try:
                proc.stdin.write(b"G" if enrol_error is None else b"X")
                proc.stdin.close()
            except (OSError, ValueError):
                if enrol_error is None:
                    enrol_error = "child died before the gate byte"
            if enrol_error is not None:
                _kill_tree(proc)
            else:
                try:
                    proc.wait(timeout=args.timeout)
                except subprocess.TimeoutExpired:
                    timed_out = True
                    _kill_tree(proc)
        finally:
            log_handle.close()
        elapsed_ms = (time.monotonic() - start) * 1000

        record = None
        if enrol_error is None and record_path.is_file():
            try:
                record = ac.read_json(record_path)
            except ValueError:
                record = None
        if record is None:
            if timed_out:
                error_type, note = "TimeoutError", f"arm child exceeded --timeout {args.timeout}s and was killed"
            elif enrol_error:
                error_type, note = "CgroupEnrolFailed", f"cgroup enrolment failed: {enrol_error}"
            elif proc is not None and proc.returncode == INJECT_EXIT_CODE and args.inject_failure == arm:
                error_type, note = "FaultInjection", f"injected fault: arm child exited {INJECT_EXIT_CODE} after the gate"
            elif proc is not None and proc.returncode not in (None, 0):
                error_type, note = f"ChildExit{proc.returncode}", f"arm child exited {proc.returncode}; see {log_path}"
            else:
                error_type, note = "NoRunRecord", f"arm child wrote no run record; see {log_path}"
            record = _synthesize_record(args, arm, matrix, mode, round_idx, elapsed_ms, error_type,
                                        bindings, note)
        record["arm"], record["round"] = arm, round_idx
        record["matrix"], record["mode"] = matrix, mode
        record["worker_binding"] = record.get("worker_binding") or worker_binding(arm, matrix, [])
        record["receipt_kinds"] = record.get("receipt_kinds") or []
        record["backend"] = dict(bindings.get(arm) or {})
        resources = record.get("resources") or _base_resources(mode)
        record["resources"] = resources
        durability = record.get("durability") or _base_durability("parent-synthesised durability block")
        durability.setdefault("synchronous_evidence", {})
        durability["strace"] = {"used": False, "output": None, "fsync": None, "fdatasync": None,
                                "reason": "strace disabled or unavailable on this platform"}
        record["durability"] = durability
        if strace_path:
            counts = _parse_strace_counts(_cgroup_read_text(strace_out) or "")
            durability["fsync_count"] = counts["fsync"]
            durability["fdatasync_count"] = counts["fdatasync"]
            durability["strace"] = {"used": True, "output": str(strace_out),
                                    "fsync": counts["fsync"], "fdatasync": counts["fdatasync"],
                                    "reason": None}
            if durability.get("applicable") and any(
                    isinstance(counts[name], int) and counts[name] > 0 for name in counts):
                durability["verified"] = True
        if leaf is not None:
            resources["memory_peak_bytes"] = _cgroup_read_int(leaf / "memory.peak")
            resources["pids_peak"] = _cgroup_read_int(leaf / "pids.peak")
            cpu_text = _cgroup_read_text(leaf / "cpu.stat")
            memory_events_text = _cgroup_read_text(leaf / "memory.events")
            pids_events_text = _cgroup_read_text(leaf / "pids.events")
            resources["cpu_stat"] = ac.parse_cpu_stat(cpu_text) if cpu_text else None
            resources["memory_events"] = ac.parse_memory_events(memory_events_text) if memory_events_text else None
            resources["pids_events"] = ac.parse_pids_events(pids_events_text) if pids_events_text else None
            resources["source"] = str(leaf)
            resources["status"] = "cgroup_v2"
            cleanup = _teardown_leaf(leaf)
            resources["cleanup"] = cleanup
            if cleanup["leftovers"] or not cleanup["populated_zero"]:
                if record.get("status") == "succeeded":
                    record["status"] = "failed"
                    record["error_type"] = "CgroupCleanupFailed"
    finally:
        if leaf is not None and cleanup is None:
            if proc is not None and proc.poll() is None:
                _kill_tree(proc)
            _teardown_leaf(leaf)
    raw_order = {"round": round_idx, "position": position, "arm": arm, "matrix": matrix,
                 "mode": mode, "started_at_utc": started_at,
                 "elapsed_ms": record.get("elapsed_ms"), "status": record.get("status")}
    return record, raw_order, {"log": log_path, "record": record_path,
                               "strace": strace_out if strace_path else None}


# ---------------------------------------------------------------------------
# Parent: groups, summaries, targets, report
# ---------------------------------------------------------------------------

def _round_order(round_idx, arms):
    return list(arms) if round_idx % 2 else list(reversed(arms))


def _group_targets(matrix, summary):
    targets = {}
    r_elapsed = (summary.get("R") or {}).get("elapsed_ms_median")
    d_elapsed = (summary.get("D") or {}).get("elapsed_ms_median")
    p_cpu = (summary.get("P") or {}).get("coordinator_cpu_seconds_median")
    r_cpu = (summary.get("R") or {}).get("coordinator_cpu_seconds_median")
    if matrix == "4A":
        overhead = None if (r_elapsed is None or d_elapsed is None) else r_elapsed - d_elapsed
        pct = None if (not d_elapsed or r_elapsed is None) else (r_elapsed - d_elapsed) / d_elapsed * 100
        ratio = None if (not r_cpu or p_cpu is None) else p_cpu / r_cpu
        targets["coordinator_overhead_ms"] = {"value": overhead, "target": 15, "comparison": "<=",
                                              "met": None if overhead is None else overhead <= 15}
        targets["coordinator_overhead_pct"] = {"value": pct, "target": 1.2, "comparison": "<=",
                                               "met": None if pct is None else pct <= 1.2}
        targets["coordinator_cpu_ratio"] = {"value": ratio, "target": 5, "comparison": ">",
                                            "met": None if ratio is None else ratio > 5}
    else:
        delta = None if (not d_elapsed or r_elapsed is None) else (r_elapsed - d_elapsed) / d_elapsed * 100
        targets["end_to_end_delta_vs_direct_pct"] = {"value": delta, "target": -15, "comparison": "<=",
                                                     "met": None if delta is None else delta <= -15}
    return targets


def _build_group(args, matrix, mode, runs, raw_order, prerequisite_ok, prerequisite_reason):
    checks = pair_checks(runs)
    summary = {}
    for arm in args.arms:
        arm_runs = [run for run in runs if run["arm"] == arm]
        succeeded = [run for run in arm_runs if run.get("status") == "succeeded"]
        elapsed = [run.get("elapsed_ms") for run in succeeded]
        cpu_seconds = [run.get("coordinator_cpu_seconds") for run in succeeded]
        hwm = [run.get("resources", {}).get("vm_hwm_kib") for run in arm_runs]
        peak = [run.get("resources", {}).get("memory_peak_bytes") for run in arm_runs]
        summary[arm] = {"runs": len(arm_runs), "succeeded": len(succeeded),
                        "failed": sum(1 for run in arm_runs if run.get("status") == "failed"),
                        "not_run": sum(1 for run in arm_runs if run.get("status") == "not_run"),
                        "elapsed_ms_median": _median(elapsed),
                        "coordinator_cpu_seconds_median": _median(cpu_seconds),
                        "vm_hwm_kib_max": max([value for value in hwm if value is not None], default=None),
                        "memory_peak_bytes_max": max([value for value in peak if value is not None],
                                                     default=None),
                        "samples": [value for value in elapsed if value is not None]}
    consistent = all(run.get("worker_binding", {}).get("consistent") is True
                     for run in runs if run.get("status") == "succeeded")
    clean = all(not (run.get("resources", {}).get("cleanup", {}).get("leftovers")
                     or not run.get("resources", {}).get("cleanup", {}).get("populated_zero", True))
                for run in runs if run.get("resources", {}).get("cleanup") is not None)
    if not prerequisite_ok:
        status = "prerequisite_missing"
    elif runs and all(run.get("status") == "succeeded" for run in runs) and consistent and clean:
        status = "completed"
    else:
        status = "failed"
    return {"matrix": matrix, "mode": mode, "status": status,
            "prerequisite": {"ok": prerequisite_ok, "reason": prerequisite_reason},
            "rounds": args.rounds,
            "same_prompt_hash_by_pair": checks["same_prompt_hash_by_pair"],
            "same_durability_by_pair": checks["same_durability_by_pair"],
            "arms_compared_by_pair": checks["arms_compared_by_pair"],
            "durability_arms_compared_by_pair": checks["durability_arms_compared_by_pair"],
            "summary": summary,
            "targets": _group_targets(matrix, summary),
            "raw_order": raw_order,
            "runs": runs}


def _probe_arms(args, scrubbed):
    bindings, prerequisites = {}, {}
    for arm in args.arms:
        probe_env = _arm_env(scrubbed, arm, "4A", args.worker_mode_env, None)
        binding = ac.resolve_backend(probe_env, PROJECT_ROOT)
        bindings[arm] = binding
        if arm == "R":
            ok = binding.get("selected_backend") == "rust"
        elif arm == "P":
            ok = binding.get("selected_backend") == "python"
        else:
            ok = True  # arm D has no kernel and therefore no backend prerequisite
        prerequisites[arm] = {"ok": ok, "required": arm in ("R", "P"),
                              "reason": None if ok else (binding.get("error")
                                                         or f"selected_backend={binding.get('selected_backend')}")}
    return bindings, prerequisites


def run_benchmark(args, scrubbed, report, strace_path):
    """Execute every requested group in contract order; fill in the report skeleton."""
    logs_dir = args.output.parent / "three_arm_logs"
    logs_dir.mkdir(parents=True, exist_ok=True)
    bindings, prerequisites = _probe_arms(args, scrubbed)
    def _arm_worker_mode_summary(arm):
        if arm != "R":
            return None
        if len(args.matrices) == 1:
            return DECLARED_WORKER_MODE[("R", args.matrices[0])]
        return {m: DECLARED_WORKER_MODE[("R", m)] for m in args.matrices}

    report["arms"] = {arm: {"code": ARM_CODES[arm],
                            "env": {"AIOS_BACKEND": ARM_BACKEND[arm],
                                    args.worker_mode_env: _arm_worker_mode_summary(arm)},
                            "binding": bindings[arm],
                            "prerequisite": prerequisites[arm]}
                      for arm in args.arms}
    fault_injection = []
    groups = []
    scan_paths = set()
    with TemporaryDirectory(prefix="aios_abba_parent_") as parent_tmp:
        records_dir = Path(parent_tmp) / "records"
        records_dir.mkdir()
        for matrix, mode in GROUP_ORDER:
            if matrix not in args.matrices or mode not in args.modes:
                continue
            runs, raw_order = [], []
            for round_idx in range(1, args.rounds + 1):
                for position, arm in enumerate(_round_order(round_idx, args.arms), 1):
                    if not prerequisites[arm]["ok"]:
                        runs.append(_synthesize_record(args, arm, matrix, mode, round_idx, 0.0,
                                                       "PrerequisiteMissing", bindings,
                                                       prerequisites[arm]["reason"],
                                                       status="not_run"))
                        raw_order.append({"round": round_idx, "position": position, "arm": arm,
                                          "matrix": matrix, "mode": mode,
                                          "started_at_utc": ac.utc_now(), "elapsed_ms": 0.0,
                                          "status": "not_run"})
                        continue
                    record, entry, outputs = _execute_arm_run(
                        args, scrubbed, bindings, arm, matrix, mode, round_idx, position,
                        strace_path, logs_dir, records_dir)
                    runs.append(record)
                    raw_order.append(entry)
                    scan_paths.update(path for path in outputs.values() if path)
            prerequisite_ok = all(prerequisites[arm]["ok"] for arm in args.arms)
            prerequisite_reason = next((prerequisites[arm]["reason"] for arm in args.arms
                                        if not prerequisites[arm]["ok"]), None)
            if matrix == "4B" and prerequisite_ok and "R" in args.arms:
                r_records = [run for run in runs if run["arm"] == "R"]
                if not native_leaf_observed(r_records):
                    prerequisite_ok = False
                    prerequisite_reason = ("no native leaf spawning observed for project.test/"
                                           "project.patch_check in the R receipts")
            if args.inject_failure is not None:
                fault_injection.append(args.inject_failure)
            groups.append(_build_group(args, matrix, mode, runs, raw_order,
                                       prerequisite_ok, prerequisite_reason))
        report["credentials_pre_scan"] = ac.scan_and_redact(sorted(str(path) for path in scan_paths))
    report["groups"] = groups
    report["fault_injection"] = sorted(set(fault_injection))
    return report


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def _report_skeleton(args):
    return {"schema": SCHEMA, "generated_at_utc": ac.utc_now(),
            "git": ac.git_binding(PROJECT_ROOT),
            "platform": {"system": platform_mod.system(), "release": platform_mod.release(),
                         "machine": platform_mod.machine(), "linux": sys.platform == "linux"},
            "python": {"version": platform_mod.python_version(), "executable": sys.executable},
            "arms": {},
            "fixed_conditions": {"concurrency": 1, "temperature": 0.0,
                                 "max_output_tokens": 4096, "max_patch_rounds": 2,
                                 "model_budget": dict(MODEL_BUDGET)},
            "projects": list(args.projects), "groups": [],
            "same_prompt_hash_by_pair": [], "same_durability_by_pair": [],
            "stage7_real_model": {"status": "not_run",
                                  "reason": "offline acceptance only; live-model Stage N7 needs "
                                            "explicit budget authorization and is never part of this tool"},
            "credentials": {"files_scanned": 0, "findings": 0, "files_with_findings": []},
            "fault_injection": [], "status": "invalid",
            "precondition": {"reason_code": None, "detail": None}}


def _precondition(args, report, code, detail):
    report["status"] = "precondition_failed"
    report["precondition"] = {"reason_code": code, "detail": detail}
    try:
        ac.write_json(args.output, report)
    except OSError:
        pass
    sys.stderr.write(f"PRECONDITION_FAILED {code}: {detail}\n")
    return 4


def _finalize(args, report):
    report["same_prompt_hash_by_pair"] = [value for group in report["groups"]
                                          for value in group["same_prompt_hash_by_pair"]]
    report["same_durability_by_pair"] = [value for group in report["groups"]
                                         for value in group["same_durability_by_pair"]]
    pre_scan = report.pop("credentials_pre_scan",
                          {"files_scanned": 0, "findings": 0, "files_with_findings": []})
    report["credentials"] = pre_scan
    valid = (not report["fault_injection"]
             and pre_scan.get("findings", 0) == 0
             and bool(report["groups"])
             and all(group["status"] == "completed" for group in report["groups"])
             and all(value is True for value in report["same_prompt_hash_by_pair"])
             and all(value is True for value in report["same_durability_by_pair"]))
    report["status"] = "valid" if valid else "invalid"
    ac.write_json(args.output, report)
    post_scan = ac.scan_and_redact([args.output])
    if post_scan.get("findings"):
        try:
            report = ac.read_json(args.output)
        except ValueError:
            pass
        report["credentials"] = {
            "files_scanned": pre_scan.get("files_scanned", 0) + post_scan.get("files_scanned", 0),
            "findings": pre_scan.get("findings", 0) + post_scan.get("findings", 0),
            "files_with_findings": sorted(set(pre_scan.get("files_with_findings", []))
                                          | set(post_scan.get("files_with_findings", [])))}
        report["status"] = "invalid"
        ac.write_json(args.output, report)
        ac.scan_and_redact([args.output])
    print("THREE_ARM_ABBA " + str(args.output) + " status=" + report["status"]
          + " groups=" + ",".join(f"{group['matrix']}/{group['mode']}:{group['status']}"
                                  for group in report["groups"])
          + f" prompt_hash_equal={report['same_prompt_hash_by_pair']}", flush=True)
    return 0 if report["status"] == "valid" else 1


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, help="Required report JSON path (parent mode).")
    parser.add_argument("--mode", choices=list(MODES) + ["both"], default="both")
    parser.add_argument("--matrix", choices=list(MATRICES) + ["both"], default="both")
    parser.add_argument("--arms", default="R,P,D", help="Comma subset of R,P,D (order = odd-round order)")
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--projects", default=",".join(BENCH_PROJECTS))
    parser.add_argument("--cgroup-root", type=Path, default=None)
    parser.add_argument("--concurrency", type=int, choices=[1], default=1)
    parser.add_argument("--timeout", type=int, default=600, help="Per arm-run child timeout (seconds)")
    parser.add_argument("--strace", default="auto", help="auto | no | PATH to strace (Linux only)")
    parser.add_argument("--worker-mode-env", default=DEFAULT_WORKER_MODE_ENV)
    parser.add_argument("--inject-failure", default=None,
                        help="Arm whose child exits 70 after the gate (fault injection)")
    parser.add_argument("--_run-arm", dest="run_arm", help=argparse.SUPPRESS)
    parser.add_argument("--_round-child", dest="round_child", type=int, help=argparse.SUPPRESS)
    parser.add_argument("--_matrix-child", dest="matrix_child", help=argparse.SUPPRESS)
    parser.add_argument("--_mode-child", dest="mode_child", help=argparse.SUPPRESS)
    parser.add_argument("--_projects-child", dest="projects_child", help=argparse.SUPPRESS)
    parser.add_argument("--_record-child", dest="record_child", help=argparse.SUPPRESS)
    parser.add_argument("--_worker-mode", dest="worker_mode", help=argparse.SUPPRESS)
    parser.add_argument("--_worker-mode-env", dest="worker_mode_env", help=argparse.SUPPRESS)
    parser.add_argument("--_inject-failure", dest="inject_failure_child", action="store_true",
                        help=argparse.SUPPRESS)
    return parser


def main():
    parser = build_parser()
    args = parser.parse_args()

    if args.run_arm:  # child mode: usage was validated by the parent
        return run_arm_child(args)

    if not args.output:
        parser.error("--output is required")
    arms = []
    for name in args.arms.split(","):
        name = name.strip()
        if not name:
            continue
        if name not in ARMS:
            parser.error(f"unknown arm '{name}' (choose from {','.join(ARMS)})")
        if name not in arms:
            arms.append(name)
    if not arms:
        parser.error("--arms must name at least one of R,P,D")
    if not 1 <= args.rounds <= 10:
        parser.error("rounds must be 1..10")
    if args.timeout < 1:
        parser.error("timeout must be >= 1")
    projects = []
    for name in args.projects.split(","):
        name = name.strip()
        if not name:
            continue
        if name not in BENCH_PROJECTS:
            parser.error(f"unknown project '{name}' (choose from {','.join(BENCH_PROJECTS)})")
        if name not in projects:
            projects.append(name)
    if not projects:
        parser.error("--projects must name at least one benchmark project")
    if args.inject_failure is not None:
        if args.inject_failure not in ARMS:
            parser.error("--inject-failure must be one of R,P,D")
        if args.inject_failure not in arms:
            parser.error("--inject-failure arm must be in --arms")
    try:
        ac.scrubbed_env(extra={args.worker_mode_env: "probe"})
    except ValueError:
        parser.error("--worker-mode-env must not look like a credential variable")
    args.arms = arms
    args.projects = projects
    args.matrices = list(MATRICES) if args.matrix == "both" else [args.matrix]
    args.modes = list(MODES) if args.mode == "both" else [args.mode]

    report = _report_skeleton(args)
    if "cgroup_v2" in args.modes:
        root = args.cgroup_root or os.environ.get("AIOS_TEST_CGROUP_ROOT")
        if not root:
            return _precondition(args, report, "CGROUP_MODE_WITHOUT_ROOT",
                                 "mode cgroup_v2 requested but neither --cgroup-root nor "
                                 "AIOS_TEST_CGROUP_ROOT was provided")
        args.cgroup_root = Path(root)
        ok, detail, controllers = _validate_cgroup_root(args.cgroup_root)
        report["cgroup_root"] = {"path": str(args.cgroup_root), "controllers": controllers}
        if not ok:
            return _precondition(args, report, "CGROUP_ROOT_INVALID", detail)
    strace_path, strace_detail = _resolve_strace(args.strace)
    if strace_detail is not None:
        return _precondition(args, report, "STRACE_UNAVAILABLE", strace_detail)
    env_backend = os.environ.get("AIOS_BACKEND")
    if env_backend not in (None, "rust", "python"):
        return _precondition(args, report, "BAD_BACKEND_VALUE",
                             f"caller environment AIOS_BACKEND={env_backend!r} would break every arm child")

    scrubbed, _removed = ac.scrubbed_env()
    run_benchmark(args, scrubbed, report, strace_path)
    return _finalize(args, report)


if __name__ == "__main__":
    raise SystemExit(main())
