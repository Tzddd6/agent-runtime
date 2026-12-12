#!/usr/bin/env python3
"""M3 development-diagnostic: Python cold-start CPU components (never a gate).

Production command literals are extracted from frozen sources. C8/C9 execute
only a caller-supplied sealed order ZIP, and their children have a fail-closed
Linux seccomp network filter. The standalone script never contacts a network.
"""

import argparse
import ast
import ctypes
import errno
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import platform
import re
import resource
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
import traceback
import zipfile


CLASSIFICATION = "development-diagnostic"
REPORT_VERSION = 2
CASE_IDS = tuple(["C%d" % n for n in range(1, 12)] +
                 ["C12_zip", "C12_judge", "C13", "C14_public", "C14_hidden"])
ZIP_CASES = {"C8", "C9", "C13"}
EXACT_COMMAND_CASES = {"C1", "C2", "C3", "C4", "C5", "C6", "C7", "C8",
                       "C14_public", "C14_hidden"}
FORK_COUNT = 50
UNIT = "ms_cpu"
# R4 approved judge template preload set (plan.md R4), pinned by tests.
JUDGE_PRELOAD = ("import time, json, sys, pathlib, resource, io, unittest, difflib, "
                 "tempfile, os, signal, subprocess\n"
                 "from aios.tool import engineering\n")


def percentile(values, percent):
    """Linear-interpolated percentile (inclusive, type 7); empty => None."""
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return float(ordered[0])
    position = (len(ordered) - 1) * percent / 100.0
    lower = int(math.floor(position))
    upper = int(math.ceil(position))
    fraction = position - lower
    return float(ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction)


def aggregate(samples):
    """Keep failures visible; summarize only successful CPU observations."""
    successes = [s["cpu_ms"] for s in samples
                 if s.get("error") is None and s.get("cpu_ms") is not None]
    failures = [s for s in samples if s.get("error") is not None]
    result = {
        "attempts": len(samples), "successful_rounds": len(successes),
        "failed_rounds": len(failures), "failures": failures,
        "median": statistics.median(successes) if successes else None,
        "mean": statistics.fmean(successes) if successes else None,
        "p95": percentile(successes, 95), "p99": percentile(successes, 99),
        "min": min(successes) if successes else None,
        "max": max(successes) if successes else None,
        "stdev": statistics.stdev(successes) if len(successes) > 1 else None,
        "raw_samples": samples,
    }
    if failures:
        result["error"] = "%d/%d rounds failed; failed samples retained" % (
            len(failures), len(samples))
    elif not successes:
        result["error"] = "no successful CPU observations"
    else:
        result["error"] = None
    return result


def median_ms(case):
    value = case.get("median")
    return None if value is None else float(value)


def stage_median_ms(case):
    """Marginal stage median: C9 call, C12 SELF system, C10/C11/C13 stage."""
    values = []
    for sample in case.get("raw_samples", []):
        if sample.get("error") is not None:
            continue
        final = sample.get("final")
        if isinstance(final, dict):
            # Approved C12 formula input is system CPU, never parent total.
            final = final.get("parent_system_ms")
        if isinstance(final, (int, float)):
            values.append(final if case.get("id", "").startswith("C12") else final * 1000.0)
    return statistics.median(values) if values else None


def compute_formulas(cases, m2=None, fork_increment_us=None, m2_error=None):
    """Return plan formulas; unavailable/failed operands propagate as None."""
    errors = []

    def value(case_id):
        case = cases[case_id]
        if case.get("error") is not None:
            errors.append("%s: %s" % (case_id, case["error"]))
            return None
        return median_ms(case)

    c = {key: value(key) for key in CASE_IDS}
    for key in ("C9", "C10", "C11", "C12_zip", "C12_judge", "C13"):
        stage_value = stage_median_ms(cases[key]) if cases[key].get("error") is None else None
        c[key] = stage_value
        if stage_value is None:
            errors.append("%s: marginal stage CPU unavailable" % key)
    zip_fork = None if c["C12_zip"] is None else c["C12_zip"] / FORK_COUNT
    judge_fork = None if c["C12_judge"] is None else c["C12_judge"] / FORK_COUNT
    increment = ((judge_fork * 1000.0 if judge_fork is not None else None)
                 if fork_increment_us is None else float(fork_increment_us))
    fork_source = ("C12_judge SELF system delta/50" if fork_increment_us is None
                   else "CLI --fork-increment-us")

    def safe(expression, operands):
        return None if any(item is None for item in operands) else expression(*operands)

    g1 = safe(lambda a, b, f: a - b - 2 * f, (c["C8"], c["C9"], zip_fork))
    g3 = safe(lambda a, b, d, f: a + b - d - f,
              (c["C5"], c["C6"], c["C2"], judge_fork))
    g3_after_r1 = safe(lambda a, b: a + b, (g3, c["C10"]))
    external = safe(lambda a, b, d: a + b + d,
                    (c["C13"], c["C14_public"], c["C14_hidden"]))
    g2 = None
    if m2_error:
        errors.append(m2_error)
    elif m2 is None:
        errors.append("M2 JSON not supplied")
    else:
        try:
            supervisor = m2["supervisor_boot_us"]
            forks = m2["fork_parent_us"]
            if not isinstance(forks, list) or not forks:
                raise ValueError("fork_parent_us must be a non-empty list")
            if not all(isinstance(x, (int, float)) and not isinstance(x, bool)
                       and math.isfinite(x) and x >= 0 for x in [supervisor] + forks):
                raise ValueError("M2 values must be finite non-negative numbers")
            g2 = safe(lambda boot, total, x, f: boot + total - x * 1000.0 - f,
                      (supervisor, sum(forks), c["C10"], increment))
        except (KeyError, TypeError, ValueError) as exc:
            errors.append("invalid M2 input: %s" % exc)
    return {
        "unit": UNIT, "formula_inputs": c, "fork_increment_us": increment,
        "fork_increment_source": fork_source,
        "G1_zip_net": g1, "G2_p2_net": g2, "G3_judge_net": g3,
        "G3_after_R1": g3_after_r1, "P6_upper_bound": c["C11"],
        "external_judge_total": external, "unavailable_errors": errors,
        "note": ("C9 is verification-body marginal CPU. C12 formula input is the "
                 "50-fork parent SELF system delta divided by 50. "
                 "G2 = supervisor_boot_us + sum(fork_parent_us) - C10 - fork increment. "
                 "No construction gate is evaluated."),
    }


def normalize_m2(data):
    """Normalize flat stats, suites, evaluator_timing.suites, production wrappers."""
    if not isinstance(data, dict):
        raise ValueError("M2 JSON must be an object")
    queue = [data]
    seen = set()
    while queue:
        node = queue.pop(0)
        if id(node) in seen:
            continue
        seen.add(id(node))
        if "supervisor_boot_us" in node:
            fork_key = "fork_parent_us" if "fork_parent_us" in node else "fork_call_parent_us"
            if fork_key not in node:
                raise ValueError("M2 supervisor_boot_us has no fork parent timing")
            forks = node[fork_key]
            if isinstance(forks, dict):
                forks = list(forks.values())
            elif isinstance(forks, (int, float)) and not isinstance(forks, bool):
                forks = [forks]
            if not isinstance(forks, list) or not forks:
                raise ValueError("%s must be a non-empty list" % fork_key)
            supervisor = node["supervisor_boot_us"]
            if not all(isinstance(x, (int, float)) and not isinstance(x, bool)
                       and math.isfinite(x) and x >= 0 for x in [supervisor] + forks):
                raise ValueError("M2 values must be finite non-negative numbers")
            return {"supervisor_boot_us": supervisor, "fork_parent_us": forks,
                    "fork_field": fork_key, "suite_us": node.get("suite_us")}
        for value in node.values():
            if isinstance(value, dict):
                queue.append(value)
            elif isinstance(value, list):
                queue.extend(item for item in value if isinstance(item, dict))
    raise ValueError("no supervisor_boot_us/fork_parent_us (or fork_call_parent_us) found")


def load_m2(path):
    if path is None:
        return None
    with Path(path).open(encoding="utf-8") as stream:
        return normalize_m2(json.load(stream))


def validate_output_root(raw):
    root = Path(raw).expanduser().resolve()
    if "formal" in root.parts:
        raise ValueError("diagnostic root must not be under formal/")
    if root.exists() and not root.is_dir():
        raise ValueError("diagnostic root is not a directory: %s" % root)
    return root


def create_output_dir(root, label):
    root = validate_output_root(root)
    if not re.fullmatch(r"[A-Za-z0-9_-]+", label):
        raise ValueError("invalid label")
    root.mkdir(parents=True, exist_ok=True)
    validate_output_root(root)
    return Path(tempfile.mkdtemp(prefix="py-coldstart-%s-" % label, dir=root))


def source_sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def interpreter_identity(executable):
    path = shutil.which(executable) if not os.path.isabs(executable) else executable
    if path is None:
        return {"executable": executable, "error": "interpreter not found"}
    version = subprocess.run([path, "--version"], capture_output=True, text=True,
                             timeout=10, check=False)
    return {
        "executable": str(Path(path).resolve()),
        "sha256": hashlib.sha256(Path(path).read_bytes()).hexdigest(),
        "version": (version.stdout + version.stderr).strip(),
        "version_exit_code": version.returncode,
        "harness_python_version": sys.version, "platform": platform.platform(),
        "system": platform.system(), "release": platform.release(),
        "machine": platform.machine(), "libc": " ".join(platform.libc_ver()),
        "pid": os.getpid(),
    }


def source_commit(root):
    try:
        result = subprocess.run(["git", "-C", str(root), "rev-parse", "HEAD"],
                                capture_output=True, text=True, timeout=5, check=False)
        return result.stdout.strip() if result.returncode == 0 else None
    except (OSError, subprocess.SubprocessError):
        return None


def validate_order_zip(path, sealed_root, expected_sha=None):
    """Only accept a real file below <sealed-root>/orders-*; never evidence/."""
    path = Path(path).expanduser().resolve()
    root = Path(sealed_root).expanduser().resolve()
    try:
        relative = path.relative_to(root)
    except ValueError as exc:
        raise ValueError("order ZIP must be under sealed root %s" % root) from exc
    if len(relative.parts) < 2 or not relative.parts[0].startswith("orders-"):
        raise ValueError("order ZIP must be under <sealed-root>/orders-*")
    if not path.is_file():
        raise ValueError("order ZIP does not exist: %s" % path)
    digest = source_sha(path)
    if expected_sha and digest != expected_sha.lower():
        raise ValueError("order ZIP SHA-256 mismatch")
    return path, digest


def extract_production(root):
    """Extract trusted production literals without importing runtime code."""
    zip_rs = root / "rust/crates/aios-worker/src/project_zip.rs"
    executor = root / "rust/crates/aios-worker/src/executor.rs"
    engineering = root / "aios/tool/engineering.py"
    judge = root / "benchmarks_v2/nn/order_judge.py"
    zip_text = zip_rs.read_text(encoding="utf-8")
    match = re.search(r'const PYTHON_VERIFY: &str = r#"\n(.*?)\n"#;', zip_text, re.S)
    if not match:
        raise ValueError("cannot extract PYTHON_VERIFY from %s" % zip_rs)
    verify = match.group(1) + "\n"
    # C7/C12_zip preload is exactly the verifier's import block.
    preload_zip = verify.split("\norig_cwd =", 1)[0]
    tree = ast.parse(engineering.read_bytes(), filename=str(engineering))
    literals = {}
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id in {"_UNITTEST_RUNNER", "_PAIRED_JUDGE"}:
                    literals[target.id] = ast.literal_eval(node.value)
    if "_UNITTEST_RUNNER" not in literals:
        raise ValueError("cannot extract _UNITTEST_RUNNER")
    engineering_text = engineering.read_text(encoding="utf-8")
    if "_PAIRED_JUDGE" in literals:
        # Legacy labels: preserve the approved supervisor/preload semantics.
        preload_schema = "legacy-paired-judge"
        paired_import = literals["_PAIRED_JUDGE"].strip().splitlines()[0]
        judge_preload = JUDGE_PRELOAD
        preload_source = "engineering.py::_PAIRED_JUDGE + approved R4 template set"
    else:
        # R1 removed the supervisor literal. Its evaluator's actual trusted
        # pre-imports are the executable top-level import statements. Imports
        # under TYPE_CHECKING are not executed and are deliberately excluded.
        imports = []
        for node in tree.body:
            if isinstance(node, (ast.Import, ast.ImportFrom)):
                if isinstance(node, ast.ImportFrom) and node.module == "__future__":
                    continue
                segment = ast.get_source_segment(engineering_text, node)
                if segment:
                    imports.append(segment)
        if not imports:
            raise ValueError("cannot extract R1 engineering top-level imports")
        preload_schema = "r1-top-level-imports"
        paired_import = "\n".join(imports) + "\n"
        judge_preload = paired_import
        preload_source = "engineering.py::executable-top-level-imports"
    executor_text = executor.read_text(encoding="utf-8")
    runner_match = re.search(
        r'pub const PYTHON_RUNNER_SOURCE: &str = r#"(.*?)"#;', executor_text, re.S)
    if not runner_match:
        raise ValueError("cannot extract PYTHON_RUNNER_SOURCE")
    bootstrap = runner_match.group(1).split("_bootstrap_end =", 1)[0] + "_bootstrap_end = time.monotonic_ns()\n"
    hashes = {"project_zip.rs": source_sha(zip_rs), "executor.rs": source_sha(executor),
              "engineering.py": source_sha(engineering), "order_judge.py": source_sha(judge)}
    return {"verify": verify, "preload_zip": preload_zip, "paired_import": paired_import,
            "judge_preload": judge_preload, "preload_schema": preload_schema,
            "preload_source": preload_source,
            "runner": literals["_UNITTEST_RUNNER"], "bootstrap": bootstrap,
            "judge": judge, "engineering": engineering, "hashes": hashes}


def load_order_judge(path):
    spec = importlib.util.spec_from_file_location("_m3_trusted_order_judge", path)
    if spec is None or spec.loader is None:
        raise ValueError("cannot load trusted order_judge")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def children_cpu_seconds():
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return usage.ru_utime + usage.ru_stime


def instrument(source, label, final_expression="_m3_elapsed"):
    """Instrument only cases requiring a marginal stage; never exact commands."""
    body = "\n".join("    " + line if line else line for line in source.splitlines())
    return ("import time as _m3_time, json as _m3_json, sys as _m3_sys\n"
            "_m3_start = _m3_time.process_time()\n"
            "try:\n" + body + "\nfinally:\n"
            "    _m3_elapsed = _m3_time.process_time() - _m3_start\n"
            "    _m3_sys.stderr.write('__M3_CPU__' + _m3_json.dumps("
            "{'stage': %r, 'self_cpu_ms': _m3_elapsed * 1000.0, "
            "'final': %s}) + '\\n')\n" % (label, final_expression))


def instrument_forks(preload, label):
    """Time only 50 fork/wait pairs using high-resolution RUSAGE_SELF system CPU."""
    return (preload + (
        "import time as _m3_time, resource as _m3_resource\n"
        "_m3_fork_start = _m3_time.process_time()\n"
        "_m3_usage_start = _m3_resource.getrusage(_m3_resource.RUSAGE_SELF)\n"
        "for _m3_i in range(%d):\n"
        "    _m3_pid = os.fork()\n"
        "    if _m3_pid == 0:\n"
        "        os._exit(0)\n"
        "    os.waitpid(_m3_pid, 0)\n"
        "_m3_usage_end = _m3_resource.getrusage(_m3_resource.RUSAGE_SELF)\n"
        "_m3_total_ms = (_m3_time.process_time() - _m3_fork_start) * 1000.0\n"
        "_m3_system_ms = (_m3_usage_end.ru_stime - _m3_usage_start.ru_stime) * 1000.0\n"
        "sys.stderr.write('__M3_CPU__{\"stage\": \"%s\", \"self_cpu_ms\": %%.6f, "
        "\"final\": {\"parent_total_ms\": %%.6f, \"parent_system_ms\": %%.6f}}\\n' "
        "%% (_m3_total_ms, _m3_total_ms, _m3_system_ms))\n"
    ) % (FORK_COUNT, label))


def case_command(interpreter, flags, source, args=()):
    return [interpreter] + list(flags) + ["-c", source] + list(args)


def fixed_env(root=None, backend=None):
    env = {"PATH": os.defpath, "LANG": "C.UTF-8", "PYTHONDONTWRITEBYTECODE": "1"}
    if backend is not None:
        env["AIOS_BACKEND"] = backend
    if root is not None:
        env["PYTHONPATH"] = str(root)
    if os.name == "nt" and os.environ.get("SystemRoot"):
        env["SystemRoot"] = os.environ["SystemRoot"]
    return env


def prepare_fixtures(work, production):
    """Create trusted fixtures only; ZIP-dependent cases are built separately."""
    work.mkdir(parents=True, exist_ok=True)
    module = load_order_judge(production["judge"])
    c3_dir = work / "c3-workspace"
    c3_tests = c3_dir / "tests"
    c3_tests.mkdir(parents=True, exist_ok=True)
    # Production run_check writes editable files at workspace root and the
    # immutable suite at workspace/tests/test_public.py.
    (c3_tests / "test_public.py").write_text(
        module.TRUSTED["tests/test_public.py"], encoding="utf-8")
    for name in ("pricing.py", "refunds.py", "shipping.py"):
        (c3_dir / name).write_text(module.RESPONSE[name], encoding="utf-8")
    for kind in ("public", "hidden"):
        c14_dir = work / ("c14-" + kind)
        c14_dir.mkdir(exist_ok=True)
        (c14_dir / "suite.py").write_text(module.TRUSTED["tests/test_%s.py" % kind],
                                          encoding="utf-8")
        for name in ("pricing.py", "refunds.py", "shipping.py"):
            (c14_dir / name).write_text(module.RESPONSE[name], encoding="utf-8")
    return module, c3_dir


def workflow_id_from_zip(path):
    with zipfile.ZipFile(path) as archive:
        return json.loads(archive.read("test_verification_log.json"))["workflow_id"]


def build_cases(interpreter, root, work, production, order_zip, c3_dir, workflow_id=None):
    module = load_order_judge(production["judge"])
    zip_flag = ["-I", "-S", "-B", "-X", "utf8"]
    judge_flag = ["-S", "-B", "-X", "utf8"]
    verify_body = production["verify"]
    verify_c9 = ("def _m3_verify_body():\n" +
                 "\n".join("    " + line if line else line
                           for line in verify_body.splitlines()) + "\n")
    # C9 pays cold start/imports in the parent metric, but its timer starts
    # immediately around the verification function call only.
    c9_source = (production["preload_zip"] + verify_c9 +
                 instrument("_m3_verify_body()\n", "C9"))
    c10 = instrument(
        "import json, sys, pathlib, ast, hashlib, typing, difflib\n"
        "_m3_unittest_start = _m3_time.process_time()\nimport unittest\n",
        "C10", "_m3_time.process_time() - _m3_unittest_start")
    c11 = instrument(
        "_m3_source = open('aios/tool/engineering.py', 'rb').read()\n"
        "compile(_m3_source, 'aios/tool/engineering.py', 'exec')\n", "C11")
    c14_command = ("import sys, unittest; sys.path.insert(0,'.'); "
                   "unittest.main(module='suite',verbosity=2)")
    cases = {
        "C1": {"command": case_command(interpreter, zip_flag, "pass"),
               "cwd": work, "env": fixed_env()},
        "C2": {"command": case_command(interpreter, judge_flag, "pass"),
               "cwd": root, "env": fixed_env()},
        "C3": {"command": case_command(interpreter, judge_flag, production["runner"],
                                       [str(c3_dir / "tests"), "test_public.py"]),
               "cwd": c3_dir, "env": fixed_env(c3_dir)},
        "C4": {"command": case_command(interpreter, judge_flag, production["paired_import"]),
               "cwd": root, "env": fixed_env(backend="python")},
        "C5": {"command": case_command(interpreter, judge_flag, production["bootstrap"]),
               "cwd": root, "env": fixed_env()},
        "C6": {"command": case_command(interpreter, judge_flag,
                                       "from aios.tool import engineering"),
               "cwd": root, "env": fixed_env(backend="python")},
        "C7": {"command": case_command(interpreter, zip_flag, production["preload_zip"]),
               "cwd": work, "env": fixed_env()},
        "C10": {"command": case_command(interpreter, judge_flag, c10),
                "cwd": root, "env": fixed_env()},
        "C11": {"command": case_command(interpreter, judge_flag, c11),
                "cwd": root, "env": fixed_env()},
        "C12_zip": {"command": case_command(interpreter, zip_flag,
                                            instrument_forks(production["preload_zip"], "C12_zip")),
                    "cwd": work, "env": fixed_env()},
        "C12_judge": {"command": case_command(interpreter, judge_flag,
                                              instrument_forks(production["judge_preload"],
                                                               "C12_judge")),
                      "cwd": root, "env": fixed_env(backend="python")},
    }
    for kind in ("public", "hidden"):
        cases["C14_" + kind] = {
            "command": case_command(interpreter, ["-I", "-S", "-B"], c14_command),
            "template_dir": work / ("c14-" + kind),
            "env": {"LANG": "C.UTF-8", "PATH": "/usr/bin:/bin"},
        }
    if order_zip is not None:
        zip_bytes = work / "order.zip"
        zip_bytes.write_bytes(Path(order_zip).read_bytes())
        cases["C8"] = {"command": case_command(interpreter, zip_flag, verify_body,
                                                [str(zip_bytes)]),
                       "cwd": work, "env": fixed_env(), "network_sensitive": True}
        cases["C9"] = {"command": case_command(interpreter, zip_flag, c9_source,
                                                [str(zip_bytes)]),
                       "cwd": work, "env": fixed_env(), "network_sensitive": True}
        cases["C13"] = {"command": case_command(interpreter, judge_flag, instrument(
            "import importlib.util as _m3_iu\n"
            "_m3_spec = _m3_iu.spec_from_file_location('_m3_order_judge', %r)\n"
            "_m3_mod = _m3_iu.module_from_spec(_m3_spec)\n"
            "_m3_spec.loader.exec_module(_m3_mod)\n"
            "_m3_raw = open(%r, 'rb').read()\n"
            "_m3_start = _m3_time.process_time()\n"
            "_m3_mod.unpack(_m3_raw, %r)\n" % (
                str(production["judge"]), str(zip_bytes), workflow_id), "C13")),
                        "cwd": root, "env": fixed_env()}
    return cases


class _SockFilter(ctypes.Structure):
    _fields_ = [("code", ctypes.c_ushort), ("jt", ctypes.c_ubyte),
                ("jf", ctypes.c_ubyte), ("k", ctypes.c_uint32)]


class _SockFprog(ctypes.Structure):
    _fields_ = [("len", ctypes.c_ushort), ("filter", ctypes.POINTER(_SockFilter))]


def seccomp_policy(machine):
    """Return (AUDIT_ARCH, denied syscalls) for an explicitly supported arch.

    Numbers are architecture-specific. io_uring is denied alongside socket
    APIs because it can submit network operations without socket().
    """
    policies = {
        "x86_64": (0xC000003E, (41, 42, 43, 44, 45, 46, 47, 49, 50, 53, 288,
                               425, 426, 427)),
        "amd64": (0xC000003E, (41, 42, 43, 44, 45, 46, 47, 49, 50, 53, 288,
                              425, 426, 427)),
        "aarch64": (0xC00000B7, (198, 199, 200, 201, 202, 203, 204, 205, 206,
                                207, 242, 425, 426, 427)),
        "arm64": (0xC00000B7, (198, 199, 200, 201, 202, 203, 204, 205, 206,
                              207, 242, 425, 426, 427)),
    }
    try:
        return policies[machine.lower()]
    except KeyError as exc:
        raise ValueError("unsupported seccomp architecture: %s" % machine) from exc


def install_network_seccomp():
    """Fail closed: deny network and io_uring in the child before exec.

    close_fds=True prevents inherited network descriptors. Unsupported
    architectures fail the round; they are never treated as isolated.
    """
    if sys.platform != "linux":
        raise OSError("network isolation requires Linux seccomp")
    arch, denied = seccomp_policy(platform.machine())
    instructions = [
        _SockFilter(0x20, 0, 0, 4),                  # LD W ABS arch
        _SockFilter(0x15, 1, 0, arch),               # JEQ expected arch
        _SockFilter(0x06, 0, 0, 0x80000000),         # RET KILL_PROCESS
    ]
    for number in denied:
        instructions.extend([
            _SockFilter(0x20, 0, 0, 0),              # LD W ABS nr
            _SockFilter(0x15, 0, 1, number),         # JEQ nr -> deny
            _SockFilter(0x06, 0, 0, 0x00050000 | errno.EPERM),
        ])
    instructions.append(_SockFilter(0x06, 0, 0, 0x7FFF0000))  # RET ALLOW
    array = (_SockFilter * len(instructions))(*instructions)
    program = _SockFprog(len(instructions), array)
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(38, 1, 0, 0, 0) != 0:             # PR_SET_NO_NEW_PRIVS
        raise OSError(ctypes.get_errno(), "PR_SET_NO_NEW_PRIVS failed")
    if libc.prctl(22, 2, ctypes.byref(program), 0, 0) != 0:  # PR_SET_SECCOMP
        raise OSError(ctypes.get_errno(), "PR_SET_SECCOMP failed")


def _text(value):
    if value is None:
        return ""
    return value.decode("utf-8", errors="replace") if isinstance(value, bytes) else value


def run_case(case_id, case, rounds, timeout):
    samples = []
    for index in range(rounds):
        sample = {"round": index + 1, "cpu_ms": None, "self_cpu_ms": None,
                  "stage": None, "final": None, "returncode": None,
                  "wall_ms": None, "stdout": "", "stderr": "",
                  "timed_out": False, "error": None}
        cwd = case.get("cwd", case.get("template_dir"))
        temporary = None
        before = None
        started = None
        try:
            if "template_dir" in case:
                temporary = tempfile.TemporaryDirectory(prefix="nn-order-")
                cwd = Path(temporary.name)
                for name in ("suite.py", "pricing.py", "refunds.py", "shipping.py"):
                    shutil.copyfile(case["template_dir"] / name, cwd / name)
            before = children_cpu_seconds()
            started = time.monotonic()
            completed = subprocess.run(
                case["command"], cwd=str(cwd), env=case["env"],
                stdin=subprocess.DEVNULL, capture_output=True, text=True,
                encoding="utf-8", errors="replace", timeout=timeout, check=False,
                preexec_fn=install_network_seccomp if case.get("network_sensitive") else None)
            sample.update({"returncode": completed.returncode,
                           "stdout": completed.stdout, "stderr": completed.stderr})
            telemetry = [line for line in completed.stderr.splitlines()
                         if line.startswith("__M3_CPU__")]
            if len(telemetry) != 1:
                if case_id in EXACT_COMMAND_CASES:
                    sample["stage"] = "exact production command (not instrumented)"
                else:
                    raise ValueError("expected one CPU telemetry line, got %d" % len(telemetry))
            else:
                stage = json.loads(telemetry[0].split("__M3_CPU__", 1)[1])
                sample["self_cpu_ms"] = stage["self_cpu_ms"]
                sample["stage"] = stage["stage"]
                sample["final"] = stage["final"]
            if completed.returncode != 0:
                raise ValueError("child exited %d" % completed.returncode)
        except subprocess.TimeoutExpired as exc:
            sample.update({"timed_out": True, "stdout": _text(exc.stdout),
                           "stderr": _text(exc.stderr),
                           "error": "TimeoutExpired: child exceeded %s seconds" % timeout})
        except (OSError, subprocess.SubprocessError, ValueError, json.JSONDecodeError) as exc:
            sample["error"] = "%s: %s" % (type(exc).__name__, exc)
        finally:
            if before is not None:
                after = children_cpu_seconds()
                sample["cpu_ms"] = max(0.0, (after - before) * 1000.0)
            if started is not None:
                sample["wall_ms"] = (time.monotonic() - started) * 1000.0
            if temporary is not None:
                temporary.cleanup()
        samples.append(sample)
    result = aggregate(samples)
    result["id"] = case_id
    result["marginal_stage_median_ms"] = stage_median_ms(result)
    system_values = [s["final"]["parent_system_ms"] for s in samples
                     if s.get("error") is None and isinstance(s.get("final"), dict)]
    result["parent_system_median_ms"] = (statistics.median(system_values)
                                         if system_values else None)
    result.update({"unit": UNIT, "command": case["command"],
                   "cwd": str(case.get("cwd", "<fresh per-round nn-order-* directory>")),
                   "environment": case["env"],
                   "command_sha256": hashlib.sha256(
                       json.dumps(case["command"], ensure_ascii=False).encode("utf-8")
                   ).hexdigest(),
                   "source_sha256": hashlib.sha256(
                       case["command"][case["command"].index("-c") + 1].encode("utf-8")
                   ).hexdigest() if "-c" in case["command"] else None,
                   "timeout_seconds": timeout,
                   "network_isolation": ("child seccomp denies network syscalls"
                                         if case.get("network_sensitive") else "not required")})
    return result


def positive_int(text):
    try:
        value = int(text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if value < 1:
        raise argparse.ArgumentTypeError("must be >= 1")
    return value


def finite_float(text):
    try:
        value = float(text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be a number") from exc
    if not math.isfinite(value) or value < 0:
        raise argparse.ArgumentTypeError("must be finite and >= 0")
    return value


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description="M3 Python cold-start CPU diagnostic (%s; no gate verdict)." % CLASSIFICATION)
    parser.add_argument("--root", type=Path, required=True,
                        help="frozen source root (for production literals and cwd)")
    parser.add_argument("--out-root", type=Path, required=True,
                        help="diagnostic root; a fresh child directory is created")
    parser.add_argument("--python", default=sys.executable,
                        help="interpreter used by every child (default: this interpreter)")
    parser.add_argument("--rounds", type=positive_int, default=30,
                        help="rounds per case, >=1 (default: 30)")
    parser.add_argument("--order-zip", type=Path,
                        help="optional sealed ZIP under <sealed-root>/orders-* for C8/C9/C13")
    parser.add_argument("--sealed-root", type=Path,
                        help="sealed evidence root (default: SOURCE_ROOT/formal)")
    parser.add_argument("--order-zip-sha256",
                        help="optional expected ZIP SHA-256 whitelist")
    parser.add_argument("--m2-json", type=Path,
                        help="optional M2 JSON; supports performance.verify_evaluator.suites")
    parser.add_argument("--fork-increment-us", type=finite_float,
                        help="override C12_judge per-fork system increment for G2 only")
    parser.add_argument("--timeout", type=finite_float, default=60.0,
                        help="per-child timeout in seconds (default: 60)")
    parser.add_argument("--label", default="m3", help="output directory label")
    args = parser.parse_args(argv)
    if args.timeout <= 0:
        parser.error("--timeout must be > 0")
    return args


def main(argv=None):
    args = parse_args(argv)
    try:
        root = args.root.expanduser().resolve()
        if not root.is_dir():
            raise ValueError("source root does not exist: %s" % root)
        output = create_output_dir(args.out_root, args.label)
        identity = interpreter_identity(args.python)
        production = extract_production(root)
        # M2 errors are diagnostic-only and must never discard measurements.
        m2 = None
        m2_error = None
        if args.m2_json is not None:
            try:
                m2 = load_m2(args.m2_json)
            except (OSError, ValueError, json.JSONDecodeError) as exc:
                m2_error = "%s: %s" % (type(exc).__name__, exc)
        order_zip = None
        zip_sha = None
        zip_error = None
        workflow_id = None
        if args.order_zip is not None:
            try:
                order_zip, zip_sha = validate_order_zip(
                    args.order_zip, args.sealed_root or root / "formal", args.order_zip_sha256)
                workflow_id = workflow_id_from_zip(order_zip)
            except (OSError, ValueError, KeyError, zipfile.BadZipFile, json.JSONDecodeError) as exc:
                zip_error = "%s: %s" % (type(exc).__name__, exc)
        report = {
            "classification": CLASSIFICATION, "schema_version": REPORT_VERSION,
            "generated_unix": time.time(), "unit": UNIT, "rounds_requested": args.rounds,
            "source_root": str(root), "source_commit": source_commit(root),
            "diagnostic_script_sha256": source_sha(__file__), "label": args.label,
            "argv": list(sys.argv[1:] if argv is None else argv),
            "interpreter": identity, "production_sources_sha256": production["hashes"],
            "preload_schema": production["preload_schema"],
            "preload_source": production["preload_source"],
            "judge_preload": production["judge_preload"],
            "order_zip": str(order_zip) if order_zip else None,
            "order_zip_sha256": zip_sha, "order_zip_error": zip_error,
            "workflow_id": workflow_id, "m2_input": m2, "m2_error": m2_error,
            "cases": {}, "formulas": {},
            "note": ("CPU diagnostic only; no pass/fail gate. C3/C13/C14 use trusted "
                     "harness fixtures; C8/C9 execute the approved verifier on an "
                     "explicit sealed ZIP with child seccomp network denial. "
                     "Failed rounds remain in raw_samples and invalidate formulas."),
            "metric_notes": {
                "primary": "RUSAGE_CHILDREN user+system delta around each child (ms).",
                "exact_commands": "C1-C8/C14 are uninstrumented; self-stage is null by design.",
                "C9": "Timer wraps only _m3_verify_body(); parent total remains an auxiliary metric.",
                "C10_C11_C13": "Formula input is child process_time marginal stage.",
                "C12": "50 forks; formula input is parent RUSAGE_SELF ru_stime delta / 50.",
                "network": "C8/C9 children deny network syscalls via seccomp; integration also uses PrivateNetwork=yes.",
            },
        }
        cases = {}
        try:
            module, c3_dir = prepare_fixtures(output / "fixtures", production)
            del module
            cases = build_cases(args.python, root, output / "fixtures", production,
                                order_zip, c3_dir, workflow_id)
        except Exception as exc:
            report["setup_error"] = "%s: %s" % (type(exc).__name__, exc)
            report["setup_traceback"] = traceback.format_exc()
        for case_id in CASE_IDS:
            if case_id not in cases:
                report["cases"][case_id] = {
                    "id": case_id, "unit": UNIT, "attempts": 0, "successful_rounds": 0,
                    "failed_rounds": 0, "median": None, "p95": None, "p99": None,
                    "marginal_stage_median_ms": None, "raw_samples": [],
                    "error": report.get("setup_error", zip_error or
                                        "sealed order ZIP not supplied; C8/C9/C13 unavailable")}
            else:
                report["cases"][case_id] = run_case(
                    case_id, cases[case_id], args.rounds, args.timeout)
        report["formulas"] = compute_formulas(
            report["cases"], m2, args.fork_increment_us, m2_error)
        destination = output / "results.json"
        temporary = output / "results.json.tmp"
        temporary.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n",
                             encoding="utf-8")
        temporary.replace(destination)
        print(CLASSIFICATION)
        print("results: %s" % destination)
        print("%-12s %12s %12s %12s %14s %10s" % (
            "case", "median_ms", "p95_ms", "p99_ms", "marginal_ms", "failed"))
        for case_id in CASE_IDS:
            case = report["cases"][case_id]
            print("%-12s %12s %12s %12s %14s %10d" % (
                case_id, fmt(case.get("median")), fmt(case.get("p95")),
                fmt(case.get("p99")), fmt(case.get("marginal_stage_median_ms")),
                case["failed_rounds"]))
        for key in ("G1_zip_net", "G2_p2_net", "G3_judge_net", "G3_after_R1",
                    "P6_upper_bound", "external_judge_total"):
            print("%s = %s ms" % (key, fmt(report["formulas"][key])))
        if zip_error:
            print("ZIP-dependent cases unavailable: %s" % zip_error)
        if m2_error:
            print("M2 invalid; measurements retained, G2=None: %s" % m2_error)
        return 1 if report.get("setup_error") or any(
            c["failed_rounds"] or c["attempts"] == 0 for c in report["cases"].values()) else 0
    except (OSError, ValueError) as exc:
        print("error: %s" % exc, file=sys.stderr)
        return 64


def fmt(value):
    return "None" if value is None else "%.3f" % value


if __name__ == "__main__":
    raise SystemExit(main())
