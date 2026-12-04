"""Shared helpers for the Phase 6 offline acceptance tools (three-arm ABBA, Linux hardening, tree verification).

Credential hygiene applies to every helper: child environments drop credential-looking variables
and log scans report only a redacted shape, never a value. Stdlib only; never writes into the source tree.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

# Variable names that may carry a provider key or session secret into a child process.
CREDENTIAL_ENV = re.compile(
    r"(?i)(api[_-]?key|access[_-]?key|secret|passw(?:or)?d|credential|private[_-]?key"
    r"|authorization|(?:^|_)token(?:$|_))"
)
SECRET_SHAPES = (
    ("api_key", re.compile(r"sk-[A-Za-z0-9_-]{20,}")),
    ("private_key", re.compile(r"-----BEGIN (?:RSA |OPENSSH |EC )?PRIVATE KEY-----")),
)

BACKEND_PROBE = (
    "import json, aios.backend as b; "
    "print(json.dumps({'selected_backend': b.selected_backend, "
    "'extension_file': getattr(b.native_extension, '__file__', None)}))"
)


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def sha256_file(path, chunk_size: int = 1 << 20) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(chunk_size), b""):
            digest.update(chunk)
    return digest.hexdigest()


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def write_json(path, obj) -> Path:
    """Write UTF-8 JSON atomically (indent 2, trailing newline)."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)
    return path


def read_json(path):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ValueError(f"cannot read JSON evidence {path}: {exc}") from exc


def scrubbed_env(base=None, extra=None):
    """Return ``(env, removed_names)``: ``base`` (default ``os.environ``) without credential-looking variables.

    ``extra`` is overlaid afterwards; a credential-looking name in ``extra`` is a usage error.
    Values of removed variables are never returned, logged or stored.
    """
    removed = []
    env = {}
    for key, value in (os.environ if base is None else base).items():
        if CREDENTIAL_ENV.search(key):
            removed.append(key)
        else:
            env[key] = value
    for key, value in (extra or {}).items():
        if CREDENTIAL_ENV.search(key):
            raise ValueError(f"refusing to pass credential-looking variable to a child: {key}")
        env[key] = value
    return env, sorted(removed)


def _redact(text: str):
    findings = []
    for kind, pattern in SECRET_SHAPES:
        for match in pattern.finditer(text):
            findings.append({"kind": kind, "line": text.count("\n", 0, match.start()) + 1, "shape": f"{kind} (len={len(match.group(0))})"})
        text = pattern.sub(f"<REDACTED {kind}>", text)
    return text, findings


def credential_findings(text: str) -> list:
    """Redacted findings for anything shaped like a live credential. Never returns the value."""
    return sorted(_redact(text)[1], key=lambda item: (item["line"], item["kind"]))


def redact_in_place(path) -> list:
    """Overwrite ``path`` with secrets replaced by placeholders; returns the findings (shapes only)."""
    text = Path(path).read_bytes().decode("utf-8", errors="replace")
    cleaned, findings = _redact(text)
    if findings:
        Path(path).write_bytes(cleaned.encode("utf-8"))
    return findings


def scan_and_redact(paths) -> dict:
    """Scan every existing file in ``paths``; redact in place and summarise. Used before a report is finalised."""
    scanned = 0
    total = 0
    flagged = []
    for path in paths:
        path = Path(path)
        if not path.is_file():
            continue
        scanned += 1
        findings = redact_in_place(path)
        if findings:
            total += len(findings)
            flagged.append(str(path))
    return {"files_scanned": scanned, "findings": total, "files_with_findings": flagged}


def git_binding(cwd) -> dict:
    """Exact commit binding of the tree at ``cwd``. ``git_dirty`` is None when git could not answer.

    An orchestrator that already resolved the binding of a tree which is not itself a git checkout (e.g. a
    verified delivery copy) passes it down through ``AIOS_GIT_COMMIT`` / ``AIOS_GIT_BRANCH`` /
    ``AIOS_GIT_DIRTY`` / ``AIOS_GIT_BINDING_SOURCE``; the report records ``git_binding_source: "caller"``.
    """
    passed = os.environ.get("AIOS_GIT_COMMIT", "")
    if re.fullmatch(r"[0-9a-f]{40}", passed):
        return {"git_commit": passed, "git_branch": os.environ.get("AIOS_GIT_BRANCH") or None,
                "git_dirty": os.environ.get("AIOS_GIT_DIRTY", "").lower() == "true",
                "git_binding_source": "caller", "git_error": None}
    binding = {"git_commit": None, "git_branch": None, "git_dirty": None, "git_binding_source": "git",
               "git_error": None}

    def _git(*args):
        return subprocess.run(
            ["git", "-C", str(cwd), *args], capture_output=True, text=True,
            encoding="utf-8", errors="replace", timeout=60,
        )

    try:
        head = _git("rev-parse", "HEAD")
        if head.returncode != 0:
            raise RuntimeError((head.stderr or "git rev-parse HEAD failed").strip()[:300])
        binding["git_commit"] = head.stdout.strip()
        branch = _git("rev-parse", "--abbrev-ref", "HEAD")
        binding["git_branch"] = branch.stdout.strip() if branch.returncode == 0 else None
        status = _git("status", "--porcelain", "--untracked-files=normal")
        if status.returncode != 0:
            raise RuntimeError((status.stderr or "git status failed").strip()[:300])
        binding["git_dirty"] = bool(status.stdout.strip())
    except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
        binding["git_error"] = str(exc)[:300]
    return binding


def resolve_backend(env, project_root=None, python_exe=None, timeout: int = 120) -> dict:
    """Ask a fresh interpreter which backend ``aios.backend`` really selects under ``env``.

    Returns ``{"requested_backend", "selected_backend", "extension_file", "error"}``; the error is the
    one-line import failure when the requested backend is unavailable (e.g. no ``_aios_native``).
    """
    root = Path(project_root or PROJECT_ROOT)
    argv = [str(python_exe or sys.executable), "-B", "-c", BACKEND_PROBE]
    try:
        proc = subprocess.run(argv, cwd=str(root), env=env, capture_output=True, text=True,
                              encoding="utf-8", errors="replace", timeout=timeout)
    except (OSError, subprocess.SubprocessError) as exc:
        return {"requested_backend": env.get("AIOS_BACKEND"), "selected_backend": None,
                "extension_file": None, "error": f"{type(exc).__name__}: {exc}"[:300]}
    result = {"requested_backend": env.get("AIOS_BACKEND"), "selected_backend": None,
              "extension_file": None, "error": None}
    if proc.returncode == 0:
        try:
            payload = json.loads(proc.stdout.strip().splitlines()[-1])
            result["selected_backend"] = payload.get("selected_backend")
            result["extension_file"] = payload.get("extension_file")
            return result
        except (IndexError, ValueError):
            pass
    tail = [line for line in (proc.stderr or proc.stdout).strip().splitlines() if line.strip()]
    result["error"] = (tail[-1] if tail else f"probe exited {proc.returncode}")[:300]
    return result


_RAN = re.compile(r"^Ran (\d+) tests? in ([0-9.]+)s")
_VERDICT = re.compile(r"^(\S+) \((.+)\) \.\.\. (ok|FAIL|ERROR|skipped|expected failure|unexpected success)\b")
_VERDICT_KEYS = ("ok", "FAIL", "ERROR", "skipped", "expected failure", "unexpected success")


def parse_unittest_summary(text: str) -> dict:
    """Parse ``python -m unittest -v`` output.

    Counts come from the ``OK``/``FAILED (...)`` line; ``verdict_lines`` counts the per-test ``... ok``
    lines and can undercount when logs interleave. ``status`` is ``OK``, ``FAILED``, ``NO_TESTS_RAN`` or None.
    """
    summary = {"ran": None, "seconds": None, "status": None, "result_line": None,
               "failures": 0, "errors": 0, "skipped": 0}
    verdicts = {key: 0 for key in _VERDICT_KEYS}
    for line in text.splitlines():
        match = _RAN.match(line)
        if match:
            summary["ran"], summary["seconds"] = int(match.group(1)), float(match.group(2))
        if line.startswith("OK") or line.startswith("FAILED"):
            summary["status"] = "OK" if line.startswith("OK") else "FAILED"
            summary["result_line"] = line.strip()
            summary["failures"] = summary["errors"] = summary["skipped"] = 0
            for key, value in re.findall(r"(\w+)=(\d+)", line):
                if key in summary:
                    summary[key] = int(value)
        match = _VERDICT.match(line)
        if match:
            verdicts[match.group(3)] += 1
    if summary["ran"] == 0 and summary["status"] is None and re.search(r"^NO TESTS RAN", text, re.M):
        summary["status"] = "NO_TESTS_RAN"
    summary["verdict_lines"] = verdicts
    return summary


def unittest_verdict(summary: dict, *, min_tests: int = 1, allow_skipped: bool = False):
    """Return ``(ok, reasons)`` for a mandatory regression run: status OK, at least ``min_tests`` run,
    zero failures/errors and (by default) zero skipped."""
    reasons = []
    if summary["status"] != "OK":
        reasons.append(f"unittest status is {summary['status']} (expected OK)")
    if summary["ran"] is None:
        reasons.append("no 'Ran N tests' line found")
    elif summary["ran"] < min_tests:
        reasons.append(f"ran {summary['ran']} tests, expected at least {min_tests}")
    for key in ("failures", "errors"):
        if summary[key]:
            reasons.append(f"{key}={summary[key]}")
    if summary["skipped"] and not allow_skipped:
        reasons.append(f"skipped={summary['skipped']} mandatory test(s) skipped")
    return not reasons, reasons


def read_vm_hwm_kib(pid=None) -> int | None:
    """``VmHWM`` of ``pid`` (default: this process) in KiB from ``/proc``, None where ``/proc`` is absent."""
    try:
        status = Path(f"/proc/{pid or 'self'}/status").read_text(encoding="utf-8")
    except OSError:
        return None
    match = re.search(r"^VmHWM:\s+(\d+) kB", status, re.M)
    return int(match.group(1)) if match else None


def read_cgroup_file(path):
    """Content of a cgroup v2 control file as str, or None when it cannot be read."""
    try:
        return Path(path).read_text(encoding="utf-8").strip()
    except OSError:
        return None


def parse_cgroup_keyvals(text: str) -> dict:
    """``usage_usec 123`` lines (cpu.stat, memory.events, pids.events, cgroup.events) to ``{key: str}``."""
    values = {}
    for line in (text or "").splitlines():
        parts = line.split()
        if parts:
            values[parts[0]] = parts[1] if len(parts) > 1 else ""
    return values


def _int_values(text: str) -> dict:
    return {key: int(value) for key, value in parse_cgroup_keyvals(text).items() if value.isdigit()}


def parse_cpu_stat(text: str) -> dict:
    """cpu.stat usage/nr_periods/nr_throttled/throttled_usec as ints."""
    return _int_values(text)


def parse_memory_events(text: str) -> dict:
    """memory.events low/high/max/oom/oom_kill/oom_group_kill as ints."""
    return _int_values(text)


def parse_pids_events(text: str) -> dict:
    """pids.events max/local as ints."""
    return _int_values(text)


def parse_cgroup_events(text: str) -> dict:
    """cgroup.events populated/frozen as ints."""
    return _int_values(text)


def _kill_tree(proc: subprocess.Popen) -> None:
    try:
        if sys.platform == "win32":
            subprocess.run(["taskkill", "/PID", str(proc.pid), "/T", "/F"], capture_output=True, timeout=30)
        else:
            os.killpg(proc.pid, 9)
    except (OSError, subprocess.SubprocessError):
        pass
    try:
        proc.kill()
    except OSError:
        pass
    proc.wait()


def find_bash():
    """A usable bash for tool self-tests: ``AIOS_TEST_BASH``, else the first real bash on PATH
    (WSL / store stubs under WindowsApps and System32 are skipped), else the Git for Windows bash."""
    override = os.environ.get("AIOS_TEST_BASH")
    if override and Path(override).is_file():
        return override
    candidates = [shutil.which("bash")]
    try:
        exec_path = subprocess.run(["git", "--exec-path"], capture_output=True, text=True,
                                   encoding="utf-8", errors="replace", timeout=30).stdout.strip()
        if exec_path:
            git_root = Path(exec_path).resolve().parents[2]
            candidates += [str(git_root / "bin" / "bash.exe"), str(git_root / "usr" / "bin" / "bash.exe")]
    except (OSError, IndexError, subprocess.SubprocessError):
        pass
    for candidate in candidates:
        if not candidate or "\\windowsapps\\" in candidate.lower() or "\\system32\\" in candidate.lower():
            continue
        if Path(candidate).is_file():
            return candidate
    return None


def run_logged(argv, *, env, cwd=None, log_path, timeout=None) -> dict:
    """Run ``argv`` with stdout+stderr appended to ``log_path``. A timeout kills the whole process tree."""
    log_path = Path(log_path)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    start = time.monotonic()
    timed_out = False
    popen_kwargs = {} if sys.platform == "win32" else {"start_new_session": True}
    with open(log_path, "ab") as log:
        proc = subprocess.Popen([str(arg) for arg in argv], cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                                stdout=log, stderr=subprocess.STDOUT, **popen_kwargs)
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            timed_out = True
            _kill_tree(proc)
        except BaseException:
            _kill_tree(proc)
            raise
    return {"argv": [str(arg) for arg in argv], "exit_code": proc.returncode,
            "seconds": round(time.monotonic() - start, 3), "log_path": str(log_path), "timed_out": timed_out}
