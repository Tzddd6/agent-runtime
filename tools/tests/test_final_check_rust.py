"""Independent counter-example tests for tools/FINAL_CHECK_RUST.sh (Contract Section D).

Derived from the Phase 6 contract and test brief only. Uses stdlib unittest,
temporary directories and local fake binaries/scripts so tests are deterministic,
offline and pass on Windows (Git Bash) and Linux.
"""
from __future__ import annotations

import json
import os
import re
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from tools import acceptance_common

PASSED_MARKER = "=== AIOS_PROJ3_RUST_ACCEPTANCE_PASSED ==="
FAILED_MARKER_PREFIX = "=== AIOS_PROJ3_RUST_ACCEPTANCE_FAILED ==="

EXPECTED_STEP_IDS = [
    "00_preflight",
    "01_verify_manifest",
    "02_copy_workdir",
    "03_offline_build",
    "04_offline_test",
    "05_abi_binaries",
    "06_delegated_111",
    "07_delegated_validate",
    "08_three_arm_smoke",
    "09_summary",
]

REQUIRED_REAL_TOOLS = (
    "FINAL_CHECK_RUST.sh",
    "verify_tree.py",
    "acceptance_common.py",
    "nuc_preflight.sh",
)

FAKE_VALIDATE_LINUX_PY = """\
import json
import os
from pathlib import Path

payload = {
    "enforcement": "cgroup_v2",
    "cpu_core_ratio": 0.2,
    "cpu_stat": {"nr_throttled": "1"},
    "zero_orphan_cgroups": True,
    "proj3_e2e": "passed",
}
override_path = os.environ.get("FAKE_VALIDATE_JSON")
if override_path:
    payload.update(json.loads(Path(override_path).read_text(encoding="utf-8")))

root = Path(__file__).resolve().parents[1]
out = root / "reports" / "linux-validation-latest.json"
out.parent.mkdir(parents=True, exist_ok=True)
out.write_text(json.dumps(payload, indent=2) + "\\n", encoding="utf-8")
print("LINUX_VALIDATION " + json.dumps(payload, separators=(",", ":")))
"""

FAKE_HARDENING_PY = """\
import argparse
import json
import os
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("--out", required=True)
args, _ = parser.parse_known_args()

payload = {
    "schema": "aios.linux_hardening.v1",
    "status": "passed",
    "enforcement": "cgroup_v2",
    "zero_orphan_cgroups": True,
    "tests": [
        {"id": "fork_bomb_pids_max", "title": "fork bomb", "status": "pass", "assertions": [], "metrics": {}, "seconds": 0.01},
        {"id": "concurrent_spawn_32", "title": "concurrent spawn", "status": "pass", "assertions": [], "metrics": {}, "seconds": 0.01},
        {"id": "chaos_stability_600", "title": "chaos stability", "status": "pass", "assertions": [], "metrics": {}, "seconds": 0.01},
        {"id": "cleanup_failure_quarantine", "title": "cleanup quarantine", "status": "pass", "assertions": [], "metrics": {}, "seconds": 0.01},
    ],
}
override_path = os.environ.get("FAKE_HARDENING_JSON")
if override_path:
    payload.update(json.loads(Path(override_path).read_text(encoding="utf-8")))

out = Path(args.out)
out.parent.mkdir(parents=True, exist_ok=True)
out.write_text(json.dumps(payload, indent=2) + "\\n", encoding="utf-8")
"""

FAKE_BENCHMARK_PY = """\
import argparse
import json
import os
import sys
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("--output", required=True)
args, _ = parser.parse_known_args()

fail = os.environ.get("FAKE_BENCH_FAIL") == "1"
payload = {
    "schema": "aios.three_arm_abba.v1",
    "status": "invalid" if fail else "valid",
    "groups": [],
    "credentials": {"files_scanned": 0, "findings": 0, "files_with_findings": []},
}
override_path = os.environ.get("FAKE_BENCH_JSON")
if override_path:
    payload.update(json.loads(Path(override_path).read_text(encoding="utf-8")))

out = Path(args.output)
out.parent.mkdir(parents=True, exist_ok=True)
out.write_text(json.dumps(payload, indent=2) + "\\n", encoding="utf-8")
sys.exit(1 if fail else 0)
"""

FAKE_TEST_SMOKE_PY = """\
import os
import re
import unittest

_COUNT = int(os.environ.get("FAKE_TESTS", "3"))
_RESULT = os.environ.get("FAKE_RESULT", "OK")


def _extract(name):
    match = re.search(rf"{name}=(\\d+)", _RESULT)
    return int(match.group(1)) if match else 0


_SKIPPED = _extract("skipped")
_FAILURES = _extract("failures")
_ERRORS = _extract("errors")


class TestSmoke(unittest.TestCase):
    pass


for _idx in range(_COUNT):
    if _idx < _SKIPPED:
        def _test(self):
            self.skipTest("fake skipped test")
    elif _idx < _SKIPPED + _FAILURES:
        def _test(self):
            self.fail("fake failure")
    elif _idx < _SKIPPED + _FAILURES + _ERRORS:
        def _test(self):
            raise RuntimeError("fake error")
    else:
        def _test(self):
            self.assertTrue(True)
    setattr(TestSmoke, f"test_{_idx:03d}", _test)
"""

FAKE_RUSTC_SH = """\
#!/usr/bin/env bash
if [ "${1:-}" = "-vV" ]; then
  printf 'rustc 1.100.1\\nbinary: rustc\\ncommit-hash: deadbeef\\nhost: x86_64-unknown-linux-gnu\\nrelease: 1.100.1\\n'
  exit 0
fi
printf 'rustc 1.100.1\\n'
"""

FAKE_CARGO_SH = """\
#!/usr/bin/env bash
set -euo pipefail
sub="${1:-}"
if [ "$sub" = "--version" ] || [ "$sub" = "-V" ]; then
  printf 'cargo 1.100.1\\n'
  exit 0
fi
shift || true
case "$sub" in
  build)
    if [ "${FAKE_CARGO_FAIL:-}" = "build" ]; then
      printf 'error: fake cargo build failure\\n' >&2
      exit 1
    fi
    manifest_dir="."
    target_dir="${CARGO_TARGET_DIR:-}"
    prev=""
    for arg in "$@"; do
      if [ "$prev" = "--manifest-path" ]; then
        manifest_dir="$(dirname "$arg")"
        prev=""
      elif [ "$prev" = "--target-dir" ]; then
        target_dir="$arg"
        prev=""
      elif [[ "$arg" == --manifest-path=* ]]; then
        manifest_dir="$(dirname "${arg#--manifest-path=}")"
      elif [[ "$arg" == --target-dir=* ]]; then
        target_dir="${arg#--target-dir=}"
      elif [ "$arg" = "--manifest-path" ] || [ "$arg" = "--target-dir" ]; then
        prev="$arg"
      fi
    done
    if [ "$manifest_dir" = "." ] && [ ! -f "./Cargo.toml" ] && [ -f "./rust/Cargo.toml" ]; then
      manifest_dir="./rust"
    fi
    if [ -z "$target_dir" ]; then
      target_dir="$manifest_dir/target"
    fi
    mkdir -p "$target_dir/release"
    # Real cargo emits a platform-suffixed binary (fakeaiosd on Linux, fakeaiosd.exe on Windows);
    # create both so the metadata-derived artifact paths resolve on every host.
    for name in fakeaiosd fakeaiosd.exe; do
      printf '#!/bin/sh\\necho fakeaiosd\\n' > "$target_dir/release/$name"
      chmod +x "$target_dir/release/$name"
    done
    exit 0
    ;;
  test)
    if [ "${FAKE_CARGO_FAIL:-}" = "test" ]; then
      printf 'test fake_unit ... FAILED\\n' >&2
      exit 1
    fi
    printf 'running 1 test\\ntest fake_unit ... ok\\ntest result: ok. 1 passed; 0 failed; 0 ignored;\\n'
    exit 0
    ;;
  metadata)
    printf '{"packages":[{"name":"fake","targets":[{"kind":["bin"],"name":"fakeaiosd"}]}]}\\n'
    exit 0
    ;;
  fmt|clippy)
    exit 0
    ;;
  *)
    printf 'cargo 1.100.1\\n'
    exit 0
    ;;
esac
"""

FAKE_LDD_SH = """\
#!/usr/bin/env bash
if [ "${1:-}" = "--version" ]; then
  printf 'ldd (fake) 2.39\\n'
  exit 0
fi
printf '\\tlinux-vdso.so.1 (0x00007fff00000000)\\n'
printf '\\tlibc.so.6 => /lib/x86_64-linux-gnu/libc.so.6 (0x00007f0000000000)\\n'
if [ -n "${FAKE_LDD_EXTRA:-}" ]; then
  printf '\\t%s => /lib/x86_64-linux-gnu/%s (0x00007f0000100000)\\n' "$FAKE_LDD_EXTRA" "$FAKE_LDD_EXTRA"
fi
"""

FAKE_SYSTEMD_RUN_SH = """\
#!/usr/bin/env bash
if [ "${1:-}" = "--version" ]; then
  printf 'systemd 255 (fake)\\n'
  exit 0
fi
cg_tmp="$(mktemp -d "${TMPDIR:-/tmp}/fake-systemd-cg.XXXXXX")"
trap 'rm -rf "$cg_tmp"' EXIT
export AIOS_DELEGATED_CGROUP_ROOT="$cg_tmp"
args=("$@")
for ((i=0; i<${#args[@]}; i++)); do
  if [ "${args[$i]}" = "/bin/bash" ]; then
    rest=("${args[@]:$((i+1))}")
    if [ -x /bin/bash ]; then
      /bin/bash "${rest[@]}"
    else
      bash "${rest[@]}"
    fi
    exit $?
  fi
done
# Fallback if invoked without /bin/bash token: skip systemd-run options
while [ "$#" -gt 0 ]; do
  case "$1" in
    --)
      shift
      break
      ;;
    -p|--property|--unit|--working-directory|--setenv|--description)
      shift 2
      ;;
    -*)
      shift
      ;;
    *)
      break
      ;;
  esac
done
"$@"
exit $?
"""


def _remove_readonly(func, path, _exc):
    os.chmod(path, stat.S_IWRITE | stat.S_IREAD)
    func(path)


def _rmtree_force(path: Path) -> None:
    if path.exists():
        shutil.rmtree(path, onexc=_remove_readonly)


def _write_text_lf(path: Path, text: str, executable: bool = False) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as handle:
        handle.write(text)
    if executable:
        os.chmod(path, 0o755)
    return path


def _generate_files_sha256(root: Path) -> Path:
    entries = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = sorted(d for d in dirnames if d != ".git")
        for filename in sorted(filenames):
            full = Path(dirpath) / filename
            rel = full.relative_to(root).as_posix()
            if rel == "FILES.sha256":
                continue
            if full.is_file():
                entries.append((rel, acceptance_common.sha256_file(full)))
    entries.sort(key=lambda item: item[0])
    manifest = root / "FILES.sha256"
    lines = [f"{digest}  {rel}\n" for rel, digest in entries]
    _write_text_lf(manifest, "".join(lines))
    return manifest


def _snapshot_tree(root: Path) -> set[str]:
    files = set()
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if d != ".git"]
        for filename in filenames:
            full = Path(dirpath) / filename
            files.add(full.relative_to(root).as_posix())
    return files


def _git(cwd: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", "-C", str(cwd), *args],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=60,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed ({proc.returncode}): {proc.stderr or proc.stdout}")
    return proc.stdout.strip()


def _dir_has_tool(directory: str, name: str) -> bool:
    base = Path(directory)
    if not base.is_dir():
        return False
    candidates = [name]
    if sys.platform == "win32":
        candidates += [f"{name}.exe", f"{name}.cmd", f"{name}.bat", f"{name}.com"]
    return any((base / cand).is_file() for cand in candidates)


class FinalCheckRustTest(unittest.TestCase):
    bash_path: str

    @classmethod
    def setUpClass(cls) -> None:
        bash = acceptance_common.find_bash()
        if not bash:
            raise unittest.SkipTest("bash executable not available via acceptance_common.find_bash()")
        cls.bash_path = bash
        missing = [name for name in REQUIRED_REAL_TOOLS if not (PROJECT_ROOT / "tools" / name).is_file()]
        if missing:
            raise AssertionError(f"Required real tools missing under {PROJECT_ROOT / 'tools'}: {missing}")

    def _make_tempdir(self) -> Path:
        td = Path(tempfile.mkdtemp(prefix="aios_fc_test_"))
        self.addCleanup(_rmtree_force, td)
        return td

    def _build_fixture(self, *, include_cargo: bool = True):
        """Create a self-contained temp fixture repo + fake PATH bin dir."""
        work_base = self._make_tempdir()
        fix = work_base / "fix"
        fix.mkdir()

        # Copy real tools under test.
        tools_dir = fix / "tools"
        tools_dir.mkdir()
        for name in REQUIRED_REAL_TOOLS:
            shutil.copy2(PROJECT_ROOT / "tools" / name, tools_dir / name)

        # Write fake sub-tools.
        _write_text_lf(tools_dir / "validate_linux.py", FAKE_VALIDATE_LINUX_PY)
        _write_text_lf(tools_dir / "test_linux_hardening.py", FAKE_HARDENING_PY)
        _write_text_lf(tools_dir / "benchmark_three_arm_abba.py", FAKE_BENCHMARK_PY)

        # Write fake unittest suite.
        _write_text_lf(fix / "tests" / "test_smoke.py", FAKE_TEST_SMOKE_PY)

        # Write minimal vendor-locked Rust workspace.
        _write_text_lf(
            fix / "rust" / "Cargo.toml",
            '[workspace]\nmembers = ["dummy"]\nresolver = "2"\n',
        )
        _write_text_lf(
            fix / "rust" / "Cargo.lock",
            'version = 3\n\n[[package]]\nname = "fake"\nversion = "0.1.0"\n',
        )
        _write_text_lf(
            fix / "rust" / ".cargo" / "config.toml",
            '[source.crates-io]\nreplace-with = "vendored-sources"\n\n'
            '[source.vendored-sources]\ndirectory = "vendor"\n\n[net]\noffline = true\n',
        )
        _write_text_lf(
            fix / "rust" / "vendor" / "dummy" / "Cargo.toml",
            '[package]\nname = "dummy"\nversion = "0.1.0"\nedition = "2021"\n',
        )
        _write_text_lf(fix / "README.md", "AIOS Proj3 Rust acceptance test fixture.\n")

        # Generate FILES.sha256 covering every regular file except itself, then commit all.
        _generate_files_sha256(fix)

        _git(fix, "init")
        _git(fix, "config", "user.name", "Phase6 Tester")
        _git(fix, "config", "user.email", "tester@example.invalid")
        _git(fix, "config", "core.autocrlf", "false")
        _git(fix, "config", "commit.gpgsign", "false")
        _git(fix, "add", "-A")
        _git(fix, "commit", "-m", "fixture commit")
        head = _git(fix, "rev-parse", "HEAD")

        # Build PATH fakes dir.
        fake_bin = work_base / "fake_bin"
        fake_bin.mkdir()
        py_posix = Path(sys.executable).as_posix()
        _write_text_lf(
            fake_bin / "python3",
            f"#!/usr/bin/env bash\nexec {shlex.quote(py_posix)} \"$@\"\n",
            executable=True,
        )
        _write_text_lf(fake_bin / "rustc", FAKE_RUSTC_SH, executable=True)
        if include_cargo:
            _write_text_lf(fake_bin / "cargo", FAKE_CARGO_SH, executable=True)
        _write_text_lf(fake_bin / "ldd", FAKE_LDD_SH, executable=True)
        _write_text_lf(fake_bin / "systemd-run", FAKE_SYSTEMD_RUN_SH, executable=True)

        return work_base, fix, fake_bin, head

    def _build_env(self, fake_bin: Path, *, exclude_cargo: bool = False, extra: dict[str, str] | None = None) -> dict[str, str]:
        env = os.environ.copy()
        orig_parts = [p for p in env.get("PATH", "").split(os.pathsep) if p]

        # Ensure Git Bash coreutils dir is present on Windows if not already in PATH.
        bash_dir = str(Path(self.bash_path).resolve().parent)
        extra_sys_dirs = []
        if bash_dir not in orig_parts:
            extra_sys_dirs.append(bash_dir)
        git_usr_bin = Path(self.bash_path).resolve().parents[1] / "usr" / "bin"
        if git_usr_bin.is_dir() and str(git_usr_bin) not in orig_parts and str(git_usr_bin) not in extra_sys_dirs:
            extra_sys_dirs.append(str(git_usr_bin))

        candidate_dirs = orig_parts + extra_sys_dirs
        if exclude_cargo:
            filtered = [d for d in candidate_dirs if not _dir_has_tool(d, "cargo")]
            # On Unix, if cargo shared /usr/bin with coreutils, symlink non-cargo essentials into a clean dir.
            if sys.platform != "win32":
                missing_core = [t for t in ("git", "sha256sum", "awk", "sed") if not shutil.which(t, path=os.pathsep.join(filtered))]
                if missing_core:
                    shim_sys = fake_bin.parent / "sys_no_cargo"
                    shim_sys.mkdir(exist_ok=True)
                    for d in candidate_dirs:
                        if _dir_has_tool(d, "cargo") and Path(d).is_dir():
                            for entry in Path(d).iterdir():
                                if entry.name == "cargo":
                                    continue
                                target = shim_sys / entry.name
                                if not target.exists():
                                    try:
                                        target.symlink_to(entry)
                                    except OSError:
                                        pass
                    filtered.append(str(shim_sys))
            path_dirs = [str(fake_bin)] + filtered
        else:
            path_dirs = [str(fake_bin)] + candidate_dirs

        env["PATH"] = os.pathsep.join(path_dirs)
        env.setdefault("FAKE_TESTS", "3")
        env.setdefault("FAKE_RESULT", "OK")
        if extra:
            env.update(extra)
        return env

    def _run_final_check(
        self,
        fix: Path,
        fake_bin: Path,
        args: list[str],
        *,
        exclude_cargo: bool = False,
        extra_env: dict[str, str] | None = None,
    ) -> subprocess.CompletedProcess:
        script = (fix / "tools" / "FINAL_CHECK_RUST.sh").resolve().as_posix()
        if sys.platform == "win32":
            # Git Bash puts the MSYS system dirs (/usr/bin holds a real ldd) ahead of a Windows-form PATH, which
            # would shadow the fakes. A POSIX-form PATH exported inside an intermediate bash keeps them first.
            wrapper = 'export PATH="$(cygpath -u "$1"):$PATH"; shift; exec bash "$@"'
            cmd = [self.bash_path, "-c", wrapper, "fc", str(fake_bin), script, *args]
        else:
            cmd = [self.bash_path, script, *args]
        env = self._build_env(fake_bin, exclude_cargo=exclude_cargo, extra=extra_env)
        return subprocess.run(
            cmd,
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=600,
        )

    def _default_args(self, ev_dir: Path, expect_tests: int = 3, extra: list[str] | None = None) -> list[str]:
        args = [
            "--evidence-dir",
            ev_dir.as_posix(),
            "--python",
            Path(sys.executable).as_posix(),
            "--expect-tests",
            str(expect_tests),
        ]
        if extra:
            args.extend(extra)
        return args

    def _assert_step_failed(self, proc: subprocess.CompletedProcess, ev_dir: Path, step_id: str) -> tuple[str, dict]:
        diag = f"rc={proc.returncode}\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        self.assertEqual(proc.returncode, 1, diag)
        self.assertNotIn(PASSED_MARKER, proc.stdout, diag)
        expected_prefix = f"{FAILED_MARKER_PREFIX} step={step_id}"
        matching_lines = [line for line in proc.stdout.splitlines() if expected_prefix in line]
        self.assertTrue(matching_lines, f"Expected '{expected_prefix}' in stdout.\n{diag}")

        summary_path = ev_dir / "N7" / "final_summary.json"
        self.assertTrue(summary_path.is_file(), f"Missing failure summary {summary_path}.\n{diag}")
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        self.assertEqual(summary.get("overall"), "FAILED", f"Summary overall != FAILED: {summary}\n{diag}")
        steps = summary.get("steps", [])
        matching_steps = [s for s in steps if s.get("id") == step_id]
        self.assertTrue(matching_steps, f"Failing step {step_id} not recorded in summary.steps: {steps}")
        self.assertEqual(matching_steps[-1].get("status"), "fail", f"Expected step status 'fail': {matching_steps[-1]}")
        self._assert_steps_jsonl_ends_with_failure(ev_dir, step_id, diag)
        return matching_lines[-1], summary

    def _assert_steps_jsonl_ends_with_failure(self, ev_dir: Path, step_id: str, diag: str = "") -> list[dict]:
        """Contract D1: the failing step is recorded once, as fail with a non-zero exit code, and nothing follows."""
        steps_jsonl = ev_dir / "steps.jsonl"
        self.assertTrue(steps_jsonl.is_file(), f"missing {steps_jsonl}\n{diag}")
        rows = [json.loads(line) for line in steps_jsonl.read_text(encoding="utf-8").splitlines() if line.strip()]
        ids = [row.get("id") for row in rows]
        self.assertTrue(rows, f"steps.jsonl is empty\n{diag}")
        self.assertEqual(len(ids), len(set(ids)), f"a step was recorded more than once: {ids}\n{diag}")
        self.assertEqual(rows[-1].get("id"), step_id, f"failing step is not the last record: {ids}\n{diag}")
        self.assertEqual(rows[-1].get("status"), "fail", f"failing step not recorded as fail: {rows[-1]}\n{diag}")
        self.assertIsInstance(rows[-1].get("exit_code"), int, rows[-1])
        self.assertNotEqual(rows[-1].get("exit_code"), 0, f"failing step recorded exit_code 0: {rows[-1]}\n{diag}")
        for row in rows[:-1]:
            self.assertEqual(row.get("status"), "pass", f"step before the failure not pass: {row}\n{diag}")
            self.assertEqual(row.get("exit_code"), 0, f"step before the failure has non-zero exit: {row}\n{diag}")
        return rows

    # ------------------------------------------------------------------
    # Category 1: Correct input
    # ------------------------------------------------------------------

    def test_correct_01_happy_path(self) -> None:
        work_base, fix, fake_bin, head = self._build_fixture()
        ev_dir = work_base / "ev"
        before_files = _snapshot_tree(fix)

        proc = self._run_final_check(
            fix,
            fake_bin,
            self._default_args(ev_dir, expect_tests=3),
            extra_env={"FAKE_TESTS": "3", "FAKE_RESULT": "OK"},
        )
        diag = f"rc={proc.returncode}\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        self.assertEqual(proc.returncode, 0, diag)
        self.assertEqual(proc.stdout.count(PASSED_MARKER), 1, diag)
        self.assertNotIn(FAILED_MARKER_PREFIX, proc.stdout, diag)

        summary_path = ev_dir / "N7" / "final_summary.json"
        self.assertTrue(summary_path.is_file(), diag)
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        self.assertEqual(summary.get("schema"), "aios.final_check_rust.v1")
        self.assertEqual(summary.get("overall"), "PASSED")
        self.assertEqual(summary.get("git", {}).get("git_commit"), head)
        self.assertIs(summary.get("git", {}).get("git_dirty"), False)

        # Binaries check
        binaries = summary.get("binaries", [])
        fake_bins = [b for b in binaries if b.get("name") == "fakeaiosd"]
        self.assertTrue(fake_bins, f"fakeaiosd missing from summary.binaries: {binaries}")
        fake_bin_entry = fake_bins[0]
        self.assertRegex(str(fake_bin_entry.get("sha256", "")), r"^[0-9a-f]{64}$")
        deps = fake_bin_entry.get("dependencies")
        dep_items = deps.get("dependencies", []) if isinstance(deps, dict) else deps
        self.assertIsInstance(dep_items, list)
        self.assertTrue(any("libc.so.6" in str(item) for item in dep_items), f"unexpected dependencies: {deps}")

        # Steps in summary and steps.jsonl
        summary_steps = summary.get("steps", [])
        summary_ids = [s.get("id") for s in summary_steps]
        self.assertIn(summary_ids, (EXPECTED_STEP_IDS, EXPECTED_STEP_IDS[:-1]), f"unexpected step order: {summary_ids}")
        for step in summary_steps:
            self.assertEqual(step.get("status"), "pass", f"non-pass step in summary: {step}")

        steps_jsonl = ev_dir / "steps.jsonl"
        self.assertTrue(steps_jsonl.is_file(), diag)
        jsonl_rows = [json.loads(line) for line in steps_jsonl.read_text(encoding="utf-8").splitlines() if line.strip()]
        jsonl_ids = [row.get("id") for row in jsonl_rows]
        self.assertEqual(jsonl_ids, EXPECTED_STEP_IDS, f"steps.jsonl order mismatch: {jsonl_ids}")
        for row in jsonl_rows:
            for key in ("seq", "id", "title", "status", "exit_code", "seconds", "log"):
                self.assertIn(key, row, f"missing key {key} in steps.jsonl row: {row}")
            self.assertEqual(row["status"], "pass", f"non-pass row in steps.jsonl: {row}")
            self.assertEqual(row["exit_code"], 0, f"non-zero exit_code in steps.jsonl: {row}")

        # Evidence map
        evidence = summary.get("evidence", {})
        for stage in ("N0", "N1", "N2", "N4"):
            self.assertEqual(evidence.get(stage, {}).get("status"), "produced", f"{stage} evidence: {evidence.get(stage)}")
        for stage in ("N3", "N5", "N6"):
            self.assertEqual(evidence.get(stage, {}).get("status"), "not_provided", f"{stage} evidence: {evidence.get(stage)}")

        # Required evidence artifacts on disk
        required_artifacts = [
            ev_dir / "N0" / "nuc_env_fingerprint.json",
            ev_dir / "N1" / "build_manifest.json",
            ev_dir / "N2" / "delegated_unittest.log",
            ev_dir / "N2" / "n2_linux_hardening.json",
            ev_dir / "N2" / "validate_linux.json",
            ev_dir / "N4" / "three_arm_abba_smoke.json",
        ]
        for artifact in required_artifacts:
            self.assertTrue(artifact.is_file(), f"missing artifact {artifact}")

        # Fixture tree must remain untouched (tests ran in a copy)
        after_files = _snapshot_tree(fix)
        self.assertEqual(after_files, before_files, f"fixture mutated: added={after_files - before_files}")

    def test_correct_02_evidence_n5_bound_and_unbound(self) -> None:
        work_base, fix, fake_bin, head = self._build_fixture()

        n5_bound = work_base / "n5_bound.json"
        _write_text_lf(n5_bound, json.dumps({"git_commit": head, "status": "passed"}) + "\n")
        ev_bound = work_base / "ev_bound"
        proc_bound = self._run_final_check(
            fix,
            fake_bin,
            self._default_args(ev_bound, expect_tests=3, extra=["--evidence", f"N5={n5_bound.as_posix()}"]),
        )
        diag_bound = f"rc={proc_bound.returncode}\nSTDOUT:\n{proc_bound.stdout}\nSTDERR:\n{proc_bound.stderr}"
        self.assertEqual(proc_bound.returncode, 0, diag_bound)
        summary_bound = json.loads((ev_bound / "N7" / "final_summary.json").read_text(encoding="utf-8"))
        n5_info = summary_bound["evidence"]["N5"]
        self.assertEqual(n5_info.get("status"), "attached", n5_info)
        self.assertEqual(n5_info.get("binding"), "commit", n5_info)
        self.assertEqual(n5_info.get("sha256"), acceptance_common.sha256_file(n5_bound), n5_info)

        n5_unbound = work_base / "n5_unbound.json"
        _write_text_lf(n5_unbound, json.dumps({"status": "passed"}) + "\n")
        ev_unbound = work_base / "ev_unbound"
        proc_unbound = self._run_final_check(
            fix,
            fake_bin,
            self._default_args(ev_unbound, expect_tests=3, extra=["--evidence", f"N5={n5_unbound.as_posix()}"]),
        )
        diag_unbound = f"rc={proc_unbound.returncode}\nSTDOUT:\n{proc_unbound.stdout}\nSTDERR:\n{proc_unbound.stderr}"
        self.assertEqual(proc_unbound.returncode, 0, diag_unbound)
        summary_unbound = json.loads((ev_unbound / "N7" / "final_summary.json").read_text(encoding="utf-8"))
        n5_unbound_info = summary_unbound["evidence"]["N5"]
        self.assertEqual(n5_unbound_info.get("status"), "attached", n5_unbound_info)
        self.assertEqual(n5_unbound_info.get("binding"), "unbound", n5_unbound_info)

    # ------------------------------------------------------------------
    # Category 2: Content tamper
    # ------------------------------------------------------------------

    def test_tamper_03_modified_readme(self) -> None:
        work_base, fix, fake_bin, _head = self._build_fixture()
        with open(fix / "README.md", "ab") as handle:
            handle.write(b"X")

        ev_dir = work_base / "ev"
        proc = self._run_final_check(
            fix,
            fake_bin,
            self._default_args(ev_dir, expect_tests=3, extra=["--allow-dirty"]),
        )
        self._assert_step_failed(proc, ev_dir, "01_verify_manifest")

    def test_tamper_04_untracked_file(self) -> None:
        work_base, fix, fake_bin, _head = self._build_fixture()
        _write_text_lf(fix / "untracked_extra.txt", "tamper\n")

        ev_dir = work_base / "ev"
        proc = self._run_final_check(
            fix,
            fake_bin,
            self._default_args(ev_dir, expect_tests=3, extra=["--allow-dirty"]),
        )
        self._assert_step_failed(proc, ev_dir, "01_verify_manifest")

    # ------------------------------------------------------------------
    # Category 3: Sub-command failure
    # ------------------------------------------------------------------

    def test_subcommand_failure_05_cargo_test(self) -> None:
        work_base, fix, fake_bin, _head = self._build_fixture()
        ev_dir = work_base / "ev"
        proc = self._run_final_check(
            fix,
            fake_bin,
            self._default_args(ev_dir, expect_tests=3),
            extra_env={"FAKE_CARGO_FAIL": "test"},
        )
        self._assert_step_failed(proc, ev_dir, "04_offline_test")

    def test_subcommand_failure_06_unittest_skipped(self) -> None:
        work_base, fix, fake_bin, _head = self._build_fixture()
        ev_dir = work_base / "ev"
        proc = self._run_final_check(
            fix,
            fake_bin,
            self._default_args(ev_dir, expect_tests=3),
            extra_env={"FAKE_TESTS": "3", "FAKE_RESULT": "OK (skipped=1)"},
        )
        failed_line, _summary = self._assert_step_failed(proc, ev_dir, "06_delegated_111")
        self.assertIn("skipped", failed_line.lower(), f"Expected 'skipped' in failure reason: {failed_line}")

    def test_subcommand_failure_07_unittest_count_below_expected(self) -> None:
        work_base, fix, fake_bin, _head = self._build_fixture()
        ev_dir = work_base / "ev"
        proc = self._run_final_check(
            fix,
            fake_bin,
            self._default_args(ev_dir, expect_tests=111),
            extra_env={"FAKE_TESTS": "3", "FAKE_RESULT": "OK"},
        )
        self._assert_step_failed(proc, ev_dir, "06_delegated_111")

    def test_subcommand_failure_08_hardening_failed(self) -> None:
        work_base, fix, fake_bin, _head = self._build_fixture()
        hardening_override = work_base / "hardening_fail.json"
        _write_text_lf(hardening_override, json.dumps({"status": "failed"}) + "\n")

        ev_dir = work_base / "ev"
        proc = self._run_final_check(
            fix,
            fake_bin,
            self._default_args(ev_dir, expect_tests=3),
            extra_env={"FAKE_HARDENING_JSON": hardening_override.as_posix()},
        )
        self._assert_step_failed(proc, ev_dir, "06_delegated_111")

    def test_subcommand_failure_09_ldd_disallowed_library(self) -> None:
        work_base, fix, fake_bin, _head = self._build_fixture()
        ev_dir = work_base / "ev"
        proc = self._run_final_check(
            fix,
            fake_bin,
            self._default_args(ev_dir, expect_tests=3),
            extra_env={"FAKE_LDD_EXTRA": "libssl.so.3"},
        )
        failed_line, _summary = self._assert_step_failed(proc, ev_dir, "05_abi_binaries")
        # Must fail because of the disallowed library, not because ldd itself could not run.
        self.assertIn("libssl.so.3", failed_line, failed_line)
        self.assertNotIn("ldd-failed", failed_line, failed_line)

    def test_subcommand_failure_10_validate_cpu_core_ratio(self) -> None:
        work_base, fix, fake_bin, _head = self._build_fixture()
        validate_override = work_base / "validate_bad_ratio.json"
        _write_text_lf(validate_override, json.dumps({"cpu_core_ratio": 0.9}) + "\n")

        ev_dir = work_base / "ev"
        proc = self._run_final_check(
            fix,
            fake_bin,
            self._default_args(ev_dir, expect_tests=3),
            extra_env={"FAKE_VALIDATE_JSON": validate_override.as_posix()},
        )
        self._assert_step_failed(proc, ev_dir, "07_delegated_validate")

    def test_subcommand_failure_11_three_arm_smoke(self) -> None:
        work_base, fix, fake_bin, _head = self._build_fixture()
        ev_dir = work_base / "ev"
        proc = self._run_final_check(
            fix,
            fake_bin,
            self._default_args(ev_dir, expect_tests=3),
            extra_env={"FAKE_BENCH_FAIL": "1"},
        )
        self._assert_step_failed(proc, ev_dir, "08_three_arm_smoke")

    # ------------------------------------------------------------------
    # Category 4: Missing precondition & usage errors
    # ------------------------------------------------------------------

    def test_precondition_12_missing_cargo(self) -> None:
        work_base, fix, fake_bin, _head = self._build_fixture(include_cargo=False)
        ev_dir = work_base / "ev"

        # Sanity-check our filtered PATH truly has no cargo.
        test_env = self._build_env(fake_bin, exclude_cargo=True)
        for directory in test_env["PATH"].split(os.pathsep):
            self.assertFalse(_dir_has_tool(directory, "cargo"), f"cargo still present in PATH dir {directory}")

        proc = self._run_final_check(
            fix,
            fake_bin,
            self._default_args(ev_dir, expect_tests=3),
            exclude_cargo=True,
        )
        diag = f"rc={proc.returncode}\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        self.assertEqual(proc.returncode, 4, diag)
        self.assertIn("MISSING_TOOL cargo", proc.stderr, diag)
        self.assertNotIn(PASSED_MARKER, proc.stdout, diag)
        self.assertNotIn(FAILED_MARKER_PREFIX, proc.stdout, diag)

    def test_precondition_13_dirty_worktree_and_allow_dirty(self) -> None:
        work_base, fix, fake_bin, _head = self._build_fixture()
        with open(fix / "README.md", "ab") as handle:
            handle.write(b"\ndirty change\n")
        _generate_files_sha256(fix)

        ev_dirty = work_base / "ev_dirty"
        proc_dirty = self._run_final_check(
            fix,
            fake_bin,
            self._default_args(ev_dirty, expect_tests=3),
        )
        diag_dirty = f"rc={proc_dirty.returncode}\nSTDOUT:\n{proc_dirty.stdout}\nSTDERR:\n{proc_dirty.stderr}"
        self.assertEqual(proc_dirty.returncode, 4, diag_dirty)
        self.assertIn("DIRTY_WORKTREE", proc_dirty.stderr, diag_dirty)
        self.assertNotIn(PASSED_MARKER, proc_dirty.stdout, diag_dirty)
        self.assertNotIn(FAILED_MARKER_PREFIX, proc_dirty.stdout, diag_dirty)

        ev_allowed = work_base / "ev_allowed"
        proc_allowed = self._run_final_check(
            fix,
            fake_bin,
            self._default_args(ev_allowed, expect_tests=3, extra=["--allow-dirty"]),
        )
        diag_allowed = f"rc={proc_allowed.returncode}\nSTDOUT:\n{proc_allowed.stdout}\nSTDERR:\n{proc_allowed.stderr}"
        self.assertEqual(proc_allowed.returncode, 0, diag_allowed)
        self.assertIn(PASSED_MARKER, proc_allowed.stdout, diag_allowed)
        summary = json.loads((ev_allowed / "N7" / "final_summary.json").read_text(encoding="utf-8"))
        self.assertIs(summary.get("git", {}).get("git_dirty"), True, summary.get("git"))

    def test_precondition_14_usage_errors(self) -> None:
        work_base, fix, fake_bin, _head = self._build_fixture()
        ev_dir = work_base / "ev"

        proc_bad_ev = self._run_final_check(
            fix,
            fake_bin,
            self._default_args(ev_dir, expect_tests=3, extra=["--evidence", "N9=x"]),
        )
        diag_bad_ev = f"rc={proc_bad_ev.returncode}\nSTDOUT:\n{proc_bad_ev.stdout}\nSTDERR:\n{proc_bad_ev.stderr}"
        self.assertEqual(proc_bad_ev.returncode, 2, diag_bad_ev)
        self.assertNotIn(PASSED_MARKER, proc_bad_ev.stdout, diag_bad_ev)
        self.assertNotIn(FAILED_MARKER_PREFIX, proc_bad_ev.stdout, diag_bad_ev)

        proc_missing_dir = self._run_final_check(
            fix,
            fake_bin,
            ["--python", Path(sys.executable).as_posix(), "--expect-tests", "3"],
        )
        diag_missing = (
            f"rc={proc_missing_dir.returncode}\nSTDOUT:\n{proc_missing_dir.stdout}\nSTDERR:\n{proc_missing_dir.stderr}"
        )
        self.assertEqual(proc_missing_dir.returncode, 2, diag_missing)
        self.assertNotIn(PASSED_MARKER, proc_missing_dir.stdout, diag_missing)
        self.assertNotIn(FAILED_MARKER_PREFIX, proc_missing_dir.stdout, diag_missing)

    def test_precondition_15_no_version_binding(self) -> None:
        work_base, fix, fake_bin, _head = self._build_fixture()
        _rmtree_force(fix / ".git")
        release_manifest = fix / "release_manifest.json"
        if release_manifest.exists():
            release_manifest.unlink()

        ev_dir = work_base / "ev"
        proc = self._run_final_check(
            fix,
            fake_bin,
            self._default_args(ev_dir, expect_tests=3),
        )
        diag = f"rc={proc.returncode}\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        self.assertEqual(proc.returncode, 4, diag)
        self.assertIn("NO_VERSION_BINDING", proc.stderr, diag)
        self.assertNotIn(PASSED_MARKER, proc.stdout, diag)
        self.assertNotIn(FAILED_MARKER_PREFIX, proc.stdout, diag)


if __name__ == "__main__":
    unittest.main()
