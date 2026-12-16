"""Shared client, prompt builders, external publish sink, and test runners for LangGraph baselines."""
from __future__ import annotations

from dataclasses import dataclass
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from typing import Any, Dict, List, Optional, Tuple

from openai import DefaultHttpxClient, OpenAI

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from aios.apps.repo_fixtures import (
    REPOS,
    apply_module_updates,
    apply_valid_module_updates,
    materialize_repo,
    package_verified_zip,
    read_repo_snapshot,
    run_repo_tests_sandboxed,
)
from aios.apps.repo_repair_app import (
    _build_patch_messages,
    _build_planner_prompt,
    _extract_python_code,
)


def extract_spawn_plan(response_text: str) -> List[Dict[str, Any]]:
    """Parses dynamic planner JSON `{spawn_tasks: [...]}` identically to VIEG."""
    text = response_text.strip()
    if text.startswith("```"):
        text = re.sub(r"^```(?:json)?\s*", "", text)
        text = re.sub(r"\s*```$", "", text)
    start = text.find("{")
    end = text.rfind("}")
    if start < 0 or end < start:
        raise ValueError("Planner output missing JSON object")
    obj = json.loads(text[start : end + 1])
    tasks = obj.get("spawn_tasks")
    if not isinstance(tasks, list) or not tasks:
        raise ValueError("Planner JSON missing non-empty spawn_tasks")
    return tasks


def run_repo_tests_unsandboxed(repo_dir: Path, timeout_secs: float = 10.0) -> Dict[str, Any]:
    """Plain Python unittest subprocess runner WITHOUT OS Landlock/namespace sandbox.

    Used ONLY by `LangGraph-stock` to accurately measure default execution isolation.
    """
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "LANG": "C.UTF-8",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONPATH": str(repo_dir / "src"),
    }

    def _run_one(test_rel: str) -> Dict[str, Any]:
        cmd = [sys.executable, "-B", "-m", "unittest", test_rel, "-v"]
        try:
            proc = subprocess.run(
                cmd,
                cwd=str(repo_dir),
                env=env,
                capture_output=True,
                text=True,
                timeout=timeout_secs,
                check=False,
            )
            combined = f"{proc.stdout}\n{proc.stderr}".strip()
            m = re.search(r"Ran\s+(\d+)\s+test", combined)
            tests_run = int(m.group(1)) if m else 0
            return {
                "suite": test_rel,
                "success": proc.returncode == 0 and tests_run > 0,
                "returncode": proc.returncode,
                "tests_run": tests_run,
                "sandbox_backend": "python_subprocess_no_os_sandbox",
                "output_tail": combined[-2000:],
                "timed_out": False,
            }
        except subprocess.TimeoutExpired as exc:
            return {
                "suite": test_rel,
                "success": False,
                "returncode": -1,
                "tests_run": 0,
                "sandbox_backend": "python_subprocess_no_os_sandbox",
                "output_tail": f"Timed out after {timeout_secs}s: {exc}",
                "timed_out": True,
            }

    pub = _run_one("tests/test_public.py")
    hid = _run_one("tests/test_hidden.py")
    return {
        "success": bool(pub["success"] and hid["success"]),
        "public": pub,
        "heldout": hid,
        "sandbox_backend": "python_subprocess_no_os_sandbox",
    }


def package_verified_zip_stock(
    repo_dir: Path,
    repo_name: str,
    workflow_id: str,
    unified_diff: str,
    test_report: Dict[str, Any],
    out_zip_path: Path,
) -> Dict[str, Any]:
    """Creates deliverable ZIP and verifies unpacked archive WITHOUT aios-worker sandbox."""
    import tempfile
    import zipfile

    out_zip_path.parent.mkdir(parents=True, exist_ok=True)
    snap = read_repo_snapshot(repo_dir, repo_name)
    manifest = {
        "workflow_id": workflow_id,
        "repo": repo_name,
        "source_tree_sha256": snap["source_sha256"],
        "tests_passed": bool(test_report.get("success")),
        "sandbox_backend": test_report.get("sandbox_backend"),
        "files_sha256": {},
    }
    with zipfile.ZipFile(out_zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for p in sorted(repo_dir.rglob("*")):
            if p.is_file() and "__pycache__" not in p.parts:
                rel = p.relative_to(repo_dir).as_posix()
                data = p.read_bytes()
                manifest["files_sha256"][rel] = hashlib.sha256(data).hexdigest()
                zf.writestr(rel, data)
        zf.writestr("REPAIR_DIFF.patch", unified_diff)
        zf.writestr("MANIFEST.json", json.dumps(manifest, indent=2, sort_keys=True))

    with tempfile.TemporaryDirectory(prefix="zip_retest_stock_") as tmp:
        unpack = Path(tmp) / repo_name
        with zipfile.ZipFile(out_zip_path, "r") as zf:
            zf.extractall(unpack)
        retest = run_repo_tests_unsandboxed(unpack)

    zip_sha = hashlib.sha256(out_zip_path.read_bytes()).hexdigest()
    return {
        "workflow_id": workflow_id,
        "repo": repo_name,
        "zip_path": str(out_zip_path),
        "zip_sha256": zip_sha,
        "zip_bytes": out_zip_path.stat().st_size,
        "source_tree_sha256": snap["source_sha256"],
        "zip_retest_passed": bool(retest["success"]),
        "zip_retest": retest,
    }


class ExternalPublishSink:
    """Append-only external ground-truth ledger recording physical publish calls.

    Lives intentionally outside LangGraph checkpoints and outside `SideEffectLedger`
    so automated audits count true physical side effects (and duplicates) across SIGKILL.
    """

    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def record(self, publish_key: str, *, system: str, repo: str, stage: int, zip_sha256: str) -> Dict[str, Any]:
        entry = {
            "ts": round(time.time(), 4),
            "pid": os.getpid(),
            "system": system,
            "publish_key": publish_key,
            "repo": repo,
            "stage": stage,
            "zip_sha256": zip_sha256,
        }
        line = json.dumps(entry, sort_keys=True) + "\n"
        with self.path.open("a", encoding="utf-8") as fh:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
            try:
                fh.write(line)
                fh.flush()
                os.fsync(fh.fileno())
            finally:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
        return entry

    def entries_for_key(self, publish_key: str) -> List[Dict[str, Any]]:
        if not self.path.is_file():
            return []
        out = []
        for raw in self.path.read_text(encoding="utf-8").splitlines():
            if raw.strip():
                row = json.loads(raw)
                if row.get("publish_key") == publish_key:
                    out.append(row)
        return out


@dataclass
class GateLLMClient:
    """OpenAI SDK client calling the shared ViegGateV2 loopback proxy."""

    base_url: str
    api_key: str
    model: str
    timeout_sec: float = 60.0

    def __post_init__(self):
        self._client = OpenAI(
            base_url=self.base_url,
            api_key=self.api_key,
            timeout=self.timeout_sec,
            max_retries=0,
            http_client=DefaultHttpxClient(trust_env=False),
        )

    def chat(
        self,
        messages: List[Dict[str, str]],
        *,
        max_tokens: int = 2048,
        temperature: float = 0.0,
        reasoning_effort: str = "low",
    ) -> str:
        resp = self._client.chat.completions.create(
            model=self.model,
            messages=messages,
            temperature=temperature,
            max_tokens=max_tokens,
            extra_body={"reasoning_effort": reasoning_effort},
        )
        return resp.choices[0].message.content or ""
