#!/usr/bin/env bash
set -euo pipefail

# Priority 1 clean air-gapped release lifecycle verifier:
# SHA256 verify -> airgap check -> install revA (binaries + wheel) -> start & verify job+unpacked ZIP ->
# upgrade revA->revB & verify -> rollback revB->revA & verify.

BUNDLE_DIR="${1:?Usage: verify_offline_release_lifecycle.sh <release_bundle_dir> [work_prefix] [python_bin]}"
PREFIX="${2:-}"
PY_BIN="${3:-python3}"

BUNDLE_DIR="$(cd "$BUNDLE_DIR" && pwd)"
# Work in a fresh directory. Never remove caller-owned data on a repeated run.
if [[ -n "$PREFIX" ]]; then
  mkdir -m 700 -- "$PREFIX" || { echo "Choose a new work directory" >&2; exit 2; }
  PREFIX="$(cd "$PREFIX" && pwd -P)"
else
  PREFIX="$(mktemp -d "${TMPDIR:-/tmp}/vieg-lifecycle.XXXXXXXX")"
fi
printf 'Lifecycle evidence in %s\n' "$PREFIX"
mkdir -p "$PREFIX/releases/revA" "$PREFIX/releases/revB" "$PREFIX/data" "$PREFIX/work"

OUT_JSON="$PREFIX/r64_opt_p1_release_lifecycle.json"

# 1. Verify RELEASE.sha256 inside bundle
(cd "$BUNDLE_DIR" && sha256sum -c RELEASE.sha256 >/dev/null)
SHA_COUNT="$(wc -l < "$BUNDLE_DIR/RELEASE.sha256")"

# 2. Enforce air-gapped install env + probe external network block in unshare -Urn when supported
unset PYTHONOPTIMIZE
export PIP_NO_INDEX=1
export PIP_DISABLE_PIP_VERSION_CHECK=1
export http_proxy="http://127.0.0.1:1"
export https_proxy="http://127.0.0.1:1"
export HTTP_PROXY="http://127.0.0.1:1"
export HTTPS_PROXY="http://127.0.0.1:1"
export NO_PROXY="127.0.0.1,localhost"

AIRGAP_MODE="env_proxy_no_index"
if unshare -Urn "$PY_BIN" -c '
import socket, sys
s = socket.socket()
s.settimeout(0.5)
try:
    s.connect(("1.1.1.1", 443))
    sys.exit(2)
except OSError:
    sys.exit(0)
' >/dev/null 2>&1; then
  AIRGAP_MODE="linux_netns_unshare_urn_blocked"
fi

WHEEL_PATH="$(ls -1 "$BUNDLE_DIR"/wheels/*.whl | head -n 1)"
test -f "$WHEEL_PATH"

install_revision() {
  local rev="$1"
  local rel_dir="$PREFIX/releases/$rev"
  mkdir -p "$rel_dir/bin" "$rel_dir/pylib"
  cp "$BUNDLE_DIR"/bin/* "$rel_dir/bin/"
  chmod +x "$rel_dir/bin/aiosd" "$rel_dir/bin/aios-model-service" "$rel_dir/bin/aios-worker"
  "$PY_BIN" -m pip install --no-index --no-deps --no-build-isolation --force-reinstall \
    --target "$rel_dir/pylib" "$WHEEL_PATH" >/dev/null
  cp -a "$BUNDLE_DIR/source/aios" "$rel_dir/pylib/"
  cp -a "$BUNDLE_DIR/source/runtime" "$rel_dir/pylib/"
  cp -a "$BUNDLE_DIR/source/cerebrum" "$rel_dir/pylib/"
}

run_stage_check() {
  local stage="$1"
  local project="$2"
  local expect_prev_count="$3"
  "$PY_BIN" -B - "$PREFIX" "$BUNDLE_DIR" "$stage" "$project" "$expect_prev_count" "$PY_BIN" << 'PY'
import http.client
import io
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import zipfile

prefix = Path(sys.argv[1])
bundle = Path(sys.argv[2])
stage = sys.argv[3]
project = sys.argv[4]
expect_prev = int(sys.argv[5])
py_bin = sys.argv[6]

cur = prefix / "current"
pylib = cur / "pylib"
bin_dir = cur / "bin"
data_dir = prefix / "data"

# 1) Verify installed wheel imports cleanly offline
env_probe = dict(os.environ)
env_probe["PYTHONPATH"] = str(pylib)
env_probe["AIOS_BACKEND"] = "rust"
probe = subprocess.run(
    [py_bin, "-c", "import _aios_native, aios.backend as b; print(_aios_native.__file__, b.selected_backend)"],
    env=env_probe, capture_output=True, text=True, timeout=15
)
assert probe.returncode == 0, f"Wheel import failed in {stage}: {probe.stderr}"
assert str(pylib) in probe.stdout, f"Did not load _aios_native from installed wheel pylib: {probe.stdout}"

# 2) Start aiosd from current symlink
with socket.socket() as s:
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]

daemon_env = {
    "PATH": f"{bin_dir}:/usr/bin:/bin",
    "LANG": "C.UTF-8",
    "AIOS_BACKEND": "rust",
    "AIOS_PROJECT_ZIP_ALLOW_LANDLOCK_ENOSYS": os.environ.get("AIOS_PROJECT_ZIP_ALLOW_LANDLOCK_ENOSYS", "0"),
    "AIOS_ENGINEERING_PYTHON": py_bin,
    "AIOS_ENGINEERING_ROOT": str(bundle / "source"),
    "AIOS_WORKER_BIN": str(bin_dir / "aios-worker"),
    "AIOS_MODEL_SERVICE_BIN": str(bin_dir / "aios-model-service"),
    "PYTHONPATH": str(pylib),
}
proc = subprocess.Popen(
    [str(bin_dir / "aiosd"), "--port", str(port), "--data-dir", str(data_dir)],
    env=daemon_env,
    stdout=subprocess.PIPE,
    stderr=subprocess.PIPE,
    text=True,
)
try:
    deadline = time.monotonic() + 15.0
    status_obj = None
    while time.monotonic() < deadline:
        try:
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            conn.request("GET", "/api/status")
            resp = conn.getresponse()
            if resp.status == 200:
                status_obj = json.loads(resp.read().decode("utf-8"))
                conn.close()
                break
            conn.close()
        except Exception:
            time.sleep(0.1)
    assert status_obj is not None, f"{stage}: aiosd failed to become ready"
    csrf = status_obj["csrf"]
    existing_jobs = [j["id"] for j in status_obj.get("jobs", []) if j.get("status") == "succeeded"]
    assert len(existing_jobs) >= expect_prev, f"{stage}: expected >= {expect_prev} prior succeeded jobs, got {existing_jobs}"

    # Verify previously persisted job downloads still verify cleanly
    for old_id in existing_jobs:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        conn.request("GET", f"/api/jobs/{old_id}/download")
        r = conn.getresponse()
        zbytes = r.read()
        conn.close()
        assert r.status == 200 and len(zbytes) > 0, f"{stage}: prior job {old_id} download failed ({r.status})"

    # Submit new offline job and run unpacked unittest
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    conn.request(
        "POST",
        "/api/jobs",
        body=json.dumps({"preset": "engineering", "project": project, "deterministic_stub": True, "workers": 2}).encode("utf-8"),
        headers={"Content-Type": "application/json", "X-AgentRT-CSRF": csrf},
    )
    r = conn.getresponse()
    sub = json.loads(r.read().decode("utf-8"))
    conn.close()
    assert r.status == 200, f"{stage}: submit {project} failed: {r.status} {sub}"
    jid = sub["id"]

    job = None
    t1 = time.monotonic() + 30.0
    while time.monotonic() < t1:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        conn.request("GET", f"/api/jobs/{jid}")
        r = conn.getresponse()
        job = json.loads(r.read().decode("utf-8"))
        conn.close()
        if job.get("status") in ("succeeded", "failed", "interrupted"):
            break
        time.sleep(0.1)
    assert job and job.get("status") == "succeeded", f"{stage}: job {jid} failed: {job}"
    assert job["engineering"]["artifact"].get("zip_unpacked_test_passed") is True

    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    conn.request("GET", f"/api/jobs/{jid}/download")
    r = conn.getresponse()
    zbytes = r.read()
    conn.close()
    assert r.status == 200, f"{stage}: download failed {r.status}"

    with tempfile.TemporaryDirectory() as td:
        td_path = Path(td)
        with zipfile.ZipFile(io.BytesIO(zbytes), "r") as zf:
            zf.extractall(td_path)
        u_proc = subprocess.run(
            [py_bin, "-X", "utf8", "-m", "unittest", "discover", "-s", str(td_path / "tests"), "-v"],
            cwd=str(td_path),
            env={"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "PYTHONPATH": str(td_path / "src")},
            capture_output=True, text=True, timeout=15,
        )
        assert u_proc.returncode == 0, f"{stage}: unpacked test failed:\n{u_proc.stdout}\n{u_proc.stderr}"

    rec_path = prefix / "work" / f"{stage}.json"
    rec_path.write_text(json.dumps({
        "stage": stage,
        "release_target": str(cur.resolve()),
        "project": project,
        "job_id": jid,
        "zip_bytes": len(zbytes),
        "unpacked_unittest_ok": True,
        "prior_jobs_verified": len(existing_jobs),
    }, indent=2), encoding="utf-8")
finally:
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
PY
}

# 3. Install & Start revA
install_revision "revA"
ln -sfn "$PREFIX/releases/revA" "$PREFIX/current"
run_stage_check "install_start_revA" "order_service" 0

# 4. Upgrade revA -> revB
install_revision "revB"
ln -sfn "$PREFIX/releases/revB" "$PREFIX/current"
run_stage_check "upgrade_revB" "pricing" 1

# 5. Rollback revB -> revA
ln -sfn "$PREFIX/releases/revA" "$PREFIX/current"
run_stage_check "rollback_revA" "intervals" 2

"$PY_BIN" -B - "$PREFIX" "$BUNDLE_DIR" "$SHA_COUNT" "$AIRGAP_MODE" "$WHEEL_PATH" "$OUT_JSON" << 'PY'
import json, sys
from pathlib import Path

prefix, bundle, sha_cnt, airgap, wheel_path, out_json = sys.argv[1:]
stages = []
for name in ("install_start_revA", "upgrade_revB", "rollback_revA"):
    stages.append(json.loads((Path(prefix) / "work" / f"{name}.json").read_text(encoding="utf-8")))
summary = {
    "schema": "aios.r64_opt.release_lifecycle.v1",
    "passed": True,
    "bundle_dir": bundle,
    "sha256_entries_verified": int(sha_cnt),
    "airgap_mode": airgap,
    "wheel_installed": Path(wheel_path).name,
    "stages": stages,
}
Path(out_json).write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
print("LIFECYCLE_VERIFY_OK:", json.dumps(summary, ensure_ascii=False))
PY
