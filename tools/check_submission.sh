#!/usr/bin/env bash
# Run from a clean Linux source tree with the test venv active.
set -euo pipefail
umask 077
root=$(cd "$(dirname "$0")/.." && pwd -P)
cd "$root"
py=$(command -v python3)
if [[ $EUID == 0 || $(uname -s) != Linux ]]; then
  echo "Use an unprivileged Linux account with systemd user delegation." >&2
  exit 2
fi
"$py" -B tools/verify_tree.py --root .
"$py" -B experiments/verify.py
"$py" -B -c 'import pytest, langgraph.graph, langgraph.checkpoint.sqlite, openai'
work=$(mktemp -d "${VIEG_TMPDIR:-/var/tmp}/vieg-check.XXXXXXXX")
echo "Evidence directory: $work"
case "$work/" in "$root/"*) echo "Choose VIEG_TMPDIR outside the checkout." >&2; exit 2 ;; esac
mkdir "$work/src" "$work/cargo" "$work/records"
# Copy only verified inputs, preserving the original checkout and excluding .git.
tar --exclude=./.git -cf - . | tar -C "$work/src" -xf -
cd "$work/src"
"$py" -B tools/verify_tree.py --root . > "$work/records/manifest.json"
bin="$work/src/rust/target/release"
toolchain=$(rustc --print sysroot)/bin
unit=(systemd-run --user --wait --pipe --collect -p PrivateNetwork=yes -p Delegate=yes
      -p MemorySwapMax=0 --working-directory="$PWD")
clean=(/usr/bin/env -i "PATH=$toolchain:$PATH" "HOME=$HOME" "LANG=C.UTF-8"
       "CARGO_NET_OFFLINE=true" "CARGO_HOME=$work/cargo" "CARGO_TARGET_DIR=$PWD/rust/target"
       "PYO3_PYTHON=$py" "PYTHONDONTWRITEBYTECODE=1" "PIP_NO_INDEX=1")
"${unit[@]}" -p CPUQuota=400% -p MemoryMax=6G "${clean[@]}" /bin/bash -euc '
  test "$(ls /sys/class/net)" = lo
  test -z "$(ls -A "$CARGO_HOME")"
  cd rust
  rustc -V
  cargo -V
  export CARGO_BUILD_JOBS=4 CARGO_INCREMENTAL=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0
  PYO3_BUILD_EXTENSION_MODULE=1 cargo build --workspace --release --offline --locked
  cargo build --offline --locked --release -p aios-web --example live_admission
  cargo test --workspace --offline --locked
' 2>&1 | tee "$work/records/rust.log"

sha256sum "$bin"/{aiosd,aios-model-service,aios-worker,aios-worker-v3,aios-psi-preempt,examples/live_admission} > "$work/records/binaries.sha256"
"${unit[@]}" -p CPUQuota=200% -p MemoryMax=3G "${clean[@]}" \
  "AIOS_PROJECT_ZIP_ALLOW_LANDLOCK_ENOSYS=${AIOS_PROJECT_ZIP_ALLOW_LANDLOCK_ENOSYS:-0}" \
  "$py" -B - "$work/records" "$bin" <<'PY'
import os, shutil, site, subprocess, sys
from pathlib import Path
sys.path.insert(0, "benchmarks_v2")
from isolation import prepare_delegation
records, binaries = map(Path, sys.argv[1:])
workers = prepare_delegation() / "workers"
workers.mkdir()
(workers / "cgroup.subtree_control").write_text("+cpu +memory +pids")
# Install the freshly built ABI3 module privately so the shared-memory
# regression and its child process use this exact native extension.
sdk = records.parent / "sdk"
subprocess.run([sys.executable, "-m", "venv", "--without-pip", sdk], check=True)
python = sdk / "bin/python"
lib = Path(subprocess.check_output([python, "-c", "import sysconfig; print(sysconfig.get_path('platlib'))"], text=True).strip())
(lib / "dependencies.pth").write_text("\n".join(site.getsitepackages()) + "\n")
shutil.copyfile(binaries / "lib_aios_native.so", lib / "_aios_native.so")
subprocess.run([python, "-I", "-B", "-c",
                "import _aios_native as n; assert n.NATIVE_API_VERSION == 1"], check=True)
os.environ["AIOS_TEST_CGROUP_ROOT"] = str(workers)
os.environ["AIOS_WORKER_BIN"] = str(binaries / "aios-worker")
os.environ["AIOS_MODEL_SERVICE_BIN"] = str(binaries / "aios-model-service")
def check(name, *args):
    print("Checking", name, flush=True)
    with (records / (name + ".log")).open("wb") as log:
        result = subprocess.run([python, "-B", *args], stdout=log, stderr=subprocess.STDOUT)
    if result.returncode:
        raise SystemExit(f"{name} failed, see {records}/{name}.log")
    if any(p.is_dir() for p in workers.iterdir()):
        raise SystemExit(f"{name} left worker subgroups")
check("python", "-m", "pytest", "-p", "no:cacheprovider", "tests", "tools/live", "tools/nn", "-q", "-ra", "--junitxml", records / "tests.xml")
check("chat", "tools/validate_native_chat.py", binaries / "aiosd")
check("engineering", "tools/validate_native_engineering.py", "--binary", binaries / "aiosd",
      "--save-zip", records / "order.zip",
      "--cgroup-root", workers, "--concurrency-check")
check("hardening", "tools/test_linux_hardening.py", "--cgroup-root", workers,
      "--out", records / "hardening.json", "--chaos-rounds", "60")
check("wal", "tools/verify_wal_crash_recovery.py", "--source-root", Path.cwd(),
      "--aiosd", binaries / "aiosd", "--worker", binaries / "aios-worker",
      "--model-service", binaries / "aios-model-service", "--cgroup-root", workers,
      "--out", records / "wal.json")
PY
tail -n 8 "$work/records/python.log"
echo "Offline checks completed. Inspect test counts and skips in $work/records."
