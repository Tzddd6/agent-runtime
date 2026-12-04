#!/usr/bin/env python3
"""Single-build reproducible offline release packager for AIOS-Rust v0.2.0 R6.

Works from a vendored source tree without requiring ``.git``:
1. Verifies starting source tree integrity against ``FILES.sha256`` via ``tools/verify_tree.py``.
2. Copies clean sources into ``<out>/release_bundle/source/`` (excluding build/cache artifacts).
3. Runs ``cargo build --workspace --release --offline --locked``, ``cargo test --workspace --offline --locked``,
   and ``maturin build --release --offline --locked`` using a single shared ``CARGO_TARGET_DIR`` and an
   isolated empty ``CARGO_HOME`` with ``CARGO_NET_OFFLINE=true``.
4. Copies the 4 release binaries into ``<out>/release_bundle/bin/`` and checks ``ldd`` ABI allowlist.
5. Copies lifecycle/acceptance scripts into ``<out>/release_bundle/scripts/`` with LF endings & ``+x``.
6. Scans logs for secret patterns (``sk-``), writes ``RELEASE_MANIFEST.json`` and ``RELEASE.sha256``,
   and verifies ``sha256sum -c RELEASE.sha256``.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tools import acceptance_common, package_offline_release, verify_tree

BINARIES_LINUX = ("aiosd", "aios-model-service", "aios-worker")
BINARIES_WINDOWS = ("aiosd.exe", "aios-model-service.exe", "aios-worker.exe", "_aios_native.dll")
REVERIFY_SCRIPTS = (
    "verify_offline_release_lifecycle.sh",
    "FINAL_CHECK_RUST.sh",
    "phase3_delegated_run.sh",
)
CARGO_TEST_RESULT_RE = re.compile(
    r"^test result:\s+(ok|FAILED)\.\s+(\d+)\s+passed;\s+(\d+)\s+failed;\s+(\d+)\s+ignored;",
    re.MULTILINE,
)
SECRET_SCAN_PATTERNS = (
    ("sk_prefix", re.compile(r"sk-[A-Za-z0-9_-]{8,}")),
    ("private_key", re.compile(r"-----BEGIN (?:RSA |OPENSSH |EC )?PRIVATE KEY-----")),
)
EXCLUDED_DIR_NAMES = {"__pycache__", ".pytest_cache", ".mypy_cache", ".git"}


def fail(code: int, message: str) -> "NoReturn":  # type: ignore[name-defined]
    print(f"RELEASE_BUILD_ERROR: {message}", file=sys.stderr)
    raise SystemExit(code)


def parse_cargo_test_summary(log_text: str) -> dict:
    passed = failed = ignored = suites = 0
    suite_statuses = []
    for status, p_str, f_str, i_str in CARGO_TEST_RESULT_RE.findall(log_text):
        suites += 1
        p_n, f_n, i_n = int(p_str), int(f_str), int(i_str)
        passed += p_n
        failed += f_n
        ignored += i_n
        suite_statuses.append({"status": status, "passed": p_n, "failed": f_n, "ignored": i_n})
    return {
        "suites_ran": suites,
        "total_passed": passed,
        "total_failed": failed,
        "total_ignored": ignored,
        "suites": suite_statuses,
    }


def copy_clean_source(src_root: Path, dst_root: Path) -> int:
    copied = 0
    for cur_dir, dirnames, filenames in os.walk(src_root, followlinks=False):
        rel_dir = Path(cur_dir).relative_to(src_root)
        # Prune excluded directories in-place.
        pruned = []
        for d in sorted(dirnames):
            full_d = Path(cur_dir) / d
            if full_d.is_symlink():
                fail(1, f"symlink directory rejected in source tree: {full_d}")
            rel_child = (rel_dir / d).as_posix()
            if d in EXCLUDED_DIR_NAMES or rel_child == "rust/target" or rel_child.startswith("rust/target/"):
                continue
            pruned.append(d)
        dirnames[:] = pruned

        target_dir = dst_root / rel_dir
        target_dir.mkdir(parents=True, exist_ok=True)
        for fname in sorted(filenames):
            if fname.endswith((".pyc", ".pyo")):
                continue
            src_file = Path(cur_dir) / fname
            if src_file.is_symlink():
                fail(1, f"symlink file rejected in source tree: {src_file}")
            dst_file = target_dir / fname
            shutil.copy2(src_file, dst_file)
            copied += 1
    return copied


def scan_logs_for_secrets(paths: list[Path]) -> dict:
    findings = []
    scanned = 0
    for p in paths:
        if not p.is_file():
            continue
        scanned += 1
        text = p.read_bytes().decode("utf-8", errors="replace")
        for kind, rx in SECRET_SCAN_PATTERNS:
            for match in rx.finditer(text):
                findings.append(
                    {
                        "file": p.name,
                        "kind": kind,
                        "line": text.count("\n", 0, match.start()) + 1,
                        "length": len(match.group(0)),
                    }
                )
    return {"files_scanned": scanned, "findings_count": len(findings), "findings": findings}


def inspect_wheels(wheels_dir: Path) -> list[dict]:
    wheels = sorted(wheels_dir.glob("*.whl"))
    if not wheels:
        fail(1, f"no .whl produced in {wheels_dir}")
    records = []
    has_native = False
    platform_tag = "windows" if sys.platform == "win32" else "linux"
    allowed_re = package_offline_release.allowed_dependencies(platform=platform_tag)
    for whl in wheels:
        native_abi = []
        with zipfile.ZipFile(whl, "r") as zf:
            names = zf.namelist()
            native_members = [n for n in names if "_aios_native" in n and (n.endswith(".so") or n.endswith(".pyd"))]
            if native_members:
                has_native = True
            with tempfile.TemporaryDirectory() as td:
                for member in native_members:
                    extracted = Path(td) / Path(member).name
                    extracted.write_bytes(zf.read(member))
                    if sys.platform != "win32":
                        os.chmod(extracted, 0o755)
                    deps = package_offline_release.dynamic_dependencies(extracted, platform_tag)
                    abi_ok, unexpected = package_offline_release.abi_check(deps, allowed_re)
                    if not abi_ok:
                        fail(1, f"Wheel native member {member} failed ABI allowlist check: {unexpected} {deps}")
                    native_abi.append({"member": member, "abi_ok": abi_ok, "unexpected": unexpected, "dependencies": deps})
        records.append(
            {
                "filename": whl.name,
                "path": f"wheels/{whl.name}",
                "sha256": acceptance_common.sha256_file(whl),
                "bytes": whl.stat().st_size,
                "native_members": native_members,
                "native_abi": native_abi,
            }
        )
    if not has_native:
        fail(1, f"produced wheel(s) lack _aios_native extension module: {[w.name for w in wheels]}")
    return records


def write_release_sha256(bundle_dir: Path) -> tuple[Path, int]:
    sha_path = bundle_dir / "RELEASE.sha256"
    entries: list[tuple[str, str]] = []
    for item in sorted(bundle_dir.rglob("*")):
        if item.is_symlink():
            fail(1, f"symlink rejected in release bundle: {item}")
        if not item.is_file() or item == sha_path:
            continue
        rel = item.relative_to(bundle_dir).as_posix()
        entries.append((acceptance_common.sha256_file(item), rel))
    entries.sort(key=lambda pair: pair[1])
    content = "".join(f"{digest}  {rel}\n" for digest, rel in entries)
    sha_path.write_bytes(content.encode("utf-8"))
    return sha_path, len(entries)


def verify_release_sha256(bundle_dir: Path, sha_path: Path) -> dict:
    # Always verify in Python, and also run `sha256sum -c RELEASE.sha256` when available.
    lines = sha_path.read_text(encoding="utf-8").splitlines()
    verified = 0
    for line in lines:
        digest, rel = line.split("  ", 1)
        target = bundle_dir / rel
        if not target.is_file():
            fail(1, f"RELEASE.sha256 entry missing on disk: {rel}")
        actual = acceptance_common.sha256_file(target)
        if actual != digest:
            fail(1, f"RELEASE.sha256 digest mismatch for {rel}: {actual} != {digest}")
        verified += 1

    sha256sum_bin = shutil.which("sha256sum")
    sha256sum_exit = None
    if sha256sum_bin:
        proc = subprocess.run(
            [sha256sum_bin, "-c", sha_path.name],
            cwd=str(bundle_dir),
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=120,
        )
        sha256sum_exit = proc.returncode
        if proc.returncode != 0:
            fail(1, f"sha256sum -c RELEASE.sha256 failed:\n{proc.stdout}\n{proc.stderr}")
    return {"verified_files": verified, "sha256sum_checked": sha256sum_bin is not None, "sha256sum_exit": sha256sum_exit}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source-root",
        type=Path,
        default=Path(__file__).resolve().parents[1],
        help="vendored source root containing FILES.sha256 and rust/ (default: repo root)",
    )
    parser.add_argument("--out", type=Path, required=True, help="clean/empty output directory")
    parser.add_argument("--cargo-bin", type=Path, default=None, help="path to cargo binary")
    parser.add_argument("--python", type=Path, default=Path(sys.executable), help="Python interpreter for pyo3/maturin")
    parser.add_argument("--maturin", type=Path, default=None, help="path to maturin binary")
    parser.add_argument(
        "--exclude",
        action="append",
        default=[],
        help="additional verify_tree exclusion globs (rust/target is always excluded)",
    )
    args = parser.parse_args()

    source_root = args.source_root.resolve()
    out_dir = args.out.resolve()
    if out_dir.exists() and any(out_dir.iterdir()):
        fail(4, f"--out directory is not empty: {out_dir}")
    if not (source_root / "FILES.sha256").is_file():
        fail(4, f"missing FILES.sha256 in source root: {source_root}")
    if not (source_root / "rust" / "Cargo.lock").is_file():
        fail(4, f"missing rust/Cargo.lock in source root: {source_root}")

    excludes = tuple(dict.fromkeys(["rust/target", *args.exclude]))
    tree_report = verify_tree.verify(source_root, exclude=excludes)
    if not tree_report["ok"]:
        problems = {
            k: tree_report[k]
            for k in ("invalid_records", "mismatched", "missing", "untracked", "symlinks")
            if tree_report[k]
        }
        fail(1, f"source tree integrity check failed: {json.dumps(problems, ensure_ascii=False)[:1500]}")

    python_exe = args.python.resolve()
    if not python_exe.is_file():
        fail(4, f"python binary not found: {python_exe}")

    cargo_home = out_dir / "_cargo_home"
    target_dir = out_dir / "_target"
    logs_dir = out_dir / "_logs"
    bundle_dir = out_dir / "release_bundle"
    bundle_source = bundle_dir / "source"
    bundle_bin = bundle_dir / "bin"
    bundle_wheels = bundle_dir / "wheels"
    bundle_scripts = bundle_dir / "scripts"
    for d in (cargo_home, target_dir, logs_dir, bundle_source, bundle_bin, bundle_wheels, bundle_scripts):
        d.mkdir(parents=True, exist_ok=True)

    if any(cargo_home.iterdir()):
        fail(4, f"isolated CARGO_HOME is not empty: {cargo_home}")

    env, scrubbed = acceptance_common.scrubbed_env(
        os.environ,
        {
            "CARGO_HOME": str(cargo_home),
            "CARGO_NET_OFFLINE": "true",
            "CARGO_TARGET_DIR": str(target_dir),
            "PYO3_PYTHON": str(python_exe),
            "LANG": "C.UTF-8",
            "LC_ALL": "C.UTF-8",
        },
    )

    cargo_bin = str(args.cargo_bin.resolve()) if args.cargo_bin else (shutil.which("cargo", path=env.get("PATH")) or "")
    if not cargo_bin or not Path(cargo_bin).is_file():
        fail(4, "cargo binary not found; pass --cargo-bin")
    maturin_bin = str(args.maturin.resolve()) if args.maturin else (shutil.which("maturin", path=env.get("PATH")) or "")
    if not maturin_bin or not Path(maturin_bin).is_file():
        fail(4, "maturin binary not found; pass --maturin")

    rustc_bin = shutil.which("rustc", path=str(Path(cargo_bin).parent)) or shutil.which("rustc", path=env.get("PATH"))
    if rustc_bin:
        # Query sysroot under caller's original CARGO_HOME/RUSTUP_HOME before isolating CARGO_HOME.
        sysroot = subprocess.run([rustc_bin, "--print", "sysroot"], capture_output=True, text=True, timeout=60).stdout.strip()
        if sysroot and (Path(sysroot) / "bin" / Path(cargo_bin).name).is_file():
            sysroot_bin = Path(sysroot) / "bin"
            cargo_bin = str(sysroot_bin / Path(cargo_bin).name)
            env["PATH"] = os.pathsep.join([str(sysroot_bin), env.get("PATH", "")])
        else:
            env["PATH"] = os.pathsep.join([str(Path(cargo_bin).parent), env.get("PATH", "")])
    if "RUSTUP_HOME" in os.environ:
        env["RUSTUP_HOME"] = os.environ["RUSTUP_HOME"]

    copied_files = copy_clean_source(source_root, bundle_source)
    rust_dir = bundle_source / "rust"

    build_log = logs_dir / "cargo_build.log"
    test_log = logs_dir / "cargo_test.log"
    maturin_log = logs_dir / "maturin_build.log"

    build_res = acceptance_common.run_logged(
        [cargo_bin, "build", "--workspace", "--release", "--offline", "--locked"],
        env=env,
        cwd=str(rust_dir),
        log_path=build_log,
        timeout=3600,
    )
    if build_res["exit_code"] != 0 or build_res["timed_out"]:
        fail(1, f"cargo build failed (exit={build_res['exit_code']}); see {build_log}")

    test_res = acceptance_common.run_logged(
        [cargo_bin, "test", "--workspace", "--offline", "--locked"],
        env=env,
        cwd=str(rust_dir),
        log_path=test_log,
        timeout=3600,
    )
    test_log_text = test_log.read_text(encoding="utf-8", errors="replace")
    test_summary = parse_cargo_test_summary(test_log_text)
    if (
        test_res["exit_code"] != 0
        or test_res["timed_out"]
        or test_summary["total_failed"] != 0
        or test_summary["total_passed"] <= 0
    ):
        fail(1, f"cargo test failed (exit={test_res['exit_code']}, summary={test_summary}); see {test_log}")

    maturin_res = acceptance_common.run_logged(
        [
            maturin_bin,
            "build",
            "--release",
            "--offline",
            "--locked",
            "-m",
            "crates/aios-py/Cargo.toml",
            "--out",
            str(bundle_wheels),
            "-i",
            str(python_exe),
        ],
        env=env,
        cwd=str(rust_dir),
        log_path=maturin_log,
        timeout=3600,
    )
    if maturin_res["exit_code"] != 0 or maturin_res["timed_out"]:
        fail(1, f"maturin build failed (exit={maturin_res['exit_code']}); see {maturin_log}")

    wheel_records = inspect_wheels(bundle_wheels)

    # Copy binaries from shared target/release and run ABI allowlist check.
    release_dir = target_dir / "release"
    expected_bins = BINARIES_WINDOWS if sys.platform == "win32" else BINARIES_LINUX
    platform_tag = "windows" if sys.platform == "win32" else "linux"
    allowed_re = package_offline_release.allowed_dependencies(platform=platform_tag)
    binary_records = []
    for bname in expected_bins:
        src_bin = release_dir / bname
        if not src_bin.is_file():
            fail(1, f"expected release artifact missing: {src_bin}")
        dst_bin = bundle_bin / bname
        shutil.copy2(src_bin, dst_bin)
        if sys.platform != "win32":
            os.chmod(dst_bin, 0o755)
        deps = package_offline_release.dynamic_dependencies(dst_bin, platform_tag)
        abi_ok, unexpected = package_offline_release.abi_check(deps, allowed_re)
        binary_records.append(
            {
                "name": bname,
                "path": f"bin/{bname}",
                "sha256": acceptance_common.sha256_file(dst_bin),
                "bytes": dst_bin.stat().st_size,
                "abi_ok": abi_ok,
                "unexpected": unexpected,
                "dependencies": deps,
            }
        )
    if any(not b["abi_ok"] for b in binary_records):
        bad = [b["name"] for b in binary_records if not b["abi_ok"]]
        fail(1, f"ABI allowlist check failed for binaries: {bad}")

    # Copy re-verification scripts with LF line endings and +x mode.
    script_records = []
    for sname in REVERIFY_SCRIPTS:
        src_script = bundle_source / "tools" / sname
        if not src_script.is_file():
            fail(1, f"required re-verification script missing in source/tools/: {sname}")
        raw_text = src_script.read_bytes().decode("utf-8").replace("\r\n", "\n").replace("\r", "\n")
        dst_script = bundle_scripts / sname
        dst_script.write_bytes(raw_text.encode("utf-8"))
        if sys.platform != "win32":
            os.chmod(dst_script, 0o755)
        script_records.append(
            {
                "filename": sname,
                "path": f"scripts/{sname}",
                "sha256": acceptance_common.sha256_file(dst_script),
                "bytes": dst_script.stat().st_size,
                "lf_only": b"\r" not in dst_script.read_bytes(),
                "executable": sys.platform == "win32" or os.access(dst_script, os.X_OK),
            }
        )

    secret_scan = scan_logs_for_secrets([build_log, test_log, maturin_log])
    if secret_scan["findings_count"] > 0:
        fail(1, f"secret pattern detected in build logs: {secret_scan}")

    source_release_meta = None
    src_rel_manifest = bundle_source / "release_manifest.json"
    if src_rel_manifest.is_file():
        try:
            loaded = json.loads(src_rel_manifest.read_text(encoding="utf-8"))
            source_release_meta = {"git": loaded.get("git"), "cargo_lock_sha256": loaded.get("cargo_lock_sha256")}
        except Exception:
            source_release_meta = None

    manifest = {
        "schema": "aios.reproducible_release.v1",
        "generated_at_utc": acceptance_common.utc_now(),
        "source_root": str(source_root),
        "source_manifest_sha256": tree_report["manifest_sha256"],
        "source_verified_files": tree_report["verified_files"],
        "source_copied_files": copied_files,
        "source_release_metadata": source_release_meta,
        "isolated_cargo_home": True,
        "cargo_net_offline": True,
        "credentials_scrubbed": scrubbed,
        "steps": {
            "cargo_build": build_res,
            "cargo_test": test_res,
            "maturin_build": maturin_res,
        },
        "cargo_test_summary": test_summary,
        "binaries": binary_records,
        "abi_passed": all(b["abi_ok"] for b in binary_records),
        "wheels": wheel_records,
        "scripts": script_records,
        "secret_scan": secret_scan,
    }
    manifest_path = bundle_dir / "RELEASE_MANIFEST.json"
    acceptance_common.write_json(manifest_path, manifest)

    manifest_secret_scan = scan_logs_for_secrets([manifest_path])
    if manifest_secret_scan["findings_count"] > 0:
        fail(1, f"secret pattern detected in RELEASE_MANIFEST.json: {manifest_secret_scan}")

    sha_path, total_hashed = write_release_sha256(bundle_dir)
    verify_res = verify_release_sha256(bundle_dir, sha_path)

    print(
        json.dumps(
            {
                "ok": True,
                "release_bundle": str(bundle_dir),
                "release_manifest": str(manifest_path),
                "release_sha256": str(sha_path),
                "total_hashed_files": total_hashed,
                "sha256_verify": verify_res,
                "cargo_test_passed": test_summary["total_passed"],
                "cargo_test_failed": test_summary["total_failed"],
                "wheels": [w["filename"] for w in wheel_records],
                "binaries": [b["name"] for b in binary_records],
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
