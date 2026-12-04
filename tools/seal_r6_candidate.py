"""Create a version-bound release manifest from the artifacts that will be shipped."""

import argparse
import json
from pathlib import Path
import platform
import re
import subprocess
import sys

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from tools.acceptance_common import git_binding, sha256_file, utc_now
from tools.package_offline_release import describe_build_artifacts, write_manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release-root", required=True, type=Path)
    parser.add_argument("--metadata", required=True, type=Path)
    parser.add_argument("--cargo-test-log", required=True, type=Path)
    args = parser.parse_args()
    root = args.release_root.resolve()
    source = root / "source"
    build_log = args.cargo_test_log.read_text(encoding="utf-8")
    cases = re.findall(r"^test result: (\w+)\. (\d+) passed; (\d+) failed; (\d+) ignored", build_log, re.M)
    if not cases or any(result != "ok" or fail != "0" or skip != "0" for result, _, fail, skip in cases):
        parser.error("Cargo test did not produce a zero-failure, zero-ignored summary")
    passed = sum(int(count) for _, count, _, _ in cases)
    artifacts, missing = describe_build_artifacts(json.loads(args.metadata.read_text()), root / "target")
    if len(artifacts) != 4 or missing or any(not entry["abi_ok"] for entry in artifacts):
        parser.error(f"released artifact or ABI check failed: {missing}, {artifacts}")
    wheels = sorted((root / "wheels").glob("*.whl"))
    if len(wheels) != 1:
        parser.error("expected one native Python wheel")
    git = git_binding(source)
    if not git["git_commit"] or git["git_dirty"]:
        parser.error("expected a clean candidate source commit")
    payload = write_manifest(source)
    wheel = wheels[0]
    manifest = {
        "schema": "aios.offline_release.v1",
        "version": "0.2.0-R6.4",
        "generated_at_utc": utc_now(),
        "overall": "complete",
        "git": git,
        "source_payload": payload,
        "toolchain": {
            "rustc": subprocess.check_output(["rustc", "--version"], text=True).strip(),
            "cargo": subprocess.check_output(["cargo", "--version"], text=True).strip(),
            "python": platform.python_version(),
            "platform": platform.platform(),
            "isolated_cargo_home": True,
        },
        "cargo_lock_sha256": sha256_file(source / "rust/Cargo.lock"),
        "artifacts": artifacts,
        "missing_artifacts": missing,
        "wheels": [{"path": wheel.relative_to(root).as_posix(), "sha256": sha256_file(wheel),
                    "bytes": wheel.stat().st_size}],
        "tests": {"cargo_build": "pass", "cargo_test": "pass", "cargo_passed": passed},
    }
    (source / "release_manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n"
    )
    files = write_manifest(source)
    print(json.dumps({"commit": git["git_commit"], "files": files, "cargo_passed": passed}))


if __name__ == "__main__":
    main()
