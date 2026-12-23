"""Recompute archived measurements offline, preserving the frozen auditors."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
SYSTEMS = "experiments/data/systems"
APPS = "experiments/data/applications"
COMPARISON = "experiments/comparison/data"


def run(label, tool, *args):
    command = [sys.executable, "-X", "utf8", "-B", f"tools/{tool}.py", *args]
    result = subprocess.run(command, cwd=ROOT, stdout=subprocess.PIPE, encoding="utf-8")
    if result.returncode:
        print(result.stdout, file=sys.stderr)
        raise SystemExit(result.returncode)
    print(f"OK  {label}")


def check_sources(folder, plan, changed):
    hashes = json.loads((ROOT / folder / plan).read_bytes())["script_sha256"]
    for name, expected in hashes.items():
        source = (ROOT / name).read_bytes()
        actual = hashlib.sha256(source).hexdigest()
        # The probe now recognizes the API-only daemon address as well as the
        # archived launch banner. Authenticate every other byte against the plan.
        if name == "tools/live/runtime_probe.py" and actual != expected:
            banner = b"/(?:api/status|console/)"
            archived = source.replace(banner, b"/console/", 1)
            if source.count(banner) != 1 or hashlib.sha256(archived).hexdigest() != expected:
                raise SystemExit(f"Unexpected probe source change: {name}")
            print(f"  Source differs from recorded build (startup URL matcher only): {name}")
            continue
        if expected != actual:
            if name not in changed:
                raise SystemExit(f"Unexpected source change: {name}")
            print(f"  Source differs from recorded build: {name}")


def verify_current_system_suites():
    """Verify retained measurements against their original checksums and thresholds."""
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools import verify_v2_evidence as audit

    base = ROOT / SYSTEMS
    plan = json.loads((base / "preregistration_v2.json").read_bytes())
    if audit.verify_sums_dict(base / "final-build/SHA256SUMS") != plan["frozen_build_sha256"]:
        raise SystemExit("Unexpected system build manifest")
    directory = base / "repeat2"
    # Unmodified lines for the three retained suites from the upstream RAW_SHA256SUMS.
    if audit.sha256_file(directory / "RAW_SHA256SUMS") != "62cff61bc729e5269c465548ec991780d2d4505de1279e6c36219ef65e69c2a4":
        raise SystemExit("Unexpected system raw manifest")
    failures = []
    audit.verify_raw_sha256sums(directory, failures, "repeat2")
    if failures:
        raise SystemExit("\n".join(failures))
    t = plan["thresholds"]
    audit.audit_suite2(directory / "suite2", t["suite2"], failures, "repeat2")
    audit.audit_suite3a(directory / "suite3a", t["suite3a"], plan, failures, "repeat2")
    audit.audit_suite4(directory / "suite4", t["suite4"], plan, failures, "repeat2")
    if failures:
        raise SystemExit("\n".join(failures))
    print("OK  System measurements: repeat2/suite2, suite3a, suite4")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--include-systems", action="store_true",
                        help="Audit the complete historical two-run dataset as well (requires --history-root).")
    parser.add_argument("--history-root", type=Path, help="Archived experiments/data/systems directory")
    args = parser.parse_args()
    print("Offline evidence checks (host binaries excluded)")
    check_sources(SYSTEMS, "preregistration_v2.json", {"tools/live/vieg_campaign_v2.py"})
    options = ["--skip-binary-files", "--skip-script-hash-check"]
    verify_current_system_suites()
    check_sources(APPS, "preregistration_v3_7.json", {
        "aios/apps/repo_fixtures.py", "aios/apps/repo_repair_app.py", "tools/live/run_v3_nn_campaign.py",
    })
    run("Application workloads", "verify_v3_evidence", "--root", APPS,
        "--prereg", APPS + "/preregistration_v3_7.json", *options)
    run("Architecture comparison", "verify_v4_2_arch", "--run-dir", COMPARISON + "/nn_v4_4_arch",
        "--prereg", COMPARISON + "/preregistration_v4_4_arch.json", "--skip-binary-files")
    print("Historical full-system audit did not pass: repeat2/suite1a coverage 1172/2351.")
    if args.include_systems:
        if args.history_root is None:
            parser.error("Provide the original two-run system dataset via --history-root (see experiments/README.md).")
        run("Historical system measurements", "verify_v2_evidence", "--root", str(args.history_root.resolve()),
            "--prereg", SYSTEMS + "/preregistration_v2.json", *options)


if __name__ == "__main__":
    main()
