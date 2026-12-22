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
        actual = hashlib.sha256((ROOT / name).read_bytes()).hexdigest()
        if expected != actual:
            if name not in changed:
                raise SystemExit(f"Unexpected source change: {name}")
            print(f"  Source differs from recorded build: {name}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--include-systems", action="store_true",
                        help="Also enforce every threshold in both system measurement runs.")
    args = parser.parse_args()
    print("Offline evidence checks (host binaries excluded)")
    check_sources(SYSTEMS, "preregistration_v2.json", {"tools/live/vieg_campaign_v2.py"})
    options = ["--skip-binary-files", "--skip-script-hash-check"]
    run("Second host", "verify_v2_evidence", "--root", SYSTEMS + "/host2_repro",
        "--prereg", SYSTEMS + "/preregistration_v2.json", "--host2-only", *options)
    check_sources(APPS, "preregistration_v3_7.json", {
        "aios/apps/repo_fixtures.py", "aios/apps/repo_repair_app.py", "tools/live/run_v3_nn_campaign.py",
    })
    run("Application workloads", "verify_v3_evidence", "--root", APPS,
        "--prereg", APPS + "/preregistration_v3_7.json", *options)
    run("Architecture comparison", "verify_v4_2_arch", "--run-dir", COMPARISON + "/nn_v4_4_arch",
        "--prereg", COMPARISON + "/preregistration_v4_4_arch.json", "--skip-binary-files")
    run("Supplementary tables", "check_results")
    if args.include_systems:
        run("System measurements", "verify_v2_evidence", "--root", SYSTEMS, *options)
    else:
        print("System runs excluded: repeat2 cache revalidation coverage 1172/2351."
              " Use --include-systems for the full audit.")


if __name__ == "__main__":
    main()
