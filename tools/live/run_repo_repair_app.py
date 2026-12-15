"""CLI user entrypoint for the end-to-end Multi-Agent Multi-File Repo Repair App."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
import tempfile

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from aios.apps.repo_fixtures import REPOS, find_aios_worker_binary
from aios.apps.repo_repair_app import (
    AiosClient,
    run_constrained_batch_comparison,
    run_repo_lifecycle,
    run_repo_stage,
)


def main() -> int:
    parser = argparse.ArgumentParser(description="AIOS/VIEG End-to-End Multi-File Repo Repair App")
    parser.add_argument("--aiosd-url", required=True, help="Base URL of running aiosd (e.g. http://127.0.0.1:8080)")
    parser.add_argument("--csrf-token", default=os.environ.get("AIOSD_CSRF_TOKEN", ""))
    parser.add_argument("--repo", default="all", help="Repository name (order_service, inventory_ledger, rate_gateway, invoice_engine, or 'all')")
    parser.add_argument("--stage", default="all", choices=["1", "2", "3", "all"], help="Lifecycle stage(s) to run")
    parser.add_argument("--model", default=os.environ.get("AIOS_REPAIR_MODEL", "step-5"))
    parser.add_argument("--batch", action="store_true", help="Also run constrained joint2 vs fifo batch admission")
    parser.add_argument("--cpu-cap", type=int, default=1000)
    parser.add_argument("--mem-cap", type=int, default=512)
    parser.add_argument("--call-cap", type=int, default=14)
    parser.add_argument("--out", default="", help="Output directory for summary JSON & ZIP deliverables")
    args = parser.parse_args()

    out_dir = Path(args.out) if args.out else Path(tempfile.mkdtemp(prefix="aios_repo_app_"))
    out_dir.mkdir(parents=True, exist_ok=True)

    client = AiosClient(args.aiosd_url, csrf_token=args.csrf_token, timeout=180.0)
    worker_bin = find_aios_worker_binary()

    repo_names = list(REPOS) if args.repo == "all" else [args.repo]
    reports = {}
    for name in repo_names:
        if args.stage == "all":
            reports[name] = run_repo_lifecycle(
                client,
                name,
                out_dir / name,
                model_name=args.model,
                worker_binary=worker_bin,
            )
        else:
            reports[name] = run_repo_stage(
                client,
                name,
                out_dir / name,
                stage=int(args.stage),
                tenant_id=f"cli_{name}",
                epoch=int(args.stage),
                min_valid_epoch=int(args.stage),
                model_name=args.model,
                worker_binary=worker_bin,
            )

    summary: dict = {"repos": reports}
    if args.batch:
        summary["constrained_batch"] = run_constrained_batch_comparison(
            client,
            out_dir / "batch",
            model_name=args.model,
            cpu_milli=args.cpu_cap,
            memory_mib=args.mem_cap,
            calls=args.call_cap,
        )

    out_json = out_dir / "repo_repair_summary.json"
    out_json.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"summary_path": str(out_json), "repos": list(reports)}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
