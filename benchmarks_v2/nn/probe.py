"""Short isolated diagnostics only. Reuse the full B-track sample definitions."""
import argparse
import hashlib
import json
from pathlib import Path
import sys
from types import SimpleNamespace
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from run_all import sample, prepare_delegation

DIAGNOSTICS = [
    ("B1", {"agents": 8}, "aios"),
    ("B2", {"urgent": 16, "background": 2, "slo_ms": 200}, "aios"),
    *(("B3", {"fault": f"F{i}", "healthy_branches": 8}, "aios") for i in range(1, 6)),
    ("B4", {"consumers": 8, "bytes": 8 * 2**20}, "aios"),
    ("B5A", {"concurrency": 32}, "aios"),
    *(("B6", {"ablation": f"A{i}"}, f"A{i}") for i in range(6)),
    ("B6", {"agents": 1, "ablation": "A6"}, "aios"),
    ("B6", {"agents": 1, "ablation": "A6"}, "python"),
]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--label", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--disable", choices=[f"A{i}" for i in range(1, 7)] + [f"B{i}" for i in range(1, 9)])
    parser.add_argument("--track", nargs="+", choices=("B1", "B2", "B3", "B4", "B5A", "B6"))
    parser.add_argument("--shared-put", action="store_true",
                        help="Stage large immutable bytes in a sealed memfd for --track B4 only")
    cli = parser.parse_args()
    if cli.shared_put and (cli.track != ["B4"] or cli.disable):
        parser.error("--shared-put requires --track B4 alone and cannot be combined with --disable")
    frozen = cli.root / "frozen" / cli.label
    args = SimpleNamespace(source=frozen / "src", artifacts=frozen / "artifacts", context_transport="sealed-arena",
                           v3=True, v0_compat=False, scratch=cli.root / "diagnostic", timeout=120, memory_mib=1536,
                           pids_max=768, docker_image="python@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016",
                           disabled=[cli.disable] if cli.disable else [], shared_put=cli.shared_put)
    ident = hashlib.sha256((frozen / "source.sha256").read_bytes()).hexdigest()
    root = prepare_delegation()
    failures = 0
    with cli.out.open("x") as stream:
        for track, params, arm in DIAGNOSTICS:
            if cli.track and track not in cli.track:
                continue
            name = "diag-" + uuid4().hex[:12]
            payload = sample(root, name, track, params, arm, args)
            result = dict(track=track, parameters=params, arm=arm, run_id=name, source=ident,
                          disabled=args.disabled, kind="diagnostic", **payload)
            if track == "B4":
                result["shared_put"] = cli.shared_put
            print(json.dumps(result, allow_nan=False), file=stream, flush=True)
            print(name, track, arm, payload["status"], flush=True)
            failures += payload["status"] != "measured"
    return int(bool(failures))


if __name__ == "__main__":
    sys.exit(main())
