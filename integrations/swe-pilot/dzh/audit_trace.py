"""Join one genuine mini-SWE-agent trace to DZH Tool lifecycles without copying prompts or commands."""
from collections import defaultdict
import argparse
import hashlib
import json
from pathlib import Path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("run_dir", type=Path)
    parser.add_argument("engine_trace", type=Path)
    args = parser.parse_args()
    meta = json.loads((args.run_dir / "meta.json").read_text())
    executions = [json.loads(s) for s in (args.run_dir / "actions.jsonl").read_text().splitlines()]
    spans = defaultdict(list)
    for line in args.engine_trace.read_text().splitlines():
        event = json.loads(line)
        if event.get("run") == meta["run_id"]:
            spans[event["action_id"]].append(event)
    assert len(executions) == meta["tool_actions"] == len(spans) > 0
    remaining = dict(spans)
    trace = []
    for action in executions:
        digest = hashlib.sha256(action["command"].encode()).hexdigest()
        matches = [(key, span) for key, span in remaining.items()
                   if span[0]["command_sha256"] == digest
                   and action["start_ns"] <= span[0]["unix_ns"] <= action["end_ns"]]
        assert len(matches) == 1, ("ambiguous or missing span", action["seq"], len(matches))
        key, span = matches[0]
        del remaining[key]
        assert [row["event"] for row in span] == ["queued", "allocated", "worker_spawn", "container_exec", "worker_exit", "completed"]
        queued, allocated, spawned, running, exited, completed = span
        assert spawned["host_cli_pid"] == running["host_cli_pid"] == exited["host_cli_pid"] > 0
        assert running["container_pid"] > 0 and completed["scheduler_status"] == 200
        assert running["container"] == meta["container_id"] and exited["code"] == action["returncode"]
        trace.append({"seq": action["seq"], "command_sha256": digest, "syscall_id": queued["syscall_id"],
                      "action_id": key, "host_cli_pid": spawned["host_cli_pid"], "container_pid": running["container_pid"],
                      "exit_code": exited["code"], "scheduler_wait_ms": completed["engine_wait_ms"],
                      "scheduler_turnaround_ms": completed["turnaround_ms"]})
    assert not remaining
    print(json.dumps({"run_id": meta["run_id"], "image_id": meta["image_id"], "tree": meta["tree"],
                      "actions_verified": len(trace), "trace": trace}, indent=2))


if __name__ == "__main__":
    main()
