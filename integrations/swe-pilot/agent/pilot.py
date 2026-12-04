"""Run a single preregistered SWE-bench instance with the same upstream mini harness."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import time
from urllib.parse import urlsplit

os.environ.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")
os.environ.setdefault("MSWEA_SILENT_STARTUP", "1")
os.environ.setdefault("MSWEA_MODEL_RETRY_STOP_AFTER_ATTEMPT", "2")

from minisweagent import __version__
from minisweagent.agents.default import DefaultAgent
from minisweagent.config import get_config_from_spec
from minisweagent.exceptions import LimitsExceeded, Submitted
from minisweagent.models import get_model

from resident_dzh import docker_exec_args, exchange, make_environment


ROOT = Path(__file__).resolve().parent
REPLAY = [
    "git rev-parse HEAD && git status --porcelain --untracked-files=no",
    """python -c "import sympy; print(sympy.__version__, hasattr(sympy.Symbol('s'), '__dict__'))" """.strip(),
    "printf '%s\\n' pilot > /tmp/mini-boundary-observation",
    "cat /tmp/mini-boundary-observation && rm /tmp/mini-boundary-observation",
    "exit 17",
]


def dump(path, data):
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n")


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


class TimedEnvironment:
    """Observe actions while delegating execution and submission to upstream DockerEnvironment."""

    def __init__(self, delegate, path):
        self.delegate = delegate
        self.path = path
        self.count = 0

    def get_template_vars(self, **kwargs):
        return self.delegate.get_template_vars(**kwargs)

    def serialize(self):
        return self.delegate.serialize()

    def execute(self, action, cwd="", *, timeout=None):
        if self.count >= 30:
            raise LimitsExceeded({"role": "exit", "content": "Tool action limit reached",
                                  "extra": {"exit_status": "LimitsExceeded", "submission": ""}})
        self.count += 1
        record = {"seq": self.count, "command": action["command"], "start_ns": time.time_ns()}
        started = time.monotonic_ns()
        try:
            result = self.delegate.execute(action, cwd, timeout=timeout)
            record.update(returncode=result["returncode"], output_sha256=digest(result["output"]))
            if result.get("exception_info"):
                record["exception_info"] = result["exception_info"]
            return result
        except Submitted as exc:
            record.update(returncode=0, submission_sha256=digest(exc.messages[0]["extra"]["submission"]))
            raise
        finally:
            record["duration_ns"] = time.monotonic_ns() - started
            record["end_ns"] = time.time_ns()
            if action_id := getattr(self.delegate, "last_dzh_action_id", None):
                record["dzh_action_id"] = action_id
            with self.path.open("a") as trace:
                trace.write(json.dumps(record) + "\n")


def prepare(engine, container, task):
    """Limit git objects to one public base commit in this run's ephemeral container."""
    commit = task["base_commit"]
    if not re.fullmatch("[a-f0-9]{40}", commit):
        raise ValueError("Expected a full base commit hash")
    cmd = [
        engine, "exec", "-w", "/testbed", container, "bash", "-eu", "-c",
        """
        test -z "$(git status --porcelain --untracked-files=no)"
        git checkout -q --detach "$1"
        tmp=$(mktemp -d)
        git -C "$tmp" init -q
        git -C "$tmp" -c protocol.file.allow=always fetch -q --no-tags --depth=1 file:///testbed "$1"
        git -C "$tmp" checkout -q --detach FETCH_HEAD
        test "$(git -C "$tmp" rev-parse HEAD)" = "$1"
        mv .git "$tmp/image-git"
        mv "$tmp/.git" .git
        rm -rf "$tmp"
        git clean -ffdxq
        test "$(git rev-list --all --count)" = 1
        test -z "$(git remote)"
        test -z "$(git status --porcelain)"
        git rev-parse HEAD
        git rev-parse HEAD^{tree}
        """, "prepare", commit,
    ]
    return subprocess.run(cmd, capture_output=True, text=True, timeout=120, check=True).stdout.splitlines()


def read_validation_plan(path):
    plan = json.loads(path.read_text())
    if not isinstance(plan, dict) or set(plan) - {"segments", "deadline_ms", "restore_cost_ms"}:
        raise ValueError("Validation plan requires segments and accepts deadline_ms and restore_cost_ms")
    segments = plan.get("segments")
    if not isinstance(segments, list) or not 1 <= len(segments) <= 256:
        raise ValueError("Validation plan requires 1 to 256 segments")
    for index, segment in enumerate(segments, start=1):
        if not isinstance(segment, dict) or set(segment) != {"command", "estimate_ms"}:
            raise ValueError(f"Segment {index} requires command and estimate_ms")
        command = segment["command"]
        if not isinstance(command, str) or not command.strip() or "\0" in command:
            raise ValueError(f"Segment {index} requires a nonempty command")
        if type(segment["estimate_ms"]) is not int or not 0 < segment["estimate_ms"] < 2**64:
            raise ValueError(f"Segment {index} requires a positive integer estimate_ms")
    for key in ("deadline_ms", "restore_cost_ms"):
        if key not in plan:
            continue
        minimum = 1 if key == "deadline_ms" else 0
        if type(plan[key]) is not int or not minimum <= plan[key] < 2**64:
            raise ValueError(f"Invalid {key}; supply an integer number of milliseconds")
    return plan


def validation_worktree(engine, container, patch_path, tree):
    if patch_path is None:
        return tree, hashlib.sha256(b"").hexdigest(), None
    patch = patch_path.read_bytes()
    if not patch.strip():
        raise ValueError("Validation patch is empty")
    prefix = [engine, "exec", "-w", "/testbed"]
    subprocess.run([*prefix, "-i", container, "git", "apply", "-"], input=patch, timeout=60, check=True)
    output = subprocess.check_output(
        [*prefix, container, "bash", "-eu", "-c",
         """
         directory=$(mktemp -d)
         trap 'rm -rf -- "$directory"' EXIT
         export GIT_INDEX_FILE="$directory/index"
         git read-tree HEAD
         git add -A
         git write-tree
         git diff --cached --binary HEAD
         """],
        timeout=60,
    )
    worktree, diff = output.split(b"\n", 1)
    if not diff.strip():
        raise ValueError("Validation patch produced no Git diff")
    return worktree.decode("ascii"), hashlib.sha256(diff).hexdigest(), hashlib.sha256(patch).hexdigest()


class WorkflowRejected(RuntimeError):
    pass


def validate(env, engine, plan, patch_path, timeout, out, meta):
    worktree, diff_sha256, patch_sha256 = validation_worktree(engine, env.container_id, patch_path, meta["tree"])
    segments = []
    broker_segments = []
    for segment in plan["segments"]:
        args = docker_exec_args(env.config, "<container>", segment["command"], "")
        with_container = args.copy()
        container_index = len(args) - len(env.config.interpreter) - 2
        with_container[container_index] = env.container_id
        segments.append({"args": args, "estimate_ms": segment["estimate_ms"]})
        broker_segments.append({"args": with_container, "estimate_ms": segment["estimate_ms"]})
    manifest = {
        "version": 1, "image_id": meta["image_id"], "base": meta["base"],
        "base_tree": meta["tree"], "worktree_tree": worktree, "diff_sha256": diff_sha256,
        "patch_sha256": patch_sha256, "run_args": env.config.run_args, "segments": segments,
        "deadline_ms": plan.get("deadline_ms"), "restore_cost_ms": plan.get("restore_cost_ms", 0),
    }
    input_sha256 = digest(json.dumps(manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":")))
    meta.update(validation_input_sha256=input_sha256, validation_phase="submitting",
                validation_segments=len(segments), tool_actions=0, container_preserved=False)
    dump(out / "validation-manifest.json", {"workflow": env.run_id, "input_sha256": input_sha256, "manifest": manifest})
    deadline = time.monotonic() + timeout

    def request(op, **fields):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Validation wait deadline expired")
        payload = {"op": op, "workflow_id": env.run_id, **fields}
        reply = exchange(env.dzh_socket, payload, min(env.config.timeout, remaining))
        if not isinstance(reply, dict) or type(reply.get("ok")) is not bool:
            raise ValueError("Invalid DZH workflow response")
        if not reply["ok"]:
            raise WorkflowRejected(reply.get("error", "DZH workflow request failed"))
        return reply["result"]

    registered = request("register", input_sha256=input_sha256, container=env.container_id, segments=broker_segments,
                         deadline_ms=manifest["deadline_ms"], restore_cost_ms=manifest["restore_cost_ms"])
    if registered["phase"] != "complete":
        meta.update(container_preserved=True, validation_phase="starting")
        dump(out / "meta.json", meta)
        try:
            status = request("start")
        except WorkflowRejected:
            # An explicit broker response confirms this start was rejected before admission.
            meta["container_preserved"] = False
            raise
        while True:
            phase = status["phase"]
            state = status["state"]
            meta.update(validation_phase=phase, validation_receipts=len(state["receipts"]))
            if phase == "complete":
                meta["container_preserved"] = False
                break
            if phase in {"failed", "stale"}:
                meta["container_preserved"] = state["active"] is not None
                raise RuntimeError(status["error"] or f"DZH workflow entered {phase} state")
            if phase not in {"ready", "running"}:
                raise RuntimeError(f"Unexpected DZH workflow phase {phase}")
            time.sleep(max(0, min(0.1, deadline - time.monotonic())))
            status = request("status", brief=True)
    report = request("publish", input_sha256=input_sha256)
    receipts = report["receipts"]
    publication = report["publication"]
    if (report["workflow"] != env.run_id or report["manifest_sha256"] != input_sha256 or not publication["id"]
            or [receipt["segment"] for receipt in receipts] != list(range(len(segments)))
            or any(receipt["result"]["code"] != 0 for receipt in receipts)):
        raise ValueError("DZH returned an incomplete validation report")
    temporary = out / ".validation-report.json.tmp"
    dump(temporary, report)
    temporary.replace(out / "validation-report.json")
    meta.update(status="ValidationOK", validation_phase="complete", validation_receipts=len(receipts),
                validation_publication_id=publication["id"])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", required=True, choices=["replay", "agent", "validation"])
    parser.add_argument("--backend", required=True, choices=["direct", "dzh", "dzh-cli"])
    parser.add_argument("--image", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--engine", default=os.environ.get("DZH_DOCKER", "docker"))
    parser.add_argument("--dzh-executable", default=str(ROOT.parent / "dzh/dzh-docker"))
    parser.add_argument("--task", type=Path, default=ROOT / "task.json")
    parser.add_argument("--output", type=Path, default=ROOT / "runs")
    parser.add_argument("--validation-plan", type=Path)
    parser.add_argument("--validation-patch", type=Path)
    parser.add_argument("--validation-timeout", type=int, metavar="SECONDS")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,60}", args.run_id):
        parser.error("Use a filename-safe run ID")
    validation_plan = None
    if args.mode == "validation":
        if args.backend != "dzh" or not args.validation_plan:
            parser.error("Validation requires --backend dzh and --validation-plan FILE")
        if args.validation_timeout is not None and args.validation_timeout <= 0:
            parser.error("Use a positive --validation-timeout")
        try:
            validation_plan = read_validation_plan(args.validation_plan)
        except (OSError, ValueError) as exc:
            parser.error(str(exc))
    elif any(arg is not None for arg in (args.validation_plan, args.validation_patch, args.validation_timeout)):
        parser.error("Validation options require --mode validation")
    task = json.loads(args.task.read_text())
    if set(task) != {"instance_id", "repo", "base_commit", "problem_statement"}:
        raise ValueError("The runner accepts a public-only task projection")
    out = args.output / args.run_id
    out.mkdir(parents=True, exist_ok=False)
    cfg = get_config_from_spec("benchmarks/swebench")
    model_id = os.getenv("MODEL_ID") if args.mode != "validation" else None
    if args.mode == "agent":
        endpoint = os.environ["SWE_MODEL_BASE_URL"]
        parts = urlsplit(endpoint)
        if (not model_id or parts.scheme != "http" or parts.hostname not in {"localhost", "127.0.0.1", "::1"}
                or parts.username or parts.password or parts.query):
            raise ValueError("Configure MODEL_ID and a credential-free local HTTP relay URL")
        os.environ["OPENAI_API_KEY"] = os.getenv("SWE_MODEL_API_KEY", os.getenv("API_KEY", "loopback"))
        model_cfg = cfg["model"]
        model_cfg.update(model_name=model_id if model_id.startswith("openai/") else "openai/" + model_id,
                         cost_tracking="ignore_errors", model_class=os.getenv("SWE_MODEL_CLASS", "litellm"))
        model_cfg["model_kwargs"].update(api_base=endpoint, timeout=120, num_retries=0,
                                         max_completion_tokens=4096)
        model = get_model(config=model_cfg)
    engine = shutil.which(args.engine)
    if not engine:
        raise ValueError(f"Engine executable missing: {args.engine}")
    config = dict(cfg["environment"])
    config.update(image=args.image, run_args=["--rm", "--network=none", "--cpus=2",
                  "--memory=4g", "--pids-limit=512", "--cap-drop=ALL", "--security-opt=no-new-privileges"])
    start = time.monotonic()
    meta = {"run_id": args.run_id, "backend": args.backend, "mode": args.mode,
            "instance_id": task["instance_id"], "model_id": model_id, "mini_version": __version__,
            "problem_sha256": digest(task["problem_statement"]), "image": args.image,
            "started_utc": datetime.now(timezone.utc).isoformat(),
            "tool_action_budget": 30, "model_call_budget": 30}
    dump(out / "meta.json", meta)
    env = make_environment(args.backend, config, docker=engine, dzh_executable=args.dzh_executable,
                           dzh_socket=os.getenv("DZH_SOCKET", str(ROOT.parent / "dzh/run/scheduler.sock")),
                           run_id=args.run_id)
    try:
        instance = json.loads(subprocess.check_output([engine, "inspect", env.container_id]))[0]
        meta.update(container_id=env.container_id, image_id=instance["Image"],
                    resolved_network=instance["HostConfig"]["NetworkMode"])
        if meta["resolved_network"] != "none":
            raise RuntimeError("Sandbox networking was not disabled")
        meta["base"], meta["tree"] = prepare(engine, env.container_id, task)
        if args.mode == "validation":
            validate(env, engine, validation_plan, args.validation_patch, args.validation_timeout or 600, out, meta)
        elif args.mode == "replay":
            observer = TimedEnvironment(env, out / "actions.jsonl")
            results = [observer.execute({"command": c}) for c in REPLAY]
            if [r["returncode"] for r in results] != [0, 0, 0, 0, 17]:
                raise RuntimeError(f"Replay failure: {results}")
            dump(out / "replay.json", results)
            meta["status"] = "ReplayOK"
        else:
            observer = TimedEnvironment(env, out / "actions.jsonl")
            agent_cfg = dict(cfg["agent"])
            agent_cfg.update(step_limit=30, wall_time_limit_seconds=1800, output_path=out / "trajectory.json")
            agent = DefaultAgent(model, observer, **agent_cfg)
            info = agent.run(task["problem_statement"])
            patch = info.get("submission", "")
            (out / "submission.patch").write_text(patch)
            dump(out / "prediction.json", [{"instance_id": task["instance_id"], "model_patch": patch,
                                          "model_name_or_path": args.run_id}])
            meta.update(status=info["exit_status"], model_calls=agent.n_calls, patch_sha256=digest(patch))
        if args.mode != "validation":
            meta["tool_actions"] = observer.count
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        if args.mode != "validation":
            raise
        meta.update(status="ValidationAttention", validation_error=str(exc))
        raise SystemExit(f"Validation {args.run_id}: {exc}. Details in {out / 'meta.json'}") from exc
    finally:
        meta["elapsed_seconds"] = round(time.monotonic() - start, 3)
        dump(out / "meta.json", meta)
        if meta.get("container_preserved"):
            # Keep the live or unknown container available to the broker and a recovery operator.
            env.container_id = None
        elif env.container_id:
            try:
                removal = subprocess.run([engine, "rm", "-f", env.container_id], stdout=subprocess.DEVNULL,
                                         check=False, timeout=60)
            except (OSError, subprocess.TimeoutExpired):
                if args.mode == "validation":
                    meta["container_preserved"] = True
                    dump(out / "meta.json", meta)
                raise
            env.container_id = None
            if args.mode == "validation":
                meta["container_preserved"] = removal.returncode != 0
                dump(out / "meta.json", meta)
    print(json.dumps(meta, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
