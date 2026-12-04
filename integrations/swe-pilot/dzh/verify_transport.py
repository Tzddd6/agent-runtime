"""Compare raw engine output and exercise a real one-slot DZH queue on a disposable container."""
import json
import os
from pathlib import Path
from subprocess import PIPE, STDOUT, run
from concurrent.futures import ThreadPoolExecutor
import time
import uuid


def main():
    direct = os.environ["DZH_DOCKER"]
    container = os.environ["DZH_CONTAINER"]
    adapter = str(Path(__file__).with_name("dzh-docker"))
    trace = Path(os.environ["DZH_TRACE"])
    run_id = f"transport-{uuid.uuid4().hex}"
    env = dict(os.environ, DZH_RUN_ID=run_id)

    def call(executable, command):
        argv = [executable, "exec", "-w", "/tmp", "-e", "VALUE=hello", container, "sh", "-c", command]
        p = run(argv, stdout=PIPE, stderr=STDOUT, env=env, timeout=10)
        return p.returncode, p.stdout

    def events():
        return [r for r in (json.loads(line) for line in trace.read_text().splitlines()) if r.get("run") == run_id]

    cases = [
        ('printf "%s:%s" "$PWD" "$VALUE"', (0, b"/tmp:hello")),
        ("printf error >&2; exit 7", (7, b"error")),
        ('printf "COMPLETE_TASK_AND_SUBMIT_FINAL_OUTPUT\\nexample\\n"', (0, b"COMPLETE_TASK_AND_SUBMIT_FINAL_OUTPUT\nexample\n")),
        ("printf a; printf c", (0, b"ac")),
    ]
    for command, expected in cases:
        plain, scheduled = call(direct, command), call(adapter, command)
        assert expected == plain == scheduled, (expected, plain, scheduled)

    with ThreadPoolExecutor(2) as pool:
        long_action = pool.submit(call, adapter, 'sleep 0.7; echo first')
        deadline = time.monotonic() + 5
        while sum(row["event"] == "container_exec" for row in events()) < 5:
            if time.monotonic() > deadline:
                raise TimeoutError("first worker did not enter the container")
            time.sleep(.01)
        short_action = pool.submit(call, adapter, 'echo next')
        assert long_action.result() == (0, b"first\n") and short_action.result() == (0, b"next\n")
    rows = events()
    ids = {r["action_id"] for r in rows}
    assert len(ids) == 6
    for action_id in ids:
        span = [r for r in rows if r["action_id"] == action_id]
        assert [r["event"] for r in span] == ["queued", "allocated", "worker_spawn", "container_exec", "worker_exit", "completed"], span
        assert span[3]["container_pid"] > 0 and span[3]["host_cli_pid"] > 0
    max_wait = max(r.get("engine_wait_ms", 0) for r in rows)
    assert max_wait > 150, ("requires DZH_SLOTS=1", max_wait)
    print(json.dumps({"transport": "passed", "actions": 6, "run": run_id, "max_engine_wait_ms": max_wait}))


if __name__ == "__main__":
    main()
