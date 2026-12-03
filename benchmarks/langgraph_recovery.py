"""Run the same four order_service verifier groups with LangGraph's SQLite checkpointer."""

import argparse
from collections import Counter
from importlib.metadata import version
import json
import multiprocessing
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import tempfile
import time
from typing import TypedDict

ROOT = Path(__file__).resolve().parents[1]
GROUPS = ("public_0", "public_1", "heldout_0", "heldout_1")


class State(TypedDict):
    passed_tests: list[int]


def execute(directory, interrupt):
    from langgraph.checkpoint.sqlite import SqliteSaver
    from langgraph.graph import END, START, StateGraph

    def verify(index, state):
        with (directory / "attempts").open("a") as log:
            print(index, file=log, flush=True)
            os.fsync(log.fileno())
        if interrupt and index == 1:
            os.kill(os.getpid(), signal.SIGKILL)
        task = {"mode": "unittest", "workspace": str(directory),
                "test": "test_public.py" if index < 2 else "test_hidden.py", "shard": index % 2}
        result = subprocess.run(
            ["/usr/bin/python3", "-I", "-B", ROOT / "src/engineering_worker.py"],
            input=json.dumps(task), text=True, capture_output=True, check=True, timeout=10,
        )
        metrics = json.loads(result.stdout)
        if not metrics["success"] or metrics["skipped"]:
            raise RuntimeError(metrics)
        return {"passed_tests": [*state["passed_tests"], metrics["passed"]]}

    graph = StateGraph(State)
    previous = START
    for index, name in enumerate(GROUPS):
        def node(state: State, group=index):
            return verify(group, state)
        graph.add_node(name, node)
        graph.add_edge(previous, name)
        previous = name
    graph.add_edge(previous, END)
    db = sqlite3.connect(directory / "checkpoint.sqlite3", check_same_thread=False)
    try:
        db.execute("PRAGMA synchronous=FULL")
        app = graph.compile(checkpointer=SqliteSaver(db))
        config = {"configurable": {"thread_id": "order-service"}}
        initial = {"passed_tests": []} if interrupt else None
        result = app.invoke(initial, config, durability="sync")
        (directory / "result.json").write_text(json.dumps(result))
    finally:
        db.close()


def run_process(directory, interrupt):
    child = multiprocessing.get_context("spawn").Process(target=execute, args=(directory, interrupt))
    child.start()
    child.join(60)
    if child.is_alive():
        child.kill()
        child.join()
        raise TimeoutError("reference process exceeded 60 seconds")
    return child.exitcode


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    project = "order_service"
    files = json.loads((ROOT / "assets/engineering-reference.json").read_text())[project]["files"]
    tests = json.loads((ROOT / "assets/engineering-test-specs.json").read_text())[project]
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        (root / "tests").mkdir()
        for name, content in {**files, **tests}.items():
            (root / name).write_text(content, encoding="utf-8")
        if run_process(root, True) != -signal.SIGKILL:
            raise RuntimeError("reference did not stop at the second group")
        started = time.monotonic()
        if run_process(root, False) != 0:
            raise RuntimeError("reference could not resume from its checkpoint")
        wall_ms = round((time.monotonic() - started) * 1000, 2)
        counts = Counter(map(int, (root / "attempts").read_text().splitlines()))
        attempts = [counts[i] for i in range(len(GROUPS))]
        passed = json.loads((root / "result.json").read_text())["passed_tests"]
    if attempts != [1, 2, 1, 1] or passed != [2, 1, 1, 1]:
        raise RuntimeError(f"unexpected replay or result: attempts={attempts}, tests={passed}")
    report = {"langgraph": version("langgraph"), "sqlite_saver": version("langgraph-checkpoint-sqlite"),
              "sqlite": sqlite3.sqlite_version, "project": project, "groups": GROUPS,
              "attempts": attempts, "passed_tests": passed, "restart_to_exit_ms": wall_ms}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report))


if __name__ == "__main__":
    main()
