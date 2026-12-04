"""Kill a real DZH broker and verify its segment recovery across two restarts."""

import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import platform
import signal
import socket
import subprocess
import time
import uuid

from measure_overhead import FLAGS, IMAGE, IMAGE_ID, sha
from replay_recovery import atomic_json, require


COMMANDS = (
    "printf 'committed segment zero\\n'",
    "sleep 4; printf 'resumed segment one\\n'",
    "printf 'final segment two\\n'",
)
EXPECTED = ["committed segment zero\n", "resumed segment one\n", "final segment two\n"]


def request(path, workflow, op, *, expect_error=False, **fields):
    data = json.dumps(dict(op=op, workflow_id=workflow, **fields)).encode() + b"\n"
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as channel:
        channel.settimeout(10)
        channel.connect(os.fspath(path))
        channel.sendall(data)
        channel.shutdown(socket.SHUT_WR)
        with channel.makefile("rb") as reply:
            message = json.load(reply)
    require(message.get("ok") is not expect_error, f"Unexpected response to {op}: {message}")
    if expect_error:
        require(message.get("ok") is False and bool(message.get("error")), f"Invalid failure response: {message}")
        return message["error"]
    require(message.get("ok") is True and "result" in message, f"Invalid success response: {message}")
    return message["result"]


def trace_rows(path):
    data = path.read_bytes()
    return [json.loads(line) for line in data[:data.rfind(b"\n")+1].splitlines() if line.strip()]


def starts(rows, workflow, segment):
    digest = sha(COMMANDS[segment].encode())
    return [row for row in rows if row.get("run") == workflow and row.get("event") == "container_exec"
            and row.get("command_sha256") == digest]


def wait_until(fetch, error, limit=20):
    until = time.monotonic() + limit
    while time.monotonic() < until:
        result = fetch()
        if result:
            return result
        time.sleep(0.025)
    raise TimeoutError(error)


class Broker:
    def __init__(self, binary, docker, bundle):
        self.binary = binary
        self.bundle = bundle
        self.socket = bundle / "dzh.sock"
        self.trace = bundle / "broker.jsonl"
        self.state = bundle / "workflows.json"
        self.environment = dict(os.environ, DZH_DOCKER=str(docker), DZH_SOCKET=str(self.socket),
                                DZH_TRACE=str(self.trace), DZH_SLOTS="1",
                                DZH_WORKFLOW_STATE=str(self.state), DZH_WORKFLOW_POLICY="dzh")
        self.process = None
        self.incarnation = 0

    def start(self, pause=None):
        require(self.process is None and len(os.fsencode(self.socket)) < 108, "Invalid broker startup")
        self.socket.unlink(missing_ok=True)
        self.incarnation += 1
        environment = self.environment.copy()
        environment.pop("DZH_WORKFLOW_TEST_PAUSE", None)
        if pause:
            environment["DZH_WORKFLOW_TEST_PAUSE"] = pause
        with (self.bundle / f"broker-{self.incarnation}.log").open("xb") as log:
            self.process = subprocess.Popen([self.binary], stdin=subprocess.DEVNULL,
                                            stdout=log, stderr=subprocess.STDOUT, env=environment)

        def ready():
            require(self.process.poll() is None, f"Broker {self.incarnation} exited before listening")
            return self.socket.is_socket()

        wait_until(ready, "Broker did not open Unix socket", limit=10)
        return self.process.pid

    def stop(self, killed=False):
        if self.process is None:
            return
        if self.process.poll() is None:
            self.process.kill() if killed else self.process.terminate()
        code = self.process.wait(timeout=15)
        self.process = None
        self.socket.unlink(missing_ok=True)
        if killed:
            require(code == -signal.SIGKILL, f"Fault did not kill the Rust broker: {code}")


class TestContainer:
    def __init__(self, docker):
        self.docker = docker
        self.ident = subprocess.check_output([docker, "run", "-d", "--pull=never", "--name", f"dzh-broker-fault-{uuid.uuid4().hex[:12]}",
                                               "-w", "/testbed", *FLAGS, IMAGE, "sleep", "2h"], text=True, timeout=60).strip()
        try:
            details = json.loads(subprocess.check_output([docker, "inspect", self.ident], timeout=15))[0]
            host = details["HostConfig"]
            require(details["Image"] == IMAGE_ID and (host["NetworkMode"], host["NanoCpus"], host["Memory"], host["PidsLimit"])
                    == ("none", 2_000_000_000, 4 * 1024 ** 3, 512), "Unexpected smoke image or Docker budget")
            limits = subprocess.check_output([docker, "exec", self.ident, "cat", "/sys/fs/cgroup/cpu.max",
                                              "/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/pids.max"], text=True, timeout=15)
            require(limits.splitlines() == ["200000 100000", "4294967296", "512"], "Unexpected effective container budget")
        except BaseException:
            self.remove()
            raise

    def remove(self):
        if self.ident is not None:
            subprocess.run([self.docker, "rm", "-f", self.ident], check=True, stdout=subprocess.DEVNULL, timeout=30)
            remaining = subprocess.check_output([self.docker, "ps", "-aq", "--filter", f"id={self.ident}"], timeout=15)
            require(not remaining.strip(), "Old test container remains after explicit removal")
            self.ident = None


def register(broker, workflow, container, input_sha256):
    plan = [dict(args=["exec", "-w", "/testbed", container, "bash", "-c", command], estimate_ms=estimate)
            for command, estimate in zip(COMMANDS, (300, 4300, 300))]
    return request(broker.socket, workflow, "register", input_sha256=input_sha256, container=container, segments=plan)


def publication(broker, workflow, input_sha256):
    return request(broker.socket, workflow, "publish", input_sha256=input_sha256)


def run(docker, binary, bundle, fault):
    broker = Broker(binary, docker, bundle)
    workflow = f"recover-{uuid.uuid4().hex}"
    input_sha256 = sha(json.dumps(dict(image=IMAGE_ID, commands=COMMANDS), sort_keys=True).encode())
    after_commit = fault == "after_commit"
    pause_at = None if fault == "active" else f"{workflow}:1:{fault}"
    refusal = None

    def status():
        result = request(broker.socket, workflow, "status")
        require(result["phase"] != "failed", f"Workflow failed: {result}")
        return result

    with ExitStack() as cleanup:
        original = TestContainer(docker)
        cleanup.callback(original.remove)
        old_id = original.ident
        cleanup.callback(broker.stop)
        first_pid = broker.start(pause_at)
        register(broker, workflow, old_id, input_sha256)
        request(broker.socket, workflow, "start")

        def fault_marker():
            return next((row for row in trace_rows(broker.trace) if row.get("workflow") == workflow
                         and row.get("event") == "workflow_test_pause" and row.get("segment") == 1
                         and row.get("phase") == fault), None)

        boundary_event = wait_until(fault_marker, f"Did not reach {fault} fault") if pause_at else None
        interrupted_events = wait_until(lambda: starts(trace_rows(broker.trace), workflow, 1),
                                        "Second segment did not enter original container")
        interrupted = status()
        state = interrupted["state"]
        committed = state["receipts"]
        require(len(interrupted_events) == 1 and interrupted["phase"] == "running"
                and [receipt["segment"] for receipt in committed] == ([0, 1] if after_commit else [0]),
                "Did not reach the expected receipt boundary on the second segment")
        active = state["active"]
        if after_commit:
            require(active is None, "Committed segment retained its lease")
            generation = committed[1]["generation"]
        else:
            require(active is not None and active["segment"] == 1 and active["container"] == old_id,
                    "Invalid durable lease before SIGKILL")
            generation = active["generation"]
        event = interrupted_events[0]
        require(generation > committed[0]["generation"] > 0 and event["container"] == old_id
                and event["container_pid"] > 0 and event["segment"] == 1 and event["generation"] == generation,
                "Fault evidence does not identify the actual old process")
        broker.stop(killed=True)

        second_pid = broker.start()
        stale = status()
        expected_phase = "idle" if after_commit else "stale"
        require(stale["phase"] == expected_phase and stale["state"]["receipts"] == committed
                and stale["state"]["active"] == active, "Restart did not restore the correct work boundary")
        parameters = dict(container=old_id, generation=generation)
        if active is not None:
            refusal = request(broker.socket, workflow, "reclaim", expect_error=True, **parameters)
            require(status()["state"] == stale["state"], "Refused reclaim altered durable state")
        original.remove()
        if active is not None:
            reclaimed = request(broker.socket, workflow, "reclaim", **parameters)
            require(reclaimed["state"]["active"] is None and reclaimed["state"]["receipts"] == committed,
                    "Lease reclaim changed committed results")

        replacement = TestContainer(docker)
        cleanup.callback(replacement.remove)
        new_id = replacement.ident
        require(new_id != old_id, "Recovery must use a newly prepared container")
        register(broker, workflow, new_id, input_sha256)
        request(broker.socket, workflow, "start")

        def completed():
            state = status()
            return state if state["phase"] == "complete" else None

        finished = wait_until(completed, "Replacement did not finish the outstanding groups")
        receipts = finished["state"]["receipts"]
        require([receipt["segment"] for receipt in receipts] == list(range(len(COMMANDS)))
                and receipts[:len(committed)] == committed and receipts[len(committed)]["generation"] > generation,
                "Resume did not retain receipts or advance generation")
        require([receipt["result"]["output"] for receipt in receipts] == EXPECTED
                and all(receipt["result"]["code"] == 0 for receipt in receipts), "Resumed output incorrect")
        require(finished["state"]["active"] is None, "Successful workflow retained an active lease")
        published = publication(broker, workflow, input_sha256)
        require(published["publication"]["id"] and published == publication(broker, workflow, input_sha256),
                "Logical publication changed on duplicate request")

        broker.stop()
        third_pid = broker.start()
        require(published == publication(broker, workflow, input_sha256), "Second restart changed the published report")
        current = status()
        require(current["phase"] == "complete" and current["state"] == published, "Second restart did not retain completed state")
        rows = trace_rows(broker.trace)
        executions = [[row["container"] for row in starts(rows, workflow, segment)] for segment in range(len(COMMANDS))]
        require(executions == [[old_id], [old_id] if after_commit else [old_id, new_id], [new_id]],
                "Unexpected segment starts in native Tool trace")
        publishes = [row for row in rows if row.get("workflow") == workflow and row.get("event") == "workflow_published"]
        require(len(publishes) == 1 and publishes[0]["publication"] == published["publication"],
                "Native trace does not show exactly one logical publication")
        require(len({first_pid, second_pid, third_pid}) == 3, "Broker restarts reused an existing process")

    summary = dict(host=platform.node(), kernel=platform.release(), workflow=workflow,
                   fault_signal="SIGKILL", fault_window=fault, killed_segment=1, killed_generation=generation,
                   native_trace=event, boundary_trace=boundary_event, broker_pids=[first_pid, second_pid, third_pid],
                   reclaim_refused_while_old_container_exists=refusal, old_container_removed=True,
                   replacement_container_removed=True, segment_start_counts=list(map(len, executions)),
                   receipt_generations=[receipt["generation"] for receipt in receipts],
                   publication_id=published["publication"]["id"], publication_after_restarts=published,
                   publication_repeat_verified=True, publication_trace=publishes[0])
    atomic_json(bundle / "summary.json", summary)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="remote SWE pilot installation")
    parser.add_argument("bundle", type=Path, help="fresh private output directory")
    parser.add_argument("--docker", type=Path)
    parser.add_argument("--broker", type=Path)
    parser.add_argument("--fault", choices=("active", "before_commit", "after_commit"), default="active")
    args = parser.parse_args()
    bundle = args.bundle.resolve()
    bundle.mkdir(mode=0o700, parents=True, exist_ok=True)
    require(not any(bundle.iterdir()), "Recovery smoke output directory must be empty")
    root = args.root.resolve()
    docker = (args.docker or root / "engine/bin/docker").resolve()
    broker = (args.broker or root / "dzh/target/release/examples/swe_tool").resolve()
    print(json.dumps(run(docker, broker, bundle, args.fault), indent=2))


if __name__ == "__main__":
    main()
