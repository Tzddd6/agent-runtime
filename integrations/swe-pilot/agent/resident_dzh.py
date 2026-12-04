"""Use the DZH Tool socket from the mini-SWE-agent process."""

import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import time
import uuid

from minisweagent.environments.docker import DockerEnvironment


def docker_exec_args(config, container, command, cwd):
    args = ["exec", "-w", cwd or config.cwd]
    for key in config.forward_env:
        if (value := os.getenv(key)) is not None:
            args.extend(["-e", f"{key}={value}"])
    for key, value in config.env.items():
        args.extend(["-e", f"{key}={value}"])
    return [*args, container, *config.interpreter, command]


def request_tool(socket_path, run_id, action_id, args, timeout):
    argv = json.dumps(args, ensure_ascii=False).encode()
    request = {
        "run": run_id,
        "action": action_id,
        "argv_sha256": hashlib.sha256(argv).hexdigest(),
        "command_sha256": hashlib.sha256(args[-1].encode()).hexdigest(),
        "args": args,
        "client_pid": os.getpid(),
    }
    result = exchange(socket_path, request, timeout)
    if not isinstance(result, dict) or type(result.get("code")) is not int or not isinstance(result.get("output"), str):
        raise ValueError("Invalid DZH tool response")
    return result


def exchange(socket_path, request, timeout):
    deadline = time.monotonic() + timeout
    response = bytearray()
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as channel:
        channel.settimeout(max(0.0, deadline - time.monotonic()))
        channel.connect(socket_path)
        channel.settimeout(max(0.0, deadline - time.monotonic()))
        channel.sendall(json.dumps(request, ensure_ascii=False).encode() + b"\n")
        channel.shutdown(socket.SHUT_WR)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("DZH response deadline expired")
            channel.settimeout(remaining)
            chunk = channel.recv(64 * 1024)
            if not chunk:
                break
            response.extend(chunk)
    return json.loads(response)


class ReusableDockerEnvironment(DockerEnvironment):
    def __init__(self, *, container_id=None, **config):
        self.existing_container_id = container_id
        super().__init__(**config)

    def _start_container(self):
        if self.existing_container_id is None:
            super()._start_container()
        else:
            self.container_id = self.existing_container_id

    def cleanup(self):
        if self.existing_container_id is None:
            super().cleanup()


class ResidentDZHEnvironment(ReusableDockerEnvironment):
    """Retain Docker container management and mini's submission semantics."""

    def __init__(self, *, dzh_socket, run_id, **config):
        self.dzh_socket = os.fspath(dzh_socket)
        self.run_id = run_id
        self.last_dzh_action_id = None
        super().__init__(**config)

    def register_validation(self, input_sha256, segments, *, deadline_ms=None, restore_cost_ms=0):
        """Register an ordered plan of independently rerunnable validation commands."""
        assert self.container_id, "Container not started"
        return self.workflow_request(
            "register", input_sha256=input_sha256, container=self.container_id,
            segments=[{"args": docker_exec_args(self.config, self.container_id, command, ""),
                       "estimate_ms": estimate_ms} for command, estimate_ms in segments],
            deadline_ms=deadline_ms, restore_cost_ms=restore_cost_ms,
        )

    def workflow_request(self, op, **fields):
        reply = exchange(self.dzh_socket, {"op": op, "workflow_id": self.run_id, **fields},
                         self.config.timeout)
        if not isinstance(reply, dict) or type(reply.get("ok")) is not bool:
            raise ValueError("Invalid DZH workflow response")
        if not reply["ok"]:
            raise RuntimeError(reply.get("error", "DZH workflow request failed"))
        return reply["result"]

    def execute(self, action, cwd="", *, timeout=None):
        assert self.container_id, "Container not started"
        command = action.get("command", "")
        args = docker_exec_args(self.config, self.container_id, command, cwd)
        timeout = timeout or self.config.timeout
        self.last_dzh_action_id = uuid.uuid4().hex
        try:
            result = request_tool(self.dzh_socket, self.run_id, self.last_dzh_action_id, args, timeout)
            output = {"output": result["output"].replace("\r\n", "\n").replace("\r", "\n"),
                      "returncode": result["code"], "exception_info": ""}
        except TimeoutError:
            exc = subprocess.TimeoutExpired([self.config.executable, *args], timeout)
            output = self._transport_error(exc)
        except (OSError, ValueError) as exc:
            output = self._transport_error(exc)
        self._check_finished(output)
        return output

    @staticmethod
    def _transport_error(exc):
        return {"output": "", "returncode": -1,
                "exception_info": f"An error occurred while executing the command: {exc}",
                "extra": {"exception_type": type(exc).__name__,
                          "execution_state": "unknown"}}


def make_environment(backend, config, *, docker, dzh_executable=None, dzh_socket=None, run_id=None,
                     container_id=None):
    config = {**config, "executable": docker}
    config.pop("environment_class", None)
    if backend == "direct":
        if container_id is not None:
            return ReusableDockerEnvironment(container_id=container_id, **config)
        return DockerEnvironment(**config)
    if backend not in {"dzh", "dzh-cli"}:
        raise ValueError(f"Unknown backend: {backend}")
    socket_path = dzh_socket or os.getenv("DZH_SOCKET")
    run_id = run_id or os.getenv("DZH_RUN_ID")
    if not socket_path or not run_id:
        raise ValueError("DZH requires a socket path and run ID")
    if backend == "dzh":
        return ResidentDZHEnvironment(dzh_socket=socket_path, run_id=run_id, container_id=container_id, **config)
    adapter = str(dzh_executable or Path(__file__).resolve().parents[1] / "dzh" / "dzh-docker")
    os.environ.update(DZH_DOCKER=str(docker), DZH_SOCKET=os.fspath(socket_path), DZH_RUN_ID=run_id)
    config["executable"] = adapter
    if container_id is not None:
        return ReusableDockerEnvironment(container_id=container_id, **config)
    return DockerEnvironment(**config)
