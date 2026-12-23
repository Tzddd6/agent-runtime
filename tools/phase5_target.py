"""Isolated targets shared by the Phase 5 API and pressure-test runners."""

from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import file_digest
from importlib.machinery import EXTENSION_SUFFIXES
import json
import os
from pathlib import Path
from queue import Empty, Queue
import re
import signal
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread
from urllib.request import ProxyHandler, build_opener

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))


@dataclass
class Target:
    base_url: str
    data_dir: Path
    identity: dict
    console: object = None


def add_target_arguments(parser):
    parser.add_argument("--target", choices=("python", "facade", "aiosd"), default="python")
    parser.add_argument("--out", type=Path)
    parser.add_argument("--aiosd", type=Path)
    parser.add_argument("--cgroup-root", type=Path)


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def linux_port_owner(pid, port):
    """Match the listener inode against the launched process's socket descriptors."""
    if sys.platform != "linux":
        return None
    process = Path("/proc") / str(pid)
    try:
        process_table = process / "net" / "tcp"
        table = process_table if process_table.is_file() else Path("/proc/net/tcp")
        with table.open() as connections:
            inodes = {
                fields[9] for line in connections
                if len(fields := line.split()) > 9 and fields[1] == f"0100007F:{port:04X}"
                and fields[3] == "0A"
            }
        descriptors = (process / "fd").iterdir()
        for entry in descriptors:
            try:
                target = os.readlink(entry)
            except FileNotFoundError:
                continue
            if target.startswith("socket:[") and target[8:-1] in inodes:
                return True
        return False
    except (FileNotFoundError, PermissionError):
        return None


def listening_identity(pid, port):
    owns_listener = linux_port_owner(pid, port)
    if owns_listener is False:
        raise RuntimeError("The reported port does not belong to the launched target PID")
    return {
        "pid": pid, "port": port, "linux_listener_inode_verified": owns_listener,
        "base_url": f"http://127.0.0.1:{port}",
    }


def linux_child_roles(pid):
    """Observe direct children across every Linux thread; keep only known role names."""
    if sys.platform != "linux":
        return None
    tasks_path = Path("/proc") / str(pid) / "task"
    try:
        threads = list(tasks_path.iterdir())
    except OSError:
        return None
    observed = False
    children = set()
    for thread in threads:
        try:
            children.update(int(value) for value in (thread / "children").read_text().split())
        except OSError:
            continue
        observed = True
    if not observed:
        return None
    roles = []
    for child in sorted(children):
        try:
            executable = (Path("/proc") / str(child) / "comm").read_text().strip()
        except OSError:
            continue
        role = {"aios-model-serv": "model-service", "aios-model-service": "model-service",
                "aios-worker": "worker"}.get(executable, "other")
        roles.append({"pid": child, "role": role})
    return roles


def listener_closed(port):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.5):
            return False
    except ConnectionRefusedError:
        return True


def stop_process(proc):
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM) if os.name != "nt" else proc.terminate()
        try:
            proc.wait(timeout=12)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            raise RuntimeError("aiosd did not terminate within 12 seconds")


@contextmanager
def standalone(args, data_dir, out_dir):
    exe = (args.aiosd or PROJECT_ROOT / "rust" / "target" / "release" / ("aiosd.exe" if os.name == "nt" else "aiosd")).resolve()
    if not exe.is_file():
        raise RuntimeError("aiosd binary missing; build it or pass --aiosd")
    argv = [str(exe), "--port", "0", "--data-dir", str(data_dir), "--policy", "fifo"]
    if args.cgroup_root:
        argv += ["--cgroup-root", str(args.cgroup_root)]
    stdout_log = out_dir / "target.stdout.log"
    with (out_dir / "target.stderr.log").open("w", encoding="utf-8") as error_log:
        proc = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=error_log, text=True, encoding="utf-8")
        lines = Queue()
        reader = None
        port = None
        try:
            def read_stdout():
                with stdout_log.open("w", encoding="utf-8") as log:
                    for line in proc.stdout:
                        log.write(line)
                        log.flush()
                        lines.put(line)
                lines.put(None)

            reader = Thread(target=read_stdout, daemon=True)
            reader.start()
            try:
                line = lines.get(timeout=12)
            except Empty as exc:
                raise RuntimeError("aiosd readiness timed out") from exc
            match = re.fullmatch(r"http://127\.0\.0\.1:([1-9][0-9]{0,4})/(?:api/status|console/)", (line or "").strip())
            if not match or proc.poll() is not None:
                raise RuntimeError(f"aiosd did not report a live loopback listener (exit={proc.poll()})")
            port = int(match[1])
            if port > 65535:
                raise RuntimeError("aiosd reported an invalid port")
            identity = listening_identity(proc.pid, port)
            with build_opener(ProxyHandler({})).open(identity["base_url"] + "/core/status", timeout=5) as response:
                core = json.load(response)
            identity.update(target="aiosd", executable=exe.name, executable_sha256=digest(exe),
                            runtime_available=core.get("runtime_available"),
                            child_roles=linux_child_roles(proc.pid))
            if core.get("integration_pending"):
                identity["integration_pending"] = core["integration_pending"]
            yield Target(identity["base_url"], data_dir, identity)
        finally:
            children = linux_child_roles(proc.pid)
            try:
                stop_process(proc)
            finally:
                if reader:
                    reader.join(timeout=3)
                proc.stdout.close()
                receipt = {
                    "exit_code": proc.returncode,
                    "listener_closed": listener_closed(port) if port else None,
                    "child_roles_before_shutdown": children,
                    "child_pids_remaining": None if children is None else [
                        child["pid"] for child in children if (Path("/proc") / str(child["pid"])).exists()
                    ],
                }
                (out_dir / "target.exit.json").write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
            if receipt["listener_closed"] is False or receipt["child_pids_remaining"]:
                raise RuntimeError("Target left an open listener or an observed child process")
        if proc.returncode:
            raise RuntimeError(f"aiosd exited with status {proc.returncode}")


def loaded_extension_identity(package):
    for name in (package.__name__ + "._aios_native", package.__name__):
        module = sys.modules.get(name)
        filepath = getattr(module, "__file__", None)
        if filepath and filepath.endswith(tuple(EXTENSION_SUFFIXES)):
            path = Path(filepath).resolve(strict=True)
            prefix = Path(sys.prefix).resolve()
            display = (f"<python-prefix>/{path.relative_to(prefix).as_posix()}"
                       if path.is_relative_to(prefix) else f"<extension-dir>/{path.name}")
            return {"extension": path.name, "extension_path": display, "extension_sha256": digest(path)}
    raise RuntimeError("The Phase 5 native module has no loaded compiled extension")


@contextmanager
def facade_or_python(args, data_dir):
    expected = "rust" if args.target == "facade" else "python"
    os.environ["AIOS_BACKEND"] = expected
    from aios.backend import selected_backend, native_extension
    from runtime.launch import AIOSKernelRuntime
    from runtime.web import NativeConsole, create_server

    if selected_backend != expected:
        raise RuntimeError(f"Loaded backend {selected_backend!r}; expected {expected!r}")
    if expected == "rust" and not hasattr(native_extension, "AxumServerHandle"):
        raise RuntimeError("The loaded Rust extension lacks the Phase 5 AxumServerHandle")
    cgroup = str(args.cgroup_root) if args.cgroup_root else None
    with AIOSKernelRuntime(storage_root=str(data_dir / "storage"), cgroup_root=cgroup, log_mode="silent") as kernel:
        console = NativeConsole(kernel, data_dir / "jobs")
        try:
            with create_server(console, port=0) as server:
                worker = Thread(target=server.serve_forever, name="phase5-target", daemon=True)
                worker.start()
                try:
                    identity = listening_identity(os.getpid(), server.server_port)
                    identity.update(target=args.target, backend=expected,
                                    child_roles=[{"role": "model-service", "pid": console.model_service.process.pid}])
                    if expected == "rust":
                        identity.update(loaded_extension_identity(native_extension),
                                        server_class=type(server).__name__)
                    yield Target(identity["base_url"], data_dir, identity, console)
                finally:
                    server.shutdown()
                    worker.join(timeout=12)
                    if worker.is_alive():
                        raise RuntimeError("Target server did not shut down within 12 seconds")
        finally:
            console.close()
        identity["cleanup"] = {
            "listener_closed": listener_closed(identity["port"]),
            "server_thread_stopped": not worker.is_alive(),
            "model_service_stopped": not console.model_service.process.is_alive(),
        }
        if not all(identity["cleanup"].values()):
            raise RuntimeError("The listener, server thread or target-owned model-service was not reclaimed")


@contextmanager
def launch_target(args, out_dir):
    out_dir = Path(out_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="p5-") as directory:
        data_dir = Path(directory)
        launcher = standalone(args, data_dir, out_dir) if args.target == "aiosd" else facade_or_python(args, data_dir)
        receipt = out_dir / "target.json"
        target = None
        try:
            with launcher as target:
                receipt.write_text(json.dumps(target.identity, indent=2) + "\n", encoding="utf-8")
                yield target
        finally:
            if target is not None:
                receipt.write_text(json.dumps(target.identity, indent=2) + "\n", encoding="utf-8")
