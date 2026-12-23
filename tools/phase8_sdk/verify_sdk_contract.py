"""Replay the Cerebrum business contract over local, callback and TCP entrances."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import threading
from queue import Queue, Empty
from urllib.error import HTTPError
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
FIELDS = ("start_times", "end_times", "waiting_times", "turnaround_times")


def check(value, message):
    if not value:
        raise AssertionError(message)


def exercises(client, entry, report):
    from cerebrum.llm.apis import LLMResponse
    from cerebrum.memory.apis import MemoryResponse
    from cerebrum.storage.apis import StorageResponse
    from cerebrum.tool.apis import ToolResponse

    def shape(raw, response_type, code=200):
        value = raw["response"]
        if entry == "local":
            check(isinstance(value, response_type), "unexpected local response type")
            metrics = raw
            value = value.to_dict()
        else:
            metrics = raw["metrics"]
            check(metrics["slices"] == len(metrics["start_times"]), "slice count mismatch")
        check(isinstance(raw["syscall_id"], (int, str)), "missing syscall ID")
        check(all(isinstance(metrics[key], list) for key in FIELDS), "missing timing arrays")
        check(len(set(len(metrics[k]) for k in FIELDS)) == 1, "timing arrays have unequal lengths")
        check(value["status_code"] == code, f"application status {value['status_code']}, expected {code}")
        return value

    def llm():
        result = shape(client.llm_chat("sdk-llm", [{"role": "user", "content": "请确认连接"}],
                                       model="mock-aios-core"), LLMResponse)
        check(result["finished"] and result["response_message"], "missing mock completion")

    def memory():
        args = {"content": "升级之后保留中文", "metadata": {"policy": "shared"}}
        result = shape(client.memory_op("sdk-memory", "add_memory", args, "sdk-owner"), MemoryResponse)
        params = {"id": result["memory_id"]}
        result = shape(client.memory_op("sdk-memory", "get_memory", params, "sdk-owner"), MemoryResponse)
        check(args["content"] in json.dumps(result, ensure_ascii=False), "stored memory mismatch")
        shape(client.memory_op("sdk-memory", "get_memory", params, "sdk-other"), MemoryResponse, 403)

    def storage():
        params = {"file_path": "notes/phase8.txt"}
        shape(client.storage_op("sdk-storage", "write", {**params, "content": "升级之后保留中文"}), StorageResponse)
        result = shape(client.storage_op("sdk-storage", "read", params), StorageResponse)
        check(result["response_message"] == "升级之后保留中文", "stored file mismatch")

    def tool():
        result = shape(client.call_tool("sdk-tool", "math/calculate", {"expression": "7*8+4"}), ToolResponse)
        check(result["response_message"]["result"] == 60, "wrong arithmetic result")

    for name, operation in (("llm", llm), ("memory", memory), ("storage", storage), ("tool", tool)):
        row = {"entry": entry, "query": name, "status": "pass"}
        try:
            operation()
        except HTTPError as exc:
            row.update(status="fail", transport_status=exc.code)
        except (AssertionError, KeyError, OSError, RuntimeError, TypeError, ValueError) as exc:
            row.update(status="fail", reason=type(exc).__name__, detail=str(exc)[:160])
        report.append(row)


def worker(data):
    from aios.backend import native_extension, selected_backend
    from cerebrum.client import CerebrumClient
    from runtime import launch

    check(selected_backend == os.environ["AIOS_BACKEND"], "wrong backend loaded")
    check(Path(launch.__file__).resolve() == ROOT / "runtime/launch.py", "wrong runtime loaded")
    report = []
    for entry in ("local", "callback", "http"):
        profiles = {"models": [{"name": "mock-aios-core", "backend": "mock"}]}
        with patch.object(launch.config, "get_llms_config", return_value=profiles):
            kernel = launch.AIOSKernelRuntime(storage_root=str(data / entry), log_mode="silent")
        with kernel:
            check(all(profile.get("backend") == "mock" for profile in kernel.llm.llm_configs),
                  "SDK fixture requires offline mock model settings")
            if entry == "local":
                exercises(CerebrumClient(local_executor=kernel.execute_request), entry, report)
            elif entry == "callback":
                exercises(CerebrumClient(rpc_handler=kernel.handle_query_payload), entry, report)
            else:
                server = launch.create_http_server(kernel, port=0)
                thread = threading.Thread(target=server.serve_forever, daemon=True)
                thread.start()
                try:
                    exercises(CerebrumClient(kernel_url=f"http://127.0.0.1:{server.server_port}", timeout=15),
                              entry, report)
                finally:
                    server.shutdown()
                    thread.join(10)
                    server.server_close()
    binary = getattr(native_extension, "_aios_native", native_extension)
    print(json.dumps({"backend": selected_backend, "pid": os.getpid(), "runtime": "runtime/launch.py",
                      "extension_sha256": hashlib.sha256(Path(binary.__file__).read_bytes()).hexdigest()
                      if binary else None, "rows": report}, ensure_ascii=False))


def standalone(binary, root, env, cgroup):
    from cerebrum.client import CerebrumClient

    binary = binary.resolve(strict=True)
    rows = []
    command = [str(binary), "--port", "0", "--data-dir", str(root)]
    if cgroup:
        command += ["--cgroup-root", str(cgroup)]
    with subprocess.Popen(command, env=env,
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) as server:
        ready = Queue()

        def wait_url():
            for line in server.stdout:
                if match := re.search(r"http://127\.0\.0\.1:(\d+)/(?:api/status|console/)", line):
                    ready.put(int(match[1]))
                    return
            ready.put(None)

        threading.Thread(target=wait_url, daemon=True).start()
        try:
            port = ready.get(timeout=15)
            check(port, "aiosd failed to announce a loopback port")
            exercises(CerebrumClient(kernel_url=f"http://127.0.0.1:{port}", timeout=15), "aiosd", rows)
        except (Empty, AssertionError) as exc:
            rows.append({"entry": "aiosd", "query": "launch", "status": "fail", "reason": str(exc)})
        finally:
            if server.poll() is None:
                server.terminate()
                try:
                    server.wait(8)
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait(5)
        exit_code = server.returncode
    return {"status": "pass" if len(rows) == 4 and all(x["status"] == "pass" for x in rows) else "fail",
            "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(), "exit_code": exit_code, "rows": rows}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backends", default="python,rust")
    parser.add_argument("--out", type=Path)
    parser.add_argument("--aiosd", type=Path)
    parser.add_argument("--cgroup-root", type=Path)
    parser.add_argument("--require-final", action="store_true")
    parser.add_argument("--worker", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        worker(args.worker)
        return 0
    backends = args.backends.split(",")
    if not args.out or set(backends) - {"rust", "python"} or len(set(backends)) != len(backends):
        parser.error("provide a new --out directory and distinct python/rust backends")
    output = args.out.resolve()
    output.mkdir(parents=True)
    clean = {k: v for k, v in os.environ.items()
             if not re.search(r"API_KEY|TOKEN|SECRET|PASSWORD|CREDENTIAL|^PYTHONPATH$", k, re.I)}
    runs = []
    daemon = {"status": "blocked", "reason": "No --aiosd executable supplied"}
    with tempfile.TemporaryDirectory(prefix="aios-sdk-contract-") as temp:
        for backend in backends:
            env = dict(clean, AIOS_BACKEND=backend, PYTHONUTF8="1")
            proc = subprocess.run([sys.executable, "-B", __file__, "--worker", str(Path(temp) / backend)],
                                  cwd=ROOT, env=env, encoding="utf-8", capture_output=True, timeout=150)
            result = {"backend": backend, "exit_code": proc.returncode}
            if proc.returncode == 0 and proc.stdout.strip():
                result.update(json.loads(proc.stdout.splitlines()[-1]))
            else:
                result["rows"] = []
                result["failure"] = (proc.stderr.strip().splitlines() or ["no output"])[-1]
            runs.append(result)
        if args.aiosd:
            daemon = standalone(args.aiosd, Path(temp) / "aiosd", clean, args.cgroup_root)
    rows = [r for run in runs for r in run["rows"]]
    passed = sum(row["status"] == "pass" for row in rows)
    result = {"runs": runs, "passed": passed, "expected": 12 * len(backends), "standalone": daemon}
    (output / "matrix.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"SDK contract {passed}/{result['expected']}")
    return int(passed != result["expected"] or daemon["status"] == "fail"
               or args.require_final and daemon["status"] != "pass")


if __name__ == "__main__":
    raise SystemExit(main())
