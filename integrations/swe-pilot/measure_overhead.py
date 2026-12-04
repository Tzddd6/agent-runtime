"""Replay fixed SWE-bench tool actions through Docker and the native DZH Tool lane."""

import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import sys
import time
import uuid


IMAGE = "swebench/sweb.eval.x86_64.sympy_1776_sympy-20590:latest"
IMAGE_ID = "sha256:fcfe2aec281d3a1af6a71bedef4637a446bcb076e0acdec6fec03b9b25a346f2"
LONG_HASH = "ae6e95b60f8efaf5f0bf99e19acac83242ca73e7d7d60ca40bb08e7c4ea57132"
PATCH_HASH = "fb98920b3f5e8182ebf169b56ec64eb1e564d8b4132a4ceff1400c68e4833472"
PROBE = "/tmp/swe-overhead-probe"
MARKER = re.compile(rb"\nSWE-OVERHEAD-PROBE (\d+) (\d+)\n")
FLAGS = ["--rm", "--network=none", "--cpus=2", "--memory=4g", "--pids-limit=512",
         "--cap-drop=ALL", "--security-opt=no-new-privileges"]
SHORT = {"short_printf": "printf 'swe-overhead-ok\\n'", "short_git": "git diff --check && git rev-parse HEAD"}


def sha(data):
    return hashlib.sha256(data).hexdigest()


def jwrite(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def offset():
    before = time.monotonic_ns()
    wall = time.time_ns()
    after = time.monotonic_ns()
    return wall - (before + after) // 2


def result_signature(workload, output):
    if workload == "long_regression":
        match = re.search(rb"tests finished:\s+(\d+ passed.*?)\s+in [\d.]+ seconds", output, re.S)
        if match is None:
            raise ValueError("Regression succeeded without a suite result")
        signature = " ".join(match[1].decode().strip().split())
        if not signature.startswith("2852 passed, 97 skipped, 54 expected to fail,"):
            raise ValueError(f"Unexpected result from the original regression: {signature}")
        return signature
    return sha(output)


def run_action(output_dir, kwargs, argv, command, workload, mode, pair, order, backend, warm=False):
    run_id = uuid.uuid4().hex
    environment = {**os.environ, "DZH_RUN_ID": run_id}
    previous_offset = offset()
    started = time.monotonic_ns()
    with subprocess.Popen(argv, env=environment, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          stdin=subprocess.DEVNULL) as process:
        host_spawn = time.monotonic_ns()
        try:
            output, _ = process.communicate(timeout=180)
        except subprocess.TimeoutExpired:
            process.kill()
            output, _ = process.communicate()
            (output_dir / f"failed-{run_id}.log").write_bytes(output)
            raise
    finished = time.monotonic_ns()
    final_offset = offset()
    row = dict(kwargs, run_id=run_id, backend=backend, mode=mode, workload=workload, pair=pair,
               order=order, started_ns=started, host_spawn_ns=host_spawn, finished_ns=finished,
               wall_offset_ns=(previous_offset + final_offset) // 2,
               wall_offset_drift_ns=final_offset - previous_offset, exit_code=process.returncode,
               command_sha256=sha(command.encode()))
    if process.returncode != 0:
        (output_dir / f"failed-{run_id}.log").write_bytes(output)
        raise RuntimeError(f"{workload} {backend} exited {process.returncode}, run_id={run_id}")
    if mode == "probe":
        markers = list(MARKER.finditer(output))
        if len(markers) != 1:
            (output_dir / f"failed-{run_id}.log").write_bytes(output)
            raise ValueError(f"{run_id}: expected one probe marker, got {len(markers)}")
        mark = markers[0]
        row.update(command_begin_ns=int(mark[1]), command_end_ns=int(mark[2]))
        output = output[:mark.start()] + output[mark.end():]
    row.update(output_sha256=sha(output), result_signature=result_signature(workload, output))
    if workload == "long_regression":
        (output_dir / f"regression-{run_id}.log").write_bytes(output)
    with (output_dir / ("warmups.jsonl" if warm else "samples.jsonl")).open("a") as stream:
        stream.write(json.dumps(row) + "\n")
    return row


def run_suite(root, bundle, short_pairs, long_pairs):
    sys.path.insert(0, str(root / "agent"))
    sys.path.insert(0, str(root / "agent" / "site"))
    os.environ.update(MSWEA_GLOBAL_CONFIG_DIR=str(root / "agent" / "settings"),
                      LITELLM_LOCAL_MODEL_COST_MAP="True", MSWEA_SILENT_STARTUP="1")
    from pilot import prepare
    from minisweagent import __version__
    from minisweagent.config import get_config_from_spec
    from minisweagent.environments.docker import DockerEnvironment

    docker = str(root / "engine" / "bin" / "docker")
    proxy = str(root / "dzh" / "dzh-docker")
    broker = root / "dzh" / "target" / "release" / "examples" / "swe_tool"
    os.environ.update(DZH_DOCKER=docker, DZH_SOCKET=str(bundle / "dzh.sock"),
                      DZH_TRACE=str(bundle / "broker.jsonl"), DZH_SLOTS="2")
    task = json.loads((root / "agent" / "task.json").read_text())
    patch = (bundle / "submission.patch").read_bytes()
    long_command = json.loads((bundle / "dzh-tool-example.json").read_text())["command"]
    if sha(patch) != PATCH_HASH or sha(long_command.encode()) != LONG_HASH:
        raise ValueError("The original patch or regression command has changed")
    config = dict(get_config_from_spec("benchmarks/swebench")["environment"])
    config.pop("environment_class")
    programs = {"direct": docker, "dzh": proxy}
    containers = {}
    arguments = {}
    hardware = dict(host=platform.node(), kernel=platform.release(), architecture=platform.machine(),
                    docker_version=subprocess.check_output([docker, "version", "--format", "{{.Server.Version}}"], text=True).strip(),
                    mini_version=__version__, image=IMAGE, image_id=IMAGE_ID, run_args=FLAGS, environment=config,
                    base=task["base_commit"], patch_sha256=PATCH_HASH, long_command_sha256=LONG_HASH,
                    workloads={**SHORT, "long_regression": long_command}, short_pairs=short_pairs, long_pairs=long_pairs,
                    load_start=os.getloadavg(), probe_sha256=sha((bundle / "probe").read_bytes()),
                    broker_sha256=sha(broker.read_bytes()), adapter_sha256=sha(Path(proxy).read_bytes()))

    with ExitStack() as stack:
        trace = stack.enter_context((bundle / "broker.log").open("w"))
        worker = subprocess.Popen([broker], stdout=trace, stderr=trace)
        stack.callback(lambda: worker.wait(timeout=10))
        stack.callback(worker.terminate)
        for _ in range(200):
            if Path(os.environ["DZH_SOCKET"]).is_socket():
                break
            if worker.poll() is not None:
                raise RuntimeError("Benchmark broker exited at startup")
            time.sleep(0.05)
        else:
            raise RuntimeError("Benchmark broker failed to open its socket")

        def remove_container(container):
            subprocess.run([docker, "rm", "-f", container.container_id], stdout=subprocess.DEVNULL,
                           check=True, timeout=30)
            container.container_id = None

        for backend, binary in programs.items():
            container = DockerEnvironment(executable=docker, image=IMAGE, run_args=FLAGS, **config)
            containers[backend] = container.container_id
            stack.callback(remove_container, container)
            inspected = json.loads(subprocess.check_output([docker, "inspect", container.container_id]))[0]
            host = inspected["HostConfig"]
            if (inspected["Image"], host["NetworkMode"], host["NanoCpus"], host["Memory"], host["PidsLimit"]) != (
                    IMAGE_ID, "none", 2_000_000_000, 4 * 1024 ** 3, 512):
                raise ValueError("Unexpected image or Docker limits")
            base, tree = prepare(docker, container.container_id, task)
            if base != task["base_commit"]:
                raise ValueError("Unexpected base commit")
            command_prefix = [docker, "exec", "-w", config["cwd"], container.container_id]
            subprocess.run([docker, "exec", "-i", "-w", config["cwd"], container.container_id, "git", "apply", "-"],
                           input=patch, check=True, timeout=30)
            applied = subprocess.check_output([*command_prefix, "git", "diff", "--binary"], timeout=30)
            if applied != patch:
                raise ValueError("Measured worktree differs from the original patched worktree")
            actual_limits = subprocess.check_output([*command_prefix, "sh", "-c",
                "cat /sys/fs/cgroup/cpu.max /sys/fs/cgroup/memory.max /sys/fs/cgroup/pids.max"], text=True, timeout=20).splitlines()
            quota, period = map(int, actual_limits[0].split())
            if quota != 2 * period or actual_limits[1:] != ["4294967296", "512"]:
                raise ValueError(f"Effective cgroup limits are incorrect: {actual_limits}")
            subprocess.run([docker, "cp", str(bundle / "probe"), f"{container.container_id}:{PROBE}"],
                           check=True, timeout=30)
            arguments[backend] = [binary, "exec", "-w", config["cwd"]]
            for key, value in config["env"].items():
                arguments[backend].extend(["-e", f"{key}={value}"])
            arguments[backend].append(container.container_id)
            hardware[backend] = dict(base=base, tree=tree, effective_cgroup_limits=actual_limits,
                                     container=container.container_id)

        jwrite(bundle / "environment.json", hardware)
        print("Same image, patched tree, and effective cgroup limits verified", flush=True)

        def run_pair(workload, command, mode, pair, warm=False):
            order = "AB" if pair % 2 else "BA"
            backends = ["direct", "dzh"] if order == "AB" else ["dzh", "direct"]
            interpreter = [PROBE, *config["interpreter"]] if mode == "probe" else config["interpreter"]
            rows = []
            for backend in backends:
                argv = [*arguments[backend], *interpreter, command]
                rows.append(run_action(bundle, {"container": containers[backend]}, argv, command,
                                       workload, mode, pair, order, backend, warm))
            if rows[0]["result_signature"] != rows[1]["result_signature"]:
                raise ValueError(f"{workload}/{mode} pair {pair}: different command results")

        for workload, command in SHORT.items():
            for mode in ("plain", "probe"):
                for pair in range(1, 3):
                    run_pair(workload, command, mode, pair, warm=True)
                for pair in range(1, short_pairs + 1):
                    run_pair(workload, command, mode, pair)
                print(f"{workload} {mode}: {short_pairs} matched pairs", flush=True)
        for pair in range(1, long_pairs + 1):
            run_pair("long_regression", long_command, "probe", pair)
            print(f"long_regression probe: {pair}/{long_pairs} matched pairs", flush=True)

    for backend, container in containers.items():
        ids = subprocess.check_output([docker, "ps", "-aq", "--filter", f"id={container}"], text=True, timeout=15)
        if ids.strip():
            raise RuntimeError(f"Benchmark container still exists for {backend}")
    hardware["load_end"] = os.getloadavg()
    hardware["containers_removed"] = True
    jwrite(bundle / "environment.json", hardware)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="remote SWE pilot installation")
    parser.add_argument("bundle", type=Path, help="isolated run directory containing inputs")
    parser.add_argument("--short-pairs", type=int, default=24)
    parser.add_argument("--long-pairs", type=int, default=4)
    args = parser.parse_args()
    if args.short_pairs < 2 or args.long_pairs < 0 or args.short_pairs % 2 or args.long_pairs % 2:
        parser.error("Use even short and long pair counts, with at least two short pairs")
    bundle = args.bundle.resolve()
    if (bundle / "samples.jsonl").exists() or (bundle / "broker.jsonl").exists():
        parser.error("Use a fresh bundle for each run")
    if len(os.fsencode(bundle / "dzh.sock")) >= 108:
        parser.error("Bundle path is too long for the broker socket")
    run_suite(args.root.resolve(), bundle, args.short_pairs, args.long_pairs)


if __name__ == "__main__":
    main()
