"""Run isolated, paired AIOS Runtime experiments and write reproducible evidence."""

from collections import Counter
from pathlib import Path
import argparse
import hashlib
import importlib.metadata
import json
import os
import platform
import re
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
from uuid import uuid4

from isolation import prepare_delegation, run_isolated
from sandbox_density import measure


HERE = Path(__file__).resolve().parent
BASELINE_COMMIT = "74c2902b1ca18c702b4ccb18ca470b5997c1479c"
BASELINE_MANIFEST_SHA256 = "7d2ae8c1c86a6f8a5d753476f450deee9a2fb4a5dfe8c37e74adef205e48e9c8"
TRACKS = ("B1", "B2", "B3", "B4", "B5A", "B5B", "B6")
PACKAGES = ("langgraph", "langgraph-checkpoint-sqlite", "autogen-agentchat", "ray", "tiktoken")
SCHEMA = "aios.bench_v2.summary.v1"


def sha256(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def _read_evidence(path, schema):
    raw = path.read_bytes()
    data = json.loads(raw)
    if not isinstance(data, dict) or data.get("schema") != schema:
        raise ValueError(f"Unexpected evidence schema in {path}")
    return data, hashlib.sha256(raw).hexdigest()


def _target_provenance(evidence, manifest_digest, binaries):
    fingerprint, fingerprint_digest = _read_evidence(
        evidence / "N0" / "nuc_env_fingerprint.json", "aios.nuc_env_fingerprint.v1",
    )
    acceptance, acceptance_digest = _read_evidence(
        evidence / "N7" / "final_summary.json", "aios.final_check_rust.v1",
    )
    if fingerprint.get("status") != "ok" or acceptance.get("overall") != "PASSED":
        raise ValueError("tianhuoyun evidence requires a successful N0 fingerprint and N7 acceptance")

    hardware = acceptance.get("hardware_fingerprint")
    if not isinstance(hardware, dict) or hardware.get("sha256") != fingerprint_digest:
        raise ValueError("N0 fingerprint SHA-256 does not match N7 acceptance")
    live_kernel = os.uname()
    kernel = fingerprint.get("kernel")
    kernel_fields = ("sysname", "nodename", "release", "version", "machine")
    hostname = live_kernel.nodename
    if (
        live_kernel.sysname != "Linux"
        or fingerprint.get("hostname") != hostname
        or hardware.get("hostname") != hostname
        or hardware.get("kernel_release") != live_kernel.release
        or not isinstance(kernel, dict)
        or any(kernel.get(key) != getattr(live_kernel, key) for key in kernel_fields)
    ):
        raise ValueError("N0/N7 host and kernel identity do not match this machine")

    os_release = fingerprint.get("os_release")
    live_os = Path("/etc/os-release").read_text(encoding="utf-8").rstrip("\n")
    expected_os = platform.freedesktop_os_release()
    os_fields = {key: expected_os.get(key.upper()) for key in ("id", "version_id", "pretty_name")}
    if (
        not isinstance(os_release, dict)
        or os_release.get("raw") != live_os
        or any(os_release.get(key) != value for key, value in os_fields.items())
        or ("os_release" in hardware and hardware["os_release"] != os_release)
    ):
        raise ValueError("N0/N7 OS release does not match this machine")

    git = acceptance.get("git")
    n0_git = fingerprint.get("git")
    commit = git.get("git_commit") if isinstance(git, dict) else None
    if (
        not isinstance(commit, str) or not re.fullmatch(r"[0-9a-f]{40}", commit)
        or git.get("git_dirty") is not False or not isinstance(n0_git, dict)
        or n0_git.get("git_commit") != commit or n0_git.get("git_dirty") is not False
    ):
        raise ValueError("N0 and N7 must identify the same clean source commit")
    manifest = acceptance.get("manifest")
    if not isinstance(manifest, dict) or manifest.get("sha256") != manifest_digest:
        raise ValueError("Benchmark source manifest SHA-256 does not match N7 acceptance")
    rows = acceptance.get("binaries")
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise ValueError("N7 acceptance lacks benchmark artifact evidence")
    for name, digest in binaries.items():
        accepted = [row for row in rows if row.get("name") == name.removesuffix(".so")]
        if len(accepted) != 1 or accepted[0].get("abi_ok") is not True or accepted[0].get("sha256") != digest:
            raise ValueError(f"Benchmark artifact does not match N7 acceptance: {name}")

    return {
        "source_commit": commit,
        "platform_role": "official_target_measurement",
        "target_platform": "tianhuoyun",
        "capability_profile": acceptance.get("capability_profile"),
        "degraded_capabilities": acceptance.get("degraded_capabilities", []),
        "hardware_fingerprint": {
            "schema": fingerprint["schema"], "sha256": fingerprint_digest,
            "hostname": hostname, "kernel_release": live_kernel.release, "os_release": os_fields,
        },
        "acceptance_summary_sha256": acceptance_digest,
    }


def make_plan(args):
    tracks = set(args.tracks)
    density = args.density or (1, 8, 16, 32, 64, 128)
    for count in density:
        if "B1" in tracks:
            for comparator in ("python", "docker", "ray"):
                yield "B1", {"agents": count}, ("aios", comparator)
    if "B2" in tracks:
        for comparator in ("langgraph", "autogen", "asyncio"):
            parameters = {"urgent": 16, "background": 2, "slo_ms": 200}
            if args.v3:
                from noise_neighbors import V3_CHECKSUM_ROUNDS, V3_SHARED_CPUS, pressure_window_us

                parameters.update(load_protocol="prewarmed-nested-cgroup", common_logical_cpus=V3_SHARED_CPUS,
                                  checksum_rounds=V3_CHECKSUM_ROUNDS, candidate_psi_window_us=pressure_window_us())
            yield "B2", parameters, ("aios", comparator)
    if "B3" in tracks:
        for fault in ("F1", "F2", "F3", "F4", "F5"):
            for comparator in ("langgraph", "autogen", "ray"):
                yield "B3", {"fault": fault, "healthy_branches": 8}, ("aios", comparator)
    if "B4" in tracks:
        for consumers in (2, 4, 8, 16, 32):
            for payload in (100_000, 2**20, 8 * 2**20):
                for comparator in ("langgraph", "autogen"):
                    parameter = {"consumers": consumers, "bytes": payload}
                    if args.context_reference == "state-message":
                        parameter["reference_delivery"] = "state-message"
                    yield "B4", parameter, ("aios", comparator)
    if "B5A" in tracks:
        for concurrent in (32, 64, 128):
            for comparator in ("langgraph", "autogen"):
                parameters = {"concurrency": concurrent}
                if args.v3:
                    parameters["fixture_shards"] = 4
                yield "B5A", parameters, ("aios", comparator)
    if "B6" in tracks:
        if args.v3:
            for disabled in ("A1", "A2", "A3", "A4", "A5"):
                yield "B6", {"ablation": disabled}, ("A0", disabled)
        yield "B6", {"agents": 1, "ablation": "A6"}, ("aios", "python")


def json_line(path, entry):
    with path.open("a", encoding="utf-8") as output:
        output.write(json.dumps(entry, ensure_ascii=False, allow_nan=False) + "\n")
        output.flush()


def _docker_cleanup(run_id):
    labels = ["--filter", f"label=org.aios.benchmark.sample={run_id}"]
    query = ["docker", "container", "ls", "-aq", *labels]
    ids = subprocess.check_output(query, text=True, timeout=15).split()
    if ids:
        # A worker's --rm can complete between inspection and this cleanup.
        subprocess.run(["docker", "container", "rm", "--force", *ids], timeout=25, capture_output=True)
        remaining = subprocess.check_output(query, text=True, timeout=15).split()
        if remaining:
            raise RuntimeError(f"Benchmark containers survived sample cleanup: {', '.join(remaining)}")


def sample(root, run_id, track, parameter, arm, args):
    environment = {
        key: os.environ[key] for key in (
            "HOME", "PATH", "XDG_RUNTIME_DIR", "LD_LIBRARY_PATH", "LANG", "LC_ALL", "DOCKER_HOST",
        ) if key in os.environ
    }
    if getattr(args, "disabled", ()):
        environment["AIOS_NN_DISABLE"] = ",".join(args.disabled)
    # Only nn/probe.py can opt in. Never inherit this switch from the host.
    if getattr(args, "shared_put", False):
        if (track != "B4" or arm != "aios" or not args.v3 or args.context_transport != "sealed-arena"
                or parameter != {"consumers": 8, "bytes": 8 * 2**20}):
            raise ValueError("Shared put is restricted to the native B4 diagnostic")
        environment["AIOS_NN_SHARED_PUT"] = "1"
    environment.update(
        OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1", PYTHONHASHSEED="0", PYTHONNOUSERSITE="1",
        RAY_USAGE_STATS_ENABLED="0", AIOS_BENCH_SAMPLE=run_id, AIOS_BENCH_SOURCE=str(args.source), AIOS_BENCH_CONTEXT=args.context_transport,
        AIOS_BENCH_V0_COMPAT="1" if args.v0_compat else "0",
        AIOS_BENCH_V3="1" if args.v3 else "0",
    )
    with TemporaryDirectory(prefix="aios-bench-data-", dir=args.scratch) as scratch:
        environment["TMPDIR"] = scratch
        environment["PYTHONPATH"] = os.pathsep.join(map(str, (HERE, args.artifacts, args.source)))
        command = [
            sys.executable, "-B", str(Path(__file__).resolve()), "--_sample", track, arm,
            json.dumps(parameter), str(args.artifacts), args.docker_image,
        ]
        try:
            stdout, metadata = run_isolated(
                root, run_id, command, environment, args.timeout, args.memory_mib * 2**20, args.pids_max,
                cpu_milli=2000 if track == "B2" or (track == "B6" and parameter["ablation"] != "A6") else None,
            )
        finally:
            if arm == "docker":
                _docker_cleanup(run_id)
    if metadata["returncode"] != 0:
        return {"status": "failed", **metadata}
    try:
        result = json.loads(stdout.splitlines()[-1])
    except (IndexError, ValueError):
        return {"status": "invalid_output", **metadata}
    # Sum of independent cgroup high-water marks is an upper bound, not a
    # synchronized high-water mark for the combined Docker arm.
    if bound := result.get("container_peak_bounds"):
        result["merged_memory_peak_upper_bound_bytes"] = (
            metadata["cgroup_v2"]["memory_peak_bytes"] + bound["memory_peak_bytes"]
        )
        result["merged_cpu_usage_usec"] = (
            metadata["cgroup_v2"]["cpu_stat"].get("usage_usec", 0) + bound["cpu_stat"].get("usage_usec", 0)
        )
    return {"status": "measured", **metadata, **result}


def _sample_main(argv):
    if sys.stdin.buffer.read(1) != b"G":
        raise RuntimeError("Missing cgroup enrollment gate")
    track, arm, params, artifacts, docker_image = argv
    parameters = json.loads(params)
    artifacts = Path(artifacts)
    v3 = os.environ.get("AIOS_BENCH_V3") == "1"
    match track:
        case "B1":
            result = measure(arm, parameters["agents"], artifacts / "aios-worker", docker_image)
        case "B2":
            from noise_neighbors import measure as noise

            result = noise(arm, artifacts / "aios-psi-preempt" if v3 else None)
        case "B3":
            from fault_matrix import measure as faults

            result = faults(arm, parameters["fault"])
        case "B4":
            if arm == "aios" and v3:
                from arena_fanout import measure as arena

                result = arena(parameters["consumers"], parameters["bytes"], artifacts / "aios-worker")
            elif arm == "aios" and os.environ.get("AIOS_BENCH_CONTEXT") == "sealed-arena":
                from arena_fanout import measure_python as arena

                result = arena(parameters["consumers"], parameters["bytes"])
            elif arm != "aios" and parameters.get("reference_delivery") == "state-message":
                from state_message_fanout import measure as state_message

                result = state_message(arm, parameters["consumers"], parameters["bytes"])
            else:
                from context_fanout import measure as fanout

                result = fanout(arm, parameters["consumers"], parameters["bytes"])
        case "B5A":
            from stream_latency import measure as stream

            result = stream(arm, parameters["concurrency"], artifacts / "aios-model-service", sharded=v3)
        case "B6":
            if parameters["ablation"] == "A6":
                from single_overhead import measure as overhead

                result = overhead(arm, artifacts)
                if v3 and arm == "aios" and result["native_enforcement"] != "cgroup_v2":
                    raise RuntimeError("A6 requires actual cgroup v2 enforcement")
            else:
                from ablation_suite import measure as ablation

                result = ablation(arm, artifacts)
        case _:
            raise ValueError(f"Unknown workload {track}")
    print(json.dumps(result, ensure_ascii=False, allow_nan=False), flush=True)


def _parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--v0-compat", action="store_true", help="Tag the 74c2902 release baseline")
    parser.add_argument("--v3", action="store_true", help="Measure native v3 transport, QoS, routing and full ablations")
    parser.add_argument("--tag", required=True)
    parser.add_argument("--source", type=Path, required=True, help="Isolated source tree")
    parser.add_argument("--artifacts", type=Path, required=True, help="Binaries and importable _aios_native.so")
    parser.add_argument("--tianhuoyun-evidence", type=Path,
                        help="Bind an official run to the local target's successful N0/N7 evidence directory")
    parser.add_argument("--tracks", nargs="+", choices=TRACKS, default=TRACKS)
    parser.add_argument("--repeats", type=int, default=10, help="Measured ABBA blocks per matched pair")
    parser.add_argument("--warmup", type=int, default=2, help="Warm-up ABBA blocks per matched pair")
    parser.add_argument("--density", type=int, nargs="+", choices=(1, 8, 16, 32, 64, 128))
    parser.add_argument("--scratch", type=Path)
    parser.add_argument("--output-root", type=Path, default=HERE / "results")
    parser.add_argument("--context-transport", choices=("persistent-ref", "sealed-arena"), default="persistent-ref")
    parser.add_argument("--context-reference", choices=("process-payload", "state-message"), default="process-payload")
    parser.add_argument("--docker-image", default="python:3.12-slim")
    parser.add_argument("--memory-mib", type=int, default=1536)
    parser.add_argument("--pids-max", type=int, default=768)
    parser.add_argument("--timeout", type=float, default=120)
    args = parser.parse_args()
    args.disabled = sorted(set(filter(None, os.environ.get("AIOS_NN_DISABLE", "").split(","))))
    if any(not re.fullmatch(r"(A[1-6]|B[1-8])", item) for item in args.disabled):
        parser.error("Invalid ablation, expected a comma-separated subset of A1-A6 and B1-B8")
    if args.disabled and (args.tianhuoyun_evidence or args.tag in ("final_v3", "baseline_v0")):
        parser.error("Ablations must use separate diagnostic runs")

    if not args.tag.replace("-", "").replace("_", "").isalnum():
        parser.error("tag must contain only letters, digits, hyphens, or underscores")
    if args.repeats < 1 or args.warmup < 0 or args.timeout <= 0 or args.pids_max < 1 or args.memory_mib < 1:
        parser.error("repeats and resource limits must be positive, and warmup nonnegative")
    if args.tag == "baseline_v0" and (not args.v0_compat or args.repeats < 10 or args.warmup < 2 or args.density):
        parser.error("baseline_v0 requires v0 compatibility, the full density matrix and 10+2 ABBA blocks")
    if args.v0_compat and args.context_transport == "sealed-arena":
        parser.error("74c2902 does not provide the sealed arena transport")
    if args.v0_compat and args.v3:
        parser.error("--v3 requires v3 artifacts and cannot be combined with --v0-compat")
    if args.tag == "final_v3" and (not args.v3 or args.repeats < 10 or args.warmup < 2 or args.density
                                  or set(args.tracks) != {"B1", "B2", "B3", "B4", "B5A", "B6"}):
        parser.error("final_v3 requires --v3, all offline tracks, the full density matrix and 10+2 ABBA blocks")
    args.source = args.source.resolve(strict=True)
    args.artifacts = args.artifacts.resolve(strict=True)
    return args


def _provenance(args):
    from fault_matrix import BRANCHES

    binary_names = ("aiosd", "aios-worker", "aios-model-service", "_aios_native.so")
    if args.v3:
        binary_names += ("aios-psi-preempt", "aios-worker-v3")
    binaries = {name: sha256(args.artifacts / name) for name in binary_names}
    manifest_digest = sha256(args.source / "FILES.sha256")
    if args.v0_compat and manifest_digest != BASELINE_MANIFEST_SHA256:
        raise RuntimeError("Source manifest does not match 74c2902")
    target_evidence = {}
    if args.tianhuoyun_evidence is not None:
        target_evidence = _target_provenance(args.tianhuoyun_evidence, manifest_digest, binaries)
        if args.v0_compat and target_evidence["source_commit"] != BASELINE_COMMIT:
            raise ValueError("N7 acceptance source commit does not match Baseline v0")
    docker = subprocess.run(
        ["docker", "image", "inspect", "--format", "{{.Id}}", args.docker_image],
        text=True, capture_output=True, timeout=15, check=False,
    )
    packages = {name: importlib.metadata.version(name) for name in PACKAGES}
    return {
        "source_commit": BASELINE_COMMIT if args.v0_compat else None,
        "source_manifest_sha256": manifest_digest,
        "disabled_optimizations": args.disabled,
        "artifacts_sha256": binaries,
        "harness_sha256": {script.name: sha256(script) for script in sorted(HERE.glob("*.py"))},
        "platform": platform.platform(),
        "python": platform.python_version(),
        "packages": packages,
        "docker_image": args.docker_image,
        "docker_image_id": docker.stdout.strip() if docker.returncode == 0 else None,
        "hostname": platform.node(),
        "machine_id_sha256": sha256(Path("/etc/machine-id")),
        "repeats_abba": args.repeats,
        "warmup_abba": args.warmup,
        "sample_memory_ceiling_bytes": args.memory_mib * 2**20,
        "sample_pids_ceiling": args.pids_max,
        "b2_cpu_milli_ceiling": 2000,
        "b3_f5_native_replayable_tasks": [] if args.v0_compat else BRANCHES,
        "b4_context_transport": "native-worker-sealed-arena" if args.v3 else args.context_transport,
        "b4_reference_delivery": args.context_reference,
        "platform_role": "developer_measurement",
        **target_evidence,
        "scope_limits": {
            "B1": "Resident worker protocol and external cgroup; this does not exercise the clone3 executor.",
            "B3": "F1–F4 are bounded harness-driven child faults. F5 tests a workflow host, not aiosd.",
            "B4": "Payload argument bytes are distinct from measured IPC wire bytes.",
            "B5A": "Loopback provider measures streaming and fixture cache observations.",
            "B5B": "Paid provider track is separate and has no implementation in this offline runner.",
            "B6": ("A0 versus one disabled mechanism per pair, plus isolated one-shot A6." if args.v3
                   else "Single-participant A6 path."),
        },
    }


def main():
    def interrupt(_signum, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    args = _parse_args()
    provenance = _provenance(args)
    planned = list(make_plan(args))
    provenance["planned_groups"] = Counter(track for track, _, _ in planned)
    root = prepare_delegation()
    target = args.output_root / args.tag
    target.mkdir(parents=True)
    (target / "provenance.json").write_text(json.dumps(provenance, indent=2) + "\n", encoding="utf-8")
    raw = target / "runs.jsonl"
    for track, param, pair in planned:
        for repeat in range(-args.warmup, args.repeats):
            # Alternate the starting arm while maintaining the within-block ABBA crossover.
            a, b = pair if repeat % 2 == 0 else tuple(reversed(pair))
            for position, arm in enumerate((a, b, b, a)):
                run_id = f"{track.lower()}-{uuid4().hex[:16]}"
                result = sample(root, run_id, track, param, arm, args)
                record = {
                    "run_id": run_id, "track": track, "parameters": param, "pair": list(pair),
                    "arm": arm, "repeat": repeat, "position": position, "warmup": repeat < 0, **result,
                }
                json_line(raw, record)
                print(f"{track} {param} {arm} {repeat}:{position} {result['status']}", flush=True)
    from analyze import write_summary

    summary = write_summary(target, args.tracks)
    print(json.dumps({track: row["status"] for track, row in summary["tracks"].items()}))
    return int(any(summary["tracks"][track]["status"] != "measured" for track in args.tracks))


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--_sample":
        _sample_main(sys.argv[2:])
    else:
        raise SystemExit(main())
