#!/usr/bin/env python3
"""Collect fail-closed Linux evidence for the new runtime primitives."""

import argparse
import ctypes
import errno
import fcntl
import hashlib
import json
import mmap
import os
import platform
import select
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from test_linux_hardening import evaluate_preconditions

# Portable Python builds can omit these Linux UAPI constants from fcntl.
F_GET_SEALS = getattr(fcntl, "F_GET_SEALS", 1034)
REQUIRED_MEMFD_SEALS = (
    getattr(fcntl, "F_SEAL_SEAL", 0x0001)
    | getattr(fcntl, "F_SEAL_SHRINK", 0x0002)
    | getattr(fcntl, "F_SEAL_GROW", 0x0004)
    | getattr(fcntl, "F_SEAL_WRITE", 0x0008)
)
LANDLOCK_ENOSYS_PROFILE = "openeuler-2403-landlock-enosys"


def wait_frozen(group, expected):
    deadline = time.monotonic() + 3
    with (group / "cgroup.events").open() as stream:
        poll = select.poll()
        poll.register(stream.fileno(), select.POLLPRI | select.POLLERR)
        while True:
            stream.seek(0)
            events = dict(line.split() for line in stream.read().splitlines())
            if events.get("frozen") == expected:
                return events
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"kernel freezer did not acknowledge {expected}")
            poll.poll(max(1, int(1000 * remaining)))


def pipe_ready(stream, timeout_ms):
    poll = select.poll()
    poll.register(stream.fileno(), select.POLLIN)
    return bool(poll.poll(timeout_ms))


def freeze_and_pidfd(root):
    leaf = Path(tempfile.mkdtemp(prefix="phase2-freeze-", dir=root))
    command = [sys.executable, "-B", "-c", "import sys; sys.stdin.read(1); print('ack', flush=True)"]
    try:
        with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as helper:
            try:
                (leaf / "cgroup.procs").write_text(f"{helper.pid}\n")
                pidfd = os.pidfd_open(helper.pid)
                try:
                    (leaf / "cgroup.freeze").write_text("1\n")
                    frozen = wait_frozen(leaf, "1")
                    helper.stdin.write(b"1")
                    helper.stdin.flush()
                    if pipe_ready(helper.stdout, 60):
                        raise RuntimeError("frozen worker executed user code")
                    (leaf / "cgroup.freeze").write_text("0\n")
                    thawed = wait_frozen(leaf, "0")
                    if not pipe_ready(helper.stdout, 3000) or helper.stdout.readline() != b"ack\n":
                        raise RuntimeError("worker did not resume after thaw")
                    poll = select.poll()
                    poll.register(pidfd, select.POLLIN)
                    if not poll.poll(3000) or helper.wait(timeout=3) != 0:
                        raise RuntimeError("pidfd did not signal successful process exit")
                finally:
                    os.close(pidfd)
            finally:
                (leaf / "cgroup.freeze").write_text("0\n")
                if helper.poll() is None:
                    helper.kill()
                    helper.wait(timeout=3)
    finally:
        leaf.rmdir()
    return {"frozen": frozen, "thawed": thawed}, {"pidfd_exit_ready": True}


def pressure(root):
    report = {}
    for name in ("cpu", "memory", "io"):
        rows = {}
        for line in (root / f"{name}.pressure").read_text().splitlines():
            scope, *values = line.split()
            fields = dict(item.split("=") for item in values)
            averages = {key: float(fields[key]) for key in ("avg10", "avg60", "avg300")}
            if any(not 0 <= value <= 100 for value in averages.values()) or int(fields["total"]) < 0:
                raise ValueError(f"invalid {name} pressure counters")
            rows[scope] = {**averages, "total_us": int(fields["total"])}
        if "some" not in rows:
            raise ValueError(f"kernel did not expose {name} pressure")
        report[name] = rows
    return report


def landlock_abi():
    # Linux assigns the same syscall number on the audited openEuler images.
    if os.uname().machine not in {"x86_64", "aarch64", "riscv64"}:
        raise RuntimeError("Landlock syscall ABI not known for this architecture")
    libc = ctypes.CDLL(None, use_errno=True)
    libc.syscall.restype = ctypes.c_long
    abi = libc.syscall(444, None, 0, 1)  # LANDLOCK_CREATE_RULESET_VERSION.
    if abi < 1:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))
    return {"kernel_abi": abi, "scope": "capability_probe"}


def arena_receiver(path, sender_pid):
    from _aios_native import NativeContextReceiver

    receiver = NativeContextReceiver(path)
    print("ready", flush=True)
    arena = receiver.accept((sender_pid, os.geteuid(), os.getegid()), timeout_s=5.0)
    fd = arena.dup_fd()
    try:
        with mmap.mmap(fd, arena.byte_len, access=mmap.ACCESS_READ) as mapping:
            actual = hashlib.sha256(mapping).hexdigest()
        if actual != arena.sha256:
            raise ValueError("cross-process mapping returned different bytes")
        print(json.dumps({"sha256": actual, "sealed": arena.sealed, "control_bytes": arena.ipc_bytes}))
    finally:
        os.close(fd)


def seal_and_transfer():
    from _aios_native import NativeContextStore

    with tempfile.TemporaryDirectory(prefix="phase2-shared-context-") as scratch:
        root = Path(scratch)
        store = NativeContextStore(root / "contexts", 32768, 16, True)
        raw = b'{"data":"' + b"x" * 16384 + b'"}'
        context = store.put("producer", raw, ["consumer"], [])
        try:
            store.share(context, "unauthorized")
        except PermissionError:
            pass
        else:
            raise RuntimeError("shared arena bypassed the context ACL")
        arena = store.share(context, "consumer")
        fd = arena.dup_fd()
        try:
            seals = fcntl.fcntl(fd, F_GET_SEALS)
            if not arena.sealed or seals & REQUIRED_MEMFD_SEALS != REQUIRED_MEMFD_SEALS:
                raise ValueError("kernel memfd seals are incomplete")
            flags = fcntl.fcntl(fd, fcntl.F_GETFL)
            probe = fd
            try:
                if flags & os.O_ACCMODE == os.O_RDONLY:
                    # Probe the seals on a write-capable view of the same inode.
                    # The original descriptor's read-only access alone would reject pwrite.
                    probe = os.open(f"/proc/self/fd/{fd}", os.O_RDWR | os.O_CLOEXEC)
                    original, reopened = os.fstat(fd), os.fstat(probe)
                    if not os.path.samestat(original, reopened) or original.st_size != reopened.st_size:
                        raise ValueError("memfd probe reopened a different object")
                if fcntl.fcntl(probe, fcntl.F_GETFL) & os.O_ACCMODE != os.O_RDWR:
                    raise ValueError("memfd probe descriptor must support writing")
                if fcntl.fcntl(probe, F_GET_SEALS) != seals:
                    raise ValueError("memfd probe descriptor does not have the same seals")
                try:
                    os.pwrite(probe, b"!", 0)
                except PermissionError:
                    pass
                else:
                    raise RuntimeError("kernel accepted an unexpected memfd mutation")
            finally:
                if probe != fd:
                    os.close(probe)
            if fcntl.fcntl(fd, fcntl.F_GETFL) != flags or fcntl.fcntl(fd, F_GET_SEALS) != seals:
                raise ValueError("memfd probe changed the original descriptor")
        finally:
            os.close(fd)
        socket = root / "receiver.sock"
        command = [sys.executable, "-B", __file__, "--receive", str(socket), "--sender", str(os.getpid())]
        with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as receiver:
            try:
                if not pipe_ready(receiver.stdout, 5000) or receiver.stdout.readline().strip() != "ready":
                    raise TimeoutError("receiving process did not bind its socket")
                control = arena.send_to(socket, (receiver.pid, os.geteuid(), os.getegid()), timeout_s=5.0)
                output, _ = receiver.communicate(timeout=5)
                evidence = json.loads(output)
                if receiver.returncode or not evidence["sealed"] or evidence["sha256"] != arena.sha256:
                    raise RuntimeError("cross-process context descriptor failed validation")
                if control != evidence["control_bytes"] or control >= arena.byte_len:
                    raise ValueError("descriptor transport did not preserve control-byte accounting")
            finally:
                if receiver.poll() is None:
                    receiver.kill()
                    receiver.wait(timeout=3)
    return {"seals": seals, "write_denied": True, "payload_bytes": arena.byte_len}, evidence


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cgroup-root", type=Path)
    parser.add_argument("--out", type=Path)
    parser.add_argument(
        "--allow-landlock-enosys", action="store_true",
        help="Accept only openEuler 24.03 Landlock ENOSYS as a recorded capability degradation",
    )
    parser.add_argument("--receive", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--sender", type=int, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.receive is not None and args.sender is not None:
        arena_receiver(args.receive, args.sender)
        return 0
    if args.cgroup_root is None or args.out is None:
        parser.error("provide --cgroup-root and --out")

    precondition = evaluate_preconditions(args.cgroup_root)
    report = {
        "schema": "aios.phase2.kernel_gates.v1",
        "precondition": precondition,
        "gates": {},
        "capability_profile": "strict",
        "degraded_capabilities": [],
    }
    gates = report["gates"]
    if precondition["ok"]:
        def gate(names, probe):
            try:
                values = probe()
                if len(names) == 1:
                    values = (values,)
                for name, evidence in zip(names, values, strict=True):
                    gates[name] = {"passed": True, "evidence": evidence}
            except Exception as error:
                for name in names:
                    gates[name] = {"passed": False, "error": str(error)}

        gate(("freeze_thaw", "pidfd_exit"), lambda: freeze_and_pidfd(args.cgroup_root))
        gate(("cgroup_pressure",), lambda: pressure(args.cgroup_root))
        try:
            gates["landlock_abi"] = {"passed": True, "evidence": landlock_abi()}
        except OSError as error:
            gates["landlock_abi"] = {"passed": False, "enforced": False, "errno": error.errno}
            if error.errno == errno.ENOSYS:
                gates["landlock_abi"]["status"] = "unsupported_enosys"
                if args.allow_landlock_enosys:
                    os_release = platform.freedesktop_os_release()
                    if os_release.get("ID", "").casefold() == "openeuler" and os_release.get("VERSION_ID") == "24.03":
                        report["capability_profile"] = LANDLOCK_ENOSYS_PROFILE
                        report["degraded_capabilities"] = ["landlock_abi"]
            else:
                gates["landlock_abi"]["error"] = str(error)
        except RuntimeError as error:
            gates["landlock_abi"] = {"passed": False, "error": str(error)}
        gate(("sealed_memfd", "scm_rights"), seal_and_transfer)
    report["passed"] = len(gates) == 6 and all(result["passed"] for result in gates.values())
    report["accepted"] = len(gates) == 6 and all(
        result["passed"] or name in report["degraded_capabilities"]
        for name, result in gates.items()
    )
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({key: value for key, value in report.items() if key != "precondition"}))
    return 0 if report["accepted"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
