"""Measure the candidate's sealed-fd context fan-out with distinct OS readers."""

from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from multiprocessing import get_context
from multiprocessing.connection import wait
from pathlib import Path
from random import Random
from statistics import median
from tempfile import TemporaryDirectory
import json
import mmap
import os
import selectors
import socket
import struct
import subprocess
import time

from isolation import process_cgroup, tree_pss


def _receive(socket, sender, report, release):
    from _aios_native import NativeContextReceiver

    receiver = NativeContextReceiver(str(socket))
    report.send({"ready": os.getpid()})
    arena = receiver.accept(sender, 25.0)
    if not arena.sealed:
        raise RuntimeError("Context receiver accepted an unsealed mapping")
    fd = arena.dup_fd()
    try:
        mapping = mmap.mmap(fd, arena.byte_len, access=mmap.ACCESS_READ)
    finally:
        os.close(fd)
    with mapping:
        digest = sha256(mapping).hexdigest()
        report.send({
            "digest": digest, "received_control_bytes": arena.ipc_bytes,
            "mapped_bytes": arena.byte_len, "finish_ns": time.perf_counter_ns(),
        })
        if not release.wait(timeout=30):
            raise TimeoutError("Candidate mapping was not sampled in time")
    report.close()


def _collect(channels, timeout):
    waiting = set(channels)
    messages = {}
    deadline = time.monotonic() + timeout
    while waiting:
        ready = wait(waiting, timeout=max(0, deadline - time.monotonic()))
        if not ready:
            raise TimeoutError("Not all context readers reported the expected event")
        for channel in ready:
            messages[channel] = channel.recv()
            waiting.remove(channel)
    return [messages[channel] for channel in channels]


def measure_python(consumers, payload_bytes):
    from _aios_native import NativeContextStore

    workers = []
    channels = []
    coordinator = get_context("spawn")
    release = coordinator.Event()
    sender_peer = os.getpid(), os.getuid(), os.getgid()
    body = Random(42).randbytes(payload_bytes)
    expected = sha256(body).hexdigest()
    readers = [f"reader-{index:02}" for index in range(consumers)]
    with TemporaryDirectory(prefix="aios-arena-data-") as directory, TemporaryDirectory(
        prefix="a4-", dir="/tmp",
    ) as unix_directory:
        store = NativeContextStore(Path(directory), 16 * 2**20, 64, True)
        context_id = store.put("publisher", body, readers, [])
        try:
            store.share(context_id, "unauthorized")
        except PermissionError:
            pass
        else:
            raise RuntimeError("Arena publication allowed an unauthorized recipient")
        started = time.perf_counter_ns()
        try:
            sockets = [Path(unix_directory) / f"r{index}.sock" for index in range(consumers)]
            for socket in sockets:
                channel, child = coordinator.Pipe(duplex=False)
                worker = coordinator.Process(target=_receive, args=(socket, sender_peer, child, release))
                worker.start()
                child.close()
                channels.append(channel)
                workers.append(worker)
            announced = _collect(channels, 25)
            if [event.get("ready") for event in announced] != [worker.pid for worker in workers]:
                raise RuntimeError("Context receiver PID did not match its owned process")
            released = time.perf_counter_ns()

            def send(index):
                recipient = workers[index].pid, os.getuid(), os.getgid()
                arena = store.share(context_id, readers[index])
                return arena.send_to(str(sockets[index]), recipient, 20.0)

            # Keep one reference alive while ACL-checking each recipient's share.
            retained = store.share(context_id, readers[0])
            with ThreadPoolExecutor(max_workers=min(consumers, 16)) as pool:
                sent_bytes = list(pool.map(send, range(consumers)))
            received = _collect(channels, 25)
            if any(result["digest"] != expected or result["mapped_bytes"] != payload_bytes for result in received):
                raise RuntimeError("A candidate recipient did not map the agreed context")
            pss = tree_pss([process_cgroup("self")])
            if not retained.sealed:
                raise RuntimeError("Publisher lost its sealed reference")
            release.set()
            for worker in workers:
                worker.join(timeout=5)
                if worker.exitcode != 0:
                    raise RuntimeError("Candidate context reader exited unsuccessfully")
            return {
                "latency_ns": median(result["finish_ns"] - started for result in received),
                "handoff_latency_ns": [result["finish_ns"] - released for result in received],
                "context_sha256": expected, "acl_denied": True,
                "application_payload_argument_bytes": 0,
                "ipc_wire_bytes": sum(sent_bytes),
                "ipc_receiver_control_bytes": sum(result["received_control_bytes"] for result in received),
                "reader_processes": len(workers), "mechanism": "sealed memfd over SCM_RIGHTS",
                **pss,
            }
        finally:
            release.set()
            for channel in channels:
                channel.close()
            for worker in workers:
                if worker.is_alive():
                    worker.kill()
                worker.join(timeout=5)


def _worker_events(workers, timeout=25):
    with selectors.DefaultSelector() as events:
        for index, worker in enumerate(workers):
            events.register(worker.stdout, selectors.EVENT_READ, index)
        results = [None] * len(workers)
        deadline = time.monotonic() + timeout
        while events.get_map():
            ready = events.select(max(0, deadline - time.monotonic()))
            if not ready:
                raise TimeoutError("Native context consumers did not report in time")
            for key, _ in ready:
                results[key.data] = json.loads(key.fileobj.readline())
                events.unregister(key.fileobj)
        return results


def measure(consumers, payload_bytes, worker_binary, *, sealed=True, observe=None):
    from _aios_native import NativeContextStore

    body = Random(42).randbytes(payload_bytes)
    if observe is not None:
        observe("input")
    expected = sha256(body).hexdigest()
    readers = [f"reader-{index:02}" for index in range(consumers)]
    peer = os.getpid(), os.getuid(), os.getgid()
    workers = []
    with TemporaryDirectory(prefix="aios-arena-data-") as directory, TemporaryDirectory(
        prefix="a4-", dir="/tmp",
    ) as unix_directory:
        store = NativeContextStore(Path(directory), 16 * 2**20, 64, True)
        context_id = store.put("publisher", body, readers, [])
        if observe is not None:
            observe("put")
        try:
            if sealed:
                store.share(context_id, "unauthorized")
            else:
                store.get(context_id, "unauthorized")
        except PermissionError:
            pass
        else:
            raise RuntimeError("Context publication allowed an unauthorized recipient")
        retained = store.share(context_id, readers[0]) if sealed else None
        if observe is not None:
            observe("share")
        del body
        if observe is not None:
            observe("release")
        sockets = [Path(unix_directory) / f"r{index}.sock" for index in range(consumers)]
        try:
            started = time.perf_counter_ns()
            for path in sockets:
                workers.append(subprocess.Popen(
                    [str(worker_binary), "--consume-context" if sealed else "--consume-context-copy",
                     str(path), *map(str, peer)],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0,
                ))
            ready = _worker_events(workers)
            if [row.get("ready") for row in ready] != [worker.pid for worker in workers]:
                raise RuntimeError("Native consumer readiness did not match its owned process")
            released = time.perf_counter_ns()

            def send(index):
                recipient = workers[index].pid, os.getuid(), os.getgid()
                if sealed:
                    arena = store.share(context_id, readers[index])
                    return arena.send_to(str(sockets[index]), recipient, 20.0)
                payload = store.get(context_id, readers[index])
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
                    connection.settimeout(20)
                    connection.connect(str(sockets[index]))
                    credentials = connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
                    if struct.unpack("3i", credentials) != recipient:
                        raise RuntimeError("By-value connection did not authenticate the owned worker")
                    connection.sendall(payload_bytes.to_bytes(8, "little"))
                    connection.sendall(payload)
                    connection.shutdown(socket.SHUT_WR)
                return payload_bytes + 8

            with ThreadPoolExecutor(max_workers=min(consumers, 16)) as pool:
                sent_bytes = list(pool.map(send, range(consumers)))
            verified = _worker_events(workers)
            for row in verified:
                if row.get("sha256") != expected or row.get("byte_len") != payload_bytes:
                    raise RuntimeError("Native consumer did not verify the agreed context")
                if sealed and (row.get("sealed_flags", 0) & 15 != 15 or row.get("write_denied") is not True):
                    raise RuntimeError("Native consumer did not verify a read-only sealed context")
                if not sealed and row.get("received_payload_bytes") != payload_bytes:
                    raise RuntimeError("By-value consumer did not account for payload copying")
            pss = tree_pss([process_cgroup("self")])
            if observe is not None:
                observe("verified")
            if retained is not None and not retained.sealed:
                raise RuntimeError("Publisher lost its sealed reference")
            for worker in workers:
                worker.stdin.write(b"G")
                worker.stdin.close()
            for worker in workers:
                if worker.wait(timeout=5) != 0:
                    raise RuntimeError("Native context consumer exited unsuccessfully")
            return {
                "latency_ns": median(row["finish_ns"] - started for row in verified),
                "handoff_latency_ns": [row["finish_ns"] - released for row in verified],
                "context_sha256": expected, "acl_denied": True,
                "application_payload_argument_bytes": 0 if sealed else payload_bytes * consumers,
                "ipc_wire_bytes": sum(sent_bytes),
                "ipc_receiver_control_bytes": sum(row["received_control_bytes"] for row in verified),
                "reader_processes": len(workers),
                "read_only_reopen_count": sum(bool(row.get("reopened_ro_inode")) for row in verified),
                "mechanism": ("native Rust aios-worker; read-only sealed memfd over SCM_RIGHTS" if sealed
                              else "native Rust aios-worker; authenticated by-value Unix stream"),
                **pss,
            }
        finally:
            for worker in workers:
                if worker.poll() is None:
                    worker.kill()
                    worker.wait(timeout=5)
                worker.stdin.close()
                worker.stdout.close()
