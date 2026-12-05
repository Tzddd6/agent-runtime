"""Measure the candidate's sealed-fd context fan-out with distinct OS readers."""

from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from multiprocessing import get_context
from multiprocessing.connection import wait
from pathlib import Path
from random import Random
from statistics import median
from tempfile import TemporaryDirectory
import mmap
import os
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


def measure(consumers, payload_bytes):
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
