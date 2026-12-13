"""Loopback-only N3 correctness tests.  No performance numbers are asserted."""

import base64
from contextlib import nullcontext, redirect_stderr
import errno
import gc
import hashlib
import http.client
import io
import json
import os
from pathlib import Path
import random
import resource
import signal
import socket
import struct
import subprocess
import sys
import tempfile
from types import SimpleNamespace
from threading import Event, Thread
import time
import unittest
from unittest import mock

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(ROOT / "tools"))
import n3_parallel as parallel
import n3_web_stress as legacy


RESPONSE = b'{"ok":true}'
HTTP_RESPONSE = (b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                 b"Content-Length: " + str(len(RESPONSE)).encode() + b"\r\nConnection: close\r\n\r\n" + RESPONSE)


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class LoopbackPeer:
    """A deterministic peer; barrier mode reads every request before replying."""

    def __init__(self, count, mode="success"):
        self.count = count
        self.mode = mode
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.port = self.listener.getsockname()[1]
        self.listener.listen(count)
        self.listener.settimeout(.1)
        self.stop = Event()
        self.error = None
        self.read_times = []
        self.requests = []
        self.connections = []
        self.thread = Thread(target=self._serve, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.thread.join(timeout=5)
        self.listener.close()
        for connection in self.connections:
            connection.close()
        if self.error is not None:
            raise self.error

    def _accept(self):
        while not self.stop.is_set():
            try:
                return self.listener.accept()[0]
            except socket.timeout:
                continue
        return None

    def _read_request(self, connection):
        data = b""
        while b"\r\n\r\n" not in data:
            chunk = connection.recv(65536)
            if not chunk:
                break
            data += chunk
        if b"\r\n\r\n" in data:
            headers, body = data.split(b"\r\n\r\n", 1)
            length = 0
            for line in headers.split(b"\r\n")[1:]:
                if line.lower().startswith(b"content-length:"):
                    length = int(line.split(b":", 1)[1])
            while len(body) < length:
                chunk = connection.recv(65536)
                if not chunk:
                    break
                body += chunk
            data = headers + b"\r\n\r\n" + body
        self.requests.append(data)
        self.read_times.append(time.perf_counter_ns())
        return data

    def _serve(self):
        try:
            connections = []
            for _ in range(self.count):
                connection = self._accept()
                if connection is None:
                    return
                connection.settimeout(5)
                connections.append(connection)
                self.connections.append(connection)
                if self.mode == "silent":
                    pass
            if self.mode == "silent":
                self.stop.wait(8)
                return
            for connection in connections:
                if self.mode in ("success", "barrier", "eof", "rst", "delayed_rst"):
                    self._read_request(connection)
            for connection in connections:
                if self.mode == "success":
                    # Respond after all reads, avoiding response timing races.
                    connection.sendall(HTTP_RESPONSE)
                elif self.mode == "barrier":
                    connection.sendall(HTTP_RESPONSE)
                elif self.mode in ("rst", "delayed_rst"):
                    connection.sendall(HTTP_RESPONSE[:20])
                    if self.mode == "delayed_rst":
                        time.sleep(.03)
                    connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                connection.close()
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as exc:
            self.error = exc


def loopback_batch(port, count=6, workers=3, **overrides):
    config = {"source": ROOT, "host": "127.0.0.1", "port": port, "count": count,
              "workers": workers, "warmup": 0, "gc": "frozen", "timeout_s": 2,
              "route": "/api/status", "peer": "aiosd", "hold_ms": 0}
    config.update(overrides)
    batch, results = parallel.run_parallel(config)
    return batch, results


def decoded_bodies(results):
    bodies = []
    for result in results:
        for row in result["rows"]:
            raw = base64.b64decode(row["raw"])
            response = http.client.HTTPResponse(legacy.ReceivedBytes(raw), method="GET")
            response.begin()
            bodies.append(response.read())
    return bodies


class PeakTests(unittest.TestCase):
    def test_interval_peak(self):
        self.assertEqual(parallel.peak([]), 0)
        self.assertEqual(parallel.peak([(0, 1)]), 1)
        self.assertEqual(parallel.peak([(0, 1), (2, 3)]), 1)
        self.assertEqual(parallel.peak([(0, 5), (1, 2), (3, 4)]), 2)
        self.assertEqual(parallel.peak([(0, 1), (1, 2)]), 1)
        self.assertEqual(parallel.peak([(0, 1), (0, 1), (1, 2)]), 2)
        # Failed and timed-out samples remain intervals with no write time.
        self.assertEqual(parallel.peak([(0, 5), (0, 2), (1, 4)]), 3)
        with self.assertRaises(ValueError):
            parallel.peak([(2, 1)])

    def test_nearest_rank_matches_legacy_and_random_data(self):
        rng = random.Random(1701)
        for size in range(1, 100):
            values = [rng.randrange(-1000, 1000) for _ in range(size)]
            ordered = sorted(values)
            for fraction in (.5, .95, .99, 1.0):
                expected = ordered[__import__("math").ceil(fraction * size) - 1]
                self.assertEqual(parallel.nearest_rank(values, fraction), expected)
        self.assertIsNone(parallel.nearest_rank([], .5))

    def test_percentiles_materializes_generators(self):
        result = parallel.percentiles(float(i) for i in range(160))
        self.assertEqual(result, {"p50": 79.0, "p95": 151.0, "p99": 158.0})


class LoopbackTests(unittest.TestCase):
    def test_connection_refused_stays_in_denominator(self):
        batch, _ = loopback_batch(free_port(), count=4, workers=2)
        self.assertEqual(batch["sample_count"], 4)
        self.assertEqual(batch["error_count"], 4)
        self.assertEqual(batch["http_200"], 0)
        self.assertFalse(batch["all_requests_http_200"])
        self.assertEqual(len(batch["failed_slots"]), 4)
        self.assertIn("does not assert server execution concurrency", batch["concurrency_observation"])
        self.assertTrue(all(row["status"] is None and row["error"] == "ConnectionRefusedError"
                            and row["timeout"] is False for row in batch["samples"]))

    def test_no_response_times_out_each_request(self):
        with LoopbackPeer(4, "silent") as peer:
            started = time.monotonic()
            batch, _ = loopback_batch(peer.port, count=4, workers=2, timeout_s=.3)
            elapsed = time.monotonic() - started
        self.assertLess(elapsed, 2.0, f"silent batch took {elapsed:.3f}s")
        self.assertEqual(batch["sample_count"], 4)
        self.assertEqual(batch["timeout_count"], 4)
        self.assertEqual(batch["http_200"], 0)
        self.assertTrue(all(row["error"] == "TimeoutError" and row["timeout"] is True
                            for row in batch["samples"]))

    def test_partial_response_then_rst(self):
        with LoopbackPeer(4, "rst") as peer:
            batch, _ = loopback_batch(peer.port, count=4, workers=2)
        self.assertEqual(batch["sample_count"], 4)
        self.assertEqual(batch["error_count"], 4)
        self.assertTrue(all(row["error"] == "ConnectionResetError" for row in batch["samples"]))
        self.assertEqual(batch["concurrency_proof"]["connected_before_release"], 4)
        self.assertEqual(batch["concurrency_proof"]["failed_after_release"], 4)

    def test_delayed_rst_never_becomes_truncated_http_200(self):
        accepted = []
        for _round in range(20):
            with LoopbackPeer(2, "delayed_rst") as peer:
                batch, _ = loopback_batch(peer.port, count=2, workers=1)
            self.assertEqual(batch["error_count"], 2)
            accepted.extend(row for row in batch["samples"]
                            if row["status"] == 200 and row["response_bytes"] == 0)
        self.assertEqual(accepted, [])

    def test_parent_blocks_instead_of_burning_a_core(self):
        before = resource.getrusage(resource.RUSAGE_SELF)
        with LoopbackPeer(2, "silent") as peer:
            started = time.monotonic()
            loopback_batch(peer.port, count=2, workers=1, timeout_s=.4)
            wall = time.monotonic() - started
        after = resource.getrusage(resource.RUSAGE_SELF)
        cpu = (after.ru_utime + after.ru_stime) - (before.ru_utime + before.ru_stime)
        self.assertLess(cpu, wall * .8, f"parent used {cpu:.3f}s CPU during {wall:.3f}s wall")

    def test_immediate_eof_is_parse_error(self):
        with LoopbackPeer(4, "eof") as peer:
            batch, _ = loopback_batch(peer.port, count=4, workers=2)
        self.assertEqual(batch["sample_count"], 4)
        self.assertEqual(batch["error_count"], 4)
        self.assertEqual(batch["http_200"], 0)
        try:
            response = http.client.HTTPResponse(legacy.ReceivedBytes(b""), method="GET")
            response.begin()
        except http.client.HTTPException as exc:
            expected = type(exc).__name__
        else:
            self.fail("empty response unexpectedly parsed")
        self.assertIn(expected, {"BadStatusLine", "RemoteDisconnected"})
        self.assertTrue(all(row["error"] == expected and not row["timeout"]
                            for row in batch["samples"]), batch["samples"])

    def test_large_partial_write_and_eagain(self):
        request = b"POST /api/status HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1048576\r\n\r\n" + b"x" * 1048576

        class DelayedReader(LoopbackPeer):
            def _serve(self):
                try:
                    connections = [self._accept() for _ in range(self.count)]
                    for connection in connections:
                        connection.settimeout(5)
                    time.sleep(.15)  # Force client-side EAGAIN and short writes.
                    for connection in connections:
                        self._read_request(connection)
                    for connection in connections:
                        connection.sendall(HTTP_RESPONSE)
                        connection.close()
                except Exception as exc:
                    self.error = exc

        # The public driver uses GET; exercise the same worker send path directly
        # with a 1 MiB request so partial writes are guaranteed.
        with DelayedReader(2, "success") as peer:
            output = io.StringIO()
            config = {"host": "127.0.0.1", "port": peer.port, "count": 2,
                      "wire": base64.b64encode(request).decode(), "timeout_s": 3,
                      "warmup": 0, "gc": "frozen"}
            result = parallel.run_worker(config, io.StringIO('{"op":"G1"}\n{"op":"G2"}\n'), output)
        self.assertEqual(len(result["rows"]), 2)
        self.assertTrue(all(row["error"] is None and row["sent_ns"] is not None
                            for row in result["rows"]), (result["rows"], [len(data) for data in peer.requests]))
        self.assertEqual([len(data) for data in peer.requests], [len(request), len(request)])

    def test_eintr_and_would_block_are_retried(self):
        class IntermittentSocket:
            def __init__(self):
                self.calls = 0
                self.sent = bytearray()

            def send(self, data):
                self.calls += 1
                if self.calls == 1:
                    raise InterruptedError(errno.EINTR, "interrupted")
                if self.calls == 2:
                    raise BlockingIOError(errno.EAGAIN, "again")
                if self.calls == 3:
                    raise BlockingIOError(errno.EWOULDBLOCK, "would block")
                chunk = bytes(data[:3])
                self.sent.extend(chunk)
                return len(chunk)

        sock = IntermittentSocket()
        row = {"_offset": 0, "sent_ns": None}
        self.assertFalse(parallel._send_all(sock, row, b"abcdefgh"))  # EINTR then EAGAIN
        self.assertEqual(row["_offset"], 0)
        self.assertFalse(parallel._send_all(sock, row, b"abcdefgh"))  # EWOULDBLOCK
        self.assertTrue(parallel._send_all(sock, row, b"abcdefgh"))  # several partial writes
        self.assertEqual(bytes(sock.sent), b"abcdefgh")
        self.assertIsNotNone(row["sent_ns"])

    def test_matches_unmodified_legacy_client(self):
        class RecordingScan(legacy.MarkerScan):
            def __init__(self):
                super().__init__("not-present")
                self.bodies = []

            def check(self, section, raw):
                if section == "responses":
                    self.bodies.append(raw)
                super().check(section, raw)

        with LoopbackPeer(6, "barrier") as peer:
            scans = RecordingScan()
            old = __import__("asyncio").run(legacy.synchronized_requests(
                f"http://127.0.0.1:{peer.port}", "/api/status", 6, scans))
        with LoopbackPeer(6, "barrier") as peer:
            new, results = loopback_batch(peer.port, count=6, workers=3)
        old_bodies = scans.bodies
        new_bodies = decoded_bodies(results)
        old_set = {(row["status"], row["response_bytes"], hashlib.sha256(body).hexdigest())
                   for row, body in zip(old["samples"], old_bodies)}
        new_set = {(row["status"], row["response_bytes"], hashlib.sha256(body).hexdigest())
                   for row, body in zip(new["samples"], new_bodies)}
        self.assertEqual(old_set, new_set)
        self.assertEqual(set(new_bodies), {RESPONSE})
        self.assertEqual(old["http_200"], new["http_200"])

    def test_all_200_batch_has_hand_computed_percentiles(self):
        with LoopbackPeer(200, "barrier") as peer:
            batch, _ = loopback_batch(peer.port, count=200, workers=8)
        self.assertEqual(batch["http_200"], 200)
        elapsed = sorted(row["elapsed_ms"] for row in batch["samples"])
        self.assertEqual(batch["latency_http_200_ms"],
                         {"p50": elapsed[99], "p95": elapsed[189], "p99": elapsed[197]})
        self.assertTrue(batch["all_requests_http_200"])
        self.assertEqual(batch["failed_slots"], [])

    def test_second_connection_can_become_ready_on_later_poll(self):
        real_epoll = parallel.select.epoll
        polls = []

        class OneEventLateEpoll:
            def __init__(self):
                self.inner = real_epoll()

            def register(self, *args):
                return self.inner.register(*args)

            def unregister(self, *args):
                return self.inner.unregister(*args)

            def modify(self, *args):
                return self.inner.modify(*args)

            def poll(self, *args):
                events = self.inner.poll(*args)
                polls.append(events)
                return events[:1] if len(polls) == 1 else events

            def close(self):
                return self.inner.close()

        with LoopbackPeer(2, "barrier") as peer, mock.patch.object(
                parallel.select, "epoll", OneEventLateEpoll):
            output = io.StringIO()
            config = {"host": "127.0.0.1", "port": peer.port, "count": 2,
                      "wire": base64.b64encode(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n").decode(),
                      "timeout_s": 2, "warmup": 0, "gc": "frozen"}
            result = parallel.run_worker(config, io.StringIO('{"op":"G1"}\n{"op":"G2"}\n'), output)
        self.assertGreaterEqual(len(polls), 2)
        self.assertTrue(all(row["error"] is None for row in result["rows"]), result["rows"])

    def test_barrier_and_concurrency_proof(self):
        with LoopbackPeer(8, "barrier") as peer:
            batch, results = loopback_batch(peer.port, count=8, workers=4)
        proof = batch["concurrency_proof"]
        self.assertTrue(proof["release_after_all_connected"])
        self.assertEqual(proof["connected_before_release"], 8)
        self.assertTrue(proof["attempts_peak_is_count"])
        self.assertEqual(batch["peak_http_attempts"], 8)
        self.assertTrue(proof["first_eof_after_last_write"])
        self.assertFalse(proof["cross_worker_read_order_proven"])
        self.assertIn("does not prove", proof["ordering_note"])
        release = min(result["go2_ns"] for result in results)
        self.assertTrue(all(row["start_ns"] < release for result in results for row in result["rows"]))
        self.assertLessEqual(release, max(row["sent_ns"] for result in results for row in result["rows"]))

    def test_marker_not_in_argv_or_worker_config(self):
        marker = "synthetic-marker-must-not-leak"
        recorded = []
        configurations = []
        real_popen = parallel.subprocess.Popen

        class RecordingInput:
            def __init__(self, stream):
                self.stream = stream

            def write(self, data):
                configurations.append(bytes(data))
                return self.stream.write(data)

            def flush(self):
                return self.stream.flush()

            def close(self):
                return self.stream.close()

            def __getattr__(self, name):
                return getattr(self.stream, name)

        def recording_popen(argv, *args, **kwargs):
            proc = real_popen(argv, *args, **kwargs)
            proc.stdin = RecordingInput(proc.stdin)
            recorded.append(argv)
            return proc

        with LoopbackPeer(2, "success") as peer, mock.patch.object(
                parallel.subprocess, "Popen", side_effect=recording_popen):
            loopback_batch(peer.port, count=2, workers=1, scans=legacy.MarkerScan(marker))
        self.assertTrue(recorded)
        worker_configs = [data for data in configurations if "op" not in json.loads(data)]
        self.assertEqual(len(worker_configs), 1)
        for argv in recorded:
            self.assertNotIn(marker, repr(argv))
        self.assertNotIn(marker.encode(), b"".join(configurations))
        self.assertNotIn("marker", json.loads(worker_configs[0]))

    def test_gc_state_restored_in_process(self):
        with LoopbackPeer(2, "success") as peer:
            before_enabled = gc.isenabled()
            config = {"host": "127.0.0.1", "port": peer.port, "count": 2,
                      "wire": base64.b64encode(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n").decode(),
                      "timeout_s": 2, "warmup": 0, "gc": "frozen"}
            output = io.StringIO()
            parallel.run_worker(config, io.StringIO('{"op":"G1"}\n{"op":"G2"}\n'), output)
            self.assertEqual(gc.isenabled(), before_enabled)
            self.assertEqual(gc.get_freeze_count(), 0)
            self.assertEqual([json.loads(line)["op"] for line in output.getvalue().splitlines()],
                             ["ARMED", "CONNECTED", "RESULT"])

    def test_echo_peer_and_warmup_use_separate_loopback_peers(self):
        # The nominal target is deliberately closed: echo mode must not touch it.
        batch, _ = loopback_batch(free_port(), count=4, workers=2, warmup=1, peer="echo")
        self.assertEqual(batch["http_200"], 4)
        self.assertEqual(batch["error_count"], 0)

    def test_in_process_target_does_not_freeze_parent_gc(self):
        with LoopbackPeer(2, "success") as peer, mock.patch.object(
                parallel.gc, "freeze", wraps=gc.freeze) as freeze, mock.patch.object(
                parallel.gc, "disable", wraps=gc.disable) as disable:
            loopback_batch(peer.port, count=2, workers=1, freeze_parent_gc=False)
        freeze.assert_not_called()
        disable.assert_not_called()

    def test_cgroup_leaf_records_counters_and_is_removed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with parallel._worker_cgroup(root) as leaf:
                (leaf / "memory.peak").write_text("1234")
                (leaf / "pids.peak").write_text("2")
                (leaf / "cpu.stat").write_text("usage_usec 42\n")
                counters = parallel._cgroup_counters(leaf)
                self.assertEqual(counters["memory_peak_bytes"], 1234)
                self.assertEqual(counters["pids_peak"], 2)
                self.assertEqual(counters["cpu_stat"]["usage_usec"], 42)
                for name in ("memory.peak", "pids.peak", "cpu.stat"):
                    (leaf / name).unlink()
            self.assertFalse(leaf.exists())

    def test_auto_cgroup_setup_restores_coordinator_and_removes_created_dirs(self):
        import benchmarks_v2.isolation as isolation

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "unit.service"
            root.mkdir()
            (root / "cgroup.procs").write_text(str(os.getpid()))
            (root / "cgroup.controllers").write_text("cpu memory pids")
            (root / "cgroup.subtree_control").write_text("")
            with mock.patch.object(isolation, "process_cgroup", return_value=root):
                with parallel._prepare_cgroups() as workers:
                    self.assertEqual(workers, root / "workers")
                    self.assertEqual((root / "aios_self" / "cgroup.procs").read_text(), str(os.getpid()))
                    (root / "aios_self" / "cgroup.procs").unlink()
            self.assertEqual((root / "cgroup.procs").read_text(), str(os.getpid()))
            self.assertEqual((root / "cgroup.subtree_control").read_text(), "")
            self.assertFalse((root / "aios_self").exists())
            self.assertFalse((root / "workers").exists())

    def test_parent_stage_deadline_accounts_for_long_request_timeout(self):
        with mock.patch.object(parallel, "now_ns", return_value=1_000_000_000):
            self.assertEqual(parallel._parent_deadline(40), 46_000_000_000)
            self.assertEqual(parallel._parent_deadline(1), 31_000_000_000)

    def test_echo_report_is_explicitly_not_system_under_test(self):
        import phase5_fixture
        import phase5_target

        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory) / "run"
            marker = "report-marker"
            target = SimpleNamespace(base_url=f"http://127.0.0.1:{free_port()}",
                                     data_dir=Path(directory), identity={"target": "mock"})
            args = SimpleNamespace(
                out=out, source=ROOT, clock_rounds=2, target="python", aiosd=None,
                cgroup_root=None, peer="echo", route="/api/status", count=2, workers=1,
                gc="frozen", warmup=0, hold_ms=0, timeout_s=1,
            )
            clock = {**parallel._diagnostic_labels("clock-handshake"), "pass": True}
            with mock.patch.object(parallel, "clock_handshake", return_value=clock), \
                    mock.patch.object(parallel, "_prepare_cgroups", return_value=nullcontext(None)), \
                    mock.patch.object(parallel, "_prepare_target"), \
                    mock.patch.object(phase5_target, "launch_target", return_value=nullcontext(target)), \
                    mock.patch.object(phase5_fixture, "ModelFixture",
                                      return_value=nullcontext(SimpleNamespace(marker=marker))):
                self.assertEqual(parallel.run(args), 0)
            report = json.loads((out / "n3_parallel_echo_floor.json").read_text())
            self.assertEqual(report["kind"], "development-diagnostic")
            self.assertFalse(report["scored"])
            self.assertFalse(report["gate_applied"])
            self.assertFalse(report["system_under_test_exercised"])
            self.assertEqual(report["client_model"]["peer"], "echo")
            self.assertEqual(report["read_batches"][0]["measurement_model"], "parallel-epoll")
            self.assertFalse((out / "n3_parallel_stress.json").exists())

    def test_cli_rejects_missing_out_and_invalid_route(self):
        for argv in (["run", "--source", str(ROOT)],
                     ["run", "--source", str(ROOT), "--out", "/tmp/unused-n3", "--route", "/bad"]):
            with self.subTest(argv=argv), redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                parallel.main(argv)

    def test_worker_exits_when_parent_is_killed(self):
        script = (
            "import json,os,subprocess,sys,time; "
            "p=subprocess.Popen([sys.executable,'-I','-B',sys.argv[1],'--worker','--parent-pid',str(os.getpid())],stdin=subprocess.PIPE,stdout=subprocess.PIPE); "
            "cfg={'host':'127.0.0.1','port':1,'count':0,'wire':'','timeout_s':1,'warmup':0,'gc':'frozen','parent_pid':os.getpid()}; "
            "p.stdin.write((json.dumps(cfg)+'\\n').encode()); p.stdin.flush(); "
            "print(p.pid,flush=True); time.sleep(60)"
        )
        parent = subprocess.Popen([sys.executable, "-I", "-B", "-c", script, str(Path(parallel.__file__))],
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        worker_pid = None
        try:
            worker_pid = int(parent.stdout.readline())
            parent.kill()
            parent.wait(timeout=3)
            deadline = time.monotonic() + 3
            while Path(f"/proc/{worker_pid}").exists() and time.monotonic() < deadline:
                time.sleep(.02)
            self.assertFalse(Path(f"/proc/{worker_pid}").exists(), f"worker {worker_pid} survived parent SIGKILL")
        finally:
            if parent.poll() is None:
                parent.kill()
                parent.wait(timeout=3)
            if worker_pid is not None and Path(f"/proc/{worker_pid}").exists():
                os.kill(worker_pid, signal.SIGKILL)
            parent.stdout.close()
            parent.stderr.close()

    def test_clock_handshake_is_in_bounds(self):
        result = parallel.clock_handshake(rounds=30)
        self.assertTrue(result["pass"], result)
        self.assertEqual(result["kind"], "development-diagnostic")
        self.assertFalse(result["scored"])
        self.assertFalse(result["gate_applied"])
        self.assertEqual(result["measurement_model"], "clock-handshake")
        self.assertLessEqual(abs(result["offset_median_ns"]), 200_000)
        self.assertLessEqual(result["offset_abs_max_ns"], 2_000_000)


if __name__ == "__main__":
    unittest.main()
