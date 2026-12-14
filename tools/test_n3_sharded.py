"""Independent checks run by the opt-in N3 v2 gate."""
import asyncio
import inspect
import socket
import unittest

import n3_sharded as v2
import n3_web_stress as original


class Parity(unittest.TestCase):
    def test_original_request_and_wire(self):
        def body(fn):
            source = inspect.getsource(fn)
            return source[source.index("    url ="):source.index("    tasks =")]
        self.assertEqual(body(original.synchronized_requests), body(v2.read_shard))
        self.assertIs(v2.evaluate, original.evaluate)
        self.assertIs(v2.original_requests, original.synchronized_requests)
        self.assertEqual(v2.READ_LIMIT_MS, 5.0)

    def test_fixture(self):
        expected = inspect.getsource(original.run_stress).replace(
            "asyncio.run(synchronized_requests(base_url, args.read_route, count, scans))",
            "parallel_reads(base_url, args.read_route, count, scans)",
        ).replace("synchronized_requests(base_url,", "original_requests(base_url,")
        self.assertEqual(inspect.getsource(v2.run_stress), expected)


class Samples(unittest.TestCase):
    def setUp(self):
        self.scans = v2.MarkerScan("test")
        self.parts = []
        for i in range(8):
            rows = [dict(index=j, start_offset_ms=0, elapsed_ms=1 + i * 20 + j,
                         after_write_ms=1, status=200, timeout=False, error=None)
                    for j in range(20)]
            self.parts.append((0, 160, rows, {"responses": int(i == 3)}, {"responses": 20}))

    def batch(self):
        return v2.aggregate("/api/status", 160, self.scans, self.parts)

    def test_global_percentile_and_scan(self):
        b = self.batch()
        self.assertEqual(b["latency_http_200_ms"]["p95"], 152)
        self.assertEqual(b["peak_http_attempts"], 160)
        self.assertEqual(b["peak_requests_written_awaiting_response"], 1)
        self.assertEqual(self.scans.scanned["responses"], 160)
        self.assertEqual(self.scans.counts["responses"], 1)

    def test_nonoverlapping_shards(self):
        self.parts = [(i, *part[1:]) for i, part in enumerate(self.parts)]
        self.assertEqual(self.batch()["peak_http_attempts"], 20)

    def test_lost_and_duplicate(self):
        row = self.parts[1][2].pop()
        with self.assertRaises(RuntimeError):
            self.batch()
        self.parts[1][2].append(dict(row, index=0))
        with self.assertRaises(RuntimeError):
            self.batch()

    def test_timeout_counted(self):
        self.parts[0][2][0].update(status=None, error="TimeoutError", timeout=True, after_write_ms=None)
        b = self.batch()
        self.assertEqual((b["http_200"], b["error_count"], b["timeout_count"]), (159, 1, 1))

    def test_epoll_timeout_cleanup_and_eof(self):
        async def probe():
            loop = asyncio.get_running_loop()
            a, b = socket.socketpair()
            with a, b:
                a.setblocking(False)
                with self.assertRaises(TimeoutError):
                    async with asyncio.timeout(.01):
                        await loop.sock_recv(a, 8)
                self.assertFalse(loop.pending)
                loop.call_soon(b.sendall, b"test")
                self.assertEqual(await loop.sock_recv(a, 8), b"test")
                b.shutdown(socket.SHUT_WR)
                self.assertEqual(await loop.sock_recv(a, 8), b"")
        with asyncio.Runner(loop_factory=v2.ReadLoop) as runner:
            runner.run(probe())


if __name__ == "__main__":
    unittest.main()
