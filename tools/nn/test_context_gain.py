"""Receipt and block accounting for the opt-in NN context comparison."""

from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import context_gain as gain


def receipt(action="b4", **fields):
    copying = action == "copy"
    payload = 8 * 8 * 2**20 if copying else 0
    controls = 64 if copying else 2248
    row = dict(status="measured", returncode=0, timed_out=False, action=action,
               cgroup_v2=dict(pids_events={"max": 0}, memory_events={"oom": 0, "oom_kill": 0},
                              cpu_stat={"usage_usec": 100}, memory_peak_bytes=1024),
               pss_bytes=100, pss_observed_bytes=100, pss_processes=9, pss_unreadable=0,
               reader_processes=8, handoff_latency_ns=[100] * 8, latency_ns=100,
               application_payload_argument_bytes=payload, ipc_wire_bytes=payload + controls,
               ipc_receiver_control_bytes=controls, acl_denied=True, context_sha256=gain.EXPECTED_SHA256)
    return {**row, **fields}


def block(pair, index, warmup=False):
    result = []
    for side in "ABBA":
        variant = gain.PAIRS[pair][side == "B"]
        value = 100 if side == "A" or warmup else 80
        row = receipt(variant if pair == "transport" else "b4",
                      pair=pair, variant=variant, block=index, warmup=warmup, side=side,
                      pss_bytes=value, pss_observed_bytes=value)
        gain.validate(row)
        result.append(row)
    return result


class ContextGainTest(unittest.TestCase):
    def test_both_transports_keep_payload_separate_from_control(self):
        for action in ("b4", "sealed", "copy"):
            gain.validate(receipt(action))
            for field, wrong in (("ipc_wire_bytes", 0), ("application_payload_argument_bytes", 1),
                                 ("ipc_receiver_control_bytes", 0), ("pss_processes", 8),
                                 ("pss_unreadable", 1), ("pss_bytes", None), ("acl_denied", False),
                                 ("context_sha256", "wrong"), ("timed_out", True), ("returncode", 1)):
                with self.subTest(action=action, field=field), self.assertRaises(RuntimeError):
                    gain.validate(receipt(action, **{field: wrong}))

    def test_screening_pairs_change_one_mechanism_at_a_time(self):
        for left, right in gain.SCREEN.values():
            self.assertEqual(sum(x != y for x, y in zip(gain.PROFILES[left], gain.PROFILES[right])), 1)
        self.assertEqual(len(set(gain.PROFILES.values())), 8)

    def test_incomplete_resource_and_reader_samples_fail(self):
        for path in (("memory_peak_bytes",), ("cpu_stat", "usage_usec")):
            row = receipt()
            counter = row["cgroup_v2"]
            if len(path) == 2:
                counter = counter[path[0]]
            counter[path[-1]] = 0
            with self.subTest(path=path), self.assertRaises(RuntimeError):
                gain.validate(row)
        for invalid in (None, -1, False, float("inf")):
            with self.subTest(invalid=invalid), self.assertRaises(RuntimeError):
                gain.validate(receipt(handoff_latency_ns=[100] * 7 + [invalid]))

    def test_transport_cannot_claim_the_b4_goal(self):
        summary = gain.report(block("transport", 0), "transport")
        self.assertFalse(summary["pss_goal_applicable"])
        self.assertNotIn("point_estimate_reaches_20_pct", summary)
        self.assertIsNone(summary["pss_saving_pct_ci95"])

    def test_whole_blocks_and_warmup_exclusion(self):
        rows = [row for index in range(12) for row in block("b4", index, index < 2)]
        summary = gain.report(rows, "b4")
        self.assertEqual(summary["measured_blocks"], 10)
        self.assertEqual(summary["A"]["runs"], 20)
        self.assertEqual(summary["pss_saving_pct_ci95"], [20.0, 20.0])
        self.assertTrue(summary["point_estimate_reaches_20_pct"])
        with self.assertRaises(RuntimeError):
            gain.report(rows[:-1], "b4")


if __name__ == "__main__":
    unittest.main()
