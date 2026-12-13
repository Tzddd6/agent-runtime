"""Deterministic contract and adversarial examples for online batch selection."""
import copy
from pathlib import Path
import random
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from deadline_policy import POLICIES, choose

CAP = (2000, 768, 24)


def task(name, *, tenant="a", arrival=0, deadline=2000, cpu=500, memory=128,
         calls=1, duration=500):
    return dict(id=name, tenant=tenant, arrival=arrival, deadline=deadline,
                cpu=cpu, memory=memory, calls=calls, duration=duration)


class DeadlinePolicyTest(unittest.TestCase):
    def test_shared_eligibility_and_boundary(self):
        ready = [task("a", arrival=101), task("b", deadline=599),
                 task("c", calls=2), task("d", cpu=501),
                 task("e", memory=129), task("f", deadline=600)]
        for policy in (*POLICIES, "fewest"):
            self.assertEqual(choose(policy, 100, ready, (500, 128, 1), CAP, {}), ["f"])
            self.assertEqual(choose(policy, 100, ready, (0, 128, 1), CAP, {}), [])
            self.assertEqual(choose(policy, 100, [], CAP, CAP, {}), [])

    def test_invalid_inputs(self):
        for method, jobs, free in [("random", [], CAP), ("joint", [task("x", calls=-1)], CAP),
                                   ("edf", [task("x"), task("x")], CAP),
                                   ("drf", [], (100, 100, 25))]:
            with self.assertRaises(ValueError):
                choose(method, 0, jobs, free, CAP, {})

    def test_zero_call_work(self):
        jobs = [task("paid"), task("local", calls=0)]
        for policy in (*POLICIES, "fewest"):
            self.assertEqual(choose(policy, 0, jobs, (500, 128, 0), (500, 128, 0), {}),
                             ["local"])

    def test_baseline_order_and_backfill(self):
        ready = [task("early", arrival=10, deadline=900), task("old"),
                 task("blocked", cpu=1500, deadline=700), task("last", arrival=20)]
        for policy, expected in [("fifo", ["old", "early"]), ("edf", ["early", "old"])]:
            self.assertEqual(choose(policy, 100, ready, (1000, 768, 20), CAP, {}), expected)

    def test_drf_recomputes_each_admission(self):
        ready = [task("1"), task("2"), task("3", tenant="b")]
        self.assertEqual(choose("drf", 0, ready, (1000, 768, 24), CAP, {}), ["1", "3"])
        for used in [(1000, 0, 0), (0, 384, 0), (0, 0, 12)]:
            ledger = {"a": used, "b": (500, 128, 0)}
            self.assertEqual(choose("drf", 0, ready, (500, 128, 12), CAP, ledger), ["3"])

    def test_joint_reserves_calls_across_cpu_releases(self):
        # All need the entire CPU slot. Spending two calls first sacrifices a completion.
        jobs = [task("a", deadline=550, calls=2), task("b"), task("c")]
        free = (500, 128, 2)
        self.assertEqual(choose("edf", 0, jobs, free, CAP, {}), ["a"])
        self.assertEqual(choose("joint", 0, jobs, free, CAP, {}), ["b"])
        self.assertEqual(choose("joint", 500, [jobs[0], jobs[2]], (500, 128, 1), CAP,
                                {"a": (0, 0, 1)}), ["c"])

    def test_joint_complementary_shapes(self):
        jobs = [task("heavy", deadline=510, cpu=1500, memory=640),
                task("cpu", deadline=550, cpu=1500, memory=128),
                task("mem", deadline=550, cpu=500, memory=640)]
        self.assertEqual(choose("edf", 0, jobs, CAP, CAP, {}), ["heavy"])
        self.assertEqual(set(choose("joint", 0, jobs, CAP, CAP, {})), {"cpu", "mem"})

    def test_joint_avoids_losing_an_urgent_job(self):
        jobs = [task("flexible", duration=150), task("urgent", deadline=520)]
        self.assertEqual(choose("joint", 0, jobs, (500, 128, 24), CAP, {}), ["urgent"])

    def test_fewest_breaks_ties_by_deadline(self):
        tasks = [task("a", calls=2, deadline=520), task("b", calls=1),
                 task("c", calls=1, deadline=650)]
        self.assertEqual(choose("fewest", 0, tasks, CAP, CAP, {}), ["c", "b", "a"])

    def test_drf_never_reuses_the_same_job(self):
        jobs = [task("only")]
        self.assertEqual(choose("drf", 0, jobs, CAP, CAP, {}), ["only"])

    def test_random_capacity_maximality_and_no_lookahead(self):
        rng = random.Random(20261213)
        for _ in range(40):
            free = tuple(rng.randint(1, cap) for cap in CAP)
            jobs = [task(str(i), tenant=str(i % 4), cpu=rng.choice([100, 300, 500, 800]),
                         memory=rng.choice([64, 128, 384]), calls=rng.randrange(4),
                         deadline=rng.randrange(300, 3000)) for i in range(48)]
            usage = {"0": (0, 0, CAP[2] - free[2])}
            before = copy.deepcopy((jobs, usage))
            for policy in (*POLICIES, "fewest"):
                batch = choose(policy, 0, jobs, free, CAP, usage)
                extra = [{"arrival": 1}] + list(reversed(jobs))
                self.assertEqual(choose(policy, 0, extra, free, CAP, usage), batch)
                self.assertEqual((jobs, usage), before)
                self.assertEqual(len(set(batch)), len(batch))
                remaining = list(free)
                for jid in batch:
                    job = jobs[int(jid)]
                    self.assertLessEqual(job["duration"], job["deadline"])
                    for k, resource in enumerate(("cpu", "memory", "calls")):
                        remaining[k] -= job[resource]
                        self.assertGreaterEqual(remaining[k], 0)
                for j in jobs:
                    if j["id"] not in batch and j["deadline"] >= j["duration"]:
                        self.assertTrue(j["cpu"] > remaining[0] or j["memory"] > remaining[1]
                                        or j["calls"] > remaining[2])


if __name__ == "__main__":
    unittest.main()
