"""Offline regressions using synthetic, failed workflows. No credentials or live calls."""
from pathlib import Path
import tempfile
import unittest

from analyze_live import CGROUP_LIMITS, FIRST, interrupted_first, paired, read
from live_matrix import check_outcome
from release_workload import dataset
from runtime_probe import digest, pack


def save(path, value):
    path.write_text(pack(value))


def session(root, phase, seeds, prior=None, interrupt=False):
    root.mkdir()
    limit = 38 if prior else 40
    save(root/'plan.json', dict(phase=phase, request_limit=limit, prior=prior, model='test',
         binaries={}, retries=0, max_tokens=768, reasoning_effort='low', limits=CGROUP_LIMITS))
    count = 0
    for seed in seeds:
        for pos, mode in enumerate(('full', 'indexed') if seed % 2 == 0 else ('indexed', 'full')):
            name = f'{seed}-{pos}-{mode}.json'
            if name == FIRST and prior:
                continue
            receipts, logs, history = [], [], []
            for agent, code in [('extractor', 200), ('reviewer', 503)]:
                count += 1
                receipts.append(dict(serial=count, agent=agent, http=code, max_tokens=768, relay=True))
                logs.append(dict(id=count, agent=agent, status=code, target='llm', finished=True,
                                 request_bytes=1, wait=0, wall=1))
                history.append(dict(id=count, agent_name=agent, status_code=code, target='Llm', finished=code==200))
            receipts[0].update(id_hash=digest(name), verified_receipt=True, model_match=True,
                               prompt=1, completion=1, total=2, finish='stop')
            save(root/name, dict(seed=seed, mode=mode, stages=2, verified=False, failed_phase='review',
                 receipts=receipts, syscalls=logs, corpus=digest(pack(dataset(seed)[:2])),
                 wall_ms=3, prepare_ms=1, context_bytes=1))
            if interrupt:
                return
            status = dict(enforcement='cgroup_v2', used=count, agents=dict(extractor=count//2, reviewer=count//2))
            save(root/('check-'+name), dict(status=status, history=history))
    save(root/'final.json', dict(status=status, requests=count))


class TestIntegrity(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def test_complete_and_resumed_denominators(self):
        a, b, c, full = (self.root/x for x in ('first', 'resume', 'repeat', 'full'))
        session(a, 'paired', [8600], interrupt=True)
        _, prior = interrupted_first(a/FIRST, 'test', {}, set())
        session(b, 'paired', range(8600, 8610), prior)
        session(c, 'replication', range(8610, 8620))
        session(full, 'paired', range(8600, 8610))
        report = paired([a, b, c])
        self.assertEqual(report['all'], paired([full, c])['all'])
        self.assertEqual(report['all']['full']['offered'], 20)
        self.assertEqual(report['unchecked'], [(8600, 'full')])
        with self.assertRaisesRegex(ValueError, 'resume digest'):
            paired([b, c])
        save(a/FIRST, {**read(a/FIRST), 'wall_ms': 4})
        with self.assertRaisesRegex(ValueError, 'resume digest'):
            paired([a, b, c])
        save(a/'8600-1-indexed.json', {})
        with self.assertRaisesRegex(ValueError, 'unexpected files'):
            interrupted_first(a/FIRST, 'test', {}, set())

    def test_missing_pair_wrong_phase_and_absent_history(self):
        root = self.root/'pairs'
        session(root, 'paired', range(8600, 8609))
        with self.assertRaisesRegex(ValueError, 'incomplete phase'):
            paired([root])
        root = self.root/'repeat'
        session(root, 'replication', range(8600, 8610))
        with self.assertRaisesRegex(ValueError, 'incomplete phase'):
            paired([root])
        save(root/'plan.json', {**read(root/'plan.json'), 'phase': 'paired'})
        path = root/('check-'+FIRST)
        save(path, dict(status=read(path)['status']))
        with self.assertRaisesRegex(ValueError, 'history'):
            paired([root])

    def test_rejected_long_job_cannot_score(self):
        job = dict(calls=3, deadline=1)
        rejected = dict(admitted=False, verified=False, status='not_admitted', on_time=False,
                        start_ns=None, end_ns=None, result=None)
        check_outcome(rejected, job, None)
        for change in (dict(on_time=True), dict(on_time=1), dict(result={}), dict(end_ns=1)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                check_outcome({**rejected, **change}, job, None)


if __name__ == '__main__':
    unittest.main()
