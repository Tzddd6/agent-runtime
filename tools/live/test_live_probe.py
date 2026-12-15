"""No API credential or external traffic in these tests."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
from pathlib import Path
import threading
import unittest

from analyze_live import check_ledger, paired_measure
from live_matrix import BLOCKS, design
from release_workload import dataset, extract_view
from runtime_probe import Gate, Runtime, Upstream, digest, pack


class Memory:
    def __init__(self):
        self.data = {}

    def query(self, role, kind, status=200, *, operation_type, user_id, params):
        assert kind == 'memory'
        if operation_type == 'add_memory':
            assert user_id == 'release' and params['metadata'] == {'policy': 'shared'}
            key = len(self.data)
            self.data[key] = params['content']
            return {'memory_id': key}
        if status == 403:
            assert user_id == 'outside'
            return {}
        assert user_id == 'release'
        return dict(response_message=dict(content=self.data[params['id']]))


class Sink:
    def __init__(self):
        self.calls = 0

    def call(self, data, record):
        self.calls += 1
        return 200, b'{}'


class TestProbe(unittest.TestCase):
    def test_corpus_and_view(self):
        for seed in range(8599, 8620):
            target, chunks, facts, oracle = dataset(seed)
            records = extract_view(Memory(), target, chunks, 'indexed', {})
            builds = {x['revision']: x for x in records if x['type'] == 'build'}
            self.assertEqual(len(builds), 2)
            selected = builds[max(builds)]
            self.assertEqual(selected['revision'], oracle['revision'])
            policy = [x for x in records if x['type'] == 'policy' and x['rule'] == selected['rule']]
            cap = max(policy, key=lambda r: r['revision'])['cap'] if policy else None
            self.assertEqual(cap, facts['cap'])
            self.assertEqual(oracle['errors'], selected['east']+selected['west'])
            self.assertEqual(oracle['decision'], ['SHIP','SHIP','HOLD','HOLD','REVIEW'][seed%5])
            self.assertEqual(len(extract_view(Memory(), target, chunks, 'full', {})), 32)

    def test_gate_one_shot_and_fixed_request(self):
        sink = Sink()
        with Gate(sink) as gate:
            thread = threading.Thread(target=gate.serve_forever, daemon=True)
            thread.start()
            request = dict(model='local', messages=[dict(role='user', content='synthetic')], max_tokens=16)
            key = digest(pack(request['messages']))

            def send(data, auth):
                conn = http.client.HTTPConnection('127.0.0.1', gate.server_port, timeout=3)
                try:
                    conn.request('POST', '/v1/chat/completions', body=pack(data),
                                 headers={'Authorization': 'Bearer '+auth})
                    reply = conn.getresponse()
                    reply.read()
                    return reply.status
                finally:
                    conn.close()

            try:
                gate.allowed[key] = (request, {})
                self.assertNotEqual(send(request, 'invalid'), 200)
                self.assertNotEqual(send({**request, 'max_tokens': 1000}, gate.secret), 200)
                self.assertNotEqual(send(request, gate.secret), 200)
                self.assertEqual(sink.calls, 0)
                gate.allowed[key] = (request, {})
                with ThreadPoolExecutor(max_workers=2) as pool:
                    codes = list(pool.map(lambda _: send(request, gate.secret), range(2)))
                self.assertEqual(codes.count(200), 1)
                self.assertEqual(sink.calls, 1)
            finally:
                gate.shutdown()
                thread.join(4)

    def test_a_503_is_not_a_verified_outcome(self):
        log = dict(id=3, agent='extractor', target='llm', status=503, finished=True)
        trace = dict(id=3, agent_name='extractor', target='Llm', status_code=503, finished=False)
        status = dict(enforcement='cgroup_v2', agents={'extractor': 1}, used=1)
        check = dict(history=[trace], status=status)
        session = [dict(receipts=[dict(agent='extractor')])]
        check_ledger(check, session, [log])
        with self.assertRaises(ValueError):
            check_ledger(check, session, [{**log, 'status': 200}])
        with self.assertRaises(ValueError):
            check_ledger(check, [], [log])
        trace['status_code'] = log['status'] = 200
        with self.assertRaises(ValueError):
            check_ledger(check, session, [log])

    def test_mock_or_missing_upstream_proof_rejected(self):
        rt = object.__new__(Runtime)
        rt.model = 'live'
        rt.gate = type('Stub', (), {'allowed': {}, 'lock': threading.Lock()})
        rt.query = lambda *args, **kw: {'model':'mock-aios-core', 'finished':True}
        with self.assertRaisesRegex(ValueError, 'live proof'):
            rt.llm('agent', [], [])
        self.assertEqual(rt.gate.allowed, {})

    def test_design_and_effect(self):
        schedule = list(design())
        self.assertEqual(len(schedule), 4*len(BLOCKS))
        for i in range(4):
            self.assertEqual(len(Counter(cfg['policy'] for arm,cfg in schedule if arm[2] == str(i))), 4)
        for seed in BLOCKS:
            self.assertEqual(len({pack(c['jobs']) for _,c in schedule if c['seed'] == seed}), 1)
        self.assertAlmostEqual(paired_measure([(10, 7), (90, 43)], float)['effect'], 50.0)

    def test_upstream_deepseek_meter_and_balance_guard(self):
        import os
        import tempfile

        def make_upstream(balances, spending_limit):
            with tempfile.TemporaryFile('w+') as tmp:
                json.dump({'provider': 'deepseek', 'host': 'api.deepseek.com', 'key': 'sk-test-123456'}, tmp)
                tmp.flush()
                tmp.seek(0)
                fd = os.dup(tmp.fileno())
            seq = iter(balances)
            orig_req = Upstream.request
            try:
                Upstream.request = lambda self, body=None: (
                    200,
                    json.dumps({
                        'is_available': True,
                        'balance_infos': [{'currency': 'CNY', 'total_balance': str(next(seq))}],
                    }).encode(),
                )
                return Upstream(fd, 10, spending_limit)
            finally:
                Upstream.request = orig_req

        # Start balance 21.78 -> spent 0.0; after calls 21.43 -> observed delta 0.35.
        seq = iter(['21.78', '21.43'])
        with tempfile.TemporaryFile('w+') as tmp:
            json.dump({'provider': 'deepseek', 'host': 'api.deepseek.com', 'key': 'sk-test-123456'}, tmp)
            tmp.flush()
            tmp.seek(0)
            fd = os.dup(tmp.fileno())
        u = object.__new__(Upstream)
        u.request = lambda body=None: (
            200,
            json.dumps({
                'is_available': True,
                'balance_infos': [{'currency': 'CNY', 'total_balance': next(seq)}],
            }).encode(),
        )
        # Exercise full __init__ + checkpoint with patched Upstream.request.
        u = make_upstream(['21.78'], 15.0)
        self.assertEqual(u.provider, 'deepseek')
        self.assertEqual(u.start, 0.0)
        self.assertAlmostEqual(u._initial_balance, 21.78)
        u.request = lambda body=None: (
            200,
            json.dumps({
                'is_available': True,
                'balance_infos': [{'currency': 'CNY', 'total_balance': '21.43'}],
            }).encode(),
        )
        self.assertAlmostEqual(u.checkpoint(), 0.35)
        with self.assertRaisesRegex(ValueError, 'balance'):
            make_upstream(['10.00'], 15.0)


if __name__ == '__main__':
    unittest.main()
