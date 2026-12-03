"""Exercise shared admission, persistent console events and ungraceful recovery."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / 'target/debug/rust-runtime'
ENV = dict(os.environ, AIOS_WORKFLOW_SLOTS='2', AIOS_WORKFLOW_POLICY='critical_path')


@contextmanager
def runtime(state, environment=ENV):
    with subprocess.Popen([BIN, 'serve', '0', '--state', state], env=environment,
                          stderr=subprocess.PIPE, text=True) as process:
        try:
            announcement = process.stderr.readline().strip()
            assert 'http://127.0.0.1:' in announcement, announcement
            base = announcement.split()[-1]

            def request(path, payload=None, headers=None):
                data = None if payload is None else json.dumps(payload).encode()
                return urlopen(Request(base + path, data, {'Content-Type': 'application/json',
                                                           **(headers or {})}), timeout=10)

            def get(path, payload=None):
                with request(path, payload) as response:
                    return json.load(response)

            yield process, get, request
        finally:
            if process.poll() is None:
                process.terminate()
            process.wait(timeout=5)


def eventually(predicate):
    until = time.monotonic() + 4
    while True:
        value = predicate()
        if value:
            return value
        assert time.monotonic() < until, 'waiting for runtime state timed out'
        time.sleep(.01)


def batch(name, duration, agent='shared'):
    return {'config': {'slots': 2, 'per_agent': 1}, 'workflows': [{'id': name, 'nodes': [
        {'id': 'step', 'agent': agent, 'operation': {'type': 'sleep', 'milliseconds': duration}},
    ]}]}


def events(response):
    event, event_id = '', None
    for line in response:
        if line.startswith(b'event: '):
            event = line[7:].strip().decode()
        elif line.startswith(b'id: '):
            event_id = int(line[4:].strip())
        elif line.startswith(b'data: '):
            yield event, event_id, json.loads(line[6:])
            event_id = None


with tempfile.TemporaryDirectory() as state, ThreadPoolExecutor() as pool:
    with runtime(state) as (process, get, request):
        status = get('/core/status')
        model_pid = status['model_service']['pid']
        assert model_pid != process.pid
        assert set(status['queues']) == {'llm', 'tool', 'memory', 'storage'}
        assert 'global_model_calls' in status['drf_resources'] and status['processes']['active'] == 0
        capabilities = get('/api/aios/ecosystem')['capabilities']
        assert 'benchmark-evaluation' in {item['id'] for item in capabilities['skills']}
        path = '/workflows/run'
        first = pool.submit(get, path, batch('first', 1000))
        eventually(lambda: get('/core/status')['workflow_dispatch']['active'] == 1)
        try:
            get(path, {**batch('first', 1000), 'resume': True})
        except HTTPError as exc:
            assert exc.code == 422 and 'already active' in json.load(exc)['error']
        else:
            raise AssertionError('duplicate workflow admitted')
        second = pool.submit(get, path, batch('second', 20))
        eventually(lambda: get('/core/status')['workflow_dispatch']['waiting'] == 1)
        urgent = pool.submit(get, path, batch('urgent', 10, 'independent'))
        assert urgent.result()['workflows'][0]['successful'] and not first.done() and not second.done()
        assert first.result()['workflows'][0]['successful']
        assert second.result()['workflows'][0]['nodes'][0]['queue_wait_ms'] > 100

        native_task = {'workflow_id': 'python-input', 'tasks': [
            {'id': 'text', 'query_type': 'tool', 'query_data': {'tool_calls': [
                {'name': 'text.stats', 'parameters': {'text': 'one two'}},
            ]}, 'estimate_seconds': 0.05, 'max_retries': 1, 'resources': {'cpu_milli': 250},
             'authorize_agents': ['workflow-reader'], 'evidence': 'input-v1'},
        ]}
        task = get(path, {'workflows': [native_task]})['workflows'][0]
        assert task['nodes'][0]['result']['words'] == 2
        ref = task['context_refs']['text']
        assert any(event.get('result_sha256') == ref.removeprefix('ctx_') for event in task['events'])
        assert any(event.get('input_version') == 'input-v1' for event in task['events'])

        def context_reader(api, who):
            token = api(f'/core/ipc/{who}/issue-token', {})['token']
            return api(f'/core/ipc/{who}/read-context', {'ctx_id': ref, 'token': token})

        assert json.loads(context_reader(get, 'workflow-reader')['slice'])['words'] == 2
        try:
            context_reader(get, 'outsider')
        except HTTPError as exc:
            assert exc.code == 400
        else:
            raise AssertionError('workflow context was disclosed without an ACL grant')

        job = get('/api/jobs', {'preset': 'resources', 'workers': 2})['id']
        job_url = '/api/jobs/' + job
        with request(job_url + '/events') as stream:
            for _, sequence, item in events(stream):
                if item.get('kind') == 'task' and item['state'] == 'running':
                    assert get(job_url)['status'] == 'running'
                    break
            else:
                raise AssertionError('no live task start event')
        with request(job_url + '/events', headers={'Last-Event-ID': str(sequence)}) as stream:
            remaining = list(events(stream))
        assert remaining[-1][0] == 'finished'
        assert all(number > sequence for _, number, _ in remaining[:-1])
        persisted = get(job_url)
        assert persisted['status'] == 'succeeded'
        assert all(item['state'] == 'succeeded' for item in persisted['events'][-1:])
        assert any(item.get('operation') == 'runtime.load' and item['reclaimed']
                   for item in get('/core/status')['processes']['receipts'])

        resident = get('/core/workers/persist/health')['pid']
        cgroups = os.environ.get('AIOS_CGROUP_ROOT')
        if cgroups:
            with subprocess.Popen([BIN, 'serve', '0'], env=ENV, stderr=subprocess.PIPE, text=True) as competing:
                assert 'already owned' in competing.communicate(timeout=5)[1]
            root = Path(cgroups)
        bad = pool.submit(get, path, batch('interrupted', 8000, 'crash-probe'))
        eventually(lambda: get('/core/status')['workflow_dispatch']['active'] == 1)
        scratch = next((Path(state) / 'worker-scratch').glob('run-*'))
        (scratch / 'test-generated-artifact').write_text('unfinished')
        if cgroups:
            eventually(lambda: any(p.is_dir() and any(c.is_dir() for c in p.iterdir()) for p in root.iterdir()))
        process.send_signal(signal.SIGKILL)
        process.wait(timeout=5)
        assert bad.exception(timeout=5)

    def dead(pid):
        try:
            return Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].lstrip()[0] in 'ZX'
        except FileNotFoundError:
            return True

    eventually(lambda: dead(model_pid) and dead(resident))
    with runtime(state) as (_, get, _):
        assert not scratch.exists()
        if cgroups:
            assert not any(p.is_dir() for p in root.iterdir())
        assert get(job_url)['events'] == persisted['events']
        assert persisted['graph'][0]['id'] in persisted['states']
        assert json.loads(context_reader(get, 'workflow-reader')['slice'])['words'] == 2
        resumed = get(path, {**batch('first', 1000), 'resume': True})
        assert resumed['workflows'][0]['nodes'][0]['attempts'] == 1
    if cgroups:
        foreign = root / 'foreign'
        foreign.mkdir()
        try:
            with subprocess.Popen([BIN, 'serve', '0'], env=ENV, stderr=subprocess.PIPE, text=True) as startup:
                assert 'foreign group' in startup.communicate(timeout=5)[1]
            assert foreign.is_dir()
        finally:
            foreign.rmdir()

with tempfile.TemporaryDirectory() as state:
    local_policy = dict(ENV)
    del local_policy['AIOS_WORKFLOW_POLICY']
    with runtime(state, local_policy) as (_, get, _):
        for policy in ('fifo', 'critical_path'):
            result = get('/workflows/run', {'config': {'slots': 1, 'policy': policy},
                         'workflows': [{'id': policy, 'nodes': [
                             {'id': node, 'estimate_ms': estimate,
                              'operation': {'type': 'sleep', 'milliseconds': 40}}
                             for node, estimate in [('first', 1), ('second', 500)]
                         ]}]})
            first, second = (item['queue_wait_ms'] for item in result['workflows'][0]['nodes'])
            assert (first < second) == (policy == 'fifo'), result

print('Shared workflow admission, console replay, child exit and state recovery passed')
