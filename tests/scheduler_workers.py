"""Exercise supervised process recovery and round-robin scheduling via HTTP."""
import json
import os
from pathlib import Path
import signal
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
environment = dict(os.environ, AIOS_SCHEDULER='rr', AIOS_LLM_SLICE_MS='15', AIOS_AGENT_MODEL_CALLS='1')

with subprocess.Popen([ROOT / 'target/debug/rust-runtime', 'serve', '0'],
                      stderr=subprocess.PIPE, text=True, env=environment) as server:
    try:
        address = server.stderr.readline().strip().split()[-1]

        def send(path, value=None):
            body = None if value is None else json.dumps(value).encode()
            return urlopen(Request(address + path, body, {'Content-Type':'application/json'}), timeout=10)

        with send('/core/workers/check/health') as response:
            first = json.load(response)['pid']
        with send('/core/workers/check/execute', {'operation':'text.stats','params':{'text':'one two three'}}) as response:
            assert json.load(response)['result']['words'] == 3
        os.kill(first, signal.SIGKILL)
        with send('/core/workers/check/health') as response:
            worker = json.load(response)
            assert worker['pid'] != first, worker
        with send('/core/workers') as response:
            current = json.load(response)['workers']['check']
            assert current['restarts'] == 1
        if os.environ.get('AIOS_CGROUP_ROOT'):
            leaf = Path(current['cgroup_path'])
            assert str(worker['pid']) in (leaf / 'cgroup.procs').read_text().split()
            limits = {'cpu_milli':300, 'memory_bytes':80 * 1024**2, 'pids':4}
            with send('/core/ipc/check/issue-token', {'resource_limit': limits}):
                pass
            with send('/core/workers/check/health') as response:
                refreshed = json.load(response)['pid']
                assert refreshed != worker['pid']
            assert not leaf.exists()
            with send('/core/workers') as response:
                leaf = Path(json.load(response)['workers']['check']['cgroup_path'])
            assert str(refreshed) in (leaf / 'cgroup.procs').read_text().split()
            for group in (leaf, leaf.parent):
                assert (group / 'cpu.max').read_text().strip() == '30000 100000'
                assert (group / 'memory.max').read_text().strip() == str(limits['memory_bytes'])
                assert (group / 'pids.max').read_text().strip() == '4'
        with send('/api/aios/agents/check/terminate', {}) as response:
            assert json.load(response)['cleanup']['resident_worker_reclaimed']
        if os.environ.get('AIOS_CGROUP_ROOT'):
            assert not leaf.exists() and not leaf.parent.exists()
            assert not Path(f'/proc/{refreshed}').exists()
        stats = {'agent_name':'isolated', 'query_type':'tool', 'query_data':{
            'tool_calls':[{'name':'text.stats','parameters':{'text':'one two'}}],
        }}
        load = {'agent_name':'isolated', 'query_type':'tool', 'query_data':{
            'execution_timeout':0.05,'tool_calls':[{'name':'runtime.load','parameters':{'seconds':1}}],
        }}
        with send('/query', load) as response:
            assert json.load(response)['response']['status_code'] == 504
        with send('/query', stats) as response:
            result = json.load(response)['response']
            assert result['response_message']['words'] == 2 and result['metadata']['worker']['reclaimed']
        if os.environ.get('AIOS_CGROUP_ROOT'):
            assert result['metadata']['worker']['enforcement'] == 'cgroup_v2'
            root = Path(os.environ['AIOS_CGROUP_ROOT'])
            assert not any(path.is_dir() for path in root.iterdir())
            with send('/core/workers/limited/health'):
                pass
            with send('/core/workers') as response:
                resident = Path(json.load(response)['workers']['limited']['cgroup_path'])
            parent = resident.parent
            previous_cpu_limit = (parent / 'cpu.max').read_text().strip()
            assert previous_cpu_limit == '400000 100000'
            limits = {'cpu_milli':500, 'memory_bytes':96 * 1024**2, 'pids':8}
            batch = {'config':{'agent_resources':{'limited':limits}}, 'workflows':[{'id':'limits','nodes':[
                {'id':'test', 'agent':'limited', 'operation':{'type':'sleep','milliseconds':400}},
            ]}]}
            def run_limits():
                with send('/workflows/run', batch) as response:
                    return json.load(response)['workflows'][0]['successful']
            with ThreadPoolExecutor() as pool:
                result = pool.submit(run_limits)
                stop = time.monotonic() + 2
                while True:
                    if any(path.is_dir() and path != resident for path in parent.iterdir()):
                        break
                    assert time.monotonic() < stop, 'missing nested cgroup'
                    time.sleep(.01)
                assert (parent / 'memory.max').read_text().strip() == str(limits['memory_bytes'])
                assert (parent / 'cpu.max').read_text().strip() == '50000 100000'
                assert (parent / 'pids.max').read_text().strip() == str(limits['pids'])
                assert result.result()
            assert (parent / 'cpu.max').read_text().strip() == previous_cpu_limit
            with send('/api/aios/agents/limited/terminate', {}) as response:
                assert json.load(response)['cleanup']['resident_worker_reclaimed']
            assert not any(path.is_dir() for path in root.iterdir())

        with send('/api/jobs', {'preset':'dynamic','workers':2}) as response:
            assert response.status == 202
            job_id = json.load(response)['id']
        stop = time.monotonic() + 5
        while True:
            with send('/api/jobs/' + job_id) as response:
                detail = json.load(response)
            if detail['status'] != 'running':
                break
            assert time.monotonic() < stop, detail
            time.sleep(0.03)
        assert detail['status'] == 'completed_with_failures', detail
        assert detail['states']['extra'] == 'succeeded' and detail['states']['report'] == 'succeeded', detail
        assert detail['states']['probe'] == 'failed' and detail['states']['probe_report'] == 'blocked', detail
        with send('/api/jobs/' + job_id + '/retention', {'pinned':True}) as response:
            assert json.load(response) == {'id': job_id, 'pinned': True}
        with send('/api/audit?limit=1') as response:
            audit = json.load(response)['audit'][0]
            assert (audit['job'], audit['action'], audit['decision']) == (job_id, 'job.retention', 'pinned')
        for path, payload, code, message in (
            ('/api/jobs/' + job_id + '/download', None, 409, '该任务未生成已验证的交付产物'),
            ('/api/jobs/unknown/download', None, 404, '交付压缩包不存在'),
            ('/api/jobs/unknown/retention', {'pinned':True}, 404, '运行不存在'),
        ):
            try:
                send(path, payload)
            except HTTPError as error:
                with error:
                    assert error.code == code and json.load(error) == {'error': message}
            else:
                raise AssertionError(f'unexpected success for {path}')
        with send('/api/status') as response:
            status = json.load(response)
            assert status['machine']['host']['memory_total_bytes'] > 0
            assert any(job['id'] == job_id for job in status['jobs'])

        def mailbox(agent, operation, **value):
            with send(f'/core/ipc/{agent}/{operation}', value) as response:
                return json.load(response)

        sender = mailbox('sender', 'issue-token')['token']
        recipient = mailbox('recipient', 'issue-token')['token']
        ctx = mailbox('sender', 'put-context', token=sender, value={'message':'value'})['ctx_id']
        job = mailbox('sender', 'send', token=sender, message={'request_id':'first','recipient':'recipient',
                      'payload':{},'context_refs':[ctx]})
        assert mailbox('recipient', 'receive', token=recipient)['messages'][0]['id'] == job['id']
        assert mailbox('recipient', 'ack', token=recipient, id=job['id'])['acked']
        query_context = {'agent_name':'recipient','query_type':'tool','query_data':{'tool_calls':[
            {'name':'context.read','parameters':{'id':ctx,'token':recipient}},
        ]}}
        with send('/query', query_context) as response:
            assert 'value' in json.load(response)['response']['response_message']['slice']
        query_context['query_data']['tool_calls'][0]['parameters'].pop('token')
        with send('/query', query_context) as response:
            assert json.load(response)['response']['status_code'] == 403
        with send('/api/aios/agents/sender/terminate', {}) as response:
            assert json.load(response)['state'] == 'terminated'
        assert 'value' in mailbox('recipient', 'read-context', token=recipient, ctx_id=ctx)['slice']
        assert mailbox('recipient', 'release-contexts', token=recipient)['reclaimed'] == 1

        def query(prompt, agent):
            return {'agent_name':agent,'query_type':'llm','query_data':{'model':'mock-aios-core',
                'per_token_delay':0.01, 'messages':[{'role':'user','content':prompt}]}}

        payload = query(' '.join(['long'] * 30), 'long')
        with send('/query/stream', payload) as response, ThreadPoolExecutor() as pool:
            line = response.readline()
            assert line == b'event: delta\n', line

            def short_task():
                with send('/query', query('short', 'short')) as result:
                    return json.load(result)

            short = pool.submit(short_task)
            stream = response.read().decode().split('\n\n')
            complete = next(json.loads(frame.split('\ndata: ', 1)[1]) for frame in stream
                            if frame.startswith('event: complete\n'))
            short = short.result()
            assert complete['response']['response_message'].endswith(payload['query_data']['messages'][0]['content'])
            assert complete['metrics']['slices'] > 2
            assert short['metrics']['end_times'][-1] < complete['metrics']['end_times'][-1]
        with send('/query', query('quota exceeded', 'short')) as response:
            rejected = json.load(response)['response']
            assert rejected['status_code'] == 429 and rejected['error_code'] == 'agent_model_budget'

        def workflow(name, prompt):
            payload = query(prompt, name)
            node = {'id': 'generate', 'agent': name, 'operation': {'type': 'syscall',
                    'query_type': 'llm', 'query_data': payload['query_data']}}
            with send('/workflows/run', {'workflows': [{'id': name, 'nodes': [node]}]}) as response:
                return json.load(response)['workflows'][0]

        with ThreadPoolExecutor() as pool:
            long_workflow = pool.submit(workflow, 'rr-long-workflow', ' '.join(['word'] * 30))
            deadline = time.monotonic() + 3
            while True:
                with send('/core/status') as response:
                    if json.load(response)['active_syscalls']['llm'] == 1:
                        break
                assert time.monotonic() < deadline
                time.sleep(.01)
            assert workflow('rr-short-workflow', 'short')['successful'] and not long_workflow.done()
            assert long_workflow.result()['successful']
        with send('/core/syscalls') as response:
            history = json.load(response)['syscalls']
        record = next(row for row in history if row['agent_name'] == 'rr-long-workflow' and row['status'] == 'done')
        assert record['slices'] > 1, record
        suspended = [row for row in history if row['syscall_id'] == record['syscall_id'] and row['status'] == 'suspended']
        assert len(suspended) == record['slices'] - 1

        with send('/api/chat/turns', {'request_id': 'stream', 'conversation_id': 'rr-chat',
                  'prompt': 'hello from chat', 'mode': 'llm', 'deterministic_stub': True,
                  'stream': True}) as response:
            stream = response.read().decode()
        assert 'event: delta' in stream and '"slice":1' in stream and 'event: complete' in stream, stream
    finally:
        server.terminate()
        server.wait(5)
print('Worker crash recovery and interleaved LLM time slices passed')

rpc = [
    {'method':'ping'},
    {'jsonrpc':'2.0','id':1,'method':'initialize','params':{'protocolVersion':'2025-11-25'}},
    {'jsonrpc':'2.0','method':'notifications/initialized'},
    {'jsonrpc':'2.0','id':2,'method':'tools/list'},
    {'jsonrpc':'2.0','id':3,'method':'tools/call','params':{'name':'math.calculate','arguments':{'expression':'(12+3)*2'}}},
    {'jsonrpc':'2.0','id':4,'method':'tools/call','params':{'name':'math.calculate','arguments':{'expression':3}}},
]
result = subprocess.run([ROOT / 'target/debug/rust-runtime', 'mcp'],
                        input=''.join(json.dumps(item)+'\n' for item in rpc), encoding='utf-8',
                        capture_output=True, check=True, timeout=10)
legacy, init, tools, output, rejected = map(json.loads, result.stdout.splitlines())
assert legacy['status'] == 'ok' and init['result']['protocolVersion'] == '2025-11-25'
assert any(tool['name'] == 'math.calculate' for tool in tools['result']['tools'])
assert json.loads(output['result']['content'][0]['text']) == {'result':30}
assert rejected['result']['isError']
print('MCP stdio handshake, discovery, invocation and argument validation passed')
