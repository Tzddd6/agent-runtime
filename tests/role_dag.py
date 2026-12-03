"""Exercise role joins, dynamic repairs and provider failures with a loopback model."""
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import tempfile
from threading import Barrier, BrokenBarrierError, Lock, Thread
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parents[1]
PROJECTS = json.loads((ROOT / 'assets/engineering-projects.json').read_text())
FIXES = json.loads((ROOT / 'assets/engineering-reference.json').read_text())
SECRET = 'provider-body-must-not-reach-the-console'
BARRIERS = {scenario: Barrier(2) for scenario in ('join', 'auth-failure')}
CALLS = Counter()
LOCK = Lock()
DIAGNOSTICS = {
    'bad-request': (400, 'request'),
    'unauthorized': (401, 'auth'),
    'balance': (402, 'balance'),
    'forbidden': (403, 'forbidden'),
    'missing-route': (404, 'request'),
    'missing-model': (404, 'model'),
    'proxy-auth': (407, 'proxy_auth'),
    'rate-limit': (429, 'rate_limit'),
    'unavailable': (503, 'upstream'),
    'invalid-json': (500, None),
    'truncated-output': (502, None),
}


def tool_call(id_, name, arguments):
    return {'id': id_, 'type': 'function', 'function': {'name': name, 'arguments': json.dumps(arguments)}}


class Provider(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def reply(self, status, body, stream=False):
        self.send_response(status)
        self.send_header('Content-Type', 'text/event-stream' if stream else 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        messages = request['messages']
        prompt = messages[-1]['content']
        if request.get('tools'):
            scenario = next(message['content'] for message in reversed(messages) if message['role'] == 'user')
            if scenario in ('auto-readonly', 'auto-ordered') and messages[-1]['role'] == 'user':
                calls = [tool_call('first', 'text_stats', {'text': 'a' * 10_000}),
                         tool_call('second', 'text_stats', {'text': 'b' * 10_000})] if scenario == 'auto-readonly' else [
                             tool_call('write', 'file_write', {'path': 'notes.txt', 'content': 'ordered data'}),
                             tool_call('read', 'file_read', {'path': 'notes.txt'})]
                self.reply(200, json.dumps({'choices': [{'finish_reason': 'tool_calls',
                    'message': {'content': None, 'tool_calls': calls}}]}).encode())
                return
            if scenario in ('auto-readonly', 'auto-ordered'):
                ids = [message['tool_call_id'] for message in messages[-2:]]
                assert ids == (['first', 'second'] if scenario == 'auto-readonly' else ['write', 'read'])
                assert all(json.loads(message['content'])['ok'] for message in messages[-2:])
                if scenario == 'auto-ordered':
                    assert 'ordered data' in prompt
                self.reply(200, json.dumps({'choices': [{'finish_reason': 'stop',
                    'message': {'content': 'tools done'}}]}).encode())
                return
        role = next((role for role in ('analysis', 'testing') if prompt.startswith(f'请从{role}')), None)
        if role or prompt.startswith('结合上游分析'):
            scenario = messages[-2]['content']
            with LOCK:
                CALLS[scenario, role or 'answer'] += 1
            if role and scenario in BARRIERS:
                try:
                    BARRIERS[scenario].wait(4)
                except BrokenBarrierError:
                    self.reply(503, b'{}')
                    return
            if role == 'analysis' and scenario == 'auth-failure':
                self.reply(401, json.dumps({'error': {'message': SECRET}}).encode())
                return
            if role:
                output = f'fixture-{role}'
            else:
                assert 'fixture-analysis' in prompt and 'fixture-testing' in prompt, prompt
                output = 'joined answer'
        elif prompt.startswith(('根据需求与基线', '上一轮验证失败')):
            second_round = prompt.startswith('上一轮')
            attempt = 'patch_round_2' if second_round else 'patch'
            scenario = json.loads(prompt.split('：', 1)[1])['user_request']
            with LOCK:
                CALLS[scenario, attempt] += 1
            if scenario == 'engineering-auth':
                self.reply(401, json.dumps({'error': {'message': SECRET}}).encode())
                return
            if second_round:
                assert 'verification_feedback' in prompt and 'heldout' not in prompt, prompt
            source = FIXES['pricing']['source'] if second_round else PROJECTS['pricing']['source']
            output = json.dumps({'source': source})
        elif prompt in DIAGNOSTICS:
            status, code = DIAGNOSTICS[prompt]
            if prompt == 'invalid-json':
                self.reply(200, SECRET.encode())
            elif prompt == 'truncated-output':
                self.reply(200, json.dumps({'choices': [{
                    'message': {'content': SECRET}, 'finish_reason': 'length',
                }], 'usage': {'prompt_tokens': 20, 'completion_tokens': 1}}).encode())
            else:
                self.reply(status, json.dumps({'error': {
                    'code': 'model_not_found' if code == 'model' else 'fixture',
                    'message': SECRET,
                }}).encode())
            return
        else:
            self.reply(400, b'{}')
            return
        usage = {'prompt_tokens': 20, 'completion_tokens': 10}
        if request['stream']:
            frame = {'choices': [{'delta': {'content': output}, 'finish_reason': 'stop'}], 'usage': usage}
            self.reply(200, ('data: ' + json.dumps(frame) + '\n\ndata: [DONE]\n\n').encode(), True)
        else:
            self.reply(200, json.dumps({
                'choices': [{'message': {'content': output}, 'finish_reason': 'stop'}], 'usage': usage,
            }).encode())


def request(address, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    return urlopen(Request(address + path, data=data, headers={'Content-Type': 'application/json'}), timeout=20)


def load(address, path, body=None):
    with request(address, path, body) as response:
        return json.load(response)


def turn(scenario, mode, **options):
    return {'conversation_id': 'role_dag', 'request_id': scenario, 'prompt': scenario,
            'mode': mode, 'use_memory': False, 'use_knowledge': False, **options}


def event_position(events, task, state):
    return next(i for i, event in enumerate(events) if (event.get('task_id'), event.get('state')) == (task, state))


def stream_turn(address, body):
    with request(address, '/api/chat/turns', {**body, 'stream': True}) as response:
        frames = response.read().decode().strip().split('\n\n')
    return [(frame.splitlines()[0][7:], json.loads(frame.splitlines()[1][6:])) for frame in frames]


with ThreadingHTTPServer(('127.0.0.1', 0), Provider) as provider, tempfile.TemporaryDirectory() as state:
    thread = Thread(target=provider.serve_forever, daemon=True)
    thread.start()
    env = dict(os.environ, AIOS_MODEL_BASE_URL=f'http://127.0.0.1:{provider.server_port}/v1',
               AIOS_MODEL_NAME='local-model', AIOS_MODEL_API_KEY='fixture-key')
    try:
        binary = Path(os.environ.get('RUST_RUNTIME_BIN', ROOT / 'target/release/rust-runtime'))
        with subprocess.Popen([binary, 'serve', '0', '--state', state],
                              env=env, stderr=subprocess.PIPE, text=True) as runtime:
            try:
                address = runtime.stderr.readline().strip().split()[-1]
                success = stream_turn(address, turn('join', 'team'))
                assert success[-1][0] == 'complete', success[-1]
                result = success[-1][1]
                assert result['answer'] == 'joined answer'
                assert result['model_budget']['calls'] == 3 and result['model_budget']['output_tokens'] == 4096
                assert result['model_budget']['actual_output_tokens'] == 30
                assert result['states'] == {id_: 'succeeded' for id_ in ('analysis', 'testing', 'answer')}
                assert len(result['context_refs']) == 3
                events = [value for _, value in success[:-1]]
                roots = ('analysis', 'testing')
                assert max(event_position(events, root, 'running') for root in roots) < min(
                    event_position(events, root, 'succeeded') for root in roots)
                assert max(event_position(events, root, 'succeeded') for root in roots) < event_position(
                    events, 'answer', 'running')
                assert [event['delta'] for event in events if 'delta' in event] == ['joined answer']

                failure = stream_turn(address, turn('auth-failure', 'team'))
                assert failure[-1][0] == 'complete'
                result = failure[-1][1]
                assert result['status'] == 'failed'
                assert result['states'] == {'analysis': 'failed', 'testing': 'succeeded', 'answer': 'isolated_skipped'}
                assert result['model_budget']['calls'] == 2
                assert result['model_error_code'] == 'auth' and SECRET not in json.dumps(result)
                assert any(event.get('state') == 'isolated_skipped' for _, event in failure[:-1])
                detail = load(address, '/api/jobs/' + result['job_id'])
                assert detail['states'] == result['states'], detail
                assert result['graph'][-1]['state'] == 'isolated_skipped'
                assert CALLS['auth-failure', 'analysis'] == CALLS['auth-failure', 'testing'] == 1
                assert CALLS['auth-failure', 'answer'] == 0
                assert stream_turn(address, turn('auth-failure', 'team')) == [('complete', result)]
                invalid = stream_turn(address, turn('invalid-mode', 'invalid'))
                assert len(invalid) == 1 and invalid[0][0] == 'failed' and invalid[0][1].get('error')

                limited = load(address, '/api/chat/turns', turn('limited', 'team', model_budget={'calls': 1}))
                assert limited['status'] == 'failed' and limited['states']['answer'] == 'isolated_skipped'
                assert limited['model_budget']['calls'] == 1
                assert sum(CALLS['limited', role] for role in roots) == 1
                assert CALLS['limited', 'answer'] == 0

                repaired = load(address, '/api/chat/turns', turn('repair', 'engineering', simulate_audit_failure=True))
                assert repaired['status'] == 'completed_with_failures', repaired
                graph = {node['id']: node for node in repaired['graph']}
                assert graph['baseline']['depends_on'] == ['inspect'] == graph['static_audit']['depends_on']
                assert set(graph['review']['depends_on']) == {'verify', 'verify_round_2'}
                assert graph['static_audit']['state'] == 'failed'
                assert graph['answer']['state'] == 'succeeded'
                events = repaired['events']
                assert max(event_position(events, task, 'running') for task in ('baseline', 'static_audit')) < min(
                    event_position(events, 'baseline', 'succeeded'), event_position(events, 'static_audit', 'failed'))
                assert event_position(repaired['events'], 'verify_round_2', 'succeeded') < event_position(
                    repaired['events'], 'review', 'running')
                assert CALLS['repair', 'patch'] == CALLS['repair', 'patch_round_2'] == 1
                assert repaired['model_budget']['calls'] == 2
                workers = repaired['execution_evidence']['verification_workers']
                assert len(workers) == 2 and len({worker['id'] for worker in workers}) == 2
                assert {worker['operation'] for worker in repaired['worker_receipts']} == {'project.test', 'project.patch_check'}
                with request(address, repaired['download_url']) as response:
                    assert response.read(2) == b'PK'

                rejected = load(address, '/api/chat/turns', turn('no-repair', 'engineering', allow_repair_round_2=False))
                assert rejected['status'] == 'failed' and rejected['states']['review'] == 'failed'
                assert rejected['states']['answer'] == 'isolated_skipped' and 'patch_round_2' not in rejected['states']
                assert CALLS['no-repair', 'patch'] == 1 and CALLS['no-repair', 'patch_round_2'] == 0

                errored = load(address, '/api/chat/turns', turn('engineering-auth', 'engineering'))
                assert errored['status'] == 'failed' and errored['model_error_code'] == 'auth', errored
                assert errored['states']['patch'] == 'failed' and errored['states']['verify'] == 'isolated_skipped'
                assert errored['model_budget']['calls'] == CALLS['engineering-auth', 'patch'] == 1
                assert not errored.get('download_url') and SECRET not in json.dumps(errored)

                denied = load(address, '/api/chat/turns', turn('engineering-budget', 'engineering', model_budget={'calls': 0}))
                assert denied['status'] == 'failed' and denied['states']['patch'] == 'failed'
                assert denied['model_budget']['calls'] == CALLS['engineering-budget', 'patch'] == 0
                assert denied['answer'] == '本次任务的模型调用或输出额度已用完。'

                for prompt, expected in DIAGNOSTICS.items():
                    result = load(address, '/query', {'agent_name': 'diagnostics', 'query_type': 'llm',
                        'query_data': {'model': 'local-model', 'messages': [{'role': 'user', 'content': prompt}]}})
                    response = result['response']
                    assert (response['status_code'], response.get('error_code')) == expected, (prompt, result)
                    assert SECRET not in json.dumps(result)
                    if prompt == 'truncated-output':
                        assert response['usage'] == {'prompt_tokens': 20, 'completion_tokens': 1}

                for scenario in ('auto-readonly', 'auto-ordered'):
                    result = load(address, '/api/chat/turns', turn(scenario, 'auto', conversation_id=scenario))
                    assert result['status'] == 'succeeded' and result['answer'] == 'tools done', result
                history = load(address, '/core/syscalls')['syscalls']
                for conversation in ('auto-readonly', 'auto-ordered'):
                    tools = [row for row in history if row['target'] == 'tool' and row['agent_name'] == 'chat-' + conversation]
                    assert len(tools) == 2 and all(row['status'] == 'done' for row in tools), tools
                    if conversation == 'auto-readonly':
                        assert max(row['start_time'] for row in tools) < min(row['end_time'] for row in tools), tools
                    else:
                        assert tools[0]['end_time'] <= tools[1]['start_time'], tools
            finally:
                runtime.terminate()
                runtime.wait(timeout=5)
    finally:
        provider.shutdown()
        thread.join()
print('Parallel roles, dependency joins, isolated failures, dynamic repair and model diagnostics passed')
