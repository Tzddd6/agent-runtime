"""Check provider replay and model-host recovery against a loopback fixture."""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import signal
import subprocess
from tempfile import TemporaryDirectory
from threading import Event, Thread
from urllib.error import HTTPError

from runtime_support import BIN, rpc


class Provider(BaseHTTPRequestHandler):
    calls = Counter()
    received = {prompt: Event() for prompt in ('crash', 'model-exit')}
    release = {prompt: Event() for prompt in received}

    def log_message(self, *_):
        pass

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        prompt = request['messages'][-1]['content']
        assert request['model'] == 'fixture-model'
        self.calls[prompt] += 1
        if prompt in self.received:
            self.received[prompt].set()
            assert self.release[prompt].wait(10)
        status = 503 if prompt == 'transient' and self.calls[prompt] == 1 else 200
        body = json.dumps({'choices': [{'message': {'content': 'fixture reply'},
                                        'finish_reason': 'stop'}]}).encode()
        try:
            self.send_response(status)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass


@contextmanager
def runtime(state, environment):
    config = dict(os.environ)
    for name in ('AIOS_MODEL_NAME', 'AIOS_MODEL_API_KEY', 'AIOS_MODEL_BASE_URL',
                 'AIOS_MODEL_ROUTING', 'DEEPSEEK_API_KEY'):
        config.pop(name, None)
    config.update(environment)
    with subprocess.Popen([BIN, 'serve', '0', '--state', state], env=config,
                          stderr=subprocess.PIPE, text=True) as server:
        try:
            line = server.stderr.readline()
            address = re.search(r'http://127\.0\.0\.1:\d+', line)
            assert address, line
            yield server, address.group()
        finally:
            if server.poll() is None:
                server.terminate()
            server.wait(timeout=5)


def plan(prompt):
    return {'workflows': [{'id': prompt, 'nodes': [{
        'id': 'model', 'retries': 1, 'operation': {
            'type': 'syscall', 'query_type': 'llm',
            'query_data': {'messages': [{'role': 'user', 'content': prompt}]},
        },
    }]}]}


def check_workflow_replay(state, provider_url):
    automatic = {'AIOS_MODEL_NAME': 'fixture-model', 'AIOS_MODEL_ROUTING': 'sequential',
                 'AIOS_MODEL_BASE_URL': provider_url}
    with runtime(state, automatic) as (server, address), ThreadPoolExecutor() as pool:
        reply = rpc(address, '/workflows/run', plan('transient'))
        node = reply['workflows'][0]['nodes'][0]
        assert node['state'] == 'failed' and node['attempts'] == 1, node
        assert Provider.calls['transient'] == 1
        pending = pool.submit(rpc, address, '/workflows/run', plan('crash'))
        try:
            assert Provider.received['crash'].wait(5)
            server.kill()
            server.wait(timeout=5)
            try:
                pending.result(timeout=5)
            except OSError:
                pass
            else:
                raise AssertionError('interrupted workflow unexpectedly returned a result')
        finally:
            Provider.release['crash'].set()

    with runtime(state, automatic) as (_, address):
        for _ in range(2):
            try:
                rpc(address, '/workflows/run', {**plan('crash'), 'resume': True})
            except HTTPError as cause:
                assert cause.code == 422 and 'needs reconciliation' in json.load(cause)['error']
            else:
                raise AssertionError('uncertain model request was resumed')
        snapshot = json.loads(subprocess.check_output(
            [BIN, 'workflow-checkpoint', 'show', state, 'crash'], text=True,
        ))
        assert snapshot['nodes'][0]['state'] == 'needs_reconciliation'
        assert snapshot['nodes'][0]['attempts'] == Provider.calls['crash'] == 1


def check_model_host_restart(state, provider_url):
    profile = {'id': 'fixture', 'provider': 'ollama', 'model': 'fixture-model',
               'label': 'Fixture', 'base_url': provider_url, 'key': 'local-fixture-key'}
    with runtime(state, {}) as (server, address), ThreadPoolExecutor() as pool:
        old_pid = rpc(address, '/core/status')['model_service']['pid']
        csrf = rpc(address, '/api/csrf')['csrf']
        assert rpc(address, '/api/model-profiles/save-and-select', profile)['configured']
        query = {'agent_name': 'model-recovery', 'query_type': 'llm', 'query_data': {
            'model': profile['model'], 'messages': [{'role': 'user', 'content': 'model-exit'}],
        }}
        pending = pool.submit(rpc, address, '/query', query)
        try:
            assert Provider.received['model-exit'].wait(5)
            os.kill(old_pid, signal.SIGKILL)
            assert pending.result(timeout=5)['response']['error_code'] == 'service_unavailable'
        finally:
            Provider.release['model-exit'].set()

        assert server.poll() is None
        assert rpc(address, '/api/csrf')['csrf'] == csrf
        assert rpc(address, '/core/status')['model_service']['pid'] is None
        result = rpc(address, '/api/chat/turns', {
            'conversation_id': 'local-operation', 'request_id': 'write',
            'mode': 'lsfs', 'prompt': 'write model-note.txt with "model is separate"',
        }, {'Origin': address, 'X-AgentRT-CSRF': csrf})
        assert result['status'] == 'succeeded', result
        assert rpc(address, '/core/status')['model_service']['pid'] is None

        listings = list(pool.map(lambda _: rpc(address, '/api/model-profiles'), range(6)))
        assert {listing['model_service_generation'] for listing in listings} == {2}
        assert all(not any(item['id'] == profile['id'] for item in listing['profiles'])
                   for listing in listings)
        status = rpc(address, '/api/chat/status')
        assert status['model_service_available'] and not status['model_configured']
        assert rpc(address, '/core/status')['model_service']['pid'] not in (None, old_pid)
        assert Provider.calls['model-exit'] == 1

        assert rpc(address, '/api/model-profiles/save-and-select', profile)['configured']
        query['query_data']['messages'][0]['content'] = 'after-recovery'
        assert rpc(address, '/query', query)['response']['response_message'] == 'fixture reply'
        assert Provider.calls['after-recovery'] == 1


if __name__ == '__main__':
    with ThreadingHTTPServer(('127.0.0.1', 0), Provider) as provider, TemporaryDirectory() as root:
        thread = Thread(target=provider.serve_forever, daemon=True)
        thread.start()
        url = f'http://127.0.0.1:{provider.server_port}/v1'
        try:
            check_workflow_replay(Path(root) / 'workflow', url)
            check_model_host_restart(Path(root) / 'host', url)
        finally:
            for event in Provider.release.values():
                event.set()
            provider.shutdown()
            thread.join()
    print('Provider calls are not replayed after failure or crash, and model-host recovery preserves local service')
