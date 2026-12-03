"""Model profiles route omitted models by policy without forwarding keys across providers."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
import subprocess
from threading import Event, Thread

from smoke import BIN, read_http


@contextmanager
def runtime(environment):
    config = dict(os.environ)
    for name in ('AIOS_MODEL_NAME', 'AIOS_MODEL_API_KEY', 'AIOS_MODEL_BASE_URL', 'AIOS_MODEL_ROUTING', 'DEEPSEEK_API_KEY'):
        config.pop(name, None)
    config.update(environment)
    with subprocess.Popen([BIN, 'serve', '0'], env=config, stderr=subprocess.PIPE, text=True) as proc:
        try:
            line = proc.stderr.readline()
            address = re.search(r'http://127\.0\.0\.1:\d+', line)
            assert address, line
            yield address.group()
        finally:
            proc.terminate()
            proc.wait(timeout=5)


def post(address, path, data):
    return read_http(address + path, json.dumps(data).encode())


held, release = Event(), Event()


class Provider(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        model = request['model']
        prompt = request['messages'][-1]['content']
        assert self.headers['Authorization'] == 'Bearer ' + {
            'first': 'legacy-fixture-key', 'second': 'other-fixture-key!',
        }[model]
        if prompt == 'hold':
            assert model == 'first'
            held.set()
            assert release.wait(5)
        body = json.dumps({'choices': [{'message': {'content': model}, 'finish_reason': 'stop'}]}).encode()
        self.send_response(200)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)


with ThreadingHTTPServer(('127.0.0.1', 0), Provider) as provider:
    thread = Thread(target=provider.serve_forever, daemon=True)
    thread.start()
    base = f'http://127.0.0.1:{provider.server_port}/v1'
    environment = {'AIOS_MODEL_NAME': 'first', 'AIOS_MODEL_API_KEY': 'legacy-fixture-key', 'AIOS_MODEL_BASE_URL': base}
    try:
        for strategy in ('sequential', 'smart'):
            with runtime({**environment, 'AIOS_MODEL_ROUTING': strategy}) as address:
                post(address, '/api/model-profiles/save', {
                    'id': 'other', 'model': 'second', 'provider': 'vllm', 'key': 'other-fixture-key!',
                    'base_url': base, 'label': 'other model',
                })
                assert read_http(address + '/api/model-profiles')['routing_strategy'] == strategy

                def query(prompt='choose', **options):
                    return post(address, '/query', {'query_type': 'llm', 'agent_name': 'routing',
                        'query_data': {'messages': [{'role': 'user', 'content': prompt}], **options}})['response']

                if strategy == 'sequential':
                    assert [query()['response_message'] for _ in range(3)] == ['first', 'second', 'first']
                else:
                    with ThreadPoolExecutor() as pool:
                        first = pool.submit(query, 'hold')
                        try:
                            assert held.wait(5)
                            assert query()['response_message'] == 'second'
                        finally:
                            release.set()
                        assert first.result(timeout=5)['response_message'] == 'first'
                    assert query()['response_message'] == 'first'
                assert query(model='second')['response_message'] == 'second'
                assert query(model='not-configured')['status_code'] == 400
                assert 'mock-aios-core' in query(model='mock-aios-core')['response_message']

        with runtime({'DEEPSEEK_API_KEY': 'offline-credential-fixture'}) as address:
            profile = read_http(address + '/api/chat/status')
            assert profile['model_configured'] and profile['model'] == 'deepseek-flash'
            assert 'offline-credential-fixture' not in json.dumps(profile)
        with runtime({'DEEPSEEK_API_KEY': 'offline-credential-fixture',
                      'AIOS_MODEL_BASE_URL': 'https://api.openai.com/v1'}) as address:
            assert not read_http(address + '/api/chat/status')['model_configured']
    finally:
        provider.shutdown()
        thread.join()

print('Sequential and least-loaded routing, named model selection and DeepSeek credential alias passed')
