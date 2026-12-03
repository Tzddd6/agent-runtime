"""Exercise the model adapter against a local OpenAI-compatible HTTP server."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import subprocess
import threading
import signal
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
received = []
connections = []
continue_stream = threading.Event()


class Provider(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    disable_nagle_algorithm = True

    def log_message(self, *_args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        received.append((self.path, self.headers.get('Authorization'), body))
        connections.append(self.client_address)
        if body['model'] == 'drop-after-read':
            self.close_connection = True
            self.connection.shutdown(socket.SHUT_RDWR)
            return
        if body['model'] == 'multiline':
            content = ('\ufeff: heartbeat\r\rdata: {"choices":\rdata: [{"delta":{"content":"甲"},"finish_reason":"stop"}]}\r\rdata: [DONE]\r\r').encode()
        elif body['model'] == 'tool-fragments':
            events = [
                {'choices': [{'delta': {'tool_calls': [{'index': 0, 'id': 'call_1', 'function': {'name': 'text.', 'arguments': '{"'}}]}}]},
                {'choices': [{'delta': {'tool_calls': [{'index': 0, 'function': {'name': 'stats', 'arguments': 'text":"x"}'}}]}, 'finish_reason': 'tool_calls'}]},
            ]
            content = ''.join('data: ' + json.dumps(item) + '\n\n' for item in events).encode() + b'data: [DONE]\n\n'
        elif body['model'] == 'incomplete-tool':
            content = b'data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call"}]},"finish_reason":"tool_calls"}]}\n\ndata: [DONE]\n\n'
        elif body['model'] == 'incomplete':
            content = b'data: {"choices":[{"delta":{"content":"partial"}}]}\n\n'
        elif body['stream']:
            events = [
                {'choices': [{'delta': {'content': '你好'}, 'finish_reason': None}]},
                {'choices': [{'delta': {'content': '世界'}, 'finish_reason': 'stop'}]},
                {'choices': [], 'usage': {'total_tokens': 7}},
            ]
            content = ''.join('data: ' + json.dumps(item) + '\n\n' for item in events).encode() + b'data: [DONE]\n\n'
        else:
            content = json.dumps({'choices': [{'message': {'content': '模型结果'}, 'finish_reason': 'stop'}],
                                  'usage': {'total_tokens': 3}}).encode()
        self.send_response(200)
        self.send_header('Content-Length', str(len(content)))
        if body['model'] == 'multiline':
            self.send_header('Content-Type', 'text/event-stream; charset=utf-8')
        self.end_headers()
        if body['model'] == 'slow-stream':
            first, rest = content.split(b'\n\n', 1)
            self.wfile.write(first + b'\n\n')
            self.wfile.flush()
            assert continue_stream.wait(5)
            try:
                self.wfile.write(rest)
            except BrokenPipeError:
                pass
        else:
            self.wfile.write(content)


server = ThreadingHTTPServer(('127.0.0.1', 0), Provider)
thread = threading.Thread(target=server.serve_forever, daemon=True)
thread.start()
environment = dict(os.environ, AIOS_MODEL_BASE_URL=f'http://127.0.0.1:{server.server_port}/v1',
                   AIOS_MODEL_API_KEY='local-fixture-key', AIOS_MODEL_NAME='local-model')
try:
    with subprocess.Popen([ROOT / 'target/release/rust-runtime', 'serve', '0'],
                          stderr=subprocess.PIPE, text=True, env=environment) as runtime:
        try:
            address = runtime.stderr.readline().strip().split()[-1]
            def ask(model, stream):
                payload = {'agent_name': 'test', 'query_type': 'llm', 'query_data': {
                    'model': model, 'stream': stream, 'messages': [{'role': 'user', 'content': 'hello'}]}}
                request = Request(address + '/query', data=json.dumps(payload).encode(), headers={'Content-Type': 'application/json'})
                with urlopen(request, timeout=10) as response:
                    return json.load(response)['response']
            assert ask('local-model', False)['response_message'] == '模型结果'
            streamed = ask('local-model', True)
            assert streamed['response_message'] == '你好世界' and streamed['usage']['total_tokens'] == 7
            assert connections[0] == connections[1], connections
            assert ask('incomplete', True)['status_code'] == 502
            assert ask('incomplete-tool', True)['status_code'] == 502
            assert ask('multiline', False)['response_message'] == '甲'
            tool_result = ask('tool-fragments', True)
            assert tool_result['tool_calls'][0]['function'] == {'name': 'text.stats', 'arguments': '{"text":"x"}'}
            payload = {'agent_name': 'test', 'query_type': 'llm', 'query_data': {
                'model': 'slow-stream', 'messages': [{'role': 'user', 'content': 'hello'}]}}
            request = Request(address + '/query/stream', data=json.dumps(payload).encode(), headers={'Content-Type': 'application/json'})
            with urlopen(request, timeout=10) as response:
                assert response.readline() == b'event: delta\n'
                first = json.loads(response.readline()[6:])
                assert first['delta'] == '你好'
                with urlopen(address + '/core/status', timeout=2) as status_response:
                    assert json.load(status_response)['active']
                assert ask('local-model', False)['response_message'] == '模型结果'
                continue_stream.set()
                rest = response.read().decode()
                assert 'event: complete' in rest and '世界' in rest
            assert len(received) == 8
            assert all(path == '/v1/chat/completions' and auth == 'Bearer local-fixture-key' for path, auth, _ in received)
            assert ask('drop-after-read', False)['status_code'] == 503
            assert len(received) == 9 and received[-1][2]['model'] == 'drop-after-read'
            def chat(request_id, prompt):
                body = {'conversation_id': 'chat_history', 'request_id': request_id, 'prompt': prompt,
                        'mode': 'llm', 'use_knowledge': False}
                req = Request(address + '/api/chat/turns', data=json.dumps(body).encode(), headers={'Content-Type': 'application/json'})
                with urlopen(req, timeout=10) as response:
                    return json.load(response)
            first_turn = chat('first', 'first question')
            assert first_turn['status'] == 'succeeded' and first_turn['states']['answer'] == 'succeeded'
            assert first_turn['agent_telemetry']['chat-chat_history']['model_calls_used'] == 1
            assert first_turn['global_model_budget']['calls']['used'] >= 1
            assert chat('second', 'follow up')['status'] == 'succeeded'
            history = received[-1][2]['messages']
            assert history == [{'role': 'user', 'content': 'first question'},
                               {'role': 'assistant', 'content': '模型结果'},
                               {'role': 'user', 'content': 'follow up'}]
            with urlopen(address + '/api/chat/conversations/chat_history', timeout=10) as response:
                assert len(json.load(response)['turns']) == 2

            continue_stream.clear()
            with urlopen(address + '/core/status', timeout=2) as response:
                model = json.load(response)['model_service']
            assert model['pid'] != runtime.pid and model['transport'] == 'private_pipes'
            with urlopen(request, timeout=10) as response:
                assert response.readline() == b'event: delta\n'
                assert json.loads(response.readline()[6:])['delta'] == '你好'
                os.kill(model['pid'], signal.SIGKILL)
                failed = response.read().decode()
                assert 'event: failed' in failed and '"status_code":503' in failed, failed
            continue_stream.set()
            assert chat('first', 'first question') == first_turn
            assert len(received) == 12, received
            with urlopen(address + '/api/chat/status', timeout=5) as response:
                status = json.load(response)
                assert status['model_service_available'] and status['model_configured']
                assert status['model_profile']['model_service_generation'] == 2
            assert ask('local-model', False)['response_message'] == '模型结果'
            assert len(received) == 13 and received[-1][1] == 'Bearer local-fixture-key'
        finally:
            runtime.terminate()
            runtime.wait(timeout=5)
finally:
    server.shutdown()
    server.server_close()
    thread.join()
print('Model adapter non-streaming, SSE and incomplete response checks passed')
