"""Exercise the HTTP contracts through each backend's normal server entry points."""

from contextlib import contextmanager
from http.client import HTTPConnection
import json
from pathlib import Path
import socket
from tempfile import TemporaryDirectory
from threading import Event, Thread
import unittest
from unittest.mock import patch

from runtime.launch import AIOSKernelRuntime, create_http_server
from runtime.web import NativeConsole, create_server


class Phase5WebContractTest(unittest.TestCase):
    @contextmanager
    def running(self, server):
        with server:
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                yield server.server_port
            finally:
                server.shutdown()
                thread.join(5)
                self.assertFalse(thread.is_alive(), 'server is still running after shutdown')
        with self.assertRaises(OSError):
            socket.create_connection(('127.0.0.1', server.server_port), timeout=1)

    @contextmanager
    def console(self):
        with TemporaryDirectory() as root:
            with AIOSKernelRuntime(storage_root=str(Path(root) / 'storage'), log_mode='silent') as kernel:
                console = NativeConsole(kernel, Path(root) / 'jobs')
                try:
                    with self.running(create_server(console, 0)) as port:
                        yield console, port
                finally:
                    console.close()

    def exchange(self, port, method, path, body=None, headers=None):
        connection = HTTPConnection('127.0.0.1', port, timeout=5)
        try:
            connection.request(method, path, body=body, headers=headers or {})
            response = connection.getresponse()
            return response.status, dict(response.headers), response.read()
        finally:
            connection.close()

    def test_html_assets_status_and_loopback_validation(self):
        with self.console() as (console, port):
            status, headers, html = self.exchange(port, 'GET', '/')
            self.assertEqual(status, 200)
            self.assertIn('text/html', next(value for name, value in headers.items() if name.lower() == 'content-type'))
            for asset in (b'/static/native-chat.js', b'/static/vendor/katex/katex.min.js', b'/static/markdown.js'):
                self.assertIn(asset, html)
            for route in ('/console', '/console/'):
                code, _, body = self.exchange(port, 'GET', route)
                self.assertEqual(code, 200)
                self.assertIn(b'/static/native-console.js', body)
            self.assertEqual(self.exchange(port, 'GET', '/absent')[0], 404)
            self.assertEqual(self.exchange(port, 'GET', '/static/vendor/katex/katex.min.css')[0], 200)
            code, headers, status_json = self.exchange(port, 'GET', '/api/status')
            self.assertEqual(code, 200)
            security = {name.lower(): value for name, value in headers.items()}
            self.assertEqual(security.get('cache-control'), 'no-store')
            self.assertEqual(security.get('x-content-type-options'), 'nosniff')
            self.assertEqual(json.loads(status_json)['csrf'], console.csrf)
            self.assertEqual(self.exchange(port, 'GET', '/api/status', headers={'Host': 'example.invalid'})[0], 403)
            for invalid in ({}, {'X-AgentRT-CSRF': 'wrong'}, {
                'X-AgentRT-CSRF': console.csrf,
                'Origin': 'http://example.invalid',
            }):
                self.assertEqual(self.exchange(port, 'POST', '/api/jobs', b'{}', invalid)[0], 403)
            auth = {'X-AgentRT-CSRF': console.csrf}
            for invalid in (b'!', b'[]'):
                self.assertEqual(self.exchange(port, 'POST', '/api/jobs', invalid, auth)[0], 400)
            self.assertEqual(self.exchange(port, 'POST', '/absent', b'{}', auth)[0], 404)
            self.assertEqual(self.exchange(
                port, 'POST', '/api/jobs', b'{}', {**auth, 'Content-Length': str(1024 * 1024 + 1)}
            )[0], 400)

    def test_stream_preserves_callbacks_and_exactly_one_terminal_event(self):
        def success(payload, observer):
            self.assertEqual(payload, {'prompt': '合成内容'})
            observer({'text': '两次'})
            observer({'text': '可见'})
            return {'done': True}

        def failure(_payload, observer):
            observer({'text': 'partial'})
            raise RuntimeError('synthetic callback failure')

        with self.console() as (console, port):
            headers = {
                'X-AgentRT-CSRF': console.csrf,
                'Origin': f'http://127.0.0.1:{port}',
            }
            payload = json.dumps({'prompt': '合成内容', 'stream': True}).encode()
            cases = (
                (success, ['delta', 'delta', 'complete']),
                (failure, ['delta', 'failed']),
            )
            for callback, expected in cases:
                with self.subTest(expected=expected):
                    with patch.object(console.conversations, 'submit', side_effect=callback) as submit:
                        code, response_headers, response = self.exchange(
                            port, 'POST', '/api/chat/turns', payload, headers
                        )
                    self.assertEqual(code, 200)
                    content_type = {key.lower(): value for key, value in response_headers.items()}
                    self.assertTrue(content_type['content-type'].startswith('text/event-stream'))
                    observed = [
                        line.removeprefix('event: ') for line in response.decode().splitlines()
                        if line.startswith('event: ')
                    ]
                    self.assertEqual(observed, expected)
                    self.assertEqual(submit.call_count, 1)
                    self.assertNotIn(b'synthetic callback failure', response)

    def test_disconnected_stream_finishes_once(self):
        disconnected = Event()
        finished = Event()

        def complete(_payload, observer):
            observer({'text': 'first'})
            if disconnected.wait(5):
                observer({'text': 'last'})
                finished.set()
            return {'done': True}

        with self.console() as (console, port):
            with patch.object(console.conversations, 'submit', side_effect=complete) as submit:
                connection = HTTPConnection('127.0.0.1', port, timeout=5)
                try:
                    connection.request('POST', '/api/chat/turns', body=b'{"stream":true}',
                                       headers={'X-AgentRT-CSRF': console.csrf})
                    with connection.getresponse() as response:
                        self.assertEqual(response.status, 200)
                        self.assertEqual(response.readline(), b'event: delta\n')
                finally:
                    connection.close()
                    disconnected.set()
                self.assertTrue(finished.wait(5), 'observer interrupted the accepted operation')
                self.assertEqual(submit.call_count, 1)

    def test_in_tree_symlink_refused_for_download(self):
        with self.console() as (console, port):
            identity = 'phase5fixture'
            artifact = console.root / 'fixture.zip'
            link = console.root / f'{identity}_delivery.zip'
            artifact.write_bytes(b'synthetic file, not an archive')
            try:
                link.symlink_to(artifact)
            except (NotImplementedError, OSError):
                self.skipTest('creating symlinks is not allowed in this environment')
            with console.lock:
                console.jobs[identity] = {
                    'id': identity,
                    'preset': 'engineering',
                    'policy': 'native_drf',
                    'status': 'succeeded',
                    'engineering': {
                        'accepted': True,
                        'artifact': {'zip_sha256': 'nonempty'},
                        'source_sha256': 'nonempty',
                    },
                }
            self.assertEqual(self.exchange(port, 'GET', f'/api/jobs/{identity}/download')[0], 404)

    def test_legacy_rpc_status_and_syscall_aliases_return_json(self):
        with TemporaryDirectory() as root:
            with AIOSKernelRuntime(storage_root=root, log_mode='silent') as kernel:
                with self.running(create_http_server(kernel, port=0)) as port:
                    for route in ('/', '/status', '/core/status'):
                        code, _, body = self.exchange(port, 'GET', route)
                        self.assertEqual(code, 200)
                        self.assertEqual(json.loads(body)['kernel'], 'AIOS')
                    for route in ('/core/syscalls', '/syscalls'):
                        code, _, body = self.exchange(port, 'GET', route)
                        self.assertEqual(code, 200)
                        self.assertIsInstance(json.loads(body)['syscalls'], list)
                    query = json.dumps({
                        'agent_name': 'phase5-test',
                        'query_type': 'storage',
                        'query_data': {'operation_type': 'list', 'params': {}},
                    }).encode()
                    code, _, body = self.exchange(port, 'POST', '/query', query)
                    self.assertEqual(code, 200)
                    self.assertIsInstance(json.loads(body)['response'], dict)
