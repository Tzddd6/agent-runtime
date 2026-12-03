"""Exercise the connector's DNS, refusal, TLS and timeout paths without a supplier."""

from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import socket
import ssl
import subprocess
from tempfile import TemporaryDirectory
from threading import Event, Thread

from runtime_support import rpc, rust_server


@contextmanager
def proxy(handle):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_CONNECT(self):
            assert self.path == 'api.deepseek.com:443'
            handle(self)

    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
        worker = Thread(target=server.serve_forever)
        worker.start()
        try:
            yield f'http://127.0.0.1:{server.server_port}'
        finally:
            server.shutdown()
            worker.join()


def verify(proxy_url, expected, *, complete=True):
    excluded = {'http_proxy', 'https_proxy', 'all_proxy', 'no_proxy',
                'ssl_cert_file', 'ssl_cert_dir', 'deepseek_api_key'}
    env = {name: value for name, value in os.environ.items() if name.lower() not in excluded}
    env.update(AIOS_MODEL_NAME='deepseek-flash', AIOS_MODEL_BASE_URL='https://api.deepseek.com/v1',
               AIOS_MODEL_API_KEY='transport-fixture', HTTPS_PROXY=proxy_url)
    with TemporaryDirectory() as directory, rust_server(directory, env) as address:
        catalog = rpc(address, '/api/model-profiles/test', {}, timeout=10)
        assert catalog['code'] == expected, catalog
        assert 'transport-fixture' not in str(catalog)
        if complete:
            response = rpc(address, '/query', {
                'agent_name': 'transport', 'query_type': 'llm', 'query_data': {
                    'model': 'deepseek-flash', 'messages': [{'role': 'user', 'content': 'fixture'}],
                    'max_new_tokens': 16,
                },
            })['response']
            assert response['status_code'] == 503 and response['error_code'] == expected, response
            assert 'transport-fixture' not in str(response)


def main():
    # Some hosts synthesize an address even for .invalid. An overlong DNS label
    # is rejected by the system resolver without involving an external proxy.
    verify(f'http://{"r" * 64}.invalid:443', 'dns')
    with socket.socket() as port:
        port.bind(('127.0.0.1', 0))
        verify(f'http://127.0.0.1:{port.getsockname()[1]}', 'refused')
    with TemporaryDirectory() as directory:
        cert = Path(directory) / 'cert.pem'
        key = Path(directory) / 'key.pem'
        subprocess.run(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
                        '-subj', '/CN=api.deepseek.com', '-addext', 'subjectAltName=DNS:api.deepseek.com',
                        '-keyout', key, '-out', cert], capture_output=True, check=True)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert, key)

        def untrusted_certificate(handler):
            handler.send_response(200)
            handler.end_headers()
            try:
                with context.wrap_socket(handler.connection, server_side=True):
                    pass
            except ssl.SSLError:
                pass

        with proxy(untrusted_certificate) as endpoint:
            verify(endpoint, 'tls')

    def require_proxy_auth(handler):
        handler.send_response(407)
        handler.send_header('Proxy-Authenticate', 'Basic realm="fixture"')
        handler.end_headers()

    with proxy(require_proxy_auth) as endpoint:
        verify(endpoint, 'proxy_auth')

    release = Event()
    with proxy(lambda _handler: release.wait(10)) as endpoint:
        try:
            verify(endpoint, 'timeout', complete=False)
        finally:
            release.set()
    print('Provider connector classified DNS, refusal, untrusted TLS, proxy authentication and timeout')


if __name__ == '__main__':
    main()
