"""NN-only Step research. Never ship credentials with a trace or send credentials to a daemon."""
import contextlib
import hashlib
import http.client
import http.server
import json
import os
from pathlib import Path
import queue
import re
import secrets
import subprocess
import tempfile
import threading
import time


def pack(x):
    return json.dumps(x, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def digest(x):
    return hashlib.sha256(x.encode()).hexdigest()


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def ms(start):
    return round((time.monotonic_ns() - start) / 1e6, 3)


class Upstream:
    def __init__(self, fd, limit, spending_limit):
        with os.fdopen(fd) as fh:
            auth = json.load(fh)
        self.host = auth['host']
        self.key = auth['key']
        self.provider = auth.get('provider') or ('deepseek' if self.host == 'api.deepseek.com' else 'step')
        require(re.fullmatch(r'[a-z0-9.-]+', self.host) and len(self.key) > 8, 'config')
        self.limit = limit
        self.spending_limit = spending_limit
        self.count = 0
        self.lock = threading.Lock()
        self._initial_balance = None
        self.start = self.meter()
        self.observed = 0
        self.initial_counts = self.counts

    def request(self, body=None):
        # Fixed HTTPS routes. No proxy, redirect, logging or retry.
        c = http.client.HTTPSConnection(self.host, timeout=40 if body else 12)
        try:
            get_path = '/user/balance' if self.provider == 'deepseek' else '/desk/v2/open/cost'
            c.request('POST' if body else 'GET', '/v1/chat/completions' if body else get_path,
                      body=body, headers={'Authorization': 'Bearer '+self.key, 'Content-Type': 'application/json'})
            r = c.getresponse()
            return r.status, r.read(1 << 20)
        finally:
            c.close()

    def meter(self):
        status, body = self.request()
        require(status == 200, 'meter')
        payload = json.loads(body)
        if self.provider == 'deepseek':
            require(payload.get('is_available') is True, 'balance')
            cny = [x for x in payload.get('balance_infos', []) if x.get('currency') == 'CNY']
            require(bool(cny), 'balance')
            bal = float(cny[0]['total_balance'])
            if self._initial_balance is None:
                require(bal > self.spending_limit, 'balance')
                self._initial_balance = bal
            else:
                require(bal > 0.0, 'balance')
            self.counts = {'total_calls': self.count, 'total_tokens': 0, 'input_tokens': 0, 'output_tokens': 0}
            return round(max(0.0, self._initial_balance - bal), 6)
        b = payload['data']['usage_summary']
        require(b['cost_currency'] == 'CNY' and b['total'] - b['used'] > self.spending_limit, 'balance')
        self.counts = {k: b[k] for k in ('total_calls', 'total_tokens', 'input_tokens', 'output_tokens')}
        return float(b['used'])

    def checkpoint(self):
        self.observed = round(self.meter() - self.start, 6)
        require(0 <= self.observed < self.spending_limit, 'spending guard')
        return self.observed

    def call(self, data, record):
        with self.lock:
            require(self.count < self.limit and self.observed < self.spending_limit, 'quota')
            self.count += 1
            record['serial'] = self.count
        # One fixed reasoning setting for both groups, even when the SDK omits it.
        body = pack({**data, 'reasoning_effort': 'low'}).encode()
        start = time.monotonic_ns()
        status, raw = self.request(body)
        record.update(upstream_ms=ms(start), http=status)
        if status != 200:
            return status, b'{}'
        result = json.loads(raw)
        usage = result.get('usage') or {}
        choice = result['choices'][0]
        model = result.get('model', '')
        record.update(model_match=model == data['model'], response_hash=hashlib.sha256(raw).hexdigest(),
                      id_hash=digest(result.get('id') or ''), finish=choice['finish_reason'],
                      prompt=usage.get('prompt_tokens'), completion=usage.get('completion_tokens'),
                      cached=(usage.get('prompt_tokens_details') or {}).get('cached_tokens'),
                      reasoning=(usage.get('completion_tokens_details') or {}).get('reasoning_tokens'),
                      total=usage.get('total_tokens'), content_hash=digest(choice['message'].get('content') or ''))
        require(result.get('id') and model == data['model'], 'unexpected model')
        return status, raw


class Gate(http.server.ThreadingHTTPServer):
    daemon_threads = False
    allow_reuse_address = False

    def __init__(self, upstream):
        self.secret = secrets.token_hex(24)
        self.allowed = {}
        self.lock = threading.Lock()
        self.upstream = upstream
        super().__init__(('127.0.0.1', 0), Handler)

    def handle_error(self, request, client_address):
        pass  # never print provider errors, headers or bodies


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        record = None
        self.connection.settimeout(5)
        status, raw = 403, b'{}'
        try:
            g = self.server
            require(self.path == '/v1/chat/completions' and
                    secrets.compare_digest(self.headers.get('Authorization', ''), 'Bearer '+g.secret), 'auth')
            size = int(self.headers['Content-Length'])
            require(0 < size <= 20000, 'payload')
            data = json.loads(self.rfile.read(size))
            key = digest(pack(data['messages']))
            with g.lock:
                expected, record = g.allowed.pop(key)
            record['relay'] = True
            require(data == expected, 'mismatched request')
            status, raw = g.upstream.call(data, record)
        except Exception as error:
            if record is not None:
                record['failure'] = type(error).__name__
            status, raw = 502, b'{}'
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


class Runtime:
    def __init__(self, port, gate, model):
        self.port, self.gate, self.model = port, gate, model
        self.csrf = None
        self.csrf = self.rpc('/api/status')['csrf']
        self.rpc('/api/model-profiles/save', dict(id='research', label='research', provider='vllm',
                 model=model, key=gate.secret, base_url=f'http://127.0.0.1:{gate.server_port}/v1'))
        self.rpc('/api/model-profiles/select', {'id': 'research'})
        require(self.rpc('/api/model-profiles')['selected'] == 'research', 'profile')
        self.log = threading.local()

    def rpc(self, path, body=None):
        headers = {'Content-Type': 'application/json', 'Origin': f'http://127.0.0.1:{self.port}'}
        if self.csrf:
            headers['X-AgentRT-CSRF'] = self.csrf
        c = http.client.HTTPConnection('127.0.0.1', self.port, timeout=65)
        try:
            c.request('GET' if body is None else 'POST', path,
                      body=None if body is None else pack(body).encode(), headers=headers)
            r = c.getresponse()
            require(r.status == 200, path+' http '+str(r.status))
            return json.load(r)
        finally:
            c.close()

    def query(self, agent, kind, status=200, **data):
        start = time.monotonic_ns()
        body = dict(agent_name=agent, query_type=kind, query_data=data)
        result = self.rpc('/query', body)
        reply = result['response']
        row = dict(agent=agent, target=kind, id=result['syscall_id'], status=reply['status_code'],
                   wall=ms(start), wait=round(1000 * sum(result['metrics']['waiting_times']), 3),
                   finished=reply['finished'], request_bytes=len(pack(body).encode()))
        self.log.rows.append(row)
        require(row['status'] == status and row['finished'] == (status == 200), kind+' '+str(row['status']))
        return reply

    def llm(self, agent, messages, receipts, limit=768):
        require(0 < limit <= 1024 and len(pack(messages).encode()) <= 13000, 'size')
        prompt = digest(pack(messages))
        record = dict(prompt_hash=prompt, agent=agent, max_tokens=limit)
        receipts.append(record)
        with self.gate.lock:
            require(prompt not in self.gate.allowed, 'duplicate pending')
            self.gate.allowed[prompt] = (dict(model=self.model, messages=messages, temperature=0,
                                                max_tokens=limit), record)
        try:
            reply = self.query(agent, 'llm', model=self.model, temperature=0, messages=messages,
                               max_new_tokens=limit, timeout_ms=55000, stream=False)
        finally:
            with self.gate.lock:
                self.gate.allowed.pop(prompt, None)
        require(record.get('http') == 200 and record['model_match'] and reply['model'] == self.model
                and reply['finish_reason'] == record['finish'] == 'stop' and not reply.get('error')
                and digest(reply['response_message']) == record['content_hash'], 'live proof')
        for key in ('prompt', 'completion', 'total'):
            require(reply['usage'][key+'_tokens'] == record[key] > 0, 'usage')
        require(record['total'] == record['prompt'] + record['completion'], 'token balance')
        record['verified_receipt'] = True
        return reply['response_message']

    def status(self):
        state = self.rpc('/core/status')
        return dict(enforcement=state['enforcement'], used=state['drf']['global_model_calls']['used'],
                    agents={agent: data['model_calls_used'] for agent, data in state['drf']['agents'].items()})

    def history(self, logs):
        rows = {row['id']: row for row in self.rpc('/core/syscalls')['syscalls']}
        require(len(logs) == len({r['id'] for r in logs}) and all(
            r['id'] in rows and rows[r['id']]['agent_name'] == r['agent']
            and rows[r['id']]['status_code'] == r['status']
            and (r['status'] != 200 or rows[r['id']]['finished'] and r['finished'])
            and str(rows[r['id']]['target']).lower() == r['target'] for r in logs), 'history')
        return [rows[r['id']] for r in logs]


@contextlib.contextmanager
def launch(binary, upstream, model, cgroup=None):
    binary = Path(binary).resolve(strict=True)
    with tempfile.TemporaryDirectory() as work, Gate(upstream) as gate:
        thread = threading.Thread(target=gate.serve_forever, daemon=True)
        thread.start()
        command = [str(binary), '--port', '0', '--data-dir', work]
        if cgroup:
            command.extend(['--cgroup-root', str(cgroup)])
        env = dict(HOME=work, PATH='/usr/bin:/bin', LANG='C.UTF-8')
        with subprocess.Popen(command, cwd=work, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                              text=True, env=env) as proc:
            try:
                ready = queue.Queue()

                def capture():
                    for line in proc.stdout:
                        if match := re.search(r'http://127\.0\.0\.1:(\d+)/(?:api/status|console/)', line):
                            ready.put(int(match[1]))
                    ready.put(None)
                reader = threading.Thread(target=capture, daemon=True)
                reader.start()
                port = ready.get(timeout=10)
                require(port, 'daemon')
                yield Runtime(port, gate, model)
            finally:
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(5)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait()
                gate.shutdown()
                thread.join(5)
                reader.join(5)
