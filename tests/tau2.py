"""Run two paired arms with the pinned upstream evaluator and a loopback model."""
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import subprocess
import sys
import tempfile
from threading import Thread


ROOT = Path(__file__).resolve().parents[1]
traffic = []
task_count = int(sys.argv[2]) if len(sys.argv) > 2 else 1
call_limit = str(task_count * 16)


class Provider(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        assert request['model'] == 'deepseek-flash' and not request['stream']
        history = request['messages']
        calculator = any(tool['function']['name'] == 'calculate' for tool in request.get('tools', []))
        own_tool_result = history[-1].get('tool_call_id') == 'fixture-calculation'
        if calculator and not own_tool_result:
            answer = {'content': None, 'tool_calls': [{'id': 'fixture-calculation', 'type': 'function',
                      'function': {'name': 'calculate', 'arguments': '{"expression":"1 + 1"}'}}]}
            reason = 'tool_calls'
        elif calculator:
            assert history[-1]['tool_call_id'] == 'fixture-calculation'
            assert '2' in history[-1]['content']
            answer, reason = {'content': 'The calculation is complete.'}, 'stop'
        else:
            first = 'Please calculate a number.'
            responded = any(message.get('content') == first for message in history)
            answer, reason = {'content': '###STOP###' if responded else first}, 'stop'
        traffic.append((calculator, reason))
        response = json.dumps({'choices': [{'message': answer, 'finish_reason': reason}],
                               'usage': {'prompt_tokens': 40, 'completion_tokens': 12}}).encode()
        self.send_response(200)
        self.send_header('Content-Length', str(len(response)))
        self.end_headers()
        self.wfile.write(response)


with ThreadingHTTPServer(('127.0.0.1', 0), Provider) as model, tempfile.TemporaryDirectory() as temp:
    thread = Thread(target=model.serve_forever, daemon=True)
    thread.start()
    try:
        env = dict(os.environ, AIOS_MODEL_BASE_URL=f'http://127.0.0.1:{model.server_port}/v1',
                   AIOS_MODEL_NAME='deepseek-flash', AIOS_MODEL_API_KEY='fixture')
        output = Path(temp) / 'report'
        ledger = Path(temp) / 'ledger.json'
        binary = ROOT / 'target/debug/rust-runtime'
        unconfigured = dict(env, AIOS_MODEL_BASE_URL='https://api.deepseek.com/v1')
        del unconfigured['AIOS_MODEL_API_KEY']
        unconfigured.pop('DEEPSEEK_API_KEY', None)
        stopped = subprocess.run([binary, 'tau-session', 'deepseek-flash', ledger, '5', call_limit],
                                env=unconfigured, input='', text=True, capture_output=True, timeout=10)
        assert stopped.returncode != 0 and 'requires a configured provider and credentials' in stopped.stderr
        assert not ledger.exists()
        subprocess.run([sys.executable, '-B', ROOT / 'benchmarks/tau2_evaluate.py', '--official-root',
                        sys.argv[1], '--runtime', binary, '--run', '--tasks', str(task_count), '--output', output,
                        '--ledger', ledger, '--limit-cny', '5', '--max-calls', call_limit], env=env,
                       check=True, timeout=30 + task_count * 5)
        summary = json.loads((output / 'summary.json').read_text())
        assert json.loads((output / 'protocol.json').read_text())['model_thinking'] is False
        rows = [json.loads(line) for line in (output / 'calls.jsonl').read_text().splitlines()]
        assert len(summary['completed']) == task_count * 2 and not summary['failures'], summary
        assert summary['full_coverage'] == (task_count == 50)
        assert (output / 'runtime-results.json').exists() and (output / 'direct-results.json').exists()
        assert len(traffic) == len(rows) == summary['budget_after']['calls']
        assert sum(reason == 'tool_calls' for _, reason in traffic) == task_count * 2
        assert {row['actor'] for row in rows} == {'agent', 'simulator'}
        assert all(bool(row['syscall_id']) == (row['arm'] == 'runtime' and row['actor'] == 'agent')
                   for row in rows)
        assert all('messages' not in row and row['settled_cost_cny'] > 0 for row in rows)
        subprocess_result = subprocess.run([binary, 'tau-session', 'deepseek-flash', ledger, '5', call_limit],
                                           env=env, input='', text=True, capture_output=True, check=True)
        assert json.loads(subprocess_result.stdout)['budget'] == summary['budget_after']
    finally:
        model.shutdown()
        thread.join()

print('Official tau2 evaluator, paired arms, tool replay and persistent Rust budget passed')
