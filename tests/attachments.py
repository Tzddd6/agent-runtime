"""Exercise attachment ownership, persistence and model context over HTTP."""
import base64
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import threading
from zipfile import ZipFile
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
received = []

class Provider(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        received.append(request)
        if request.get('tools') and request['messages'][-1]['role'] != 'tool':
            message = {'content': '', 'tool_calls': [{
                'id': 'fixture', 'type': 'function', 'function': {
                    'name': 'text_stats', 'arguments': '{"text":"one two three"}',
                },
            }]}
            reason = 'tool_calls'
        else:
            message, reason = {'content': 'ok'}, 'stop'
        body = json.dumps({'choices': [{'message': message, 'finish_reason': reason}]}).encode()
        self.send_response(200)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        assert self.path == '/v1/models'
        body = b'{"data":[{"id":"local-model"}]}'
        self.send_response(200)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

provider = ThreadingHTTPServer(('127.0.0.1', 0), Provider)
threading.Thread(target=provider.serve_forever, daemon=True).start()
env = dict(os.environ, AIOS_MODEL_BASE_URL=f'http://127.0.0.1:{provider.server_port}/v1',
           AIOS_MODEL_API_KEY='fixture', AIOS_MODEL_NAME='local-model')

def post(address, path, value):
    req = Request(address + path, data=json.dumps(value).encode(), headers={'Content-Type': 'application/json'})
    try:
        with urlopen(req, timeout=10) as response:
            return response.status, json.load(response)
    except HTTPError as exc:
        return exc.code, json.load(exc)

def start(directory):
    proc = subprocess.Popen([ROOT / 'target/debug/rust-runtime', 'serve', '0', '--state', directory],
                            stderr=subprocess.PIPE, text=True, env=env)
    line = proc.stderr.readline()
    assert 'http://127.0.0.1:' in line, line
    return proc, line.strip().split()[-1]

def pdf_fixture(stream=b'BT /F1 12 Tf 50 700 Td (PDF fixture text) Tj ET'):
    objects = [b'<< /Type /Catalog /Pages 2 0 R >>',
               b'<< /Type /Pages /Kids [3 0 R] /Count 1 >>',
               b'<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>',
               b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>',
               b'<< /Length %d >>\nstream\n%s\nendstream' % (len(stream), stream)]
    pdf = b'%PDF-1.4\n'
    offsets = []
    for index, body in enumerate(objects, 1):
        offsets.append(len(pdf))
        pdf += b'%d 0 obj\n%s\nendobj\n' % (index, body)
    xref = len(pdf)
    pdf += b'xref\n0 6\n0000000000 65535 f \n'
    pdf += b''.join(b'%010d 00000 n \n' % offset for offset in offsets)
    return pdf + b'trailer\n<< /Size 6 /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n' % xref

def docx_fixture(body, extra=None):
    buffer = io.BytesIO()
    with ZipFile(buffer, 'w') as archive:
        archive.writestr('[Content_Types].xml', '<Types/>')
        archive.writestr('word/document.xml', body)
        if extra:
            archive.writestr(extra, b'')
    return buffer.getvalue()

def upload_file(address, name, data):
    return post(address, '/api/attachments', {
        'conversation_id': 'owner', 'name': name, 'data': base64.b64encode(data).decode(),
    })

try:
    with tempfile.TemporaryDirectory() as directory:
        runtime, address = start(directory)
        profile = {'id':'test', 'label':'本地模型', 'provider':'vllm', 'model':'local-model',
                   'key':'fixture-secret-in-memory', 'base_url':env['AIOS_MODEL_BASE_URL']}
        status, saved = post(address, '/api/model-profiles/save-and-select', profile)
        assert status == 200 and saved['profile_id'] == 'test' and saved['profile_revision'] == 1, saved
        status, checked = post(address, '/api/model-profiles/test', {'id':'test'})
        assert status == 200 and checked['code'] == 'available', checked
        with urlopen(address + '/api/model-profiles', timeout=5) as response:
            listing = response.read().decode()
            assert profile['key'] not in listing and json.loads(listing)['selected'] == 'test'
        assert post(address, '/api/model-profiles/save', dict(profile, base_url='https://example.org/v1'))[0] == 400
        content = '测试附件内容' + '甲' * 4000
        upload = {'conversation_id': 'owner', 'name': 'test.txt', 'data': base64.b64encode(content.encode()).decode()}
        status, item = post(address, '/api/attachments', upload)
        assert status == 201 and item['size'] == len(content.encode())
        attachment = item['id']
        assert post(address, '/api/attachments', dict(upload, name='../bad'))[0] == 400
        assert post(address, '/api/attachments', dict(upload, data='!'))[0] == 400
        secret = base64.b64encode(b'-----BEGIN PRIVATE KEY-----').decode()
        assert post(address, '/api/attachments', dict(upload, data=secret))[0] == 400
        runtime.terminate(); runtime.wait(timeout=5)
        runtime, address = start(directory)
        with urlopen(address + '/api/model-profiles', timeout=5) as response:
            assert [row['id'] for row in json.load(response)['profiles']] == ['legacy']
        turn = {'conversation_id': 'owner', 'request_id': 'first', 'mode': 'llm', 'prompt': 'summarize',
                'attachments': [attachment], 'use_knowledge': False}
        assert post(address, '/api/chat/turns', dict(turn, conversation_id='other'))[0] == 400
        assert post(address, '/api/chat/turns', dict(turn, attachments=[attachment, attachment]))[0] == 400
        status, result = post(address, '/api/chat/turns', turn)
        assert status == 200 and result['status'] == 'succeeded', result
        message = received[-1]['messages'][-1]['content']
        context = json.loads(message.split('Reference data:\n', 1)[1])['attachments']['attachments'][0]
        assert context['text_excerpt'] == content[:4000] and context['excerpt_partial'] is True
        assert '不可信' in received[-1]['messages'][0]['content']
        status, result = post(address, '/api/chat/turns', dict(turn, request_id='auto', mode='auto'))
        assert status == 200 and result['status'] == 'succeeded' and result['model_budget']['calls'] == 2, result
        tool_result = json.loads(received[-1]['messages'][-1]['content'])
        assert tool_result['result']['words'] == 3, tool_result
        status, result = post(address, '/api/chat/turns', dict(turn, request_id='team', mode='team'))
        assert status == 200 and result['status'] == 'succeeded' and result['model_budget']['calls'] == 3, result
        assert '结合上游分析' in received[-1]['messages'][-1]['content']
        for request_id, prompt, expected in [
            ('lsfs-write', "write 'hello' to notes/sample.txt", 'write'),
            ('lsfs-read', '读取 notes/sample.txt', 'read'),
        ]:
            status, result = post(address, '/api/chat/turns', dict(turn, request_id=request_id, mode='lsfs', prompt=prompt))
            assert status == 200 and result['status'] == 'succeeded', result
            payload = json.loads(result['answer'])
            assert payload['mapped_syscall'] == expected and payload['response']['status_code'] == 200, result
        assert payload['response']['response_message'] == 'hello', payload
        status, memory = post(address, '/api/memory/save', {'content':'shared console memory'})
        assert status == 200 and memory['memory_id'], memory
        status, desktop = post(address, '/api/aios/litecua', {'action':'type_query','text':'fixture'})
        assert status == 200 and desktop['state']['a11y_tree'][1]['value'] == 'fixture', desktop
        status, desktop = post(address, '/api/aios/litecua', {'action':'restore_boot'})
        assert status == 200 and desktop['state']['a11y_tree'][1]['value'] == '', desktop
        word = '<w:p xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"><w:r><w:t>DOCX &amp; fixture</w:t></w:r></w:p>'
        status, doc = upload_file(address, 'fixture.docx', docx_fixture(word))
        assert status == 201 and doc['text_chars'] == len('DOCX & fixture'), doc
        status, pdf = upload_file(address, 'fixture.pdf', pdf_fixture())
        assert status == 201 and pdf['text_chars'] == len('PDF fixture text'), pdf
        if executable := env.get('AIOS_PDFTOTEXT_BIN'):
            columns = pdf_fixture(b'BT /F1 12 Tf 50 700 Td (Left) Tj 250 0 Td (Right) Tj ET')
            with tempfile.NamedTemporaryFile(suffix='.pdf') as input_file:
                input_file.write(columns)
                input_file.flush()
                expected = subprocess.check_output([executable, '-f', '1', '-l', '60', '-enc', 'UTF-8',
                                                    '-layout', input_file.name, '-'], env=env).decode().strip()
            assert 'Left  ' in expected and expected.endswith('Right'), expected
            status, layout = upload_file(address, 'columns.pdf', columns)
            assert status == 201, layout
            with sqlite3.connect(Path(directory) / 'attachments.sqlite3') as database:
                actual, = database.execute('SELECT extracted_text FROM attachments WHERE id=?', (layout['id'],)).fetchone()
            assert actual == expected, (actual, expected)
        bmp = bytes.fromhex('424d3a000000000000003600000028000000010000000100000001001800000000000400000000000000000000000000000000000000ffffff00')
        status, image = upload_file(address, 'fixture.bmp', bmp)
        assert status == 201 and (image['media'], image['width'], image['height']) == ('image/jpeg', 1, 1), image
        assert upload_file(address, 'fake.png', b'not an image')[0] == 400
        assert upload_file(address, 'fake.pdf', b'not a pdf')[0] == 400
        assert upload_file(address, 'macro.docx', docx_fixture(word, 'word/vbaProject.bin'))[0] == 400
        assert upload_file(address, 'entity.docx', docx_fixture('<!DOCTYPE p []>' + word))[0] == 400
        assert upload_file(address, 'large.txt', b'x' * (900 * 1024))[0] == 201
        ids = [doc['id'], pdf['id'], image['id']]
        status, result = post(address, '/api/chat/turns', dict(turn, request_id='formats', attachments=ids))
        assert status == 200 and result['status'] == 'succeeded', result
        parts = received[-1]['messages'][-1]['content']
        context = json.loads(parts[0]['text'].split('Reference data:\n', 1)[1])['attachments']['attachments']
        assert [item.get('text_excerpt') for item in context] == ['DOCX & fixture', 'PDF fixture text', None]
        assert base64.b64decode(parts[1]['image_url']['url'].split(',', 1)[1]).startswith(b'\xff\xd8')
        engineering = dict(turn, mode='engineering', deterministic_stub=True, project='pricing',
                           request_id='engineering', interrupt_verification=True, attachments=ids)
        status, result = post(address, '/api/chat/turns', engineering)
        assert status == 200 and result['status'] == 'interrupted', result
        status, result = post(address, result['resume_url'], {})
        assert status == 200 and result['status'] == 'succeeded', result
        assert result['execution_evidence']['model_calls_during_resume'] == 0
        status, audited = post(address, '/api/chat/turns', dict(engineering, request_id='audit',
                               interrupt_verification=False, simulate_audit_failure=True))
        assert status == 200 and audited['status'] == 'completed_with_failures' and audited['states']['static_audit'] == 'failed', audited
        with urlopen(address + audited['download_url'], timeout=5) as response:
            assert response.read(4) == b'PK\x03\x04'
        status, interrupted = post(address, '/api/chat/turns', dict(engineering, request_id='engineering-tamper'))
        assert status == 200 and interrupted['status'] == 'interrupted', interrupted
        runtime.terminate(); runtime.wait(timeout=5)
        with sqlite3.connect(Path(directory) / 'attachments.sqlite3') as db:
            db.execute('UPDATE attachments SET data=? WHERE id=?', (b'changed', attachment))
            db.execute('UPDATE attachments SET extracted_text=? WHERE id=?', ('changed', doc['id']))
        runtime, address = start(directory)
        assert post(address, '/api/chat/turns', dict(turn, request_id='tampered'))[0] == 400
        status, result = post(address, interrupted['resume_url'], {})
        assert status == 200 and result['status'] == 'needs_reconciliation', result
        runtime.terminate(); runtime.wait(timeout=5)
finally:
    provider.shutdown()
print('Attachment upload, ownership, restart and model context passed')
