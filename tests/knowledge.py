"""Compare knowledge operations with the Python implementation and restart Rust."""
import json
import os
from pathlib import Path
import sys
import tempfile
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen

from compare_python import rust_server

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(Path(os.environ.get("AIOS_REFERENCE_ROOT", ROOT.parent / "agent-runtime" / "aios-proj3")).resolve()))
from aios.storage.database import RuntimeDatabase
from aios.storage.knowledge import KnowledgeStore


def request(address, route, payload=None):
    body = None if payload is None else json.dumps(payload).encode()
    req = Request(address + route, data=body, headers={'Content-Type': 'application/json'})
    with urlopen(req, timeout=5) as response:
        return json.load(response)


with tempfile.TemporaryDirectory() as directory:
    folder = Path(directory)
    python = KnowledgeStore(RuntimeDatabase(folder / 'python'))
    doc = {'id': 'fixture', 'title': '资源调度指南', 'body': '调度资源需要验证。\nCPU isolation and memory control.\n' * 200}
    expected = python.save(doc)
    state = str(folder / 'rust')
    with rust_server(state) as rust:
        created = request(rust, '/api/knowledge/save', doc)
        assert created == expected, (created, expected)
        assert request(rust, '/api/knowledge/save', doc) == python.save(doc)
        query = '资源调度 CPU'
        sources = request(rust, '/api/knowledge/search?q=' + quote(query))['sources']
        assert sources == python.search(query), (sources, python.search(query))
        assert request(rust, '/api/knowledge')['chunks'] == python.listing()['chunks']
        try:
            request(rust, '/api/knowledge/save', {'title': 'leak', 'body': 'key="sk-' + 'a' * 20 + '"'})
            raise AssertionError('embedded credential accepted')
        except HTTPError as error:
            assert error.code == 400
        turn = {'conversation_id': 'chat_1', 'request_id': 'request_1', 'prompt': query,
                'mode': 'llm', 'deterministic_stub': True, 'use_knowledge': True}
        answer = request(rust, '/api/chat/turns', turn)
        assert answer['status'] == 'succeeded' and answer['citations'] == sources
        assert '[ctx:1]' in answer['answer']
        assert request(rust, '/api/chat/turns', turn) == answer
        try:
            request(rust, '/api/chat/turns', {**turn, 'prompt': 'different'})
            raise AssertionError('conflicting request ID accepted')
        except HTTPError as error:
            assert error.code == 400
        try:
            request(rust, '/api/knowledge/save', {**doc, 'body': 'changed', 'expected_sha256': 'stale'})
            raise AssertionError('stale update accepted')
        except HTTPError as error:
            assert error.code == 400
    with rust_server(state) as rust:
        assert request(rust, '/api/chat/turns', turn) == answer
        assert request(rust, '/api/knowledge')['documents'][0]['sha256'] == expected['sha256']
        assert request(rust, '/api/knowledge/remove', {'id': doc['id'], 'expected_sha256': expected['sha256']}) == {'removed': True}
        assert request(rust, '/api/knowledge')['chunks'] == 0
print('Knowledge save, bilingual search, revision checks and restart passed')
