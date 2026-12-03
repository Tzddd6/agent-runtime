"""Compare A-Mem linking/evolution with the sibling Python implementation."""
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(Path(os.environ.get("AIOS_REFERENCE_ROOT", ROOT.parent / "agent-runtime" / "aios-proj3")).resolve()))
from aios.memory.manager import MemoryManager

def start(directory, **environment):
    proc = subprocess.Popen([ROOT / 'target/debug/rust-runtime', 'serve', '0', '--state', directory],
                            stderr=subprocess.PIPE, text=True, env=dict(os.environ, **environment))
    line = proc.stderr.readline()
    assert 'http://127.0.0.1:' in line, line
    return proc, line.strip().split()[-1]

def rpc(address, body):
    request = Request(address + '/query', json.dumps(body).encode(), {'Content-Type': 'application/json'})
    with urlopen(request, timeout=10) as response:
        result = json.load(response)['response']
    return result

def query(address, agent, user, op, **params):
    result = rpc(address, {'agent_name': agent, 'user_id': user, 'query_type': 'memory',
                           'query_data': {'operation_type': op, 'params': params}})
    assert result['status_code'] == 200, result
    return result

with tempfile.TemporaryDirectory() as directory:
    python = MemoryManager()
    runtime, address = start(directory)
    try:
        specs = [('agent', 'owner', 'rust scheduler memory', {}),
                 ('agent', 'owner', 'rust scheduler worker', {}),
                 ('other', 'owner', 'rust scheduler foreign', {}),
                 ('agent', 'other-user', 'rust scheduler secret', {}),
                 ('agent', 'owner', 'shared scheduler notes', {'policy': 'shared'}),
                 ('other', 'owner', 'shared scheduler tasks', {'policy': 'shared'})]
        py_ids, rs_ids = [], []
        for agent, user, content, metadata in specs:
            py_ids.append(python.add_memory(content, user_id=user, agent_id=agent, metadata=metadata).memory_id)
            rs_ids.append(query(address, agent, user, 'add_memory', content=content, metadata=metadata)['memory_id'])
        mapping = dict(zip(py_ids, rs_ids))
        for index, (agent, user, _, _) in enumerate(specs):
            expected = python.get_memory(py_ids[index]).to_dict()
            actual = query(address, agent, user, 'get_memory', memory_id=rs_ids[index])['search_results'][0]
            for field in ('content', 'keywords', 'tags', 'evolution_count', 'metadata'):
                assert actual[field] == expected[field], (index, field, actual, expected)
            assert actual['links'] == [mapping[x] for x in expected['links']]
            expected_summary = expected['context_summary']
            for py_id, rs_id in mapping.items():
                expected_summary = expected_summary.replace(py_id, rs_id)
            assert actual['context_summary'] == expected_summary, (index, actual['context_summary'], expected_summary)
        expected = python.search_notes('memory', user_id='owner', agent_id='agent', k=2)
        actual = query(address, 'agent', 'owner', 'retrieve_memory', query='memory', k=2)['search_results']
        assert [x['content'] for x in actual] == [x['content'] for x in expected], (actual, expected)
        runtime.terminate(); runtime.wait(timeout=5)
        runtime, address = start(directory)
        note = query(address, 'agent', 'owner', 'get_memory', memory_id=rs_ids[0])['search_results'][0]
        assert note['links'] == [mapping[x] for x in python.get_memory(py_ids[0]).links]
        assert note['evolution_count'] == python.get_memory(py_ids[0]).evolution_count
    finally:
        runtime.terminate(); runtime.wait(timeout=5)
print('A-Mem links, evolution, access boundaries and restart matched Python')

with tempfile.TemporaryDirectory() as directory:
    with sqlite3.connect(Path(directory) / 'kernel.sqlite3') as db:
        db.execute('CREATE TABLE notes(id INTEGER PRIMARY KEY AUTOINCREMENT, user_id TEXT, agent TEXT, content TEXT, metadata TEXT, keywords TEXT, tags TEXT, shared INTEGER)')
        db.execute('INSERT INTO notes(user_id,agent,content,metadata,keywords,tags,shared) VALUES(?,?,?,?,?,?,?)',
                   ('owner', 'agent', 'legacy note', '{}', '["legacy"]', '["legacy"]', 0))
    runtime, address = start(directory)
    try:
        old = query(address, 'agent', 'owner', 'get_memory', memory_id='mem_000000000001')['search_results'][0]
        assert old['content'] == 'legacy note' and old['links'] == []
        new_id = query(address, 'agent', 'owner', 'add_memory', content='legacy task')['memory_id']
        old = query(address, 'agent', 'owner', 'get_memory', memory_id='mem_000000000001')['search_results'][0]
        assert new_id in old['links'] and old['evolution_count'] == 1
    finally:
        runtime.terminate(); runtime.wait(timeout=5)
print('Legacy memory database migration passed')

with tempfile.TemporaryDirectory() as directory:
    runtime, address = start(directory, AIOS_MEMORY_LIMIT='15', AIOS_MEMORY_EVICTION_K='2')
    try:
        old = query(address, 'agent', 'owner', 'add_memory', content='alpha')['memory_id']
        query(address, 'agent', 'owner', 'add_memory', content='bravo')
        query(address, 'agent', 'owner', 'add_memory', content='gamma')
        query(address, 'agent', 'owner', 'get_memory', memory_id=old)
        query(address, 'agent', 'owner', 'add_memory', content='delta')
        notes = query(address, 'agent', 'owner', 'retrieve_memory', query='other')['search_results']
        assert [n['content'] for n in notes] == ['alpha', 'delta', 'gamma'], notes
        denied = rpc(address, {'agent_name':'other', 'user_id':'owner', 'query_type':'memory',
                               'query_data':{'operation_type':'get_memory', 'agent_id':'agent', 'params':{'id':old}}})
        assert denied['status_code'] == 403, denied
        ask = {'agent_name':'agent', 'user_id':'owner', 'query_type':'llm',
               'query_data':{'model':'mock-aios-core', 'messages':[{'role':'user', 'content':'alpha'}]}}
        assert '[ctx:1]' in rpc(address, ask)['response_message']
        assert '[ctx:' not in rpc(address, dict(ask, agent_name='other'))['response_message']
    finally:
        runtime.terminate(); runtime.wait(timeout=5)
print('LRU-K eviction, identity checks and LLM memory injection passed')
