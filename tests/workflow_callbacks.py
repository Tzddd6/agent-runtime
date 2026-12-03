"""Exercise the local Python workflow bridge and advanced task fields."""
from pathlib import Path
import json
import subprocess
import sys
import tempfile
from threading import Barrier


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'python'))
sys.path.insert(0, str(ROOT / 'python/legacy'))
from rust_runtime import run_workflow, WorkflowInterrupted
from cerebrum.llm.apis import LLMQuery
from runtime.launch import AIOSKernelRuntime


BIN = ROOT / 'target/debug/rust-runtime'
concurrent = Barrier(2)
seen = []


def root(task, upstream, attempt):
    assert not upstream and task['data'] == 'callback-has-extra-metadata' and attempt == 1
    concurrent.wait(timeout=5)
    return {'payload': task['data']}


def second_root(task, upstream, attempt):
    concurrent.wait(timeout=5)
    return {'independent': True}


def child(task, upstream, attempt):
    assert task['depends_on'] == ['first']
    if attempt == 1:
        raise ValueError('transient error')
    return upstream['first']['payload']


def joined(task, upstream, attempt):
    assert set(upstream) == {'first', 'child'}
    return {'text': upstream['child']}


tasks = [
    {'id': 'first', 'handler': root, 'data': 'callback-has-extra-metadata', 'evidence': 'version-1',
     'spawn_tasks': [{'id': 'child', 'handler': child, 'wire_into': ['join'], 'max_retries': 1}]},
    {'id': 'independent', 'handler': second_root},
    {'id': 'join', 'depends_on': ['first'], 'handler': joined, 'evidence': 'join-version'},
    {'id': 'query', 'depends_on': ['join'], 'query': LLMQuery(messages=[{'role': 'user', 'content': 'typed query'}])},
]

with tempfile.TemporaryDirectory() as storage:
    report = run_workflow('callbacks', tasks, binary=BIN, state=storage, max_workers=3)
    assert report['successful'], report
    assert report['attempts']['child'] == 2 and report['results']['query'].endswith('typed query')
    assert 'Upstream Context' not in report['results']['query']
    assert report['context_refs']['first'].startswith('ctx_')
    assert any(event['state'] == 'retrying' and event['task_id'] == 'child' for event in report['events'])
    event = next(event for event in report['events'] if event['task_id'] == 'join' and event['state'] == 'running')
    assert event['input_version'] == 'join-version' and event['input_refs']['child'] == report['context_refs']['child']
    with AIOSKernelRuntime(storage_root=Path(storage) / 'python') as kernel:
        expected = kernel.workflow_engine.run_workflow('callbacks', tasks, max_workers=3)
    for field in ('states', 'attempts', 'results', 'context_refs'):
        assert report[field] == expected[field], (field, report[field], expected[field])
    assert run_workflow('callbacks', tasks, binary=BIN, state=storage, max_workers=3, resume=True)['events'] == report['events']

    def interrupt(task, upstream, attempt):
        seen.append(attempt)
        if attempt == 1:
            raise WorkflowInterrupted({'interrupted_before_start': True, 'reclaimed': True, 'returncode': -9})
        return {'resume': 'after confirmed cleanup'}

    resumable = [{'id': 'interrupted', 'handler': interrupt, 'recover_after_interrupt': True},
                 {'id': 'dependent', 'depends_on': ['interrupted'], 'handler': lambda task, upstream, attempt: upstream}]
    assert run_workflow('interruption', resumable, binary=BIN, state=storage)['states']['interrupted'] == 'interrupted'
    result = run_workflow('interruption', resumable, binary=BIN, state=storage, resume=True)
    assert result['successful'] and seen == [1, 2], result
    assert any(event['state'] == 'resumed' for event in result['events'])

    resources = [{'id': 'excessive', 'resources': {'pids': 100000}},
                 {'id': 'dependent', 'depends_on': ['excessive']}, {'id': 'healthy'}]
    result = run_workflow('resources', resources, binary=BIN)
    assert result['states'] == {'excessive': 'unschedulable', 'dependent': 'isolated_skipped', 'healthy': 'succeeded'}

    source = Path(storage) / 'legacy.json'
    source.write_text(json.dumps({'workflows': [{'id': 'legacy', 'nodes': [
        {'id': 'old', 'agent': 'old', 'context_byte_budget': 512, 'estimate_ms': 50,
         'operation': {'type': 'syscall', 'query_type': 'llm', 'query_data': {}}},
    ]}]}), encoding='utf-8')
    subprocess.run([BIN, 'run', source, '--state', storage], check=True, capture_output=True)
    restored = run_workflow('legacy', [{'id': 'old'}], binary=BIN, state=storage, resume=True)
    assert restored['successful'] and restored['attempts']['old'] == 1

print('Concurrent Python callbacks, typed queries, declarative spawn, evidence and confirmed recovery passed')
