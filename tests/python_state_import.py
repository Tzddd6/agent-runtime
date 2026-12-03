"""Generate data with Python, import it, and use the normal Rust API to read and resume."""
import base64
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.request import urlopen
from urllib.error import HTTPError

from compare_python import PROJECTS, rust_server
from smoke import BIN, read_http
from runtime.launch import AIOSKernelRuntime
from runtime.web import NativeConsole
from aios.scheduler.workflow_engine import WorkflowInterrupted
from aios.scheduler.workflow_dispatch import WorkflowDispatchQueue as PythonDispatch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'python'))
from rust_runtime import run_workflow, WorkflowNeedsReconciliation
from rust_runtime.legacy import LegacyRuntime, WorkflowDispatchQueue


def completed(_task, _upstream, _attempt):
    return {'kept': True}


def interrupted(_task, upstream, attempt):
    if attempt == 1:
        raise WorkflowInterrupted({'interrupted_before_start': True, 'reclaimed': True, 'returncode': -9})
    return {'upstream': upstream['original'], 'attempt': attempt}


def spawn_at_runtime(_task, _upstream, _attempt):
    return {'kept': True, 'spawn_tasks': [
        {'id': 'runtime-extra', 'query_type': 'tool',
         'query_data': {'tool_calls': [{'name': 'text.stats', 'parameters': {'text': 'runtime child'}}]},
         'wire_into': ['retry']},
    ]}


def spawn_callback(_task, _upstream, _attempt):
    return {'spawn_tasks': [{'id': 'callback-extra', 'handler': completed, 'wire_into': ['retry']}]}


GENERIC = [{'id': 'original', 'handler': completed},
           {'id': 'retry', 'handler': interrupted, 'depends_on': ['original'], 'recover_after_interrupt': True}]
DECLARED = [dict(GENERIC[0], spawn_tasks=[{'id': 'extra', 'handler': completed, 'wire_into': ['retry']}]), GENERIC[1]]
DYNAMIC = [dict(GENERIC[0], handler=spawn_at_runtime, evidence='original-data'), GENERIC[1]]
CALLBACK = [dict(GENERIC[0], handler=spawn_callback), GENERIC[1]]

SHARED_SOURCE = None
SHARED_EXECUTIONS = []
PATCH = {'project': 'pricing', 'source': PROJECTS['pricing']['reference_fix']}


def shared_original(_task, _upstream, attempt):
    SHARED_EXECUTIONS.append(attempt)
    return {'source': 'validated input'}


def shared_interrupt(_task, upstream, attempt):
    if attempt == 1:
        assert SHARED_SOURCE is not None
        process = SHARED_SOURCE.process_service
        with process.interrupt_next_patch_check('retry'), process.capture_receipts() as receipts:
            try:
                process.run('retry', 'project.patch_check', PATCH)
            except RuntimeError:
                pass
            else:
                raise AssertionError('Python verification Worker unexpectedly executed')
        receipt, = receipts
        assert receipt['pid'] > 0 and receipt['returncode'] == -9
        assert receipt['interrupted_before_start'] and receipt['reclaimed']
        assert receipt['result_sha256'] is None
        raise WorkflowInterrupted(receipt)
    return {'input': upstream['original'], 'attempt': attempt}


SHARED = [
    {'id': 'original', 'handler': shared_original},
    {'id': 'retry', 'handler': shared_interrupt, 'depends_on': ['original'], 'recover_after_interrupt': True},
    {'id': 'verify', 'query_type': 'tool', 'query_data': {'tool_calls': [
        {'name': 'project.patch_check', 'parameters': PATCH},
    ]}, 'depends_on': ['retry']},
]


def check_shared_upgrade(root):
    global SHARED_SOURCE
    source, target = root / 'python-shared', root / 'rust-shared'
    with AIOSKernelRuntime(storage_root=str(source / 'storage'), cgroup_root=os.environ.get('AIOS_CGROUP_ROOT')) as python:
        SHARED_SOURCE = python
        queue = PythonDispatch(python.scheduler.drf_controller, 'critical_path', slots=1)
        try:
            for workflow in ('resident-shared', 'cli-shared'):
                try:
                    python.workflow_engine.run_workflow(workflow, SHARED, dispatch_queue=queue,
                                                        context_holder='shared-hold', max_workers=1)
                except WorkflowInterrupted:
                    pass
                else:
                    raise AssertionError('Python workflow did not record a Worker interruption')
                checkpoint = python.workflow_engine.load_checkpoint(workflow)
                assert checkpoint['states'] == {'original': 'succeeded', 'retry': 'interrupted', 'verify': 'waiting'}
                assert checkpoint['plan_signature'].startswith('shared:critical_path:')
        finally:
            SHARED_SOURCE = None
    assert SHARED_EXECUTIONS == [1, 1]
    imported = subprocess.run([BIN, 'import-python-state', source, target], text=True, capture_output=True, check=True)
    assert json.loads(imported.stdout)['checkpoints'] == 2

    result = run_workflow('cli-shared', SHARED, state=target, resume=True, adopt_python_snapshot=True,
                          shared_policy='critical_path', context_holder='shared-hold')
    assert result['successful'], result
    assert result['attempts'] == {'original': 1, 'retry': 2, 'verify': 1}

    with LegacyRuntime(storage_root=target) as rust:
        engine = rust.workflow_engine
        original = engine.load_checkpoint('resident-shared')
        assert original['states']['retry'] == 'interrupted'
        incorrect = WorkflowDispatchQueue(rust.scheduler.drf_controller, 'drf', slots=1)
        try:
            engine.run_workflow('resident-shared', SHARED, resume=True, dispatch_queue=incorrect)
        except WorkflowNeedsReconciliation:
            pass
        else:
            raise AssertionError('A different dispatch policy adopted the old checkpoint')
        assert engine.load_checkpoint('resident-shared') == original
        queue = WorkflowDispatchQueue(rust.scheduler.drf_controller, 'critical_path', slots=1)
        result = engine.run_workflow('resident-shared', SHARED, resume=True, dispatch_queue=queue,
                                     context_holder='shared-hold', deadline_at=time.monotonic() + 15)
        assert result['successful'] and result['deadline_met'], result
        assert result['attempts'] == {'original': 1, 'retry': 2, 'verify': 1}
        assert result['context_refs']['original'] == original['context_refs']['original']
        assert result['results']['retry'] == {'input': {'source': 'validated input'}, 'attempt': 2}
        assert result['results']['verify']['success'] is True
    with LegacyRuntime(storage_root=target) as rust:
        engine = rust.workflow_engine
        queue = WorkflowDispatchQueue(rust.scheduler.drf_controller, 'critical_path', slots=1)
        second = engine.run_workflow('resident-shared', SHARED, resume=True, dispatch_queue=queue)
        assert second['successful'] and second['attempts'] == result['attempts']
        assert SHARED_EXECUTIONS == [1, 1]
        engine.purge_checkpoint('resident-shared')
        assert engine.load_checkpoint('resident-shared') is None
    print('Python shared checkpoint resumed from a real Worker interruption through both Rust SDK entry points')


def post(address, path, value):
    return read_http(address + path, json.dumps(value).encode())


def wait_job(read):
    until = time.monotonic() + 25
    while time.monotonic() < until:
        job = read()
        if job['status'] not in ('queued', 'running'):
            return job
        time.sleep(.05)
    raise AssertionError('job did not finish')


def make_python_state(source):
    with AIOSKernelRuntime(storage_root=str(source / 'storage')) as kernel:
        console = NativeConsole(kernel, source / 'jobs')
        try:
            attachment = console.attachments.upload({'conversation_id': 'legacy', 'name': 'old.txt',
                'data': base64.b64encode('历史附件内容'.encode()).decode()})
            turn = {'conversation_id': 'legacy', 'request_id': 'old1', 'prompt': '读取旧附件', 'mode': 'llm',
                    'attachments': [attachment['id']], 'deterministic_stub': True, 'use_knowledge': False}
            assert console.conversations.submit(turn)['status'] == 'succeeded'
            (source / 'storage' / 'legacy.txt').write_text('original workspace file', encoding='utf-8')
            console.knowledge.save({'id': 'doc_legacy', 'title': '旧知识', 'body':'第一版资料'})
            console.knowledge.save({'id': 'doc_legacy', 'title': '旧知识', 'body':'矿物结晶测试资料'})
            console.database.observe('legacy-job', {'cpu': 2, 'text': '历史观测'})
            console.database.audit('legacy-job', 'retention', 'retained')
            audit = console.database.recent_audits(1)[0]
            with console.database.connect() as db:
                observed_at = db.execute("SELECT created FROM observations WHERE job='legacy-job'").fetchone()[0]
            context = kernel.context_store.put('legacy_owner', 'large legacy context ' * 100,
                                               ['legacy_reader'], holder_agent='old_holder')
            for identity, tasks in [('generic', GENERIC), ('declared', DECLARED), ('dynamic', DYNAMIC), ('callback', CALLBACK)]:
                try:
                    kernel.workflow_engine.run_workflow(identity, tasks, max_workers=1)
                except WorkflowInterrupted:
                    pass
                snapshot = kernel.workflow_engine.load_checkpoint(identity)
                assert snapshot['states']['retry'] == 'interrupted'
            ids = {}
            for project, interrupt in (('pricing', False), ('json_pointer', True)):
                identity = console.submit({'preset': 'engineering', 'project': project,
                    'prompt': '运行旧工程', 'deterministic_stub': True, 'interrupt_verification': interrupt})['id']
                detail = wait_job(lambda: console.detail(identity))
                assert detail['status'] == ('interrupted' if interrupt else 'succeeded'), detail
                ids[project] = identity
            return turn, attachment['id'], context, ids, audit, observed_at
        finally:
            console.close()


def main():
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        source, target = root / 'python', root / 'rust'
        old_turn, attachment, context, jobs, imported_audit, imported_observed_at = make_python_state(source)
        metadata_path = source / 'conversations' / 'legacy.json'
        legacy_chat = json.loads(metadata_path.read_text(encoding='utf-8'))
        legacy_chat['title'] = '旧会话归档标题'
        legacy_chat['updated'] += 60
        metadata_path.write_text(json.dumps(legacy_chat, ensure_ascii=False), encoding='utf-8')
        outcome = subprocess.run([BIN, 'import-python-state', source, target], capture_output=True, text=True)
        assert outcome.returncode == 0, outcome.stderr
        report = json.loads(outcome.stdout)
        assert report['attachments'] == report['archives'] == report['recoverable'] == report['knowledge_documents'] == 1 and report['files'] >= 1, report
        assert report['contexts'] >= 1 and report['checkpoints'] >= 2, report
        assert report['observations'] == report['audit_events'] == 1, report
        again = subprocess.run([BIN, 'import-python-state', source, target], capture_output=True)
        assert again.returncode != 0
        try:
            run_workflow('generic', [dict(GENERIC[0], max_retries=1), GENERIC[1]], state=target,
                         resume=True, adopt_python_snapshot=True)
            raise AssertionError('changed Python callback plan was adopted')
        except WorkflowNeedsReconciliation:
            pass
        adopted = run_workflow('generic', GENERIC, state=target, resume=True, adopt_python_snapshot=True)
        assert adopted['attempts'] == {'original': 1, 'retry': 2}, adopted
        assert adopted['results']['retry'] == {'upstream': {'kept': True}, 'attempt': 2}, adopted
        adopted = run_workflow('declared', DECLARED, state=target, resume=True, adopt_python_snapshot=True)
        assert adopted['attempts'] == {'original': 1, 'extra': 1, 'retry': 2}, adopted
        join = next(node for node in adopted['graph'] if node['id'] == 'retry')
        assert set(join['depends_on']) == {'original', 'extra'}, join
        snapshot_path = target / 'python-checkpoints' / 'dynamic.json'
        original = snapshot_path.read_text(encoding='utf-8')
        forged = json.loads(original)
        forged['results']['original']['spawn_tasks'][0]['query_data']['tool_calls'][0]['parameters']['text'] = 'forged'
        snapshot_path.write_text(json.dumps(forged), encoding='utf-8')
        try:
            run_workflow('dynamic', DYNAMIC, state=target, resume=True, adopt_python_snapshot=True)
            raise AssertionError('unverified runtime task definition was adopted')
        except WorkflowNeedsReconciliation:
            pass
        snapshot_path.write_text(original, encoding='utf-8')
        adopted = run_workflow('dynamic', DYNAMIC, state=target, resume=True, adopt_python_snapshot=True)
        assert adopted['attempts'] == {'original': 1, 'runtime-extra': 1, 'retry': 2}, adopted
        assert adopted['states']['runtime-extra'] == 'succeeded', adopted
        join = next(node for node in adopted['graph'] if node['id'] == 'retry')
        assert set(join['depends_on']) == {'original', 'runtime-extra'}, join
        try:
            run_workflow('callback', CALLBACK, state=target, resume=True, adopt_python_snapshot=True)
            raise AssertionError('unavailable Python callback was adopted')
        except WorkflowNeedsReconciliation as error:
            assert 'callback cannot be recovered' in str(error), error
        with rust_server(target) as address:
            conversations = read_http(address + '/api/chat/conversations')['conversations']
            assert conversations[0]['id'] == 'legacy', conversations
            assert conversations[0]['title'] == legacy_chat['title']
            assert conversations[0]['updated'] == legacy_chat['updated']
            db_status = read_http(address + '/api/database')
            assert db_status == {'engine': 'sqlite_wal', 'attachments': 1, 'observations': 1, 'audit_events': 1}, db_status
            audit = read_http(address + '/api/audit?limit=1')['audit'][0]
            assert audit == imported_audit, audit
            observations = read_http(address + '/api/observations?job=legacy-job')['observations']
            assert observations == [{'job': 'legacy-job', 'data': {'cpu': 2, 'text': '历史观测'},
                                     'created': imported_observed_at}], observations
            assert read_http(address + '/api/observations?job=other') == {'observations': []}
            imported_chat = read_http(address + '/api/chat/conversations/legacy')
            assert imported_chat['title'] == legacy_chat['title']
            assert imported_chat['updated'] == legacy_chat['updated']
            turn = imported_chat['turns'][0]
            assert turn['status'] == 'succeeded' and turn['request_id'] == 'old1', turn
            assert post(address, '/api/chat/turns', old_turn)['answer'] == turn['answer']
            answer = post(address, '/api/chat/turns', {**old_turn, 'request_id': 'next', 'prompt': '请引用原附件'})
            assert answer['status'] == 'succeeded' and '历史附件内容' in answer['answer'], answer
            file = post(address, '/query', {'query_type': 'storage', 'query_data': {
                'operation_type': 'read', 'params': {'path': 'legacy.txt'},
            }})
            assert file['response']['response_message'] == 'original workspace file'
            documents = read_http(address + '/api/knowledge')['documents']
            assert any(doc['id'] == 'doc_legacy' and doc['revision'] == 2 for doc in documents)
            assert read_http(address + '/api/knowledge/search?q=%E7%BB%93%E6%99%B6')['sources'][0]['document_id'] == 'doc_legacy'
            assert (target / 'python-checkpoints' / f"{jobs['pricing']}.json").exists()
            with sqlite3.connect(target / 'contexts.sqlite3') as db:
                assert db.execute('SELECT reader FROM readers WHERE id=? ORDER BY reader', (context,)).fetchall() == [('legacy_owner',), ('legacy_reader',)]
            token = post(address, '/core/ipc/legacy_reader/issue-token', {})['token']
            page = post(address, '/core/ipc/legacy_reader/read-context', {'ctx_id': context, 'token': token})
            assert 'large legacy context' in page['slice'], page
            with urlopen(address + f"/api/jobs/{jobs['pricing']}/download", timeout=5) as response:
                assert response.status == 200 and response.read(2) == b'PK'
            interrupted_path = f"/api/jobs/{jobs['json_pointer']}"
            assert read_http(address + interrupted_path)['recovery_available']
            assert post(address, interrupted_path + '/resume', {})['id'] == jobs['json_pointer']
            resumed = wait_job(lambda: read_http(address + interrupted_path))
            assert resumed['status'] == 'succeeded' and resumed['resumed'], resumed
            assert resumed['execution_evidence']['model_calls_during_resume'] == 0
            audit = read_http(address + '/api/audit?limit=1')['audit'][0]
            assert (audit['job'], audit['action'], audit['decision']) == (jobs['json_pointer'], 'job.finish', 'succeeded'), audit
            sample = read_http(address + '/api/observations?job=' + jobs['json_pointer'])['observations'][0]['data']
            assert {'host', 'service', 'time'} == set(sample), sample
            with urlopen(address + interrupted_path + '/download', timeout=5) as response:
                assert response.read(2) == b'PK'
        with rust_server(target) as address:
            audits = read_http(address + '/api/audit')['audit']
            assert [row['job'] for row in audits] == [jobs['json_pointer'], answer['job_id'], imported_audit['job']], audits
            assert audits[-1] == imported_audit
            assert read_http(address + '/api/database')['observations'] == 3
        retiring_source = root / 'python-retiring'
        shutil.copytree(source, retiring_source)
        old_id = jobs['pricing']
        retiring_file = retiring_source / 'jobs' / f'{old_id}.json'
        stale_job = json.loads(retiring_file.read_text(encoding='utf-8'))
        stale_job['retiring'] = True
        retiring_file.write_text(json.dumps(stale_job, ensure_ascii=False), encoding='utf-8')
        (retiring_source / 'jobs' / f'{old_id}_delivery.zip').unlink()
        retired_target = root / 'rust-retiring'
        imported = subprocess.run([BIN, 'import-python-state', retiring_source, retired_target],
                                  capture_output=True, text=True, check=True)
        assert json.loads(imported.stdout)['archives'] == 0
        retired_snapshot = retired_target / 'python-checkpoints' / f'{old_id}.json'
        assert retired_snapshot.exists()
        with rust_server(retired_target) as address:
            try:
                read_http(address + f'/api/jobs/{old_id}')
            except HTTPError as error:
                assert error.code == 404
                error.close()
            else:
                raise AssertionError('legacy retiring job is visible')
            assert not retired_snapshot.exists()
        (source / 'jobs' / 'attachments' / f'{attachment}.bin').write_bytes(b'tampered')
        rejected = root / 'rejected'
        corrupt = subprocess.run([BIN, 'import-python-state', source, rejected], capture_output=True)
        assert corrupt.returncode != 0 and not rejected.exists(), corrupt.stdout
        check_shared_upgrade(root)
    print('Python history, attachments, ZIP, checkpoint, context ACL, LSFS, audit, observations and controlled resume imported')


if __name__ == '__main__':
    main()
