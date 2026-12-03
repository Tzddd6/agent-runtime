"""Exercise the old imports against the native services without the Python repository."""

from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import monotonic, sleep
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / 'python/legacy'), str(ROOT / 'python')]

from aios.config import ConfigManager, config
from aios.context import ContextStore
from aios.hooks.modules import fifo_scheduler, useCore, useMemoryManager, useStorageManager, useToolManager
from aios.ipc import IPCManager
from aios.memory import MemoryManager, MemoryNote
from aios.scheduler import FIFOScheduler, WorkflowEngine
from aios.scheduler.workflow_dispatch import WorkflowDispatchQueue
from aios.syscall import Syscall
from aios.syscall.llm import LLMSyscall
from cerebrum import AgentHub, AgentManifest, CerebrumClient, LLMQuery, StorageQuery, ToolQuery
from runtime import AIOSKernelRuntime, create_http_server


def check_memory(manager):
    first = manager.add_memory('granite minerals survey', user_id='geologist', agent_id='survey')
    second = manager.add_memory('granite minerals index', user_id='geologist', agent_id='survey')
    other = manager.add_memory('granite minerals hidden', user_id='other', agent_id='survey')
    assert isinstance(first, MemoryNote)
    assert manager.get_memory(first.memory_id).links == [second.memory_id]
    assert manager.latest_user_id == 'other' and manager.known_user_ids == {'geologist', 'other'}
    assert {note['id'] for note in manager.search_notes('granite', user_id='geologist', agent_id='survey')} == {
        first.memory_id, second.memory_id
    }
    assert len(manager.list_notes('geologist')) == 2 and len(manager.list_notes()) == 3
    assert manager.update_memory(second.memory_id, 'revised granite index').content == 'revised granite index'
    assert manager.remove_memory(other.memory_id)
    assert manager.get_memory(other.memory_id) is None and not manager.remove_memory(other.memory_id)
    assert manager.latest_user_id == 'other'


def check_hub(kernel):
    hub = AgentHub()
    manifest = AgentManifest('test/quota', 'Quota fixture', allowed_tools=['text.stats'])
    manifest.resource_quota.update(max_concurrent=1, max_model_calls=1, max_tokens=1024)

    def entry(client, _params):
        reply = client.llm_chat('ignored', [{'role': 'user', 'content': 'fixture'}])
        return reply['response'].status_code

    hub.publish(manifest, entry)
    first = hub.run_app(manifest.app_id, kernel, {})
    second = hub.run_app(manifest.app_id, kernel, {})
    assert (first['output'], second['output']) == (200, 429)
    allocation = first['acb_snapshot']
    assert allocation['max_concurrent'] == 1
    assert allocation['resource_limit'] == {'cpu_milli': 500, 'memory_bytes': 128 * 1024**2, 'pids': 8}
    assert allocation['model_calls_used'] == 1 and allocation['active_tasks'] == 0
    try:
        kernel.execute_request(manifest.app_id, ToolQuery(
            tool_calls=[{'name': 'text.stats', 'parameters': {'text': 'lease'}}], resources={'pids': 9}
        ))
    except HTTPError as error:
        assert error.code == 400
    else:
        raise AssertionError('Agent resource cap was ignored')

    plan = {'workflows': [{'id': 'quota', 'nodes': [
        {'id': 'too-large', 'agent': manifest.app_id, 'resources': {
            'cpu_milli': 250, 'memory_bytes': 64 * 1024**2, 'pids': 9
        }, 'operation': {'type': 'mock', 'response': 'should not run'}},
        {'id': 'allowed', 'agent': manifest.app_id, 'operation': {'type': 'mock', 'response': 'ran'}},
    ]}]}
    result = kernel._request('/workflows/run', plan)
    nodes = {node['id']: node for node in result['workflows'][0]['nodes']}
    assert nodes['too-large']['state'] == 'unschedulable' and nodes['allowed']['result'] == 'ran'


def check_workflow(kernel):
    engine = kernel.workflow_engine
    assert isinstance(engine, WorkflowEngine)
    write = StorageQuery(operation_type='write', params={'path': 'shared.txt', 'content': 'resident state'})
    assert kernel.execute_request('writer', write)['response'].status_code == 200
    tasks = [{'id': 'read', 'query': StorageQuery(operation_type='read', params={'path': 'shared.txt'})}]
    result = engine.run_workflow('legacy', tasks)
    assert result['successful'], result
    assert 'resident state' in str(result['results']['read'])
    assert engine.load_checkpoint('legacy')['states'] == {'read': 'succeeded'}
    resumed = engine.run_workflow('legacy', tasks, resume=True)
    assert resumed['attempts'] == {'read': 1}
    assert engine.recent_graphs()[0]['id'] == 'legacy'
    with ThreadPoolExecutor(max_workers=2) as workers:
        running = [workers.submit(engine.run_workflow, name, tasks) for name in ('left', 'right')]
        assert all(result.result()['successful'] for result in running)
    engine.purge_checkpoint('legacy')
    assert engine.load_checkpoint('legacy') is None


def check_context_ipc(kernel):
    store, mailbox = kernel.context_store, kernel.ipc_manager
    assert isinstance(store, ContextStore) and isinstance(mailbox, IPCManager)
    document = {'text': '工程资料'}
    reference = store.put('planner', document, authorized_agents=['reviewer'])
    assert store.put('planner', document) == reference
    assert store.get(reference, 'reviewer') == document
    assert store.read_page(reference, 'planner', 0, 4)['has_more']
    mailbox.send('reviewer', 'final-review', {}, context_refs=[reference], grant_refs=False)
    try:
        store.get(reference, 'final-review')
    except PermissionError:
        pass
    else:
        raise AssertionError('An opaque reference granted read access')

    output = {'result': 'callback result'}
    output_ref = 'ctx_' + sha256(b'{"result":"callback result"}').hexdigest()

    def produce(_task, _upstream, _attempt):
        return output

    def transfer(_task, _upstream, _attempt):
        assert store.get(output_ref, 'reviewer') == output
        receipt = mailbox.send('reviewer', 'final-review', {}, context_refs=[output_ref], request_id='delegate')
        assert mailbox.send('reviewer', 'final-review', {}, context_refs=[output_ref], request_id='delegate') == receipt
        return {'message_id': receipt['message_id']}

    workflow = kernel.workflow_engine.run_workflow('context-compat', [
        {'id': 'produce', 'agent': 'author', 'handler': produce},
        {'id': 'send', 'agent': 'reviewer', 'depends_on': ['produce'], 'handler': transfer},
    ])
    assert workflow['successful'], workflow
    assert workflow['context_refs']['produce'] == output_ref
    token = mailbox.issue_token('final-review')
    mailbox.verify_token('final-review', token)
    messages = mailbox.receive('final-review', token=token)
    assert messages[1]['message_id'] == workflow['results']['send']['message_id']
    assert not mailbox.receive('final-review', token=token, include_unacked=False)
    assert mailbox.ack('final-review', messages[1]['message_id'], token=token)
    assert store.get(output_ref, 'final-review') == output
    mailbox.revoke_token('final-review')
    for invalid in (token, None):
        try:
            mailbox.receive('final-review', token=invalid)
        except PermissionError:
            pass
        else:
            raise AssertionError('Revoked identity could still receive')

    native = kernel._request('/workflows/run', {'workflows': [{'id': 'context-compat', 'nodes': [
        {'id': 'report', 'agent': 'native-author', 'authorize_agents': [],
         'operation': {'type': 'mock', 'response': 'native report'}}
    ]}]})['workflows'][0]['context_refs']['report']
    kernel.workflow_engine.purge_checkpoint('context-compat')
    assert store.get(native, 'native-author') == 'native report'
    assert store.get(output_ref, 'final-review') == output

    def ipc(agent, operation, **body):
        return kernel._request(f'/core/ipc/{agent}/{operation}', body)

    sender = ipc('native-author', 'issue-token')['token']
    recipient = ipc('native-reader', 'issue-token')['token']
    ipc('native-author', 'send', token=sender,
        message={'request_id': 'native', 'recipient': 'native-reader', 'payload': {}, 'context_refs': [native]})
    page = ipc('native-reader', 'read-context', token=recipient, ctx_id=native)
    assert json.loads(page['slice']) == 'native report'
    store.release_agent('native-author')
    assert store.get(native, 'native-reader') == 'native report'


def check_shared_dispatch(kernel):
    engine = kernel.workflow_engine
    admission = kernel.scheduler.drf_controller
    queue = WorkflowDispatchQueue(admission, 'critical_path', slots=1, aging_seconds=5)
    other_queue = WorkflowDispatchQueue(admission, 'fifo', slots=2)
    entered, release = Event(), Event()
    order = []

    def hold(*_):
        entered.set()
        assert release.wait(5)
        return {'held': True}

    def record(task, _upstream, _attempt):
        order.append(task['id'])
        return {'task': task['id']}

    now = monotonic()
    with ThreadPoolExecutor(max_workers=3) as pool:
        blocker = pool.submit(engine.run_workflow, 'dispatch-blocker', [
            {'id': 'blocker', 'handler': hold, 'resources': {'cpu_milli': 4000}},
        ], dispatch_queue=queue)
        try:
            assert entered.wait(4)
            assert admission.snapshot()['used']['cpu_milli'] == 4000
            slow = pool.submit(engine.run_workflow, 'dispatch-later', [
                {'id': 'later', 'handler': record, 'estimate_seconds': .2},
            ], dispatch_queue=queue, deadline_at=now+60)
            urgent = pool.submit(engine.run_workflow, 'dispatch-urgent', [
                {'id': 'root', 'handler': record, 'estimate_seconds': .1},
                {'id': 'tail', 'handler': record, 'estimate_seconds': .2, 'depends_on': ['root']},
                {'id': 'side', 'handler': record, 'estimate_seconds': .02},
            ], dispatch_queue=queue, deadline_at=now+10, context_holder='retained-output')
            until = monotonic() + 4
            while queue.snapshot()['waiting'] < 3 and monotonic() < until:
                sleep(.005)
            assert queue.snapshot()['waiting'] == 3
            for name, busy in [('full-slot', queue), ('full-resources', other_queue)]:
                try:
                    engine.run_workflow(name, [{'id': name, 'handler': record}],
                                        dispatch_queue=busy, admission_timeout=.03)
                except TimeoutError:
                    pass
                else:
                    raise AssertionError(f'{name} should have timed out waiting for admission')
            assert queue.snapshot()['waiting'] == 3 and other_queue.snapshot()['waiting'] == 0
            assert order == []
        finally:
            release.set()
        assert blocker.result(timeout=5)['successful']
        result = urgent.result(timeout=5)
        assert result['deadline_met']
        first = next(event for event in result['events'] if event['state'] == 'running')
        assert first['dispatch']['path_ms'] == 300 and first['dispatch']['reason'] == 'slack'
        assert slow.result(timeout=5)['successful']
    assert order == ['root', 'tail', 'side', 'later'], order
    assert queue.peak_active == 1 and queue.snapshot()['active'] == 0
    assert not any(admission.snapshot()['used'].values())

    paused = [{'id': 'paused-agent', 'handler': record}]
    admission.pause_agent('paused-agent')
    try:
        engine.run_workflow('pause-timeout', paused, admission_timeout=.03)
    except TimeoutError:
        pass
    else:
        raise AssertionError('A paused agent bypassed the admission deadline')
    with ThreadPoolExecutor(max_workers=1) as pool:
        resuming = pool.submit(engine.run_workflow, 'pause-resume', paused, dispatch_queue=queue)
        sleep(.03)
        assert not resuming.done()
        admission.resume_agent('paused-agent')
        assert resuming.result(timeout=3)['successful']
    late = engine.run_workflow('missed-deadline', paused, dispatch_queue=queue, deadline_at=monotonic()-1)
    assert late['successful'] and late['deadline_met'] is False

    context = result['context_refs']['root']
    assert kernel.context_store.get(context, 'tail') == {'task': 'root'}
    engine.purge_checkpoint('dispatch-urgent')
    assert kernel.context_store.get(context, 'tail') == {'task': 'root'}
    kernel.context_store.release_agent('retained-output')
    try:
        kernel.context_store.get(context, 'tail')
    except PermissionError:
        pass
    else:
        raise AssertionError('A released explicit context holder retained the output')


def check_workflow_disconnect(kernel):
    engine = kernel.workflow_engine
    queue = WorkflowDispatchQueue(kernel.scheduler.drf_controller, 'fifo', slots=1)
    submission = {
        'workflow': {'workflow_id': 'lost-callback', 'tasks': [{'id': 'unconfirmed', 'handler': 'fixture'}]},
        'checkpoint': str(engine._state('lost-callback')),
        'config': {'slots': 1, 'per_workflow': 1, 'policy': 'drf'},
        'resume': False, 'options': {'shared_policy': queue.policy}, 'queue': queue._submission(),
    }
    headers = {'Content-Type': 'application/json', 'X-AgentRT-SDK-Token': kernel._sdk_token}
    request = Request(kernel.address + '/core/sdk/workflow', json.dumps(submission).encode(), headers)
    with urlopen(request, timeout=5) as stream:
        assert json.loads(stream.readline())['kind'] == 'session'
        assert json.loads(stream.readline())['kind'] == 'callback'
        assert queue.snapshot()['active'] == 1
    deadline = monotonic() + 4
    while engine.load_checkpoint('lost-callback')['states']['unconfirmed'] == 'running' and monotonic() < deadline:
        sleep(.005)
    assert queue.snapshot()['active'] == 0
    assert engine.load_checkpoint('lost-callback')['states'] == {'unconfirmed': 'needs_reconciliation'}
    next_workflow = engine.run_workflow('after-lost-callback', [{'id': 'safe', 'handler': lambda *_: {}}],
                                        dispatch_queue=queue, admission_timeout=.4)
    assert next_workflow['successful']


def main():
    assert ConfigManager() is config
    assert isinstance(LLMSyscall('agent', LLMQuery()), Syscall)
    for key in ('AIOS_MODEL_NAME', 'AIOS_MODEL_API_KEY', 'AIOS_MODEL_BASE_URL', 'DEEPSEEK_API_KEY'):
        os.environ.pop(key, None)
    with TemporaryDirectory() as directory, AIOSKernelRuntime(storage_root=Path(directory) / 'store') as kernel:
        check_memory(kernel.memory_manager)
        check_hub(kernel)
        check_workflow(kernel)
        check_context_ipc(kernel)
        check_shared_dispatch(kernel)
        check_workflow_disconnect(kernel)
        for service, operation in [('memory', 'list'), ('context', 'stats'), ('ipc', 'snapshot')]:
            try:
                kernel._request(f'/core/sdk/{service}', {'operation': operation})
            except HTTPError as error:
                assert error.code == 403
            else:
                raise AssertionError(f'{service} accepted a request without the SDK credential')
        with create_http_server(kernel, port=0) as server:
            worker = Thread(target=server.serve_forever)
            worker.start()
            try:
                endpoint = f'http://127.0.0.1:{server.server_port}'
                with urlopen(endpoint) as response:
                    assert json.load(response)['kernel'] == 'AIOS'
                response = CerebrumClient(kernel_url=endpoint).llm_chat('legacy-api', [
                    {'role': 'user', 'content': 'compatibility bridge'}
                ])
                assert response['response']['response_message'].endswith('compatibility bridge')
            finally:
                server.shutdown()
                worker.join()
    manager = MemoryManager()
    try:
        check_memory(manager)
    finally:
        manager.cleanup()
    with TemporaryDirectory() as directory, fifo_scheduler(
        llm=useCore([{'name': 'mock-aios-core', 'backend': 'mock'}]),
        memory_manager=useMemoryManager(memory_limit=16),
        storage_manager=useStorageManager(directory),
        tool_manager=useToolManager(),
        log_mode='silent',
    ) as scheduler:
        assert isinstance(scheduler, FIFOScheduler)
        response = CerebrumClient().memory_op('legacy-scheduler', 'add_memory', {'content': 'x' * 17})
        assert response['response'].status_code == 500
        assert scheduler.kernel.status_snapshot()['components']['memory_limit_bytes'] == 16
    print('Legacy objects, shared dispatch, deadline and admission limits, contexts and IPC passed')


if __name__ == '__main__':
    main()
