"""Local Python workflow client for the Rust AIOS runtime."""

from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import marshal
import os
from pathlib import Path
import subprocess
import tempfile
from threading import Lock
from types import CodeType
from urllib.error import HTTPError
from urllib.request import Request, urlopen


DEFAULT_BINARY = Path(__file__).resolve().parents[2] / 'target/release/rust-runtime'
WORKFLOW_DISPATCH_POLICIES = ('fifo', 'drf', 'critical_path')
TASK_FIELDS = {
    'id', 'agent', 'depends_on', 'estimate_seconds', 'max_retries', 'resources',
    'query', 'query_type', 'query_data', 'contract', 'wire_into', 'spawn_tasks',
    'authorize_agents', 'evidence', 'recover_after_interrupt', 'replay_safe',
    'context_byte_budget', 'handler',
}


class WorkflowInterrupted(RuntimeError):
    def __init__(self, receipt):
        super().__init__('Workflow callback was interrupted before execution')
        self.receipt = receipt


class WorkflowNeedsReconciliation(RuntimeError):
    """Signal that the operation outcome must be reconciled before retrying."""


def _fingerprint(handler):
    code = getattr(handler, '__code__', None)
    if code is None:
        raise ValueError('Workflow handlers must be inspectable Python functions')
    fields = (type(None), bool, int, float, str)
    closure = []
    for cell in handler.__closure__ or ():
        try:
            value = cell.cell_contents
        except ValueError:
            continue
        closure.append(value if type(value) in fields else None)
    defaults = [value if type(value) in fields else None for value in handler.__defaults__ or ()]
    keywords = {key: value if type(value) in fields else None for key, value in (handler.__kwdefaults__ or {}).items()}
    signature = json.dumps([closure, defaults, keywords], sort_keys=True).encode()
    return hashlib.sha256(marshal.dumps(code) + signature).hexdigest()


def _legacy_plan_signature(tasks):
    def code_signature(code):
        constants = [code_signature(item) if isinstance(item, CodeType) else repr(item) for item in code.co_consts]
        return [code.co_code.hex(), code.co_names, code.co_varnames, constants]

    def normalize(value):
        if callable(value):
            code = getattr(value, '__code__', None)
            if code is None:
                raise ValueError('Recovery requires inspectable handlers')
            captured = [cell.cell_contents for cell in getattr(value, '__closure__', None) or ()
                        if isinstance(cell.cell_contents, (str, int, float, bool, type(None))) ]
            return {'code': code_signature(code), 'captured': captured}
        if hasattr(value, 'to_dict'):
            return normalize(value.to_dict())
        if isinstance(value, dict):
            return {key: normalize(item) for key, item in value.items()}
        if isinstance(value, (list, tuple)):
            return [normalize(item) for item in value]
        return value

    payload = json.dumps(normalize(tasks), ensure_ascii=False, sort_keys=True)
    return hashlib.sha256(payload.encode()).hexdigest()


def _verify_python_snapshot(state, workflow_id, tasks, ready_policy, shared_policy):
    if state is None or not isinstance(workflow_id, str) or not workflow_id or not all(
        char.isascii() and (char.isalnum() or char in '-_') for char in workflow_id
    ):
        raise ValueError('Python snapshot adoption requires a valid workflow ID and imported state')
    snapshot = Path(state) / 'python-checkpoints' / f'{workflow_id}.json'
    if snapshot.is_symlink() or snapshot.stat().st_size > 16 * 1024 ** 2:
        raise ValueError('invalid imported Python snapshot')
    saved = json.loads(snapshot.read_text(encoding='utf-8'))
    actual = _legacy_plan_signature(tasks)
    if shared_policy is not None:
        expected = f'shared:{shared_policy}:{actual}'
    else:
        expected = f'fifo:{actual}' if ready_policy == 'fifo' else actual
    if saved.get('plan_signature') != expected:
        raise WorkflowNeedsReconciliation('Python task plan or dispatch policy changed or cannot be verified')
    return expected


class _Callbacks:
    def __init__(self, handlers, byte_budget):
        self.handlers = {_fingerprint(handler): handler for handler in handlers}
        self.tasks = {}
        self.byte_budget = byte_budget
        self.lock = Lock()

    def encode(self, task):
        original = dict(task)
        wire = dict(original)
        wire['id'] = str(wire['id'])
        if 'depends_on' in wire:
            wire['depends_on'] = [str(node) for node in wire['depends_on']]
        if 'wire_into' in wire:
            wire['wire_into'] = [str(node) for node in wire['wire_into']]
        wire.setdefault('context_byte_budget', self.byte_budget)
        wire.setdefault('agent', wire['id'])
        query = wire.get('query')
        if hasattr(query, 'to_dict'):
            wire['query'] = query.to_dict()
        handler = wire.get('handler')
        if callable(handler):
            identity = _fingerprint(handler)
            extra = {key: wire.pop(key) for key in tuple(wire) if key not in TASK_FIELDS}
            if extra:
                wire['callback_data'] = extra
            with self.lock:
                self.handlers[identity] = handler
                self.tasks.setdefault((wire['id'], identity), original)
            wire['handler'] = identity
        elif handler is not None:
            raise TypeError('Workflow handler must be a callable')
        else:
            wire.pop('handler', None)
        if wire.get('spawn_tasks') is not None:
            wire['spawn_tasks'] = [self.encode(child) for child in wire['spawn_tasks']]
        return wire

    def invoke(self, frame):
        node = frame['task']
        with self.lock:
            handler = self.handlers.get(frame['handler'])
            original = self.tasks.get((node['id'], frame['handler']))
        if handler is None:
            raise WorkflowNeedsReconciliation('Saved workflow callback was not registered')
        task = dict(original or node)
        if node['operation']['type'] == 'task':
            task.update(node['operation']['options'].get('callback_data') or {})
        task.update(id=node['id'], depends_on=node['depends_on'], agent=node['agent'], handler=handler)
        output = handler(task, frame['upstream'], frame['attempt'])
        if isinstance(output, dict) and isinstance(output.get('spawn_tasks'), list):
            output = {**output, 'spawn_tasks': [self.encode(child) for child in output['spawn_tasks']]}
        return output


def _callback_reply(callbacks, frame):
    response = {'id': frame['id']}
    try:
        response.update(status='succeeded', result=callbacks.invoke(frame))
        return json.dumps(response, ensure_ascii=False, allow_nan=False)
    except BaseException as error:
        if isinstance(error, WorkflowInterrupted) or type(error).__name__ == 'WorkflowInterrupted':
            response = {'id': frame['id'], 'status': 'interrupted', 'receipt': getattr(error, 'receipt', None)}
        else:
            reconcile = (not isinstance(error, Exception) or isinstance(error, WorkflowNeedsReconciliation)
                         or type(error).__name__ == 'WorkflowNeedsReconciliation')
            response = {'id': frame['id'], 'status': 'needs_reconciliation' if reconcile else 'failed',
                        'error': str(error)}
        return json.dumps(response, ensure_ascii=False, default=str)


def _completed_frame(source, reply, max_workers):
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        for line in source:
            frame = json.loads(line)
            if frame['kind'] == 'callback':
                pool.submit(reply, frame)
            else:
                return frame
    return None


def _workflow_result(frame, workflow_id):
    if frame['kind'] == 'needs_reconciliation':
        raise WorkflowNeedsReconciliation(frame['error'])
    if frame['kind'] == 'admission_timeout':
        raise TimeoutError(frame['error'])
    if frame['kind'] != 'result':
        raise RuntimeError(frame.get('error', 'Rust workflow ended without a result'))
    result = frame['result']
    workflow = result['workflows'][0]
    nodes = workflow['nodes']
    states = {node['id']: ('isolated_skipped' if node['state'] == 'blocked' else node['state']) for node in nodes}
    graph = [{**node, 'state': states[node['id']]} for node in workflow.get('graph', [])]
    return {**workflow, 'workflow_id': workflow_id, 'context_stats': result['context_store'],
            'states': states, 'graph': graph,
            'attempts': {node['id']: node['attempts'] for node in nodes},
            'results': {node['id']: node['result'] if node['state'] == 'succeeded' else {'error': node['error']}
                        for node in nodes if node['state'] in ('succeeded', 'failed', 'unschedulable')},
            'context_refs': workflow.get('context_refs', {}), 'events': workflow.get('events', [])}


def _run_resident_workflow(kernel, workflow_id, tasks, *, checkpoint, resume, adopt, max_workers,
                           ready_policy, byte_budget_per_dep, options, queue=None):
    callbacks = _Callbacks((), byte_budget_per_dep)
    signature = None
    if adopt:
        signature = _verify_python_snapshot(kernel.storage_root, workflow_id, tasks, ready_policy,
                                            options.get('shared_policy'))
    submission = {
        'workflow': {'workflow_id': workflow_id, 'tasks': [callbacks.encode(task) for task in tasks]},
        'config': {'slots': max_workers, 'per_workflow': max_workers, 'policy': ready_policy},
        'checkpoint': os.fspath(checkpoint) if checkpoint is not None else None,
        'resume': resume, 'python_plan_signature': signature, 'options': options, 'queue': queue,
    }
    headers = {'Content-Type': 'application/json', 'X-AgentRT-SDK-Token': kernel._sdk_token}
    address = kernel.address + '/core/sdk/workflow'
    request = Request(address, json.dumps(submission, ensure_ascii=False, allow_nan=False).encode(), headers)
    try:
        response = urlopen(request)
    except HTTPError as error:
        if error.code in (400, 422):
            with error:
                raise ValueError(error.read().decode()) from error
        raise
    with response:
        line = response.readline()
        session = json.loads(line) if line else {}
        if session.get('kind') != 'session':
            raise RuntimeError('Rust workflow session did not start')
        session_url = address + '/' + session['id']

        def reply(frame):
            wire = _callback_reply(callbacks, frame).encode()
            try:
                with urlopen(Request(session_url + '/reply', wire, headers), timeout=60) as result:
                    result.read()
            except OSError:
                with urlopen(Request(session_url + '/cancel', b'{}', headers), timeout=5):
                    pass

        result = _completed_frame(response, reply, max_workers)
    if result is None:
        raise WorkflowNeedsReconciliation('Rust workflow connection closed before a result was confirmed')
    return _workflow_result(result, workflow_id)


def run_workflow(workflow_id, tasks, *, binary=DEFAULT_BINARY, state=None, resume=False,
                 max_workers=4, ready_policy='drf', byte_budget_per_dep=512, handlers=(),
                 adopt_python_snapshot=False, kernel_port=None, _kernel_sdk_token=None,
                 shared_policy=None, deadline_at=None, admission_timeout=None, context_holder=None):
    """Execute Cerebrum queries and caller-owned callbacks in one Rust DAG."""
    signature = None
    if shared_policy is not None and shared_policy not in WORKFLOW_DISPATCH_POLICIES:
        raise ValueError('invalid shared dispatch policy')
    if adopt_python_snapshot:
        if not resume:
            raise ValueError('Python snapshot adoption requires resume=True')
        signature = _verify_python_snapshot(state, workflow_id, tasks, ready_policy, shared_policy)
    callbacks = _Callbacks(handlers, byte_budget_per_dep)
    request = {'config': {'slots': max_workers, 'per_workflow': max_workers, 'policy': ready_policy},
               'workflows': [{'workflow_id': workflow_id, 'tasks': [callbacks.encode(task) for task in tasks]}],
               'resume': resume, 'adopt_python_snapshot': adopt_python_snapshot}
    options = {'shared_policy': shared_policy, 'deadline_at': deadline_at,
               'admission_timeout': admission_timeout, 'context_holder': context_holder}
    if any(value is not None for value in options.values()):
        request['callback_options'] = options
        if signature is not None:
            request['python_plan_signature'] = signature
    send_lock = Lock()
    with tempfile.TemporaryDirectory(prefix='rust-workflow-') as directory:
        source = Path(directory) / 'workflow.json'
        source.write_text(json.dumps(request, ensure_ascii=False, allow_nan=False), encoding='utf-8')
        command = [binary, 'workflow-callbacks', source]
        if state is not None:
            command.extend(['--state', state])
        if kernel_port is not None:
            command.extend(['--kernel-port', str(kernel_port)])
        environment = None
        if _kernel_sdk_token is not None:
            environment = {**os.environ, 'AIOS_LOCAL_SDK_TOKEN': _kernel_sdk_token}
            # The resident kernel owns the delegated cgroup and executes all system calls.
            environment.pop('AIOS_CGROUP_ROOT', None)
        with tempfile.TemporaryFile(mode='w+', encoding='utf-8') as diagnostics, subprocess.Popen(
            command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=diagnostics,
            text=True, encoding='utf-8', env=environment,
        ) as process:
            def reply(frame):
                wire = _callback_reply(callbacks, frame)
                try:
                    with send_lock:
                        process.stdin.write(wire + '\n')
                        process.stdin.flush()
                except BrokenPipeError:
                    pass

            try:
                result = _completed_frame(process.stdout, reply, max_workers)
            finally:
                process.stdin.close()
            status = process.wait()
            if status or result is None:
                diagnostics.seek(0)
                raise RuntimeError(diagnostics.read().strip() or 'Rust workflow exited without a result')

    return _workflow_result(result, workflow_id)


from .compat import (
    AIOSKernelRuntime, AutoTool, BaseContextManager, ConfigManager, LLMSyscall, MemorySyscall, Query, Response,
    SimpleContextManager, StorageSyscall, Syscall, SyscallExecutor, TaskScope, ToolInstance, ToolSyscall,
)
from .hooks import (
    BaseScheduler, SyscallWrapper, fifo_scheduler, fifo_scheduler_nonblock, rr_scheduler,
    rr_scheduler_nonblock, useCore, useLLMRequestQueue, useMemoryManager, useMemoryRequestQueue,
    useStorageManager, useStorageRequestQueue, useSysCall, useToolManager, useToolRequestQueue,
)
from .utils import SchedulerLogger, generator_tool_call_id, status_print
