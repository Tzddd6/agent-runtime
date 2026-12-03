"""Python object interfaces for callers using the original package paths."""

import atexit
from collections import OrderedDict
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import asdict, dataclass, fields
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from math import isfinite
from pathlib import Path
import re
import subprocess
from threading import Lock
from types import SimpleNamespace
from urllib.parse import quote
from uuid import uuid4

from . import WORKFLOW_DISPATCH_POLICIES, WorkflowInterrupted, _run_resident_workflow
from .compat import AIOSKernelRuntime, ConfigManager
from .hooks import BaseScheduler, SyscallWrapper, _KINDS, _queue_hook


class SharedConfigManager(ConfigManager):
    """Keep the no-argument configuration shared across legacy imports."""

    _instance = None
    _defaults = deepcopy(ConfigManager._defaults)
    _defaults['api_keys'] = dict.fromkeys(('openai', 'deepseek', 'gemini', 'anthropic'), '')
    _defaults['llms']['models'].append({
        'name': 'deepseek-chat', 'backend': 'deepseek', 'hostname': 'https://api.deepseek.com/v1',
    })

    def __new__(cls, path=None):
        if path is not None:
            return super().__new__(cls)
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self, path=None):
        if not hasattr(self, 'config'):
            super().__init__(path)

    def load_config(self):
        try:
            super().load_config()
        except ModuleNotFoundError as error:
            if error.name != 'yaml':
                raise

    refresh = load_config

    def save_config(self):
        try:
            super().save_config()
        except ModuleNotFoundError as error:
            if error.name != 'yaml':
                raise

    def get_mcp_server_script_path(self):
        from aios.tool import mcp_server
        return mcp_server.__file__


@dataclass
class ResourceVector:
    cpu_milli: int = 250
    memory_bytes: int = 64 * 1024 * 1024
    pids: int = 4


class AdmissionController:
    def __init__(self, kernel):
        self.kernel = kernel

    def register_agent(self, agent_name, max_concurrent=4, max_model_calls=100,
                       max_tokens=200_000, resource_limit=None):
        resources = resource_limit if resource_limit is not None else ResourceVector(4000, 1024**3, 128)
        limits = {'resources': asdict(resources), 'max_concurrent': max_concurrent,
                  'max_model_calls': max_model_calls, 'max_tokens': max_tokens}
        agent = self.kernel._request(f'/core/agents/{quote(agent_name, safe="")}/limits', limits)['agent']
        return self._control_block(agent_name, agent)

    @staticmethod
    def _control_block(agent_name, agent):
        from aios.scheduler.drf_admission import AgentControlBlock

        values = {field.name: agent[field.name] for field in fields(AgentControlBlock)
                  if agent.get(field.name) is not None}
        for name in ('allocated', 'resource_limit'):
            if name in values:
                values[name] = ResourceVector(**values[name])
        return AgentControlBlock(agent_name=agent_name, **values)

    def get_or_create_agent(self, agent_name):
        agent = self.snapshot()['agents'].get(agent_name)
        return self.register_agent(agent_name) if agent is None else self._control_block(agent_name, agent)

    def snapshot(self):
        return self.kernel.status_snapshot()['drf_resources']

    def _control(self, name, operation):
        self.kernel._request(f'/api/aios/agents/{quote(name, safe="")}/{operation}', {})
        return self._control_block(name, self.snapshot()['agents'][name])

    def set_existing_agent_paused(self, name, paused):
        return self._control(name, 'pause' if paused else 'resume').state

    def pause_agent(self, name):
        self.get_or_create_agent(name)
        return self._control(name, 'pause')

    def resume_agent(self, name):
        return self._control(name, 'resume')

    def terminate_agent(self, name, ipc_manager=None):
        return self._control(name, 'terminate')


class LegacyScheduler(BaseScheduler):
    def __init__(self, llm, memory_manager, storage_manager, tool_manager, log_mode='console',
                 get_llm_syscall=None, get_memory_syscall=None, get_storage_syscall=None,
                 get_tool_syscall=None, *, batch_interval=.02, time_slice=.05):
        modules = (llm, memory_manager, storage_manager, tool_manager)
        readers = (get_llm_syscall, get_memory_syscall, get_storage_syscall, get_tool_syscall)
        super().__init__(self.policy, modules,
                         [read or _queue_hook(kind)[1] for kind, read in zip(_KINDS, readers)],
                         log_mode, batch_interval=batch_interval, time_slice=time_slice)
        self.drf_controller = AdmissionController(self.kernel)

    def start(self):
        super().start()
        with _default_lock:
            if self.kernel not in _scheduler_kernels:
                _scheduler_kernels.append(self.kernel)
        return self

    def stop(self):
        with _default_lock:
            if self.kernel in _scheduler_kernels:
                _scheduler_kernels.remove(self.kernel)
        super().stop()


class FIFOScheduler(LegacyScheduler):
    policy = 'fifo'

    def __init__(self, llm, memory_manager, storage_manager, tool_manager, log_mode='console',
                 get_llm_syscall=None, get_memory_syscall=None, get_storage_syscall=None,
                 get_tool_syscall=None, batch_interval=.02):
        super().__init__(llm, memory_manager, storage_manager, tool_manager, log_mode,
                         get_llm_syscall, get_memory_syscall, get_storage_syscall, get_tool_syscall,
                         batch_interval=batch_interval)
        self.batch_interval = batch_interval


class RRScheduler(LegacyScheduler):
    policy = 'rr'

    def __init__(self, *args, time_slice=.05, **kwargs):
        super().__init__(*args, time_slice=time_slice, **kwargs)
        self.time_slice = time_slice
        self.context_manager = self.llm.context_manager


@contextmanager
def fifo_scheduler(**kwargs):
    scheduler = FIFOScheduler(**kwargs)
    try:
        yield scheduler.start()
    finally:
        scheduler.stop()


@contextmanager
def rr_scheduler(**kwargs):
    scheduler = RRScheduler(**kwargs)
    try:
        yield scheduler.start()
    finally:
        scheduler.stop()


def validate_contract(output, contract):
    if not contract:
        return True, None
    if contract.get('non_empty') and (output is None or output == '' or output == {} or output == []):
        return False, 'Contract violation: result must be non-empty'
    required = contract.get('required_keys', [])
    if contract.get('type') == 'dict' or required:
        if isinstance(output, str):
            try:
                output = json.loads(output)
            except ValueError:
                return False, 'Contract violation: output is not valid JSON object'
        if not isinstance(output, dict):
            return False, 'Contract violation: output must be a dictionary/JSON object'
        for key in required:
            if output.get(key) in (None, ''):
                return False, f"Contract violation: missing or empty required key '{key}'"
    return True, None


class WorkflowDispatchQueue:
    """Identify a shared dispatch queue owned by the resident Rust kernel."""

    def __init__(self, admission, policy, *, slots=4, aging_seconds=.350):
        if policy not in WORKFLOW_DISPATCH_POLICIES or type(slots) is not int or not 1 <= slots <= 32:
            raise ValueError('Invalid shared dispatch policy or worker capacity')
        if not isfinite(aging_seconds) or aging_seconds <= 0:
            raise ValueError('Aging time must be positive and finite')
        self.admission = admission
        self.policy = policy
        self.slots = slots
        self.aging_seconds = aging_seconds
        self._id = uuid4().hex

    def _submission(self):
        return {'id': self._id, 'slots': self.slots, 'aging_ms': max(1, round(self.aging_seconds * 1000))}

    def snapshot(self):
        kernel = self.admission.kernel
        return kernel._request(f'/core/sdk/workflow/{self._id}/queue',
                               headers={'X-AgentRT-SDK-Token': kernel._sdk_token})

    @property
    def peak_active(self):
        return self.snapshot()['peak_active']


class WorkflowEngine:
    """Retain the workflow object API while executing each DAG in Rust."""

    def __init__(self, kernel, checkpoint_dir=None):
        self.kernel = kernel
        self.checkpoint_dir = checkpoint_dir
        self._lock = Lock()
        self._active = set()
        self._graphs = OrderedDict()

    @staticmethod
    def _validate_id(workflow_id):
        if not isinstance(workflow_id, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]{0,95}', workflow_id):
            raise ValueError('Invalid workflow identifier')

    def _checkpoint(self, operation, workflow_id):
        if self.checkpoint_dir is None:
            return None
        result = subprocess.run([self.kernel.binary, 'workflow-checkpoint', operation,
                                 self._state(workflow_id), workflow_id], capture_output=True, text=True)
        if result.returncode:
            raise RuntimeError(result.stderr.strip())
        return json.loads(result.stdout) if result.stdout else None

    def _imported_snapshot(self, workflow_id):
        if self.checkpoint_dir is None or self.kernel.storage_root is None:
            return None
        snapshot = Path(self.kernel.storage_root) / 'python-checkpoints' / f'{workflow_id}.json'
        return snapshot if snapshot.exists() or snapshot.is_symlink() else None

    def _state(self, workflow_id):
        return Path(self.checkpoint_dir) / workflow_id if self.checkpoint_dir is not None else None

    def recent_graphs(self):
        with self._lock:
            return json.loads(json.dumps(list(reversed(self._graphs.values()))))

    def load_checkpoint(self, workflow_id):
        self._validate_id(workflow_id)
        saved = self._checkpoint('show', workflow_id)
        if saved is None:
            snapshot = self._imported_snapshot(workflow_id)
            if snapshot is None:
                return None
            if snapshot.is_symlink() or snapshot.stat().st_size > 16 * 1024**2:
                raise ValueError('invalid imported Python snapshot')
            return json.loads(snapshot.read_text(encoding='utf-8'))
        nodes = saved['nodes']
        states = {node['id']: 'isolated_skipped' if node['state'] == 'blocked' else node['state'] for node in nodes}
        results = {node['id']: node['result'] if node['state'] == 'succeeded' else {'error': node.get('error')}
                   for node in nodes if node['state'] in ('succeeded', 'failed', 'unschedulable')}
        return {'states': states, 'results': results, 'events': saved['events'],
                'context_refs': {node['id']: node['context_ref'] for node in nodes if node.get('context_ref')}}

    def purge_checkpoint(self, workflow_id):
        self._validate_id(workflow_id)
        with self._lock:
            if workflow_id in self._active:
                raise RuntimeError('Cannot purge an active workflow')
            self._active.add(workflow_id)
        try:
            if self._imported_snapshot(workflow_id) is not None:
                result = subprocess.run([self.kernel.binary, 'workflow-checkpoint', 'discard-imported',
                                         self.kernel.storage_root, workflow_id], capture_output=True, text=True)
                if result.returncode:
                    raise RuntimeError(result.stderr.strip())
            self._checkpoint('purge', workflow_id)
            if self.kernel.address is not None:
                holder = 'sdk:' + json.dumps(('workflow', workflow_id), separators=(',', ':'))
                self.kernel.context_store.release_agent(holder)
            with self._lock:
                self._graphs.pop(workflow_id, None)
        finally:
            with self._lock:
                self._active.remove(workflow_id)

    def run_workflow(self, workflow_id, tasks, resume=False, byte_budget_per_dep=512, max_workers=4,
                     admission_timeout=30.0, ready_policy='drf', *, context_holder=None,
                     dispatch_queue=None, deadline_at=None):
        self._validate_id(workflow_id)
        if ready_policy not in ('drf', 'fifo'):
            raise ValueError('ready_policy must be drf or fifo')
        if type(max_workers) is not int or not 1 <= max_workers <= 32:
            raise ValueError('max_workers must be between 1 and 32')
        if not 0 < admission_timeout <= 300:
            raise ValueError('admission_timeout must be between 0 and 300')
        if dispatch_queue is not None and (
            not isinstance(dispatch_queue, WorkflowDispatchQueue)
            or dispatch_queue.admission is not self.kernel.scheduler.drf_controller
        ):
            raise ValueError("Shared dispatch must use this kernel's resource admission controller")
        if deadline_at is not None and (dispatch_queue is None or not isfinite(deadline_at)):
            raise ValueError('A finite monotonic deadline requires shared dispatch')
        if context_holder is not None and (not isinstance(context_holder, str) or len(context_holder.encode()) > 256):
            raise ValueError('Invalid context holder')
        if self.kernel.address is None:
            raise RuntimeError('Kernel scheduler is stopped')
        with self._lock:
            if workflow_id in self._active:
                raise ValueError('Workflow is already running')
            self._active.add(workflow_id)
        try:
            imported = self._imported_snapshot(workflow_id) is not None
            if imported and not resume:
                raise ValueError('Workflow already has an imported checkpoint; resume or purge it')
            saved = resume and self._checkpoint('show', workflow_id) is not None
            report = _run_resident_workflow(
                self.kernel, workflow_id, tasks, checkpoint=self._state(workflow_id),
                resume=bool(saved or imported), adopt=imported and not saved, max_workers=max_workers,
                ready_policy=ready_policy, byte_budget_per_dep=byte_budget_per_dep,
                options={'shared_policy': dispatch_queue.policy if dispatch_queue else None,
                         'deadline_at': deadline_at, 'admission_timeout': admission_timeout,
                         'context_holder': context_holder},
                queue=dispatch_queue._submission() if dispatch_queue else None,
            )
            nodes = report['graph']
            with self._lock:
                self._graphs[workflow_id] = {'id': workflow_id, 'nodes': nodes[:100], 'truncated': len(nodes) > 100}
                self._graphs.move_to_end(workflow_id)
                if len(self._graphs) > 20:
                    self._graphs.popitem(last=False)
            interrupted = next((node for node in report['nodes'] if node['state'] == 'interrupted'), None)
            if interrupted is not None:
                raise WorkflowInterrupted(interrupted.get('interruption_receipt'))
            return report
        finally:
            with self._lock:
                self._active.remove(workflow_id)


class WorkerIsolation:
    """Run the isolation probe used by the legacy project verification script."""

    def __init__(self, kernel):
        self.kernel = kernel

    def create_syscall_slice(self, agent_name, syscall_id, cpu_milli=1000,
                             memory_bytes=256 * 1024 * 1024, pids_max=32):
        limits = {'cpu_milli': cpu_milli, 'memory_bytes': memory_bytes, 'pids_max': pids_max}
        status = self.kernel.status_snapshot()
        mode = 'admission_only'
        if status['components']['cgroup_v2_enabled']:
            reply = self.kernel._request('/query', {'agent_name': agent_name, 'query_type': 'tool', 'query_data': {
                'resources': {'cpu_milli': cpu_milli, 'memory_bytes': memory_bytes, 'pids': pids_max},
                'tool_calls': [{'name': 'text.stats', 'parameters': {'text': 'isolation probe'}}],
            }})['response']
            worker = reply.get('metadata', {}).get('worker', {})
            if reply['status_code'] != 200 or worker.get('enforcement') != 'cgroup_v2' or not worker.get('reclaimed'):
                raise RuntimeError('Native Worker isolation probe failed')
            mode = 'cgroup_v2_enforced'
        return {'mode': mode, 'agent': agent_name, 'syscall_id': syscall_id, 'limits': limits}


class LegacyRuntime(AIOSKernelRuntime):
    def __init__(self, scheduler_policy='fifo', storage_root=None, memory_limit=104857600,
                 eviction_k=2, batch_interval=.02, time_slice=.05, cgroup_root=None,
                 log_mode='silent', *, config=None, **kwargs):
        if config is None:
            config = SharedConfigManager()
        super().__init__(scheduler_policy.lower(), storage_root, memory_limit, eviction_k,
                         batch_interval, time_slice, cgroup_root, log_mode, config=config, **kwargs)
        self.environment['AIOS_MEMORY_LIMIT'] = str(memory_limit)
        self.environment['AIOS_MEMORY_EVICTION_K'] = str(eviction_k)
        from .sdk_context import ContextStore, IPCManager
        from .sdk_memory import MemoryManager
        memory = config.get_memory_config()
        self.memory_manager = MemoryManager(memory_limit, eviction_k, log_mode, memory.get('provider'), kernel=self)
        self.scheduler = SimpleNamespace(drf_controller=AdmissionController(self))
        self.context_store = ContextStore(kernel=self)
        self.ipc_manager = IPCManager(self.context_store)
        self.cgroup_manager = WorkerIsolation(self)
        self.process_service = SimpleNamespace(snapshot=lambda: self.status_snapshot()['processes'])
        self.workflow_engine = WorkflowEngine(self, f'{self.storage_root}_checkpoints' if self.storage_root else None)

    def status_snapshot(self):
        status = super().status_snapshot()
        status['kernel'] = 'AIOS'
        status['scheduler_policy'] = self.scheduler_policy
        status['components']['memory_provider'] = self.memory_manager.provider_name
        status['components']['storage_filesystem'] = 'lsfs'
        return status


def create_http_server(kernel, host='127.0.0.1', port=8000):
    """Expose the original embeddable SDK HTTP interface."""
    class KernelRequestHandler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            if kernel.log_mode != 'silent':
                super().log_message(format, *args)

        def _send_json(self, code, value):
            data = json.dumps(value, ensure_ascii=False).encode()
            self.send_response(code)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.path in ('/', '/core/status', '/status'):
                self._send_json(200, kernel.status_snapshot())
            elif self.path.startswith(('/core/syscalls', '/syscalls')):
                self._send_json(200, {'syscalls': kernel.syscall_executor.get_history(limit=100)})
            else:
                self._send_json(404, {'error': f'Unknown endpoint: {self.path}'})

        def do_POST(self):
            try:
                size = int(self.headers.get('Content-Length', '0'))
                payload = json.loads(self.rfile.read(size).decode() if size > 0 else '{}')
            except (ValueError, UnicodeError) as error:
                self._send_json(400, {'error': f'Invalid JSON: {error}'})
                return
            if self.path != '/query':
                self._send_json(404, {'error': f'Unknown POST endpoint: {self.path}'})
                return
            try:
                self._send_json(200, kernel.handle_query_payload(payload))
            except Exception as error:
                self._send_json(500, {'error': str(error)})

    return ThreadingHTTPServer((host, port), KernelRequestHandler)


_default_kernel = None
_default_lock = Lock()
_scheduler_kernels = []


def useSysCall(kernel=None):
    global _default_kernel
    if kernel is None:
        with _default_lock:
            if _scheduler_kernels:
                kernel = _scheduler_kernels[-1]
            else:
                if _default_kernel is None:
                    _default_kernel = LegacyRuntime()
                    atexit.register(_default_kernel.stop)
                kernel = _default_kernel.start()
    executor = kernel.syscall_executor
    return executor.execute_request, SyscallWrapper, executor
