"""Compatibility objects for Python callers backed by a resident Rust kernel."""
from abc import ABC, abstractmethod
from dataclasses import dataclass, field, fields
from importlib import import_module
import json
import os
from pathlib import Path
import re
from secrets import token_urlsafe
import subprocess
from tempfile import NamedTemporaryFile, TemporaryFile
from threading import Event, Lock, Thread
import time
from urllib.parse import quote
from urllib.request import Request, urlopen

from . import DEFAULT_BINARY


_QUERY_CLASSES = {'llm': 'LLM', 'memory': 'Memory', 'storage': 'Storage', 'tool': 'Tool'}
_TIMES = ('start_times', 'end_times', 'waiting_times', 'turnaround_times')


@dataclass
class Query:
    query_class: str = 'base'

    def to_dict(self):
        return vars(self).copy()


@dataclass
class Response:
    response_message: object = None
    finished: bool = True
    error: str | None = None
    status_code: int = 200
    metadata: dict = field(default_factory=dict)

    def to_dict(self):
        return {'response_message': self.response_message, 'finished': self.finished, 'error': self.error,
                'status_code': self.status_code, 'metadata': self.metadata.copy()}


class _WireRecord(dict):
    """Attribute access for environments without the optional Cerebrum package."""

    def __getattr__(self, name):
        try:
            return self[name]
        except KeyError:
            raise AttributeError(name) from None

    def to_dict(self):
        return dict(self)


def _dto(kind, suffix, data):
    try:
        module = import_module(f'cerebrum.{kind}.apis')
    except ModuleNotFoundError as error:
        if error.name != 'cerebrum':
            raise
        if suffix == 'Query':
            if kind == 'llm':
                data.setdefault('max_new_tokens', 1024)
            return _WireRecord({**data, 'query_class': kind})
        return _WireRecord(data)
    constructor = getattr(module, _QUERY_CLASSES[kind] + suffix)
    if suffix == 'Response':
        data = {field.name: data[field.name] for field in fields(constructor) if field.name in data}
    return constructor(**data)


class ConfigManager:
    """Read and update a Python-style YAML or JSON configuration file."""

    _defaults = {
        'llms': {'default_model': 'mock-aios-core', 'routing_strategy': 'sequential', 'models': [
            {'name': 'mock-aios-core', 'backend': 'mock', 'max_new_tokens': 1024},
        ]},
        'api_keys': {},
        'memory': {'provider': 'in-house', 'memory_limit': 104857600, 'eviction_k': 2,
                   'write_barrier': {'enabled': True, 'timeout_seconds': 5.0}},
        'storage': {'root_dir': 'root_storage', 'use_vector_db': False, 'filesystem_type': 'lsfs'},
        'scheduler': {'policy': 'fifo', 'batch_interval': .05, 'time_slice': .2, 'max_workers': 32,
                      'drf_enabled': True, 'cpu_milli_budget': 4000, 'memory_bytes_budget': 1073741824,
                      'pids_budget': 128},
        'server': {'host': '127.0.0.1', 'port': 8000},
    }

    def __init__(self, path=None):
        self.config_path = Path(path or os.environ.get('AIOS_CONFIG_FILE', 'config.yaml'))
        self.load_config()

    def load_config(self):
        from copy import deepcopy
        self.config = deepcopy(self._defaults)
        if self.config_path.exists():
            with self.config_path.open(encoding='utf-8') as source:
                loaded = json.load(source) if self.config_path.suffix == '.json' else import_module('yaml').safe_load(source)
            if isinstance(loaded, dict):
                self.config.update(loaded)

    refresh = load_config

    def save_config(self):
        with NamedTemporaryFile('w', encoding='utf-8', dir=self.config_path.parent, delete=False) as output:
            temporary = Path(output.name)
            try:
                if self.config_path.suffix == '.json':
                    json.dump(self.config, output, ensure_ascii=False, allow_nan=False)
                else:
                    import_module('yaml').safe_dump(self.config, output, allow_unicode=True)
                output.flush()
                os.fsync(output.fileno())
                temporary.replace(self.config_path)
            finally:
                temporary.unlink(missing_ok=True)

    def get_api_key(self, provider):
        return self.config.get('api_keys', {}).get(provider) or os.environ.get(f'{provider.upper()}_API_KEY')

    def update_api_key(self, provider, api_key):
        self.config.setdefault('api_keys', {})[provider] = api_key

    def get_llms_config(self):
        return self.config.get('llms', {})

    def get_memory_config(self):
        return self.config.get('memory', {})

    def get_storage_config(self):
        return self.config.get('storage', {})

    def get_scheduler_config(self):
        return self.config.get('scheduler', {})


class BaseContextManager(ABC):
    def __init__(self):
        self.active = False

    def start(self):
        self.active = True

    def stop(self):
        self.active = False

    @abstractmethod
    def save_context(self, *args, **kwargs): ...

    @abstractmethod
    def load_context(self, pid, *args, **kwargs): ...

    @abstractmethod
    def check_restoration(self, pid): ...

    @abstractmethod
    def clear_restoration(self, pid): ...


class SimpleContextManager(BaseContextManager):
    def __init__(self):
        super().__init__()
        self.context_dict = {}
        self._lock = Lock()

    def check_restoration(self, pid):
        return self.load_context(pid) is not None

    def load_context(self, pid, *_args, **_kwargs):
        with self._lock:
            return self.context_dict.get(pid)

    def clear_restoration(self, pid):
        with self._lock:
            self.context_dict.pop(pid, None)

    def save_context(self, pid, model_name, messages, token_stream, time_limit=None, per_token_delay=0):
        saved = self.load_context(pid)
        tokens, iterator = (list(saved['accumulated']), saved['iterator']) if saved else ([], iter(token_stream))
        started = time.monotonic()
        for token in iterator:
            if per_token_delay > 0:
                time.sleep(per_token_delay)
            tokens.append(token)
            if time_limit is not None and time.monotonic() - started >= time_limit:
                with self._lock:
                    self.context_dict[pid] = {'model_name': model_name, 'messages': messages,
                        'accumulated': tokens, 'iterator': iterator, 'updated_at': time.time()}
                return ''.join(tokens), False
        self.clear_restoration(pid)
        return ''.join(tokens), True


class ToolInstance:
    def __init__(self, name, handler, description=''):
        if not callable(handler):
            raise TypeError('tool handler must be callable')
        self.name, self.handler, self.description = name, handler, description

    def run(self, params):
        return self.handler(params or {})


class AutoTool:
    _registry = {}
    _lock = Lock()

    @classmethod
    def register(cls, name, handler, description=''):
        with cls._lock:
            cls._registry[name] = ToolInstance(name, handler, description)

    @classmethod
    def from_preloaded(cls, tool_org_and_name):
        with cls._lock:
            return cls._registry[tool_org_and_name]

    @classmethod
    def list_tools(cls):
        with cls._lock:
            return {name: tool.description for name, tool in cls._registry.items()}


class Syscall(Thread):
    def __init__(self, agent_name, query):
        super().__init__(daemon=True)
        self.agent_name, self.query = agent_name, query
        self.event = Event()
        self.syscall_id = self.pid = self.response = self.time_limit = None
        self.created_time = self.start_time = self.end_time = None
        self.barrier_seq = self.barrier_token = None
        self.aid = self.source = agent_name
        self.target = getattr(query, 'query_class', 'unknown')
        self.user_id = getattr(query, 'user_id', None)
        self.status, self.priority = 'created', 1

    def get_created_time(self): return self.created_time
    def get_start_time(self): return self.start_time
    def get_end_time(self): return self.end_time
    def get_status(self): return self.status
    def get_response(self): return self.response
    def get_pid(self): return self.pid
    def get_priority(self): return self.priority
    def get_time_limit(self): return self.time_limit
    def set_created_time(self, value): self.created_time = value
    def set_start_time(self, value): self.start_time = value
    def set_end_time(self, value): self.end_time = value
    def set_status(self, value): self.status = value
    def set_response(self, value): self.response = value
    def set_pid(self, value): self.pid = value
    def set_priority(self, value): self.priority = value
    def set_time_limit(self, value): self.time_limit = value

    def to_snapshot(self):
        return {**{field: getattr(self, field) for field in (
            'syscall_id', 'pid', 'agent_name', 'target', 'status', 'created_time', 'start_time', 'end_time')},
            'execution': getattr(self, 'execution', None),
            'waiting_time': round(max(0., self.start_time - self.created_time), 6)
                            if self.start_time and self.created_time else 0.,
            'turnaround_time': round(max(0., self.end_time - self.created_time), 6)
                               if self.end_time and self.created_time else 0.}


class LLMSyscall(Syscall): pass


class MemorySyscall(Syscall): pass


class StorageSyscall(Syscall): pass


class ToolSyscall(Syscall): pass


class SyscallExecutor:
    def __init__(self, kernel):
        self.kernel = kernel

    def create_syscall(self, agent_name, query):
        target = getattr(query, 'query_class', None)
        types = {'llm': LLMSyscall, 'memory': MemorySyscall, 'storage': StorageSyscall, 'tool': ToolSyscall}
        if target not in types:
            raise TypeError(f'Unsupported query type: {type(query)!r}')
        return types[target](agent_name, query)

    def execute_request(self, agent_name, query):
        return self.kernel.execute_request(agent_name, query)

    def get_history(self, limit=100):
        history = self.kernel._request('/core/syscalls')['syscalls']
        return history[-limit:] if limit > 0 else []


class AIOSKernelRuntime:
    """Expose existing Cerebrum objects through the native HTTP kernel."""

    def __init__(self, scheduler_policy='fifo', storage_root=None, memory_limit=104857600, eviction_k=2,
                 batch_interval=.02, time_slice=.05, cgroup_root=None, log_mode='silent',
                 *, binary=DEFAULT_BINARY, config=None):
        if scheduler_policy not in ('fifo', 'rr', 'drf', 'critical_path'):
            raise ValueError('unsupported Rust scheduler policy')
        self.scheduler_policy = scheduler_policy
        self.storage_root = storage_root
        self.binary = binary
        self.config = config
        self.environment = dict(os.environ, AIOS_MEMORY_LIMIT=str(memory_limit),
                                AIOS_MEMORY_EVICTION_K=str(eviction_k))
        self.environment['AIOS_WORKFLOW_POLICY'] = 'fifo' if scheduler_policy == 'rr' else scheduler_policy
        if scheduler_policy == 'rr':
            self.environment['AIOS_SCHEDULER'] = 'rr'
            self.environment['AIOS_LLM_SLICE_MS'] = str(max(1, round(time_slice * 1000)))
        else:
            self.environment.pop('AIOS_SCHEDULER', None)
        if cgroup_root is not None:
            self.environment['AIOS_CGROUP_ROOT'] = os.fspath(cgroup_root)
        if config is not None:
            limits = config.get_memory_config()
            self.environment['AIOS_MEMORY_LIMIT'] = str(limits.get('memory_limit', memory_limit))
            self.environment['AIOS_MEMORY_EVICTION_K'] = str(limits.get('eviction_k', eviction_k))
            barrier = limits.get('write_barrier') or {}
            self.environment['AIOS_MEMORY_WRITE_BARRIER'] = 'true' if barrier.get('enabled', True) else 'false'
            self.environment['AIOS_MEMORY_WRITE_TIMEOUT'] = str(barrier.get('timeout_seconds', 5.0))
            routing = config.get_llms_config().get('routing_strategy')
            if routing in ('smart', 'sequential'):
                self.environment['AIOS_MODEL_ROUTING'] = routing
            self.environment['AIOS_WORKFLOW_SLOTS'] = str(config.get_scheduler_config().get('max_workers', 4))
            self.storage_root = storage_root or config.get_storage_config().get('root_dir')
        self.batch_interval, self.log_mode = batch_interval, log_mode
        self._process = self._diagnostics = self.address = None
        self._sdk_token = None
        self._lock = Lock()
        self._scope_lock = Lock()
        self._active_scopes = set()
        self.syscall_executor = SyscallExecutor(self)

    def start(self):
        with self._lock:
            if self._process is not None:
                if self._process.poll() is None:
                    return self
                self._close_locked()
            command = [self.binary, 'serve', '0']
            if self.storage_root is not None:
                command.extend(['--state', self.storage_root])
            self._diagnostics = TemporaryFile(mode='w+', encoding='utf-8')
            try:
                self._sdk_token = token_urlsafe(32)
                environment = {**self.environment, 'AIOS_LOCAL_SDK_TOKEN': self._sdk_token}
                self._process = subprocess.Popen(command, env=environment, stderr=self._diagnostics,
                                                 stdout=subprocess.DEVNULL)
                deadline = time.monotonic() + 10
                while time.monotonic() < deadline:
                    self._diagnostics.seek(0)
                    for line in self._diagnostics:
                        address = re.search(r'http://127\.0\.0\.1:\d+', line)
                        if address:
                            self.address = address.group()
                            self._configure_models()
                            return self
                    if self._process.poll() is not None:
                        break
                    time.sleep(.01)
                raise RuntimeError('Rust kernel exited or timed out during startup')
            except BaseException:
                self._close_locked()
                raise

    def _configure_models(self):
        if self.config is None:
            return
        llms = self.config.get_llms_config()
        for index, model in enumerate(llms.get('models') or []):
            name = model['name']
            provider = model.get('backend') or 'mock'
            endpoint = model.get('hostname') or ''
            key = model.get('api_key') or self.config.get_api_key(provider)
            if provider not in ('mock', 'vllm', 'ollama') and not key:
                continue
            profile = {'id': f'config-{index:02}', 'label': name, 'provider': provider,
                       'model': name, 'base_url': endpoint}
            if key and provider != 'mock':
                profile['key'] = key
            operation = 'save-and-select' if name == llms.get('default_model') else 'save'
            self._request('/api/model-profiles/' + operation, profile)

    def _close_locked(self):
        if self._process is not None:
            if self._process.poll() is None:
                self._process.terminate()
                try:
                    self._process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    self._process.kill()
                    self._process.wait()
            self._process = None
        if self._diagnostics is not None:
            self._diagnostics.close()
            self._diagnostics = None
        self.address = None
        self._sdk_token = None

    def stop(self):
        with self._lock:
            self._close_locked()

    def __enter__(self):
        return self.start()

    def __exit__(self, *_exc):
        self.stop()

    def _request(self, path, body=None, *, headers=None):
        if self.address is None:
            raise RuntimeError('Kernel scheduler is stopped')
        data = json.dumps(body, ensure_ascii=False, allow_nan=False).encode() if body is not None else None
        request = Request(self.address + path, data, headers={'Content-Type': 'application/json', **(headers or {})})
        with urlopen(request, timeout=60) as response:
            return json.load(response)

    def _sdk_memory(self, operation, **payload):
        return self._request('/core/sdk/memory', {'operation': operation, **payload},
                             headers={'X-AgentRT-SDK-Token': self._sdk_token})

    @staticmethod
    def parse_query_dict(query_type, query_data, user_id=None):
        kind = query_type.lower()
        if kind not in _QUERY_CLASSES:
            raise ValueError(f'Unsupported query_type: {query_type}')
        data = dict(query_data or {})
        data.pop('query_class', None)
        if user_id and not data.get('user_id') and kind in ('llm', 'memory'):
            data['user_id'] = user_id
        return _dto(kind, 'Query', data)

    def handle_query_payload(self, payload):
        kind = str(payload.get('query_type') or '').lower()
        data = payload.get('query_data') or {}
        query = self.parse_query_dict(kind, data, payload.get('user_id') or data.get('user_id'))
        agent = str(payload.get('agent_name') or 'anonymous_agent')
        result = self.execute_request(agent, query)
        return {'agent_name': agent, 'query_type': kind, 'syscall_id': result['syscall_id'],
                'response': result['response'].to_dict(),
                'metrics': {key: result[key] for key in _TIMES} | {'slices': len(result['start_times'])}}

    def execute_request(self, agent_name, query):
        data = query.to_dict()
        kind = data.pop('query_class', None)
        if kind not in _QUERY_CLASSES:
            raise TypeError('Unsupported Cerebrum query')
        if kind == 'llm' and (type(data.get('max_new_tokens')) is not int or data['max_new_tokens'] < 1):
            raise ValueError('max_new_tokens must be a positive integer')
        request = {'agent_name': agent_name, 'query_type': kind, 'query_data': data}
        calls = data.get('tool_calls') or []
        if kind == 'tool' and any(call.get('name') in AutoTool.list_tools() for call in calls):
            wire = self._tools(request, calls)
        else:
            wire = self._request('/query', request)
        metrics = wire.get('metrics', {})
        return {'syscall_id': wire.get('syscall_id'), 'response': _dto(kind, 'Response', wire['response']),
                **{key: metrics.get(key, []) for key in _TIMES}}

    def _tools(self, request, calls):
        tools = AutoTool.list_tools()
        results = []
        try:
            for call in calls:
                name = call['name']
                if name in tools:
                    value = AutoTool.from_preloaded(name).run(call.get('parameters'))
                else:
                    wire = self._request('/query', {**request, 'query_data': {**request['query_data'], 'tool_calls': [call]}})
                    response = wire['response']
                    if response.get('error'):
                        return wire
                    value = response['response_message']
                results.append({'tool': name, 'result': value})
        except Exception as error:
            return {'response': {'status_code': 500, 'finished': True, 'error': str(error)}}
        value = results[0]['result'] if len(results) == 1 else results
        return {'response': {'status_code': 200, 'finished': True, 'response_message': value}}

    def status_snapshot(self):
        return self._request('/core/status')

    def task_scope(self, agent_name, resource_limit=None, max_model_calls=30, max_tokens=100_000):
        return TaskScope(self, agent_name, resource_limit, max_model_calls, max_tokens)


class TaskScope:
    def __init__(self, kernel, agent_name, resource_limit=None, max_model_calls=30, max_tokens=100_000):
        self.kernel, self.agent_name = kernel, agent_name
        self.max_model_calls, self.max_tokens = max_model_calls, max_tokens
        self.resource_limit = resource_limit if resource_limit is None or isinstance(resource_limit, dict) else {
            name: getattr(resource_limit, name) for name in ('cpu_milli', 'memory_bytes', 'pids')}
        self.ipc_token = None
        self._agent_path = quote(agent_name, safe='')

    def __enter__(self):
        with self.kernel._scope_lock:
            if self.agent_name in self.kernel._active_scopes:
                raise ValueError('Agent scope is already active')
            self.kernel._active_scopes.add(self.agent_name)
        try:
            self.ipc_token = self._ipc('issue-token', resource_limit=self.resource_limit,
                                       model_budget={'calls': self.max_model_calls,
                                                                   'output_tokens': self.max_tokens})['token']
            return self
        except BaseException:
            with self.kernel._scope_lock:
                self.kernel._active_scopes.discard(self.agent_name)
            raise

    def _ipc(self, method, **data):
        return self.kernel._request(f'/core/ipc/{self._agent_path}/{method}', {'token': self.ipc_token, **data})

    def put_context(self, data, authorized_agents=None):
        return self._ipc('put-context', value=data, authorized_agents=authorized_agents or [])['ctx_id']

    def execute(self, query):
        return self.kernel.execute_request(self.agent_name, query)

    def __exit__(self, *_exc):
        try:
            self.kernel._request(f'/api/aios/agents/{self._agent_path}/terminate', {})
        finally:
            self.ipc_token = None
            with self.kernel._scope_lock:
                self.kernel._active_scopes.discard(self.agent_name)
