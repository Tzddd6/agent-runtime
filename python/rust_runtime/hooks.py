"""Legacy queue and subsystem assembly over the resident Rust service."""

from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from inspect import signature
from queue import Empty, Queue
import subprocess
from threading import Event, Lock, Thread
import time

from .compat import AIOSKernelRuntime, AutoTool, ConfigManager, SyscallExecutor, _dto


_KINDS = ('llm', 'memory', 'storage', 'tool')
_queues = {}
_processes = {}
_lock = Lock()


def get_queue(name):
    with _lock:
        return _queues.setdefault(name, Queue())


def add_message(queue, message):
    queue.put(message)


def get_message(queue, timeout=.05):
    return queue.get_nowait() if timeout <= 0 else queue.get(timeout=timeout)


def is_empty(queue):
    return queue.empty()


def _queue_hook(name):
    queue = get_queue(name)
    return queue, lambda timeout=.05: get_message(queue, timeout), queue.put, queue.empty


def useLLMRequestQueue():
    return _queue_hook('llm')


def useMemoryRequestQueue():
    return _queue_hook('memory')


def useStorageRequestQueue():
    return _queue_hook('storage')


def useToolRequestQueue():
    return _queue_hook('tool')


def add_process(pid, process):
    with _lock:
        _processes[pid] = process


def remove_process(pid):
    with _lock:
        _processes.pop(pid, None)


def list_processes():
    with _lock:
        return dict(_processes)


class Subsystem:
    def __init__(self, kind, **options):
        self.kind, self.options = kind, options
        self.kernel = None
        self.context_manager = None
        self.mcp_server_process = None

    def address_request(self, syscall):
        if self.kernel is None:
            raise RuntimeError('start the scheduler before calling a subsystem')
        return self.kernel.execute_request(syscall.agent_name, syscall.query)['response']

    def execute_llm_syscall(self, syscall, time_limit=None):
        return self.address_request(syscall)

    def execute_llm_syscalls(self, syscalls):
        return [self.address_request(syscall) for syscall in syscalls]

    def load_tool_instance(self, tool_org_and_name):
        return AutoTool.from_preloaded(tool_org_and_name)

    def cleanup(self):
        if self.context_manager is not None:
            self.context_manager.stop()
        if self.mcp_server_process is not None:
            if self.mcp_server_process.poll() is None:
                self.mcp_server_process.terminate()
            try:
                self.mcp_server_process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.mcp_server_process.kill()
                self.mcp_server_process.wait()
            self.mcp_server_process.stdin.close()
            self.mcp_server_process.stdout.close()
            self.mcp_server_process = None


def useCore(llm_configs, log_mode='console', use_context_manager=True):
    from .compat import SimpleContextManager
    core = Subsystem('llm', models=list(llm_configs), log_mode=log_mode)
    core.llm_configs = core.options['models']
    if use_context_manager:
        core.context_manager = SimpleContextManager()
        core.context_manager.start()
    return core


def useMemoryManager(memory_limit=104857600, eviction_k=2, log_mode='console', provider=None):
    return Subsystem('memory', memory_limit=memory_limit, eviction_k=eviction_k, provider=provider)


def useStorageManager(root_dir='root_storage', use_vector_db=False, filesystem_type='lsfs'):
    if filesystem_type != 'lsfs' or use_vector_db:
        raise ValueError('Rust storage supports LSFS')
    return Subsystem('storage', root_dir=root_dir)


def useToolManager(log_mode='console', autostart_mcp=False):
    return Subsystem('tool', autostart_mcp=autostart_mcp)


class SyscallWrapper:
    """Compatibility inspection wrapper."""


def useSysCall(kernel):
    executor = SyscallExecutor(kernel)
    return executor.execute_request, SyscallWrapper, executor


class BaseScheduler:
    WAKE_SENTINEL = object()

    def __init__(self, policy, modules, readers, log_mode, *, batch_interval=.05, time_slice=.2):
        options = modules[1].options
        config = ConfigManager()
        config.config['llms']['models'] = modules[0].options.get('models', [])
        config.config['memory'].update({key: options[key] for key in ('memory_limit', 'eviction_k', 'provider')
                                        if options.get(key) is not None})
        self.kernel = AIOSKernelRuntime(policy, modules[2].options.get('root_dir'),
                                        options['memory_limit'], options['eviction_k'],
                                        batch_interval, time_slice, log_mode=log_mode, config=config)
        self.llm, self.memory_manager, self.storage_manager, self.tool_manager = modules
        self.modules = modules
        self.readers = dict(zip(_KINDS, readers))
        self.active = False
        self._stop = Event()
        self.processing_threads = {}
        self._pool = None

    @staticmethod
    def _receive(reader, interval):
        try:
            signature(reader).bind(interval)
        except (TypeError, ValueError):
            return reader()
        return reader(interval)

    def _pump(self, kind, reader):
        pending = deque()
        while not self._stop.is_set():
            while pending and pending[0].done():
                pending.popleft().result()
            if len(pending) >= 4:
                self._stop.wait(.005)
                continue
            try:
                syscall = self._receive(reader, .05)
            except Empty:
                continue
            if syscall is not None and syscall is not self.WAKE_SENTINEL:
                pending.append(self._pool.submit(self._execute, kind, syscall))

    def _execute(self, kind, syscall):
        try:
            syscall.start_time = time.time()
            result = self.kernel.execute_request(syscall.agent_name, syscall.query)
            syscall.syscall_id = syscall.pid = result['syscall_id']
            syscall.response = result['response']
            syscall.status = 'failed' if syscall.response.error else 'done'
        except Exception as error:
            syscall.response = _dto(kind, 'Response', {'error': str(error), 'status_code': 503})
            syscall.status = 'failed'
        finally:
            syscall.end_time = time.time()
            syscall.event.set()

    def start(self):
        if self.active:
            return self
        self.kernel.start()
        for module in self.modules:
            module.kernel = self.kernel
            if module.context_manager is not None:
                module.context_manager.start()
        if self.tool_manager.options.get('autostart_mcp'):
            self.tool_manager.mcp_server_process = subprocess.Popen(
                [self.kernel.binary, 'mcp'], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL, text=True)
        self._pool = ThreadPoolExecutor(max_workers=16, thread_name_prefix='rust-aios-syscall')
        self._stop.clear()
        self.active = True
        for kind, reader in self.readers.items():
            thread = Thread(target=self._pump, args=(kind, reader), daemon=True)
            self.processing_threads[kind] = thread
            thread.start()
        return self

    def stop(self):
        if not self.active:
            return
        self.active = False
        self._stop.set()
        for thread in self.processing_threads.values():
            thread.join(timeout=1)
        self._pool.shutdown(wait=True)
        for kind, reader in self.readers.items():
            while True:
                try:
                    syscall = self._receive(reader, 0)
                except Empty:
                    break
                if syscall is None or syscall is self.WAKE_SENTINEL:
                    continue
                syscall.response = _dto(kind, 'Response', {'error': 'Scheduler stopped', 'status_code': 503})
                syscall.status = 'cancelled'
                syscall.end_time = time.time()
                syscall.event.set()
        self.processing_threads.clear()
        for module in self.modules:
            module.kernel = None
            module.cleanup()
        self.kernel.stop()


def _scheduler(policy, llm, memory_manager, storage_manager, tool_manager, log_mode,
               get_llm_syscall, get_memory_syscall, get_storage_syscall, get_tool_syscall, **options):
    modules = (llm, memory_manager, storage_manager, tool_manager)
    readers = [reader or _queue_hook(kind)[1] for kind, reader in
               zip(_KINDS, (get_llm_syscall, get_memory_syscall, get_storage_syscall, get_tool_syscall))]
    return BaseScheduler(policy, modules, readers, log_mode, **options)


def fifo_scheduler_nonblock(llm, memory_manager, storage_manager, tool_manager, log_mode='console',
                            get_llm_syscall=None, get_memory_syscall=None, get_storage_syscall=None,
                            get_tool_syscall=None, batch_interval=.05):
    return _scheduler('fifo', llm, memory_manager, storage_manager, tool_manager, log_mode,
                      get_llm_syscall, get_memory_syscall, get_storage_syscall, get_tool_syscall,
                      batch_interval=batch_interval)


def rr_scheduler_nonblock(llm, memory_manager, storage_manager, tool_manager, log_mode='console',
                          get_llm_syscall=None, get_memory_syscall=None, get_storage_syscall=None,
                          get_tool_syscall=None, time_slice=.2):
    return _scheduler('rr', llm, memory_manager, storage_manager, tool_manager, log_mode,
                      get_llm_syscall, get_memory_syscall, get_storage_syscall, get_tool_syscall,
                      time_slice=time_slice)


@contextmanager
def fifo_scheduler(**kwargs):
    scheduler = fifo_scheduler_nonblock(**kwargs).start()
    try:
        yield scheduler
    finally:
        scheduler.stop()


@contextmanager
def rr_scheduler(**kwargs):
    scheduler = rr_scheduler_nonblock(**kwargs).start()
    try:
        yield scheduler
    finally:
        scheduler.stop()
