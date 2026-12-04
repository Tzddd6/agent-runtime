"""Loopback console backed by the native AIOS workflow engine."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from copy import deepcopy
from errno import ELOOP
from hmac import compare_digest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
from stat import S_ISREG
from threading import Lock
import time
from urllib.parse import urlsplit
from uuid import uuid4

from aios.backend import native_extension
from aios.os_kernel.telemetry import MachineSampler
from aios.storage.database import RuntimeDatabase
from aios.storage.knowledge import KnowledgeStore
from aios.storage.attachments import AttachmentStore
from aios.llm_core.model_service import ModelService
from runtime.conversation import Conversations
from aios.tool.virtual_env.desktop_env import get_vm_controller
from cerebrum.hub import AgentHub, AgentManifest
from cerebrum.tool.apis import ToolQuery
from runtime.launch import AIOSKernelRuntime
from runtime.web_dispatch import ConsoleDispatcher, json_reply

STATIC = Path(__file__).with_name('static').resolve()


def _default_agent_hub() -> AgentHub:
    hub = AgentHub()
    builtin_apps = [
        AgentManifest(
            app_id='aios/code_auditor',
            name='工程审计与修复代理',
            version='1.0.0',
            author='aios-core',
            description='在受控工作区中执行代码定位、补丁生成与七阶段单元测试验证。',
            required_syscalls=['llm', 'storage', 'tool'],
            resource_quota={'cpu_milli': 500, 'memory_bytes': 128 * 1024 * 1024, 'pids': 8, 'max_concurrent': 2, 'max_model_calls': 20, 'max_tokens': 50_000},
        ),
        AgentManifest(
            app_id='aios/memory_curator',
            name='A-Mem 卡片盒记忆整理代理',
            version='1.0.0',
            author='aios-core',
            description='自动为记忆笔记提取标签、建立双向语义链接并演化邻居摘要。',
            required_syscalls=['memory', 'llm'],
            resource_quota={'cpu_milli': 250, 'memory_bytes': 64 * 1024 * 1024, 'pids': 4, 'max_concurrent': 2, 'max_model_calls': 10, 'max_tokens': 20_000},
        ),
        AgentManifest(
            app_id='aios/lsfs_navigator',
            name='LSFS 自然语言文件助手',
            version='1.0.0',
            author='aios-core',
            description='通过 IntentRouter 将自然语言指令转译为带版本回滚与安全共享的 StorageQuery。',
            required_syscalls=['storage'],
            resource_quota={'cpu_milli': 250, 'memory_bytes': 64 * 1024 * 1024, 'pids': 4, 'max_concurrent': 2, 'max_model_calls': 0, 'max_tokens': 0},
        ),
        AgentManifest(
            app_id='aios/litecua_operator',
            name='LiteCUA 桌面操作代理',
            version='1.0.0',
            author='aios-core',
            description='以 MCP 工具形式观察虚拟桌面无障碍树、执行点击/输入/快捷键与快照回滚。',
            required_syscalls=['tool', 'memory'],
            allowed_tools=['litecua/observe', 'litecua/click', 'litecua/type', 'litecua/hotkey', 'litecua/snapshot'],
            resource_quota={'cpu_milli': 500, 'memory_bytes': 128 * 1024 * 1024, 'pids': 6, 'max_concurrent': 1, 'max_model_calls': 10, 'max_tokens': 20_000},
        ),
    ]
    for manifest in builtin_apps:
        hub.publish(manifest, lambda client, params, app_id=manifest.app_id: {'app_id': app_id, 'status': 'ready', 'params': params})
    return hub


class NativeConsole:
    def __init__(self, kernel, root):
        self.kernel, self.root = kernel, Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.csrf = secrets.token_urlsafe(32)
        self.lock = Lock()
        self.jobs = {}
        self._job_store = None
        if native_extension is not None:
            from aios.storage.native_records import JobStore
            self._job_store = JobStore(self.root, flat=True)
            self.jobs = {job['id']: job for job in self._job_store.load(20)}
            self._admissions = Lock()
            self._job_writers = tuple(Lock() for _ in range(32))
        self.pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix='aios-web')
        self.database = RuntimeDatabase(self.root / 'database')
        self.knowledge = KnowledgeStore(self.database)
        self.attachments = AttachmentStore(self.root / 'attachments', self.database)
        self.model_service = ModelService()
        self.kernel.llm.model_service = self.model_service
        self.telemetry = MachineSampler(kernel.cgroup_manager.cgroup_root if kernel.cgroup_manager.enabled else None)
        self.vm = get_vm_controller()
        self.agent_hub = _default_agent_hub()
        self.conversations = Conversations(self)
        if self._job_store is not None:
            return
        for path in sorted(self.root.glob('*.json'), key=lambda path: path.stat().st_mtime)[-20:]:
            if path.is_symlink() or path.stat().st_size > 1024 * 1024:
                continue
            try:
                job = json.loads(path.read_text(encoding='utf-8'))
                if job['id'] != path.stem:
                    continue
                if job['status'] == 'running':
                    job['status'] = 'interrupted'
                self.jobs[job['id']] = job
            except (OSError, ValueError, KeyError, TypeError):
                continue

    def close(self):
        self.pool.shutdown(wait=True)
        try:
            self.model_service.close()
        finally:
            self.database.close()

    @contextmanager
    def edit_job(self, identity, *, replace=False):
        if self._job_store is None:
            with self.lock:
                if replace:
                    self.jobs[identity] = {}
                job = self.jobs[identity]
                yield job
                self.save(job)
            return
        with self._job_writers[hash(identity) % len(self._job_writers)]:
            if replace:
                job = {}
            else:
                with self.lock:
                    previous = self.jobs[identity]
                job = deepcopy(previous)
            yield job
            self.save(job)
            with self.lock:
                self.jobs[identity] = job

    def detail(self, identity):
        with self.lock:
            job = deepcopy(self.jobs[identity])
        graph = next((graph for graph in self.kernel.workflow_engine.recent_graphs() if graph['id'] == identity), None)
        if graph:
            job['graph'] = graph['nodes']
            if job['status'] == 'running':
                job['states'] = {node['id']: node['state'] for node in graph['nodes']}
                job['attempts'] = {node['id']: node['attempts'] for node in graph['nodes']}
        return job

    def download_zip(self, identity):
        if not isinstance(identity, str) or not identity.isalnum():
            raise ValueError('无效的任务 ID')
        with self.lock:
            if identity not in self.jobs:
                raise KeyError(identity)
            job = deepcopy(self.jobs[identity])
        if job.get('status') not in ('succeeded', 'completed_with_failures'):
            raise ValueError('仅允许下载已完成且通过主链验收的交付包')
        eng = job.get('engineering') or {}
        artifact = eng.get('artifact') or {}
        expected_zip_sha = artifact.get('zip_sha256')
        expected_src_sha = eng.get('source_sha256') or artifact.get('sha256')
        if not eng.get('accepted') or not expected_zip_sha or not expected_src_sha:
            raise ValueError('该任务未生成已验证的交付产物')
        zip_path = self.root.resolve() / f'{identity}_delivery.zip'
        if zip_path.is_symlink() or not zip_path.is_file():
            raise FileNotFoundError(identity)
        # Refuse a final-component symlink even if it is swapped in after the path check.
        flags = os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0) | getattr(os, 'O_NONBLOCK', 0) | getattr(os, 'O_BINARY', 0)
        try:
            descriptor = os.open(zip_path, flags)
        except OSError as exc:
            if exc.errno == ELOOP:
                raise FileNotFoundError(identity) from exc
            raise
        with os.fdopen(descriptor, 'rb') as stream:
            if not S_ISREG(os.fstat(stream.fileno()).st_mode):
                raise FileNotFoundError(identity)
            raw = stream.read()
        from hashlib import sha256
        if sha256(raw).hexdigest() != expected_zip_sha:
            raise ValueError('交付压缩包 SHA-256 校验失败，文件可能已损坏或被篡改')
        from aios.tool.engineering import verify_delivery_zip_bytes
        verify_delivery_zip_bytes(raw, expected_src_sha, multi_file=bool(eng.get('multi_file', False)))
        return raw

    def run_litecua(self, value):
        action = value.get('action')
        if action == 'observe':
            tool_call = {'name': 'litecua/observe', 'parameters': {}}
        elif action == 'click_search':
            tool_call = {'name': 'litecua/click', 'parameters': {'element_id': 'input_search_bar'}}
        elif action == 'type_query':
            text = value.get('text', 'AIOS syscall')
            if not isinstance(text, str) or len(text) > 500:
                raise ValueError('输入文本长度无效')
            tool_call = {'name': 'litecua/type', 'parameters': {'element_id': 'input_search_bar', 'text': text, 'append': False}}
        elif action == 'hotkey_run':
            tool_call = {'name': 'litecua/hotkey', 'parameters': {'keys': ['ctrl', 'shift', 'f']}}
        elif action == 'restore_boot':
            tool_call = {'name': 'litecua/snapshot', 'parameters': {'action': 'restore', 'name': 'boot'}}
        else:
            raise ValueError('不支持的桌面操作')
        result = self.kernel.execute_request('console-litecua', ToolQuery(tool_calls=[tool_call]))
        response = result['response']
        if response.status_code != 200:
            raise ValueError(response.error or '桌面操作执行失败')
        return {'action': action, 'result': response.response_message, 'state': self.vm.observe()}

    def submit(self, value):
        preset = value.get('preset')
        if preset not in ('dynamic', 'document', 'kernel', 'resources', 'agents', 'ipc', 'litecua', 'llm', 'team', 'engineering'):
            raise ValueError('不支持的任务场景')
        workers = value.get('workers', 2)
        if type(workers) is not int or not 1 <= workers <= 4:
            raise ValueError('并发数需为 1 至 4')
        text = value.get('prompt', '')
        if not isinstance(text, str) or len(text) > 4000:
            raise ValueError('文本最多 4000 字')
        identity = uuid4().hex
        job = {'id': identity, 'preset': preset, 'policy': 'native_drf', 'status': 'running',
               'created': time.time(), 'states': {}, 'attempts': {}, 'events': []}

        def select_worker():
            if preset in ('llm', 'team', 'engineering'):
                if not value.get('deterministic_stub') and not self.model_service.request('status')['configured']:
                    raise ValueError('请先配置模型服务（如需离线演示请显式启用 deterministic_stub）')
                return self.execute_conversation, (identity, value)
            return self.execute, (identity, preset, text, workers)

        if self._job_store is not None:
            with self._admissions:
                with self.lock:
                    if any(item['status'] == 'running' for item in self.jobs.values()):
                        raise ValueError('请等待当前任务结束')
                    oldest = next(iter(self.jobs)) if len(self.jobs) >= 20 else None
                target, args = select_worker()

                # A rejected pool submission has no disk side effect. The worker
                # waits here until its durable record is visible to readers.
                def run_admitted():
                    with self._admissions, self.lock:
                        if identity not in self.jobs:
                            return
                    target(*args)

                self.pool.submit(run_admitted)
                try:
                    self.save(job)
                    if oldest is not None:
                        (self.root / (oldest + '.json')).unlink(missing_ok=True)
                except BaseException:
                    (self.root / (identity + '.json')).unlink(missing_ok=True)
                    raise
                with self.lock:
                    if oldest is not None:
                        self.jobs.pop(oldest)
                    self.jobs[identity] = job
            return {'id': identity}
        with self.lock:
            if any(job['status'] == 'running' for job in self.jobs.values()):
                raise ValueError('请等待当前任务结束')
            if len(self.jobs) >= 20:
                oldest = next(iter(self.jobs))
                (self.root / (oldest + '.json')).unlink(missing_ok=True)
                self.jobs.pop(oldest)
            self.jobs[identity] = job
            try:
                self.save(job)
                target, args = select_worker()
                self.pool.submit(target, *args)
            except Exception:
                self.jobs.pop(identity)
                raise
        return {'id': identity}

    def save(self, job):
        if self._job_store is not None:
            self._job_store.save(job)
            return
        path = self.root / (job['id'] + '.json')
        temporary = path.with_suffix('.tmp')
        with temporary.open('w', encoding='utf-8') as stream:
            json.dump(job, stream, ensure_ascii=False, separators=(',', ':'), default=lambda o: '<callable>' if callable(o) else str(o))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)

    def execute_conversation(self, identity, value):
        try:
            conv_payload = {
                'conversation_id': 'job_' + identity,
                'request_id': identity,
                'mode': value['preset'],
                'project': value.get('project', 'pricing'),
                'prompt': value.get('prompt') or '完成当前受控任务',
                'allow_repair_round_2': value.get('allow_repair_round_2', True),
                'include_audit_branch': value.get('include_audit_branch', False),
                'simulate_audit_failure': value.get('simulate_audit_failure', False),
                'deterministic_stub': value.get('deterministic_stub', False),
                'model_budget': value.get('model_budget'),
            }
            self.conversations.submit(conv_payload, workflow_id=identity)
        except Exception as exc:
            with self.edit_job(identity) as job:
                job.update(status='failed', error=f'执行未完成，未自动重提模型请求 ({exc})')

    def execute(self, identity, preset, text, workers):
        def summary(task, upstream, attempt):
            return {'summary': upstream}

        if preset in ('kernel', 'resources', 'agents', 'ipc', 'litecua'):
            from runtime.scenarios import tasks as native_tasks
            tasks = native_tasks(self.kernel, preset, identity, text)
        elif preset == 'document':
            tasks = [{'id': 'stats', 'query_type': 'tool', 'query_data': {'tool_calls': [
                {'name': 'text.stats', 'parameters': {'text': text}}]}},
                {'id': 'report', 'depends_on': ['stats'], 'handler': summary}]
        else:
            def branch(*_):
                time.sleep(0.15)
                return {'checked': True}

            def broken(*_):
                raise ValueError('Synthetic isolated branch failure')

            tasks = [{'id': 'plan', 'handler': lambda *_: {'ready': True}, 'spawn_tasks': [
                {'id': 'extra', 'handler': branch, 'wire_into': ['report']}]},
                {'id': 'analysis', 'depends_on': ['plan'], 'handler': branch},
                {'id': 'probe', 'depends_on': ['plan'], 'handler': broken},
                {'id': 'probe_report', 'depends_on': ['probe'], 'handler': summary},
                {'id': 'report', 'depends_on': ['analysis'], 'handler': summary}]
        try:
            result = self.kernel.workflow_engine.run_workflow(identity, tasks, max_workers=workers)
            status = 'completed_with_failures' if any(state in ('failed', 'unschedulable') for state in result['states'].values()) else 'succeeded'
            changes = {**result, 'status': status, 'finished': time.time()}
        except Exception:
            changes = {'status': 'failed', 'error': '任务未完成，请核对内核记录', 'finished': time.time()}
        with self.edit_job(identity) as job:
            job.update(changes)


def create_server(console, port=18892):
    dispatcher = ConsoleDispatcher(console)
    if native_extension is not None:
        return native_extension.AxumServerHandle(port, 'console', console.csrf, dispatcher)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def respond(self, response):
            code, media, raw, download_name = response
            self.send_response(code)
            self.send_header('Content-Type', media)
            self.send_header('Content-Length', str(len(raw)))
            self.send_header('Cache-Control', 'no-store')
            self.send_header('X-Content-Type-Options', 'nosniff')
            if download_name:
                self.send_header('Content-Disposition', f'attachment; filename="{download_name}"')
            self.end_headers()
            self.wfile.write(raw)

        def local(self):
            self.connection.settimeout(5)
            host = self.headers.get('Host', '').lower()
            if host not in (f'127.0.0.1:{self.server.server_port}', f'localhost:{self.server.server_port}'):
                self.respond(json_reply(403, {'error': '仅接受本机地址'}))
                return False
            return True

        def do_GET(self):
            if not self.local():
                return
            path = urlsplit(self.path).path
            if path == '/favicon.ico':
                self.send_response(204)
                self.send_header('Content-Length', '0')
                self.end_headers()
                return
            if path == '/':
                html = (STATIC / 'chat.html').read_text(encoding='utf-8')
                html = html.replace('/static/chat.js', '/static/native-chat.js').replace('</head>', '<script src="/static/vendor/katex/katex.min.js" defer></script><script src="/static/markdown.js" defer></script><link rel="stylesheet" href="/static/vendor/katex/katex.min.css"></head>')
                return self.respond((200, 'text/html; charset=utf-8', html.encode(), None))
            if path in ('/console', '/console/'):
                html = (STATIC / 'console.html').read_text(encoding='utf-8')
                html = html.replace('</body>', '<script src="/static/native-console.js"></script></body>')
                return self.respond((200, 'text/html; charset=utf-8', html.encode(), None))
            if path.startswith('/static/'):
                target = (STATIC / path.removeprefix('/static/')).resolve()
                media = {'.css': 'text/css', '.js': 'application/javascript', '.woff2': 'font/woff2', '.woff': 'font/woff', '.ttf': 'font/ttf'}
                if not target.is_relative_to(STATIC) or not target.is_file() or target.suffix not in media:
                    return self.respond(json_reply(404, {'error': '资源不存在'}))
                return self.respond((200, media[target.suffix], target.read_bytes(), None))
            self.respond(dispatcher.get(self.path))

        def do_POST(self):
            if not self.local():
                return
            origin = self.headers.get('Origin')
            if origin and urlsplit(origin).netloc != self.headers.get('Host'):
                return self.respond(json_reply(403, {'error': '请求校验失败'}))
            if (self.path != '/query' or origin) and not compare_digest(
                self.headers.get('X-AgentRT-CSRF', ''), console.csrf
            ):
                return self.respond(json_reply(403, {'error': '请求校验失败'}))
            try:
                size = int(self.headers.get('Content-Length', '0'))
                if not 0 < size <= (12 * 1024 * 1024 if self.path == '/api/attachments' else 1024 * 1024):
                    raise ValueError('请求大小无效')
                value = json.loads(self.rfile.read(size))
                if not isinstance(value, dict):
                    raise ValueError('需要 JSON 对象')
            except (ValueError, TypeError):
                return self.respond(json_reply(400, {'error': '输入无效或场景尚未接通'}))
            if self.path == '/api/chat/turns' and value.get('stream'):
                return self.respond_stream(value)
            return self.respond(dispatcher.post(self.path, value))

        def respond_stream(self, value):
            self.send_response(200)
            self.send_header('Content-Type', 'text/event-stream; charset=utf-8')
            self.send_header('Cache-Control', 'no-store')
            self.send_header('Connection', 'close')
            self.end_headers()
            self.close_connection = True

            def emit(kind, data):
                try:
                    self.wfile.write(('event: ' + kind + '\ndata: ' + json.dumps(data, ensure_ascii=False) + '\n\n').encode())
                    self.wfile.flush()
                except OSError:
                    pass

            try:
                result = dispatcher.stream_value(value, observer=lambda event: emit('delta', event))
                emit('complete', result)
            except Exception:
                emit('failed', {'error': '请求未完成，未自动重试'})

    server = ThreadingHTTPServer(('127.0.0.1', port), Handler)
    server.daemon_threads = True
    return server


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--port', type=int, default=18892)
    parser.add_argument('--data-dir', type=Path, default=Path('native-web-data'))
    parser.add_argument('--cgroup-root', help='Delegated subtree with cpu, memory and pids enabled')
    args = parser.parse_args()
    with AIOSKernelRuntime(storage_root=str(args.data_dir / 'storage'), cgroup_root=args.cgroup_root) as kernel:
        console = NativeConsole(kernel, args.data_dir / 'jobs')
        try:
            with create_server(console, args.port) as server:
                print(f'http://127.0.0.1:{server.server_port}/console/', flush=True)
                try:
                    server.serve_forever()
                except KeyboardInterrupt:
                    pass
        finally:
            console.close()


if __name__ == '__main__':
    main()
