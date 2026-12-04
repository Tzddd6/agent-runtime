"""Downstream Web operations shared by the Python HTTP reference and Rust Facade.

The Rust server owns HTTP validation, static assets, status caching and SSE
framing. These adapters preserve Python runtime, storage and fixture semantics.
"""

import json
from urllib.parse import parse_qs, urlsplit

from aios.tool.bindings import BOUND_TOOLS
from aios.tool.catalog import get_catalog
from cerebrum.memory.apis import MemoryQuery

JSON = 'application/json; charset=utf-8'


def json_reply(status, value):
    return status, JSON, json.dumps(value, ensure_ascii=False).encode(), None


def not_connected():
    return json_reply(404, {'error': '此功能尚未接通'})


class ConsoleDispatcher:
    def __init__(self, console):
        self.console = console

    def dispatch(self, method, target, body_json):
        if method == 'GET':
            return self.get(target)
        if method == 'POST':
            return self.post(target, json.loads(body_json))
        return not_connected()

    def stream_value(self, value, observer):
        value.pop('stream', None)
        return self.console.conversations.submit(value, observer=observer)

    def stream(self, body_json, emit):
        value = json.loads(body_json)
        return json.dumps(self.stream_value(
            value, lambda event: emit(json.dumps(event, ensure_ascii=False)),
        ), ensure_ascii=False)

    def _jobs(self):
        with self.console.lock:
            return [
                {key: job[key] for key in ('id', 'preset', 'policy', 'status')}
                for job in reversed(self.console.jobs.values())
            ]

    def get(self, target):
        parsed = urlsplit(target)
        path = parsed.path
        console = self.console
        kernel = console.kernel

        if path == '/core/status':
            return json_reply(200, kernel.status_snapshot())
        if path == '/core/syscalls':
            return json_reply(200, {'syscalls': kernel.syscall_executor.get_history()})
        if path == '/api/status':
            jobs = self._jobs()
            return json_reply(200, {
                'csrf': console.csrf,
                'enforcement': 'cgroup_v2' if kernel.cgroup_manager.enabled else 'process_group',
                'model': console.model_service.request('status')['model'],
                'kernel_status': kernel.status_snapshot(),
                'machine': console.telemetry.sample(),
                'syscalls': kernel.syscall_executor.get_history(),
                'jobs': jobs,
            })
        if path == '/api/jobs':
            return json_reply(200, {'jobs': self._jobs()})
        if path.startswith('/api/jobs/'):
            parts = path.strip('/').split('/')
            if len(parts) == 4 and parts[3] == 'download':
                identity = parts[2]
                try:
                    raw_zip = console.download_zip(identity)
                except (KeyError, FileNotFoundError):
                    return json_reply(404, {'error': '交付压缩包不存在'})
                except ValueError as exc:
                    return json_reply(409, {'error': str(exc)})
                return 200, 'application/zip', raw_zip, f'aios_delivery_{identity[:10]}.zip'
            try:
                return json_reply(200, console.detail(path.rsplit('/', 1)[1]))
            except KeyError:
                return json_reply(404, {'error': '运行不存在'})
        if path == '/api/model-profiles':
            return json_reply(200, console.model_service.request('profiles'))
        if path == '/api/chat/status':
            return json_reply(200, {
                'csrf': console.csrf,
                'model': console.model_service.request('status')['model'],
                'knowledge': {'documents': len(console.knowledge.listing()['documents'])},
                'amem_count': len(kernel.memory_manager.list_notes(user_id='local')),
            })
        if path == '/api/chat/conversations':
            return json_reply(200, {'conversations': console.conversations.store.listing()})
        if path.startswith('/api/chat/conversations/'):
            try:
                return json_reply(200, console.conversations.store.read(path.rsplit('/', 1)[1]))
            except (FileNotFoundError, ValueError):
                return json_reply(404, {'error': 'Conversation does not exist'})
        if path == '/api/knowledge':
            return json_reply(200, console.knowledge.listing())
        if path == '/api/knowledge/search':
            query = parse_qs(parsed.query).get('q', [''])[0]
            return json_reply(200, {'sources': console.knowledge.search(query)})
        if path == '/api/aios/ecosystem':
            return json_reply(200, {
                'amem_notes': kernel.memory_manager.list_notes(user_id='local'),
                'capabilities': {
                    'plugins': [
                        item for item in get_catalog()['plugins']
                        if item['id'] in BOUND_TOOLS
                        or item['id'] in kernel.process_service.OPERATIONS
                        or item['id'] in (
                            'text.search', 'text.diff', 'json.validate', 'csv.profile',
                            'csv.aggregate', 'python.syntax', 'clock.now', 'library.search',
                            'library.read', 'tools.discover',
                        )
                    ],
                    'skills': get_catalog()['skills'],
                },
                'agent_hub_apps': console.agent_hub.discover(),
                'litecua_state': console.vm.observe(),
                'model_profiles': console.model_service.request('profiles'),
            })
        return not_connected()

    def post(self, path, value):
        try:
            return self._post(path, value)
        except (ValueError, TypeError):
            return json_reply(400, {'error': '输入无效或场景尚未接通'})

    def _post(self, path, value):
        console = self.console
        kernel = console.kernel
        if path == '/query':
            return json_reply(200, kernel.handle_query_payload(value))
        if path == '/api/chat/turns':
            value.pop('stream', None)
            return json_reply(200, console.conversations.submit(value))
        if path == '/api/aios/intent':
            from aios.terminal.intent_router import IntentRouter

            prompt = value.get('prompt')
            if not isinstance(prompt, str) or not 0 < len(prompt) <= 2000:
                raise ValueError('文件指令长度无效')
            return json_reply(200, IntentRouter().execute_prompt(kernel, prompt, agent_name='console-storage'))
        if path == '/api/aios/litecua':
            return json_reply(200, console.run_litecua(value))
        if path == '/api/attachments':
            return json_reply(201, console.attachments.upload(value))
        if path in ('/api/model-profiles/save', '/api/model-profiles/select', '/api/model-profiles/remove'):
            if not console.conversations.lock.acquire(blocking=False):
                raise ValueError('请等待当前对话结束后再修改模型配置')
            try:
                return json_reply(200, console.model_service.request(path.rsplit('/', 1)[1], value))
            finally:
                console.conversations.lock.release()
        if path == '/api/jobs':
            return json_reply(202, console.submit(value))
        parts = path.split('/')
        if len(parts) == 6 and parts[1:4] == ['api', 'aios', 'agents']:
            name, operation = parts[4:]
            drf = kernel.scheduler.drf_controller
            if name not in drf.snapshot()['agents']:
                return json_reply(404, {'error': 'Agent 不存在'})
            if operation in ('pause', 'resume'):
                state = drf.set_existing_agent_paused(name, operation == 'pause')
            elif operation == 'terminate':
                kernel.process_service.terminate(name)
                state = drf.terminate_agent(name, ipc_manager=kernel.ipc_manager).state
            else:
                raise ValueError('控制操作无效')
            return json_reply(200, {'state': state, 'in_flight_policy': 'drain_before_release'})
        if path == '/api/knowledge/save':
            return json_reply(200, console.knowledge.save(value))
        if path == '/api/knowledge/remove':
            return json_reply(200, console.knowledge.remove(value))
        if path == '/api/memory/save':
            content = value.get('content')
            if not isinstance(content, str) or not 0 < len(content) <= 4000:
                raise ValueError('记忆最多 4000 字')
            result = kernel.execute_request('console-memory', MemoryQuery(
                operation_type='add_memory',
                params={'content': content, 'metadata': {'policy': 'shared'}},
                user_id='local',
                agent_id='console-memory',
            ))
            return json_reply(200, result['response'].to_dict())
        return not_connected()


class KernelDispatcher:
    """Legacy kernel RPC uses JSON at / and has two syscall aliases."""

    def __init__(self, kernel):
        self.kernel = kernel

    def dispatch(self, method, target, body_json):
        if method == 'GET':
            if target in ('/', '/core/status', '/status'):
                return json_reply(200, self.kernel.status_snapshot())
            if target.startswith(('/core/syscalls', '/syscalls')):
                return json_reply(200, {'syscalls': self.kernel.syscall_executor.get_history(limit=100)})
            return json_reply(404, {'error': f'Unknown endpoint: {target}'})
        if target == '/query':
            try:
                return json_reply(200, self.kernel.handle_query_payload(json.loads(body_json)))
            except Exception as exc:
                return json_reply(500, {'error': str(exc)})
        return json_reply(404, {'error': f'Unknown POST endpoint: {target}'})

    def stream(self, _body_json, _emit):
        raise ValueError('Kernel RPC does not provide streaming events')
