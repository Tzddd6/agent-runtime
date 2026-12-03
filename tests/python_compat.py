"""Verify legacy Python call shapes against the resident Rust kernel."""
import json
import os
from pathlib import Path
import sys
import tempfile
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from runtime_support import ROOT

sys.path[:0] = [str(ROOT / 'python/legacy'), str(ROOT / 'python')]
from cerebrum.llm.apis import LLMQuery, LLMResponse
from cerebrum.memory.apis import MemoryQuery
from cerebrum.storage.apis import StorageQuery
from cerebrum.tool.apis import ToolQuery

from rust_runtime import AIOSKernelRuntime, AutoTool, ConfigManager, LLMSyscall, SimpleContextManager
from rust_runtime import fifo_scheduler, useCore, useLLMRequestQueue, useMemoryManager, useStorageManager, useToolManager

for key in ('AIOS_MODEL_NAME', 'AIOS_MODEL_API_KEY', 'AIOS_MODEL_BASE_URL', 'DEEPSEEK_API_KEY'):
    os.environ.pop(key, None)


with tempfile.TemporaryDirectory() as temp:
    root = Path(temp)
    config_file = root / 'config.json'
    config_file.write_text(json.dumps({'memory': {'memory_limit': 32100, 'eviction_k': 3}}))
    config = ConfigManager(config_file)
    config.save_config()
    config.refresh()
    assert config.get_memory_config()['memory_limit'] == 32100
    runtime = AIOSKernelRuntime('rr', storage_root=root / 'state', config=config)
    try:
        runtime.execute_request('fixture', LLMQuery())
        raise AssertionError('stopped runtime accepted syscall')
    except RuntimeError:
        pass
    with runtime:
        for path in ('/api/chat/turns', '/api/jobs', '/query'):
            try:
                urlopen(Request(runtime.address + path, b'{invalid',
                                {'Content-Type':'application/json'}), timeout=5).close()
                raise AssertionError('malformed JSON was accepted')
            except HTTPError as error:
                assert error.code == 400
        try:
            runtime._request('/api/chat/conversations/invalid%21')
            raise AssertionError('invalid conversation ID was accepted')
        except HTTPError as error:
            assert error.code == 404
        assert runtime.status_snapshot()['scheduler_policy'] == 'rr'
        assert runtime.status_snapshot()['components']['memory_limit_bytes'] == 32100
        scope_model = LLMQuery(model='mock-aios-core', messages=[{'role': 'user', 'content': 'hello'}])
        assert isinstance(runtime.syscall_executor.create_syscall('fixture', scope_model), LLMSyscall)
        resources = {'cpu_milli': 150, 'memory_bytes': 64 * 1024 ** 2, 'pids': 4}
        with runtime.task_scope('fixture', resource_limit=resources, max_model_calls=1, max_tokens=3000) as scope:
            context = scope.put_context({'hello': 'world'}, ['approved'])
            data = scope.execute(scope_model)
            assert isinstance(data['response'], LLMResponse) and 'hello' in data['response'].response_message
            assert data['syscall_id'] and data['start_times']
            assert scope.execute(scope_model)['response'].error_code == 'agent_model_budget'
            assert runtime.status_snapshot()['drf_resources']['agents']['fixture']['resource_limit'] == resources
            permitted = scope.execute(ToolQuery(tool_calls=[{'name': 'text.stats', 'parameters': {'text': 'scoped'}}]))
            assert permitted['response'].response_message['chars'] == 6
            try:
                scope.execute(ToolQuery(tool_calls=[{'name': 'text.stats', 'parameters': {'text': 'scoped'}}],
                                        resources={'cpu_milli': 151}))
                raise AssertionError('scope admitted a Worker above its CPU limit')
            except HTTPError as error:
                assert error.code == 400
            for agent in ['approved', 'unapproved']:
                token = runtime._request(f'/core/ipc/{agent}/issue-token', {})['token']
                try:
                    page = runtime._request(f'/core/ipc/{agent}/read-context', {'ctx_id': context, 'token': token})
                except HTTPError as error:
                    assert agent == 'unapproved' and error.code == 400
                else:
                    assert agent == 'approved' and 'world' in page['slice']
        try:
            runtime._request('/core/ipc/approved/read-context', {'ctx_id': context,
                'token': runtime._request('/core/ipc/approved/issue-token', {})['token']})
            raise AssertionError('scope output survived release')
        except HTTPError as error:
            assert error.code == 400
        result = runtime.execute_request('other', MemoryQuery(operation_type='add_memory',
            params={'content': 'rust memory'}, user_id='compat'))
        assert result['response'].status_code == 200
        write = StorageQuery(operation_type='write', params={'path': 'example.txt', 'content': 'a b c'})
        assert runtime.execute_request('other', write)['response'].status_code == 200
        AutoTool.register('echo_it', lambda params: params['text'])
        call = ToolQuery(tool_calls=[{'name': 'echo_it', 'parameters': {'text':'custom'}},
                                    {'name': 'text.stats', 'parameters': {'text':'one two'}}])
        results = runtime.execute_request('other', call)['response'].response_message
        assert [item['result'] for item in results] == ['custom', {'chars':7, 'lines':1, 'words':2}]
        assert runtime.syscall_executor.get_history(1)[0]['target'] == 'tool'
    assert runtime.address is None

context = SimpleContextManager()
context.start()
assert context.save_context(1, 'fixture', [], iter(['a', 'b']), 0) == ('a', False)
assert context.check_restoration(1)
assert context.save_context(1, 'fixture', [], []) == ('ab', True)
assert not context.check_restoration(1)
context.stop()

with tempfile.TemporaryDirectory() as temp:
    core = useCore([{'name': 'mock-local-one', 'backend': 'mock'}, {'name': 'mock-local-two', 'backend': 'mock'}])
    tools = useToolManager(autostart_mcp=True)
    with fifo_scheduler(llm=core, memory_manager=useMemoryManager(), storage_manager=useStorageManager(temp),
                        tool_manager=tools) as scheduler:
        assert scheduler.active and tools.mcp_server_process.poll() is None
        _, _, add, _ = useLLMRequestQueue()
        for model in ('mock-local-one', 'mock-local-two'):
            call = LLMSyscall('hooks', LLMQuery(messages=[{'role': 'user', 'content': 'queued'}]))
            add(call)
            assert call.event.wait(5) and call.status == 'done', (call.status, call.response)
            assert model in call.response.response_message
    assert not scheduler.active and tools.mcp_server_process is None
print('Python typed kernel lifecycle, config, scopes, tool registry and slice snapshots passed')
