"""Verify pre-start interruption, explicit resume and conservative recovery."""
import json
from pathlib import Path
import sqlite3
import tempfile
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from runtime_support import rust_server, verify_download


def post(address, value):
    request = Request(address + '/api/chat/turns', data=json.dumps(value).encode(),
                      headers={'Content-Type': 'application/json'})
    with urlopen(request, timeout=30) as response:
        return json.load(response)


def get_archive(address, result):
    with urlopen(address + result['download_url'], timeout=10) as response:
        return response.read()


def resume(address, result):
    request = Request(address + result['resume_url'], data=b'', method='POST')
    with urlopen(request, timeout=30) as response:
        return json.load(response)


def start(address, project, request_id):
    request = {'conversation_id': 'recovery_' + project, 'request_id': request_id,
               'prompt': '修复并验证', 'mode': 'engineering', 'project': project,
               'deterministic_stub': True, 'interrupt_verification': True}
    result = post(address, request)
    assert result['status'] == 'interrupted' and result['recovery_supported'] is True, result
    assert result['states']['review'] == result['states']['answer'] == 'waiting'
    assert post(address, request) == result
    return request, result


with tempfile.TemporaryDirectory() as directory:
    state = Path(directory) / 'state'
    with rust_server(state) as address:
        request, interrupted = start(address, 'json_pointer', 'request_1')
    with rust_server(state) as address:
        resumed = resume(address, interrupted)
        assert resumed['status'] == 'succeeded' and resumed['resumed'] is True, resumed
        assert resumed['execution_evidence']['model_calls_during_resume'] == 0
        assert resumed['attempts']['verify'] == 2 and resumed['attempts']['patch'] == 1
        assert resumed['states']['review'] == resumed['states']['answer'] == 'succeeded'
        assert next(node for node in resumed['graph'] if node['id'] == 'answer')['depends_on'] == ['review']
        assert any(event['task_id'] == 'verify' and event['state'] == 'resumed' for event in resumed['events'])
        workers = resumed['execution_evidence']['verification_workers']
        assert len(workers) == 2 and workers[0]['id'] != workers[1]['id']
        assert workers[0]['interrupted_before_start'] and workers[0]['reclaimed'] and workers[0]['returncode'] != 0
        assert workers[1]['reclaimed'] and workers[1]['returncode'] == 0
        assert workers[0]['parameters_sha256'] == workers[1]['parameters_sha256']
        archive = get_archive(address, resumed)
        verified = verify_download(archive, resumed['source_sha256'], multi_file=True)
        assert verified == resumed['execution_evidence']
        with urlopen(address + '/core/syscalls', timeout=5) as response:
            history = json.load(response)['syscalls']
        assert not any(item['target'] == 'llm' for item in history)
        try:
            resume(address, interrupted)
            raise AssertionError('completed request was resumed twice')
        except HTTPError as error:
            assert error.code == 409

    def wait_for_job(address, job):
        end = time.monotonic() + 15
        while time.monotonic() < end:
            with urlopen(address + '/api/jobs/' + job, timeout=5) as response:
                detail = json.load(response)
            if detail['status'] not in ('queued', 'running'):
                return detail
            time.sleep(.05)
        raise AssertionError('console job did not finish')

    with rust_server(state) as address:
        options = {'preset': 'engineering', 'project': 'pricing', 'prompt': '验证控制台恢复',
                   'deterministic_stub': True, 'interrupt_verification': True}
        with urlopen(Request(address + '/api/jobs', json.dumps(options).encode(),
                             {'Content-Type':'application/json'}), timeout=10) as response:
            job = json.load(response)['id']
        interrupted_job = wait_for_job(address, job)
        assert interrupted_job['status'] == 'interrupted'
        assert interrupted_job['recovery_available'] is True
        assert interrupted_job['resume_url'] == '/api/jobs/' + job + '/resume'
        try:
            urlopen(address + '/api/jobs/' + job + '/download', timeout=10)
        except HTTPError as error:
            assert error.code == 409
        else:
            raise AssertionError('interrupted job exposed an unverified archive')
    with rust_server(state) as address:
        request = Request(address + interrupted_job['resume_url'], data=b'', method='POST')
        with urlopen(request, timeout=10) as response:
            assert response.status == 202 and json.load(response)['id'] == job
        restored_job = wait_for_job(address, job)
        assert restored_job['status'] == 'succeeded' and restored_job['resumed']
        assert restored_job['attempts']['verify'] == 2
        assert restored_job['recovery_available'] is False
        assert restored_job['engineering']['accepted'] and restored_job['engineering']['project_id'] == 'pricing'
        assert restored_job['agent_telemetry']['tester_agent']['worker_pids']
        assert restored_job['agent_telemetry']['patcher_agent']['model_calls_used'] == 0
        assert get_archive(address, restored_job).startswith(b'PK')

    with rust_server(state) as address:
        _, interrupted = start(address, 'pricing', 'request_2')
    with sqlite3.connect(state / 'chat.sqlite3') as database:
        job, raw = database.execute('SELECT job_id,checkpoint FROM engineering_checkpoints').fetchone()
        checkpoint = json.loads(raw)
        checkpoint['saved']['results']['patch']['source'] += '\n# changed'
        database.execute('UPDATE engineering_checkpoints SET checkpoint=? WHERE job_id=?', (json.dumps(checkpoint), job))
    with rust_server(state) as address:
        rejected = resume(address, interrupted)
        assert rejected['status'] == 'needs_reconciliation', rejected
        with urlopen(address + '/core/syscalls', timeout=5) as response:
            assert json.load(response)['syscalls'] == []
        try:
            resume(address, interrupted)
            raise AssertionError('unconfirmed checkpoint was retried')
        except HTTPError as error:
            assert error.code == 409
print('Engineering pre-start interruption, safe resume and tamper rejection passed')
