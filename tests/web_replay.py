"""Exercise chat replay and reconcile jobs across the two database commits."""

import base64
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from runtime_support import rpc, rust_server


def events(address, path, body=None, headers=None):
    data = json.dumps(body).encode() if body is not None else None
    with urlopen(Request(address + path, data, {
        'Content-Type': 'application/json', **(headers or {}),
    }), timeout=10) as response:
        assert response.headers.get_content_type() == 'text/event-stream'
        frames = []
        for block in response.read().decode().split('\n\n'):
            fields = dict(line.split(': ', 1) for line in block.splitlines() if ': ' in line)
            if 'event' in fields:
                frames.append((fields['event'], json.loads(fields['data'])))
        return frames


def wait_finished(address, job_id):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        job = rpc(address, '/api/jobs/' + job_id)
        if job['status'] not in ('queued', 'running'):
            return job
        time.sleep(.02)
    raise AssertionError(f'Job {job_id} remained running')


def reset_job(root, job_id):
    """Model a stop before the terminal console job transaction committed."""
    with closing(sqlite3.connect(root / 'jobs.sqlite3')) as db, db:
        db.execute("UPDATE jobs SET status='running', detail=? WHERE id=?",
                   (json.dumps({'states': {}, 'attempts': {}, 'events': []}), job_id))
        db.execute("DELETE FROM job_events WHERE job_id=? AND json_extract(payload,'$.kind')='job'"
                   " AND json_extract(payload,'$.state')<>'running'", (job_id,))


def main():
    with TemporaryDirectory() as directory:
        root = Path(directory)
        with rust_server(root) as address:
            attached = rpc(address, '/api/attachments', {
                'conversation_id': 'finished', 'name': 'reference.txt',
                'data': base64.b64encode(b'reference data').decode(),
            })['id']
            request = {'conversation_id': 'finished', 'request_id': 'first', 'prompt': 'Fixture',
                       'mode': 'llm', 'attachments': [attached], 'deterministic_stub': True}
            finished = rpc(address, '/api/chat/turns', request)
            assert finished['status'] == 'succeeded', finished
            interrupted = {'conversation_id': 'unknown', 'request_id': 'second', 'prompt': 'Uncertain',
                           'mode': 'llm', 'deterministic_stub': True}
            other = rpc(address, '/api/chat/turns', interrupted)
            assert other['status'] == 'succeeded', other
            console_id = rpc(address, '/api/jobs', {'preset': 'engineering', 'project': 'pricing',
                                                  'deterministic_stub': True})['id']
            console = wait_finished(address, console_id)
            assert console['status'] == 'succeeded', console
            assert console['engineering']['artifact']['zip_download_url'] == f'/api/jobs/{console_id}/download'
            history = events(address, f'/api/jobs/{console_id}/events')
            progress = [data for kind, data in history if kind == 'progress']
            assert len(progress) >= 4
            from_query = events(address, f'/api/jobs/{console_id}/events?after={progress[1]["sequence"]}')
            assert from_query == history[2:]
            from_header = events(address, f'/api/jobs/{console_id}/events?after={progress[1]["sequence"]}',
                                 headers={'Last-Event-ID': str(progress[2]['sequence'])})
            assert from_header == history[3:]
            resume_id = rpc(address, '/api/jobs', {
                'preset': 'engineering', 'project': 'json_pointer',
                'deterministic_stub': True, 'interrupt_verification': True,
            })['id']
            pending_resume = wait_finished(address, resume_id)
            assert pending_resume['status'] == 'interrupted' and pending_resume['recovery_available']
            claimed_id = rpc(address, '/api/jobs', {
                'preset': 'engineering', 'project': 'pricing',
                'deterministic_stub': True, 'interrupt_verification': True,
            })['id']
            claimed_job = wait_finished(address, claimed_id)
            assert claimed_job['recovery_available']
            ordinary = rpc(address, '/api/jobs', {'preset': 'document', 'prompt': 'durable checkpoint'})['id']
            assert wait_finished(address, ordinary)['status'] == 'succeeded'

        reset_job(root, console_id)
        reset_job(root, other['job_id'])
        reset_job(root, ordinary)
        with closing(sqlite3.connect(root / 'chat.sqlite3')) as db, db:
            db.execute("UPDATE turns SET status='running', result=NULL WHERE conversation_id='unknown'")
            # A previously interrupted job can still have its old finished timestamp.
            db.execute("UPDATE turns SET status='running', result=NULL WHERE request_id=?", (resume_id,))
            db.execute("UPDATE engineering_checkpoints SET phase='verifying' WHERE request_id=?", (resume_id,))
            # The chat claim committed, while the job index still shows the prior interruption.
            db.execute("UPDATE turns SET status='running' WHERE request_id=?", (claimed_id,))
            db.execute("UPDATE engineering_checkpoints SET phase='claimed' WHERE request_id=?", (claimed_id,))
        with closing(sqlite3.connect(root / 'jobs.sqlite3')) as db, db:
            db.execute("INSERT INTO job_events(job_id,payload) VALUES(?,?)", (
                ordinary, json.dumps({'kind': 'task', 'task_id': 'report', 'state': 'running', 'attempt': 1}),
            ))
        with closing(sqlite3.connect(root / 'attachments.sqlite3')) as db, db:
            db.execute('DELETE FROM attachments WHERE id=?', (attached,))

        with rust_server(root) as address:
            replay = events(address, '/api/chat/turns', {
                **request, 'project': 'pricing', 'use_memory': True, 'use_knowledge': True, 'stream': True,
            })
            assert replay == [('complete', finished)], replay
            try:
                rpc(address, '/api/chat/turns', {**request, 'attachments': []})
            except HTTPError as error:
                assert error.code == 400
            else:
                raise AssertionError('Changed attachments accepted for an existing request ID')
            recovered = rpc(address, '/api/chat/turns', interrupted)
            assert recovered['status'] == 'interrupted' and recovered['recovery_supported'] is False
            assert '不会自动重试' in recovered['answer']
            stored = rpc(address, '/api/chat/conversations/unknown')['turns'][0]
            assert stored['answer'] == recovered['answer']
            assert rpc(address, f'/api/jobs/{other["job_id"]}')['status'] == 'interrupted'
            repaired = rpc(address, f'/api/jobs/{console_id}')
            assert repaired['status'] == 'succeeded' and 'error' not in repaired, repaired
            with urlopen(address + repaired['download_url'], timeout=5) as archive:
                assert archive.read(2) == b'PK'
            terminal = events(address, f'/api/jobs/{console_id}/events')[-1]
            assert terminal == ('finished', {'status': 'succeeded'}), terminal
            uncertain = rpc(address, f'/api/jobs/{resume_id}')
            assert uncertain['status'] == 'needs_reconciliation' and uncertain['recovery_available'] is False
            assert 'resume_url' not in uncertain
            try:
                rpc(address, f'/api/jobs/{resume_id}/resume', {})
            except HTTPError as error:
                assert error.code == 409
            else:
                raise AssertionError('Unconfirmed verification was allowed to run again')
            assert rpc(address, '/core/status')['model_budget']['global_model_calls']['used'] == 0
            expected = rpc(address, f'/api/jobs/{ordinary}')
            assert expected['status'] == 'needs_reconciliation' and expected['recovery_available'] is False
            restored_claim = rpc(address, f'/api/jobs/{claimed_id}')
            assert restored_claim['status'] == 'interrupted' and restored_claim['recovery_available']
            with closing(sqlite3.connect(root / 'jobs.sqlite3')) as db, db:
                db.execute(f"""
                    CREATE TRIGGER block_resume BEFORE UPDATE OF status ON jobs
                    WHEN NEW.id='{claimed_id}' AND NEW.status='running'
                    BEGIN SELECT RAISE(ABORT,'fixture write error'); END
                """)
            try:
                rpc(address, f'/api/jobs/{claimed_id}/resume', {})
            except HTTPError as error:
                assert error.code == 409
                error.close()
            else:
                raise AssertionError('resume succeeded despite the job database failure')
            with closing(sqlite3.connect(root / 'chat.sqlite3')) as db:
                assert db.execute('SELECT status FROM turns WHERE request_id=?', (claimed_id,)).fetchone() == ('interrupted',)
                assert db.execute('SELECT phase FROM engineering_checkpoints WHERE request_id=?', (claimed_id,)).fetchone() == ('pending',)
            with closing(sqlite3.connect(root / 'jobs.sqlite3')) as db, db:
                db.execute("DROP TRIGGER block_resume")
            assert rpc(address, f'/api/jobs/{claimed_id}/resume', {})['id'] == claimed_id
            assert wait_finished(address, claimed_id)['execution_evidence']['model_calls_during_resume'] == 0

        with rust_server(root) as address:
            repaired = rpc(address, f'/api/jobs/{console_id}')
            assert sum(e['kind'] == 'job' and e['state'] == 'succeeded' for e in repaired['events']) == 1
    print('SSE cursors, chat replay, staged resume, failed claim rollback and crash recovery passed')


if __name__ == '__main__':
    main()
