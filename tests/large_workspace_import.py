"""Verify large LSFS files, atomic publication and recovery after an interrupted import."""

from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
from tempfile import TemporaryDirectory, TemporaryFile
from time import monotonic, sleep

from runtime_support import BIN, rpc, rust_server

MIB = 1024 * 1024
CHUNK = 64 * 1024


def fixture(path, size):
    head = b'a' * (CHUNK - 1) + '🔎中文'.encode()
    tail = b'\nunique-migration-marker\n'
    block = b'b' * CHUNK
    digest = sha256()
    with path.open('wb') as output:
        output.write(head)
        digest.update(head)
        remaining = size - len(head) - len(tail)
        while remaining:
            chunk = block[:remaining]
            output.write(chunk)
            digest.update(chunk)
            remaining -= len(chunk)
        output.write(tail)
        digest.update(tail)
    return digest.hexdigest()


def invoke(source, target):
    with TemporaryFile() as stdout, TemporaryFile() as stderr, subprocess.Popen(
        [BIN, 'import-python-state', source, target], stdout=stdout, stderr=stderr,
    ) as process:
        _, status, usage = os.wait4(process.pid, 0)
        process.returncode = os.waitstatus_to_exitcode(status)
        stdout.seek(0)
        stderr.seek(0)
        assert process.returncode == 0, stderr.read().decode()
        return json.load(stdout), usage.ru_maxrss


def interrupt_import(source, target):
    with subprocess.Popen([BIN, 'import-python-state', source, target], stdout=subprocess.DEVNULL) as process:
        try:
            limit = monotonic() + 10
            while process.poll() is None and monotonic() < limit:
                for database in target.parent.glob('.aios-import-*/kernel.sqlite3'):
                    try:
                        started = database.stat().st_size >= 4 * MIB
                    except FileNotFoundError:
                        continue
                    if started:
                        process.send_signal(signal.SIGSTOP)
                        _, stopped = os.waitpid(process.pid, os.WUNTRACED)
                        assert os.WIFSTOPPED(stopped)
                        assert not target.exists()
                        process.kill()
                        assert process.wait(timeout=10) == -signal.SIGKILL
                        assert not target.exists()
                        return
                sleep(.002)
            raise AssertionError('Workspace import was not observed while copying data')
        finally:
            if process.poll() is None:
                process.kill()


def storage(address, operation, **args):
    result = rpc(address, '/query', {'agent_name': 'migration-check', 'query_type': 'storage',
                 'query_data': {'operation_type': operation, 'params': args}}, timeout=30)['response']
    assert result['status_code'] == 200, (operation, result['error'])
    return result['response_message']


def check_contents(target, expected, large):
    with closing(sqlite3.connect(target / 'kernel.sqlite3')) as db:
        rows = db.execute('SELECT path, rowid FROM files ORDER BY path').fetchall()
        assert {path for path, _ in rows} == expected.keys()
        for path, identity in rows:
            digest = sha256()
            with db.blobopen('files', 'content', identity, readonly=True) as body:
                for chunk in iter(lambda: body.read(CHUNK), b''):
                    digest.update(chunk)
            assert digest.hexdigest() == expected[path], path
        assert db.execute('PRAGMA quick_check').fetchall() == [('ok',)]

    with rust_server(target) as address:
        assert json.loads(storage(address, 'list', path='notes')) == ['empty', 'empty.txt', '工程记录.txt']
        assert storage(address, 'read', path='notes/empty.txt') == ''
        file = storage(address, 'read', path=large)
        assert sha256(file.encode()).hexdigest() == expected[large]
        assert file[CHUNK - 1:CHUNK + 2] == '🔎中文'
        tools = rpc(address, '/query', {'agent_name': 'migration-check', 'query_type': 'tool',
                    'query_data': {'tool_calls': [{'name': 'file.read', 'parameters': {'path': large}}]}},
                    timeout=30)['response']
        assert tools['status_code'] == 200 and sha256(tools['response_message'].encode()).hexdigest() == expected[large]
        share = json.loads(storage(address, 'share', path=large))
        assert share['sha256_prefix'] == expected[large][:16]
        hits = json.loads(storage(address, 'retrieve', query_text='unique-migration-marker'))
        assert large in {hit['file_path'] for hit in hits}
        storage(address, 'write', path=large, content='new revision')
        assert storage(address, 'read', path=large) == 'new revision'
        rolled_back = storage(address, 'rollback', path=large, n=1)
        assert sha256(rolled_back.encode()).hexdigest() == expected[large]
    with rust_server(target) as address:
        assert sha256(storage(address, 'read', path=large).encode()).hexdigest() == expected[large]
        storage(address, 'delete_dir', path='archive')
        assert 'archive' not in json.loads(storage(address, 'list', path=''))


def check_rejection(root):
    source, target = root / 'invalid-source', root / 'not-published'
    storage_dir = source / 'storage'
    storage_dir.mkdir(parents=True)
    (storage_dir / 'a-good.txt').write_text('valid text', encoding='utf-8')
    invalid = storage_dir / 'z-bad.txt'
    invalid.write_bytes(b'z' * CHUNK + b'\xf0\x9f\x92')
    before = set(root.glob('.aios-import-*'))
    failed = subprocess.run([BIN, 'import-python-state', source, target], capture_output=True)
    assert failed.returncode != 0 and b'incomplete UTF-8' in failed.stderr, failed.stderr
    assert not target.exists() and set(root.glob('.aios-import-*')) == before
    invalid.unlink()
    invalid.symlink_to(storage_dir / 'a-good.txt')
    failed = subprocess.run([BIN, 'import-python-state', source, target], capture_output=True)
    assert failed.returncode != 0 and not target.exists()
    assert set(root.glob('.aios-import-*')) == before


def main():
    with TemporaryDirectory() as directory:
        root = Path(directory)
        source, target = root / 'python', root / 'rust'
        workspace = source / 'storage'
        (workspace / 'notes' / 'empty').mkdir(parents=True)
        (workspace / 'archive').mkdir()
        large = 'notes/工程记录.txt'
        sizes = {large: 17 * MIB, 'archive/first.txt': 60 * MIB, 'archive/second.txt': 60 * MIB}
        expected = {path: fixture(workspace / path, size) for path, size in sizes.items()}
        (workspace / 'notes/empty.txt').touch()
        expected['notes/empty.txt'] = sha256(b'').hexdigest()
        interrupt_import(source, target)
        report, peak_kib = invoke(source, target)
        assert report['files'] == len(expected) and report['workspace_bytes'] == sum(sizes.values()), report
        check_contents(target, expected, large)
        check_rejection(root)
        print(f'Imported {report["workspace_bytes"] // MIB} MiB with {peak_kib} KiB peak RSS. '
              'Digest, API, rollback, restart, interruption, retry and rejection passed.')


if __name__ == '__main__':
    main()
