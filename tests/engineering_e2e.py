"""Exercise controlled engineering, verified downloads and restart recovery."""
import hashlib
import json
from pathlib import Path
import sqlite3
import subprocess
import tempfile
from urllib.error import HTTPError
from urllib.request import Request, urlopen
import zipfile

from runtime_support import rust_server, verify_download


def post(address, value):
    req = Request(address + '/api/chat/turns', data=json.dumps(value).encode(),
                  headers={'Content-Type': 'application/json'})
    with urlopen(req, timeout=30) as response:
        return json.load(response)


def get_archive(address, result):
    with urlopen(address + result['download_url'], timeout=10) as response:
        assert response.headers['Content-Type'] == 'application/zip'
        return response.read()


with tempfile.TemporaryDirectory() as directory:
    state = Path(directory) / 'state'
    saved = None
    with rust_server(state) as address:
        for project in ['pricing', 'intervals', 'text_normalization', 'order_service', 'json_pointer']:
            request = {'conversation_id': 'engineering_' + project, 'request_id': 'request_1',
                       'prompt': '修复项目并验证', 'mode': 'engineering', 'project': project,
                       'deterministic_stub': True}
            result = post(address, request)
            assert result['status'] == 'succeeded', (project, result)
            assert result['recovery_supported'] is True
            archive = get_archive(address, result)
            assert hashlib.sha256(archive).hexdigest() == result['artifact']['zip_sha256']
            multi = project in ('order_service', 'json_pointer')
            verified = verify_download(archive, result['source_sha256'], multi_file=multi)
            assert verified == result['execution_evidence']
            assert post(address, request) == result
            if multi:
                with tempfile.TemporaryDirectory() as extracted:
                    bundle = Path(extracted)
                    zip_path = bundle / 'delivery.zip'
                    zip_path.write_bytes(archive)
                    with zipfile.ZipFile(zip_path) as zipped:
                        assert 'tests/test_hidden.py' not in zipped.namelist()
                        zipped.extractall(bundle)
                    code = "import sys,unittest; sys.path.insert(0,sys.argv[1]); r=unittest.TextTestRunner().run(unittest.defaultTestLoader.discover(sys.argv[2])); sys.exit(not r.wasSuccessful() or not r.testsRun)"
                    subprocess.run(['python3', '-I', '-B', '-c', code, str(bundle / 'src'), str(bundle / 'tests')],
                                   capture_output=True, check=True, timeout=10)
            saved = request, result, archive
    with rust_server(state) as address:
        request, result, archive = saved
        assert post(address, request) == result
        assert get_archive(address, result) == archive
    with sqlite3.connect(state / 'chat.sqlite3') as database:
        database.execute('UPDATE deliveries SET archive=? WHERE job_id=?', (b'tampered', result['job_id']))
    with rust_server(state) as address:
        try:
            get_archive(address, result)
            raise AssertionError('tampered delivery was returned')
        except HTTPError as error:
            assert error.code == 422
print('Five engineering projects, verified ZIPs, restart and tamper rejection passed')
