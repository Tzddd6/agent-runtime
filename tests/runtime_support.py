"""Helpers for testing the Rust binary without another checkout."""

from contextlib import contextmanager
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import re
import subprocess
from urllib.request import Request, urlopen
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "target" / "release" / "rust-runtime"


@contextmanager
def rust_server(directory, environment=None, *, binary=BIN):
    with subprocess.Popen([binary, "serve", "0", "--state", directory],
                          stderr=subprocess.PIPE, text=True, env=environment) as process:
        try:
            line = process.stderr.readline()
            match = re.search(r"http://127\.0\.0\.1:\d+", line)
            assert match, line
            yield match.group()
        finally:
            process.terminate()
            process.wait(timeout=5)


def rpc(address, path, value=None, headers=None, *, timeout=5):
    headers = {"Content-Type": "application/json", **(headers or {})}
    body = json.dumps(value).encode() if value is not None else None
    with urlopen(Request(address + path, data=body, headers=headers), timeout=timeout) as response:
        return json.load(response)


def verify_download(data, expected, *, multi_file):
    with ZipFile(BytesIO(data)) as archive:
        names = set(archive.namelist())
        assert len(names) == len(archive.namelist())
        assert "tests/test_hidden.py" not in names
        sums = dict(line.split("  ", 1)[::-1]
                    for line in archive.read("SHA256SUMS.txt").decode().splitlines())
        assert sums.pop("__SOURCE_TREE_SHA256__") == expected
        assert sums.keys() == names - {"SHA256SUMS.txt"}
        for name, digest in sums.items():
            assert sha256(archive.read(name)).hexdigest() == digest, name
        files = {name.removeprefix("src/"): archive.read(name)
                 for name in names if name.startswith("src/")}
        assert files
        digest = sha256()
        if multi_file:
            for name, content in sorted(files.items()):
                digest.update(f"{name}:{len(content)}\n".encode())
                digest.update(content)
                digest.update(b"\n")
        else:
            assert len(files) == 1
            digest.update(next(iter(files.values())))
        assert digest.hexdigest() == expected
        return json.loads(archive.read("execution_evidence.json"))
