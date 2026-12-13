"""Native context handoff tests. Each flag value gets an isolated process."""

from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from importlib.util import find_spec
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest


def live_arenas():
    arenas = set()
    for path in Path("/proc/self/fd").iterdir():
        try:
            if os.readlink(path).startswith("/memfd:aios-context"):
                arenas.add(path.stat().st_ino)
        except FileNotFoundError:
            continue  # The descriptor used to list the directory has gone.
    return arenas


def run_child():
    import fcntl
    import resource
    from _aios_native import NativeContextStore

    enabled = os.environ.get("AIOS_NN_SHARED_PUT") == "1"
    data = bytes(range(256)) * 1024
    with TemporaryDirectory() as tmp:
        store = NativeContextStore(Path(tmp), 16 * 2**20, 64, True)
        before = live_arenas()
        identity = store.put("owner", data, ["reader"], [])
        assert identity == "ctx_" + sha256(data).hexdigest()
        staged = live_arenas() - before
        assert len(staged) == int(enabled), (enabled, staged)
        with unittest.TestCase().assertRaises(PermissionError):
            store.share(identity, "intruder")
        handle = store.share(identity, "reader")
        fd = handle.dup_fd()
        try:
            if enabled:
                assert os.fstat(fd).st_ino in staged
            # Linux UAPI F_GET_SEALS is 1034, also on Python builds that omit the name.
            assert fcntl.fcntl(fd, getattr(fcntl, "F_GET_SEALS", 1034)) & 15 == 15
            assert os.pread(fd, len(data), 0) == data
        finally:
            os.close(fd)

        def put_and_read(index):
            name = f"reader-{index}"
            assert store.put(name, data, [], []) == identity
            assert store.get(identity, name) == data
            assert store.share(identity, name).sha256 == handle.sha256

        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(put_and_read, range(12)))
        assert store.get(store.put("owner", [65, 66], [], []), "owner") == b"AB"
        # The existing object needs no new descriptor to deduplicate. An
        # optional memfd attempt on this path must gracefully handle EMFILE.
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        try:
            resource.setrlimit(resource.RLIMIT_NOFILE, (3, hard))
            assert store.put("owner", data, ["reader"], []) == identity
        finally:
            resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))
        store.close()
        del handle
        assert live_arenas() == before


@unittest.skipUnless(sys.platform == "linux" and find_spec("_aios_native"), "requires Linux SDK")
class NativeSharedPutTest(unittest.TestCase):
    def test_default_and_opt_in_use_expected_inode_without_fd_leaks(self):
        for value in (None, "1"):
            with self.subTest(shared_put=value):
                env = dict(os.environ, PYTHONPATH=os.pathsep.join(sys.path))
                env.pop("PYTHONOPTIMIZE", None)
                env.pop("AIOS_NN_SHARED_PUT", None)
                if value is not None:
                    env["AIOS_NN_SHARED_PUT"] = value
                result = subprocess.run(
                    [sys.executable, "-B", str(Path(__file__).resolve()), "--child"],
                    env=env, timeout=30, capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    if sys.argv[1:] == ["--child"]:
        run_child()
    else:
        unittest.main()
