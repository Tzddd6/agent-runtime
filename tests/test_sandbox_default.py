"""Default code-execution sandbox tests (OS FS & network confinement without opt-in flags)."""
from __future__ import annotations

import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import unittest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from aios.apps.repo_fixtures import find_aios_worker_binary


class DefaultSandboxTests(unittest.TestCase):
    def test_sandbox_exec_blocks_host_read_host_write_and_tcp_socket_by_default(self):
        worker_bin = find_aios_worker_binary()
        if worker_bin is None:
            self.skipTest("aios-worker binary not built yet")

        with tempfile.TemporaryDirectory(prefix="aios_ws_") as ws_tmp, tempfile.TemporaryDirectory(
            prefix="aios_outside_"
        ) as outside_tmp:
            ws = Path(ws_tmp)
            outside = Path(outside_tmp)
            secret_file = outside / "host_secret.txt"
            secret_file.write_text("TOP_SECRET_CREDENTIAL", encoding="utf-8")
            write_probe = outside / "escaped_write.txt"

            # Probe 1: Read outside workspace must fail closed.
            p_read = subprocess.run(
                [
                    str(worker_bin),
                    "--sandbox-exec",
                    str(ws),
                    sys.executable,
                    "-c",
                    f"open({str(secret_file)!r}).read()",
                ],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            self.assertNotEqual(p_read.returncode, 0, f"escape read succeeded! stdout={p_read.stdout}")

            # Probe 2: Write outside workspace must fail closed.
            p_write = subprocess.run(
                [
                    str(worker_bin),
                    "--sandbox-exec",
                    str(ws),
                    sys.executable,
                    "-c",
                    f"open({str(write_probe)!r}, 'w').write('pwn')",
                ],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            self.assertNotEqual(p_write.returncode, 0, "escape write succeeded!")
            self.assertFalse(write_probe.exists(), "outside file must not exist")

            # Probe 3: Outbound TCP socket must fail closed.
            srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            srv.bind(("127.0.0.1", 0))
            srv.listen(1)
            port = srv.getsockname()[1]
            try:
                p_net = subprocess.run(
                    [
                        str(worker_bin),
                        "--sandbox-exec",
                        str(ws),
                        sys.executable,
                        "-c",
                        f"import socket; s=socket.socket(); s.settimeout(2); s.connect(('127.0.0.1', {port}))",
                    ],
                    capture_output=True,
                    text=True,
                    timeout=10,
                    check=False,
                )
                self.assertNotEqual(p_net.returncode, 0, "outbound TCP socket succeeded inside default sandbox!")
            finally:
                srv.close()

            # Legitimate workspace file read/write succeeds normally.
            (ws / "hello.txt").write_text("workspace-ok", encoding="utf-8")
            p_ok = subprocess.run(
                [
                    str(worker_bin),
                    "--sandbox-exec",
                    str(ws),
                    sys.executable,
                    "-c",
                    "p = open('hello.txt').read(); open('out.txt', 'w').write(p + '!')",
                ],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            self.assertEqual(p_ok.returncode, 0, f"stderr={p_ok.stderr}")
            self.assertEqual((ws / "out.txt").read_text(encoding="utf-8"), "workspace-ok!")

    def test_python_worker_default_blocks_network_socket(self):
        # Verify fallback worker.py helper blocks network on code operations.
        code = (
            "import sys; sys.path.insert(0, %r); "
            "from aios.tool import worker; "
            "worker._enforce_default_network_block('project.patch_check'); "
            "import socket; socket.socket()"
        ) % str(REPO_ROOT)
        proc = subprocess.run(
            [sys.executable, "-c", code],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("Network access blocked", proc.stderr)


if __name__ == "__main__":
    unittest.main()
