"""Trusted ZIP template. Rust forks the verifier only after sandbox setup."""

import os
from pathlib import Path
import runpy
import stat
import sys
import tempfile
import unittest
import zipfile

if os.environ.pop("AIOS_ONESHOT_ROLE", None) != "zip":
    raise RuntimeError("missing ZIP role")

if globals().get("_AIOS_TEMPLATE_COW") in ("prepare", "both"):
    # runpy.run_path and non-UTF8 ZIP names otherwise load these in PID 1.
    # Only the isolated interpreter's stdlib is on sys.path at this point.
    import pkgutil
    b"x".decode("cp437")

_ZIP_VERIFIER = compile(_AIOS_ZIP_SOURCE, "<aios-zip>", "exec", dont_inherit=True)


def _aios_verify_zip():
    if "_AIOS_TEMPLATE_COW" in globals():
        _aios_activate_child()
    # The cold verifier runs the same source with "-c" and a fixed archive.
    # Never return into the trusted launch code after running public tests.
    exit_process = os._exit
    sys.argv = ["-c", _AIOS_ZIP_NAME]
    try:
        exec(_ZIP_VERIFIER, {"__name__": "__main__"})
    except SystemExit as exc:
        exit_process(0 if exc.code is None or exc.code == 0 else 1)
    except BaseException:
        exit_process(1)
    exit_process(0)
