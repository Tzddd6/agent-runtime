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

_ZIP_VERIFIER = compile(_AIOS_ZIP_SOURCE, "<aios-zip>", "exec", dont_inherit=True)


def _aios_verify_zip():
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
