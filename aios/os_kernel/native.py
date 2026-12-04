"""Route Phase 3 kernel components to the native Rust extension when selected.

``AIOS_BACKEND=rust`` requires a working ``_aios_native`` extension (see
``aios/backend.py``).  When it is available the OS kernel components
(``Executor``, ``ProcessService`` receipts, ``WorkerSupervisor``,
``CgroupV2Manager`` control files and machine telemetry) delegate their work to
the Rust implementation, while every Python-visible attribute, seam and
exception contract of the R6.2.1 reference backend is preserved.

``AIOS_BACKEND=python`` (or an unset backend without an installed extension)
keeps the pure-Python implementation exactly as before.
"""

import os
import sys
from pathlib import Path

from aios.backend import native_extension, selected_backend

PROJECT_ROOT = Path(__file__).resolve().parents[2]
_IS_WINDOWS = sys.platform == 'win32'
_BINARY_NAME = 'aios-worker.exe' if _IS_WINDOWS else 'aios-worker'


def native_available() -> bool:
    """Whether the native extension was imported successfully."""
    return native_extension is not None


def native_enabled() -> bool:
    """Whether the kernel should route through the native extension right now."""
    return selected_backend == 'rust' and native_extension is not None


def extension():
    """The imported ``_aios_native`` module (``None`` when unavailable)."""
    return native_extension


def backend_name() -> str:
    """The selected backend name as understood by the Rust layer."""
    return selected_backend


def project_root() -> str:
    """Repository root handed to the native layer (Python runner working dir)."""
    return str(PROJECT_ROOT)


def python_executable() -> str:
    """Interpreter used for the isolated ``unittest`` runner."""
    return sys.executable


def env_path() -> str:
    """The only PATH value a worker is allowed to inherit."""
    return os.defpath


def worker_binary() -> str:
    """Locate the native ``aios-worker`` binary, or return an empty string.

    Resolution order: ``AIOS_WORKER_BIN`` environment override, the workspace
    release/debug target directory, then the Python environment's Scripts/bin
    directory (for a wheel that ships the binary beside the interpreter).
    """
    explicit = os.environ.get('AIOS_WORKER_BIN')
    if explicit:
        return explicit
    candidates = [
        PROJECT_ROOT / 'rust' / 'target' / 'release' / _BINARY_NAME,
        PROJECT_ROOT / 'rust' / 'target' / 'debug' / _BINARY_NAME,
        Path(sys.prefix) / ('Scripts' if _IS_WINDOWS else 'bin') / _BINARY_NAME,
        Path(sys.executable).resolve().parent / _BINARY_NAME,
    ]
    for candidate in candidates:
        if candidate.is_file():
            return str(candidate)
    return ''


def require_worker_binary() -> str:
    """Return the worker binary path or raise a clear configuration error."""
    path = worker_binary()
    if not path:
        raise RuntimeError(
            'AIOS_BACKEND=rust requires the aios-worker binary; build it with '
            '`cargo build -p aios-worker --bin aios-worker --release` or set AIOS_WORKER_BIN'
        )
    return path


def capabilities() -> dict:
    """Report what the current platform can actually enforce."""
    enabled = native_enabled()
    return {
        'backend': backend_name(),
        'native_extension': native_available(),
        'native_active': enabled,
        'worker_binary': worker_binary(),
        'isolation': _native_isolation_hint() if enabled else 'python_reference',
        'platform': sys.platform,
    }


def _native_isolation_hint() -> str:
    try:
        return 'cgroup_v2' if sys.platform == 'linux' and os.path.exists('/sys/fs/cgroup') else 'job_object' if sys.platform == 'win32' else 'process_group'
    except OSError:
        return 'process_group'
