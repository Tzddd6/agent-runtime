"""Select the native extension once per process, before importing runtime components.

With AIOS_BACKEND unset, use the extension when installed and otherwise use
Python. An explicit choice of 'rust' requires a working extension.
"""

import os
import warnings
from importlib import import_module
from types import ModuleType


def _load_native_extension() -> ModuleType | None:
    requested = os.environ.get("AIOS_BACKEND")
    if requested == "python":
        warnings.warn(
            "The Python AIOS backend is a frozen compatibility layer.",
            DeprecationWarning,
            stacklevel=2,
        )
        return None
    if requested not in (None, "rust"):
        raise ValueError("AIOS_BACKEND must be 'rust' or 'python'")

    try:
        native = import_module("_aios_native")
    except ModuleNotFoundError as exc:
        if exc.name != "_aios_native":
            raise
        if requested == "rust":
            raise ImportError(
                "AIOS_BACKEND=rust requires the _aios_native extension. "
                "Install its wheel or set AIOS_BACKEND=python."
            ) from exc
        return None
    if getattr(native, "NATIVE_API_VERSION", None) != 1:
        raise ImportError(
            "The installed _aios_native extension has an incompatible API. "
            "Rebuild and install the wheel from this checkout."
        )
    return native


native_extension = _load_native_extension()
selected_backend = "rust" if native_extension is not None else "python"
