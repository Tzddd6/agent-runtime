"""Public tool APIs with imports deferred until the capability is used."""

from importlib import import_module

__all__ = ["ToolManager", "register_builtin_tools", "safe_eval_math"]

_MODULE_FOR_EXPORT = {
    "ToolManager": ".manager",
    "register_builtin_tools": ".mcp_server",
    "safe_eval_math": ".mcp_server",
}


def __getattr__(name):
    module_name = _MODULE_FOR_EXPORT.get(name)
    if module_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(import_module(module_name, __name__), name)
    globals()[name] = value
    return value


def __dir__():
    return sorted(set(globals()) | set(__all__))
