from contextlib import contextmanager
import os
import subprocess
import sys
from threading import Lock
from typing import Any, Dict, List

from cerebrum.interface import AutoTool
from cerebrum.tool.apis import ToolResponse
from aios.config.config_manager import config
from aios.tool.mcp_server import register_builtin_tools


class ToolManager:
    """
    AIOS Kernel Tool Manager.
    Manages preloaded and custom tools via AutoTool, enforces per-tool conflict locking,
    and optionally manages the background MCP Server process.
    """

    def __init__(self, log_mode: str = "console", autostart_mcp: bool = False):
        self.log_mode = log_mode
        self._conflicts = {}
        self._conflicts_lock = Lock()
        self.mcp_server_process = None
        register_builtin_tools(AutoTool)
        if autostart_mcp:
            self._start_mcp_server()

    def _start_mcp_server(self) -> None:
        if self.mcp_server_process is None or self.mcp_server_process.poll() is not None:
            mcp_path = config.get_mcp_server_script_path()
            if mcp_path and os.path.exists(mcp_path):
                try:
                    self.mcp_server_process = subprocess.Popen(
                        [sys.executable, mcp_path],
                        stdin=subprocess.PIPE,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        text=True,
                    )
                except Exception:
                    self.mcp_server_process = None

    def _stop_mcp_server(self) -> None:
        if self.mcp_server_process and self.mcp_server_process.poll() is None:
            try:
                self.mcp_server_process.terminate()
                self.mcp_server_process.wait(timeout=3)
            except Exception:
                try:
                    self.mcp_server_process.kill()
                except Exception:
                    pass
            finally:
                self.mcp_server_process = None

    def cleanup(self) -> None:
        self._stop_mcp_server()

    def load_tool_instance(self, tool_org_and_name: str):
        return AutoTool.from_preloaded(tool_org_and_name)

    @contextmanager
    def _conflict_guard(self, key):
        if key is None:
            yield
            return
        with self._conflicts_lock:
            lock, users = self._conflicts.get(key, (None, 0))
            if lock is None:
                lock = Lock()
            self._conflicts[key] = (lock, users + 1)
        try:
            with lock:
                yield
        finally:
            with self._conflicts_lock:
                _, users = self._conflicts[key]
                if users == 1:
                    del self._conflicts[key]
                else:
                    self._conflicts[key] = (lock, users - 1)

    def _execute(self, syscall, name, params):
        from aios.tool.bindings import BOUND_TOOLS, execute

        service = getattr(self, "process_service", None)
        if name in BOUND_TOOLS and hasattr(self, "kernel"):
            if name in ("file.write", "artifact.write"):
                key = ("global", "file-write")
            elif name in ("memory.remember", "memory.forget"):
                key = ("agent", syscall.agent_name, "memory-write")
            else:
                key = None
            with self._conflict_guard(key):
                return execute(self.kernel, syscall, name, params)

        if service is not None and name in service.OPERATIONS:
            return service.run(
                syscall.agent_name,
                name,
                params,
                resources=getattr(syscall.query, "resources", None),
                timeout=getattr(syscall.query, "execution_timeout", 10),
                receipt_observer=lambda receipt: setattr(syscall, "execution", receipt),
            )

        tool = self.load_tool_instance(name)
        scope = getattr(tool, "conflict_scope", "none")
        if scope == "agent":
            key = ("agent", syscall.agent_name, name)
        elif scope == "global":
            key = ("global", name)
        elif scope == "none":
            key = None
        else:
            raise ValueError("Invalid tool conflict scope")
        with self._conflict_guard(key):
            return tool.run(params=params)

    def address_request(self, syscall: Any) -> ToolResponse:
        tool_calls: List[Dict[str, Any]] = getattr(syscall.query, "tool_calls", None) or []
        if not tool_calls:
            return ToolResponse(
                response_message="There is no tool to call",
                finished=False,
                status_code=400,
            )

        results = []
        try:
            for tool_call in tool_calls:
                tool_name = tool_call["name"]
                tool_params = tool_call.get("parameters", {})
                res = self._execute(syscall, tool_name, tool_params)
                results.append({"tool": tool_name, "result": res})

            output = results[0]["result"] if len(results) == 1 else results
            return ToolResponse(response_message=output, finished=True, status_code=200)
        except Exception as exc:
            return ToolResponse(
                response_message=f"Tool calling error: {exc}",
                finished=True,
                error=str(exc),
                status_code=500,
            )
