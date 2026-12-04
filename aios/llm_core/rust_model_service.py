"""Rust-backed multiplexed RAM-only model service facade."""
from importlib import import_module
import json
import os
from pathlib import Path
import sys
import threading
import time
from typing import Any, Callable, Dict, List, Optional

import aios.backend
from cerebrum.llm.apis import LLMQuery, LLMResponse

_REPAIR_MARKER_1 = "根据需求与基线失败信息修复下面项目："
_REPAIR_MARKER_2 = "上一轮验证失败，请根据反馈生成第二轮修复源码："


def _get_native_extension():
    ext = aios.backend.native_extension
    if ext is not None:
        return ext
    return import_module("_aios_native")


def _resolve_service_binary() -> Path:
    binary_name = "aios-model-service.exe" if os.name == "nt" else "aios-model-service"
    checked: List[str] = []

    env_bin = os.environ.get("AIOS_MODEL_SERVICE_BIN")
    if env_bin:
        candidate = Path(env_bin)
        checked.append(str(candidate))
        if candidate.is_file():
            return candidate

    scripts_dir = "Scripts" if os.name == "nt" else "bin"
    prefix_candidate = Path(sys.prefix) / scripts_dir / binary_name
    checked.append(str(prefix_candidate))
    if prefix_candidate.is_file():
        return prefix_candidate

    native_mod = aios.backend.native_extension
    if native_mod is None:
        try:
            native_mod = import_module("_aios_native")
        except ModuleNotFoundError:
            native_mod = None
    if native_mod is not None and getattr(native_mod, "__file__", None):
        ext_candidate = Path(native_mod.__file__).resolve().parent / binary_name
        checked.append(str(ext_candidate))
        if ext_candidate.is_file():
            return ext_candidate

    raise FileNotFoundError(
        f"Could not locate {binary_name}. Checked: {', '.join(checked)}"
    )


class _ProcessProxy:
    """Process-like facade exposing child PID and lifecycle helpers."""

    def __init__(self, client: Any) -> None:
        self._client = client

    @property
    def pid(self) -> int:
        return int(self._client.pid)

    def is_alive(self) -> bool:
        return bool(self._client.is_alive())

    def join(self, timeout: Optional[float] = None) -> None:
        deadline = None if timeout is None else time.monotonic() + max(0.0, float(timeout))
        while self._client.is_alive():
            if deadline is not None and time.monotonic() >= deadline:
                break
            time.sleep(0.01)

    def terminate(self) -> None:
        self._client.kill()

    def kill(self) -> None:
        self._client.kill()


class RustModelService:
    """Drop-in Rust IPC replacement for Python's ModelService."""

    def __init__(self) -> None:
        binary = _resolve_service_binary()
        self.binary_path = str(binary)
        ext = _get_native_extension()
        self._client = ext.ModelServiceClient(str(binary))
        self.process = _ProcessProxy(self._client)
        self.closed = False
        self._state_lock = threading.Lock()

    def request(
        self,
        operation: str,
        value: Any = None,
        observer: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> Any:
        if self.closed:
            raise RuntimeError("Model service closed")
        if operation == "save":
            if not isinstance(value, dict):
                raise ValueError("模型服务未确认操作，未自动重试")
            return json.loads(self._client.save_profile(value))

        on_delta = None
        if observer is not None:
            acc: List[str] = []

            def _on_delta(delta: str) -> None:
                acc.append(delta)
                try:
                    observer(
                        {
                            "source": "provider_content_delta",
                            "delta": delta,
                            "text": "".join(acc),
                        }
                    )
                except Exception:
                    pass

            on_delta = _on_delta

        raw_json = self._client.request(operation, json.dumps(value), on_delta, 120.0)
        return json.loads(raw_json)

    @staticmethod
    def _engineering_fixture(query: LLMQuery) -> Optional[str]:
        if query.model == "mock-aios-core":
            last_user = ""
            for msg in getattr(query, "messages", None) or []:
                if isinstance(msg, dict) and msg.get("role") == "user":
                    last_user = str(msg.get("content", ""))
            if _REPAIR_MARKER_1 in last_user or _REPAIR_MARKER_2 in last_user:
                from aios.llm_core.adapter import LLMAdapter

                adapter = LLMAdapter(
                    llm_configs=[{"name": "mock-aios-core", "backend": "mock"}],
                    log_mode="silent",
                    use_context_manager=False,
                )
                tokens = adapter._build_mock_tokens(query, "mock-aios-core")
                if len(tokens) == 1:
                    return tokens[0]
        return None

    def complete(self, query: LLMQuery) -> LLMResponse:
        payload: Dict[str, Any] = {
            key: value
            for key, value in query.to_dict().items()
            if key in LLMQuery.__dataclass_fields__
        }
        payload["per_token_delay"] = float(getattr(query, "per_token_delay", 0.0) or 0.0)
        fixture = self._engineering_fixture(query)
        if fixture is not None:
            # Run the explicitly selected deterministic fixture within the
            # same native completion, timeout and cancellation path.
            payload["mock_fixture_reply"] = fixture
        payload["timeout_ms"] = 120000
        raw = self.request(
            "complete",
            payload,
            observer=getattr(query, "stream_observer", None),
        )
        return LLMResponse(
            **{
                key: value
                for key, value in raw.items()
                if key in LLMResponse.__dataclass_fields__
            }
        )

    def close(self) -> None:
        with self._state_lock:
            if self.closed:
                return
            self.closed = True
        self._client.close()
