import threading
import time
import uuid
from aios.backend import native_extension
from typing import Any, Dict, Optional, Tuple


class MemoryWriteBarrier:
    """
    Per-user_id write barrier ensuring read-after-write consistency across
    concurrent AIOS Kernel queues (Memory Queue vs LLM Queue).
    """

    def __init__(self, config: Optional[Dict[str, Any]] = None):
        cfg = config or {}
        self.enabled: bool = bool(cfg.get("enabled", True))
        self.timeout_seconds: float = float(cfg.get("timeout_seconds", 5.0))
        self._cond = threading.Condition()
        self._seq_by_user: Dict[str, int] = {}
        self._pending_by_user: Dict[str, Dict[str, int]] = {}

    def register_write(self, user_id: str) -> Tuple[str, int]:
        uid = user_id or "default"
        token = uuid.uuid4().hex
        with self._cond:
            seq = self._seq_by_user.get(uid, 0) + 1
            self._seq_by_user[uid] = seq
            self._pending_by_user.setdefault(uid, {})[token] = seq
            return token, seq

    def complete_write(self, user_id: str, token: str) -> None:
        uid = user_id or "default"
        with self._cond:
            pending = self._pending_by_user.get(uid)
            if pending and token in pending:
                pending.pop(token, None)
            self._cond.notify_all()

    def snapshot_seq(self, user_id: str) -> int:
        uid = user_id or "default"
        with self._cond:
            return self._seq_by_user.get(uid, 0)

    def wait_for_seq(self, user_id: str, target_seq: Optional[int]) -> bool:
        if not self.enabled or not target_seq or target_seq <= 0:
            return True
        uid = user_id or "default"
        deadline = time.monotonic() + self.timeout_seconds
        with self._cond:
            while True:
                pending = self._pending_by_user.get(uid) or {}
                blocking = any(seq <= target_seq for seq in pending.values())
                if not blocking:
                    return True
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._cond.wait(timeout=remaining)


if native_extension is not None:
    class MemoryWriteBarrier:
        def __init__(self, config=None):
            cfg = config or {}
            self.enabled = bool(cfg.get("enabled", True))
            self.timeout_seconds = float(cfg.get("timeout_seconds", 5.0))
            self._native = native_extension.UserWriteBarrier()

        def register_write(self, user_id):
            token = uuid.uuid4().hex
            return token, self._native.register(user_id or "default", token)

        def complete_write(self, user_id, token):
            self._native.complete(user_id or "default", token)

        def snapshot_seq(self, user_id):
            return self._native.sequence(user_id or "default")

        def wait_for_seq(self, user_id, target_seq):
            if not self.enabled or not target_seq or target_seq <= 0:
                return True
            return self._native.wait(user_id or "default", target_seq, self.timeout_seconds)
