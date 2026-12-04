"""Python argument and result adapters for the native durable record stores."""
import json
from pathlib import Path

from aios.backend import native_extension


def encode(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


class ChatStore:
    def __init__(self, root):
        self.root = Path(root)
        self._native = native_extension.NativeChatStore(self.root)

    def read(self, key):
        from .chat_store import identity
        return json.loads(self._native.read(identity(key)))

    def save(self, chat):
        from .chat_store import identity
        identity(chat["id"])
        self._native.save(encode(chat))

    def listing(self):
        return json.loads(self._native.listing())

    def intent(self, key, request, prompt, mode="auto", project="pricing", budget=None,
               *, response_tokens=4096, deep_thinking=False, attachments=None,
               use_knowledge=True, context_mode="balanced", job_id=None):
        signature = dict(prompt=prompt, mode=mode, project=project,
                         model_budget=budget or {"calls": 32, "output_tokens": 16384},
                         response_tokens=response_tokens, deep_thinking=deep_thinking,
                         attachments=attachments or [], use_knowledge=use_knowledge,
                         context_mode=context_mode)
        from .chat_store import identity
        chat, _, duplicate = self._native.intent(identity(key), identity(request), encode(signature), encode(job_id))
        chat = json.loads(chat)
        # Existing callers can mutate the turn returned inside this same snapshot.
        turn = next(item for item in chat["turns"] if item["request_id"] == request)
        return chat, turn, duplicate

    def update(self, key, request, **changes):
        from .chat_store import identity
        return json.loads(self._native.update(identity(key), identity(request), encode(changes)))


class JobStore:
    def __init__(self, root, *, flat=False):
        self.root = Path(root)
        self._native = native_extension.NativeJobStore(self.root, flat)
        self._flat = flat

    def save(self, job):
        def serialize(value):
            return "<callable>" if self._flat and callable(value) else str(value)
        self._native.save(json.dumps(job, ensure_ascii=False, allow_nan=False,
                                     separators=(",", ":"), default=serialize))

    def load(self, limit=30):
        return json.loads(self._native.load(max(0, limit)))


class LSFS:
    def __init__(self, root_dir, use_vector_db=False):
        self.root_dir = str(Path(root_dir).absolute())
        self.use_vector_db = use_vector_db
        self._native = native_extension.NativeLsfs(self.root_dir)

    def _resolve_path(self, rel_path):
        return str(self._native.resolve(rel_path))

    def address_request(self, syscall):
        query = getattr(syscall, "query", syscall)
        op = getattr(query, "operation_type", "read")
        params = dict(getattr(query, "params", {}) or {})
        if op == "write":
            params["content"] = str(params.get("content", ""))
        elif op == "rollback":
            params["n"] = int(params.get("n", 1))
        elif op == "retrieve":
            params["k"] = int(params.get("k", 3))
        elif op == "share":
            params["ttl_seconds"] = float(params.get("ttl_seconds", 3600))
        return json.loads(self._native.execute(op, encode(params)))
