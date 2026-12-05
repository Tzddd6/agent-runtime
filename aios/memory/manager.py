from collections import OrderedDict
import threading
import time
from weakref import ref
from typing import Any, Dict, List, Optional, Set

from cerebrum.memory.apis import MemoryQuery, MemoryResponse
from aios.config.config_manager import config as global_config
from aios.backend import native_extension
from aios.memory.amem import AMemEngine
from aios.memory.note import MemoryNote
from aios.memory.write_barrier import MemoryWriteBarrier


class MemoryManager:
    """
    AIOS Kernel Memory Manager.
    Provides user-scoped and agent-scoped memory storage, LRU-K eviction within a
    byte budget, keyword/semantic search, and read-after-write barrier coordination.
    """

    def __init__(
        self,
        memory_limit: Optional[int] = None,
        eviction_k: Optional[int] = None,
        log_mode: str = "console",
        provider: Optional[str] = None,
    ):
        mem_cfg = global_config.get_memory_config() or {}
        self.log_mode = log_mode
        self.provider_name = provider or mem_cfg.get("provider", "in-house")
        self.memory_limit = int(
            memory_limit if memory_limit is not None else mem_cfg.get("memory_limit", 104857600)
        )
        self.eviction_k = int(
            eviction_k if eviction_k is not None else mem_cfg.get("eviction_k", 2)
        )

        self._notes: Dict[str, MemoryNote] = {}
        self._known_user_ids: OrderedDict[str, float] = OrderedDict()
        self._used_bytes: int = 0
        self._lock = threading.RLock()

        barrier_cfg = mem_cfg.get("write_barrier", {}) or {}
        self.barrier = MemoryWriteBarrier(config=barrier_cfg)
        self.amem = AMemEngine()

    @property
    def known_user_ids(self) -> Set[str]:
        with self._lock:
            return set(self._known_user_ids.keys())

    @property
    def latest_user_id(self) -> Optional[str]:
        with self._lock:
            if not self._known_user_ids:
                return None
            return next(reversed(self._known_user_ids))

    def _register_user_id(self, user_id: str) -> None:
        self._known_user_ids[user_id] = time.monotonic()
        self._known_user_ids.move_to_end(user_id)

    def _evict_if_needed(self, incoming_bytes: int) -> int:
        evicted = 0
        while self._notes and (self._used_bytes + incoming_bytes > self.memory_limit):
            victim_id = min(
                self._notes.keys(),
                key=lambda mid: self._notes[mid].lru_k_score(self.eviction_k),
            )
            victim = self._notes.pop(victim_id)
            self._used_bytes = max(0, self._used_bytes - victim.size_bytes)
            evicted += 1
        return evicted

    def add_memory(
        self,
        content: str,
        user_id: str = "default",
        agent_id: str = "global",
        keywords: Optional[List[str]] = None,
        tags: Optional[List[str]] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> MemoryNote:
        note = MemoryNote(
            content=str(content),
            user_id=user_id or "default",
            agent_id=agent_id or "global",
            keywords=list(keywords or []),
            tags=list(tags or []),
            metadata=dict(metadata or {}),
        )
        if note.size_bytes > self.memory_limit:
            raise ValueError(
                f"Memory note size ({note.size_bytes}B) exceeds kernel memory_limit ({self.memory_limit}B)"
            )
        with self._lock:
            self._evict_if_needed(note.size_bytes)
            self.amem.link_and_evolve(note, self._notes)
            self._notes[note.memory_id] = note
            self._used_bytes += note.size_bytes
            self._register_user_id(note.user_id)
        return note

    def get_memory(self, memory_id: str) -> Optional[MemoryNote]:
        with self._lock:
            note = self._notes.get(memory_id)
            if note is not None:
                note.touch(self.eviction_k)
            return note

    def remove_memory(self, memory_id: str) -> bool:
        with self._lock:
            note = self._notes.pop(memory_id, None)
            if note is None:
                return False
            self._used_bytes = max(0, self._used_bytes - note.size_bytes)
            return True

    def update_memory(self, memory_id: str, content: str) -> Optional[MemoryNote]:
        with self._lock:
            note = self._notes.get(memory_id)
            if note is None:
                return None
            old_bytes = note.size_bytes
            new_bytes = len(content.encode("utf-8"))
            if new_bytes > old_bytes:
                self._evict_if_needed(new_bytes - old_bytes)
            note.content = content
            note.updated_at = time.time()
            note.touch(self.eviction_k)
            self._used_bytes = max(0, self._used_bytes - old_bytes + new_bytes)
            return note

    def search_notes(
        self,
        query_text: str = "",
        user_id: Optional[str] = None,
        agent_id: Optional[str] = None,
        k: int = 5,
    ) -> List[Dict[str, Any]]:
        terms = [t.lower() for t in (query_text or "").split() if t.strip()]
        with self._lock:
            candidates: List[MemoryNote] = []
            for note in self._notes.values():
                if user_id and note.user_id != user_id:
                    continue
                if agent_id and note.agent_id != agent_id and note.metadata.get("policy") != "shared":
                    continue
                candidates.append(note)

            def score(n: MemoryNote) -> float:
                if not terms:
                    return n.updated_at
                hay = f"{n.content} {' '.join(n.keywords)} {' '.join(n.tags)}".lower()
                hits = sum(1 for t in terms if t in hay)
                return hits * 1000.0 + n.lru_k_score(self.eviction_k) * 1e-6

            ranked = sorted(candidates, key=score, reverse=True)[: max(1, int(k))]
            results_notes: List[MemoryNote] = []
            seen_ids: Set[str] = set()
            for n in ranked:
                if n.memory_id not in seen_ids:
                    n.touch(self.eviction_k)
                    results_notes.append(n)
                    seen_ids.add(n.memory_id)
                # A-Mem 1-hop associative link expansion
                for linked_id in n.links:
                    if len(results_notes) >= max(1, int(k)):
                        break
                    neighbor = self._notes.get(linked_id)
                    if neighbor is not None and neighbor.memory_id not in seen_ids:
                        if user_id and neighbor.user_id != user_id:
                            continue
                        if agent_id and neighbor.agent_id != agent_id and neighbor.metadata.get("policy") != "shared":
                            continue
                        neighbor.touch(self.eviction_k)
                        results_notes.append(neighbor)
                        seen_ids.add(neighbor.memory_id)
            return [n.to_dict() for n in results_notes[: max(1, int(k))]]

    def list_notes(self, user_id: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._lock:
            notes = [
                n for n in self._notes.values() if user_id is None or n.user_id == user_id
            ]
            notes.sort(key=lambda n: n.updated_at, reverse=True)
            return [n.to_dict() for n in notes]

    def address_request(self, syscall: Any) -> MemoryResponse:
        query: MemoryQuery = syscall.query
        op = query.operation_type
        params = query.params or {}
        user_id = query.user_id or params.get("user_id") or getattr(syscall, "user_id", None) or "default"
        agent_id = syscall.agent_name

        # Wait on write barrier if this is a read operation
        if op in ("get_memory", "retrieve_memory", "retrieve_memory_raw"):
            target_seq = getattr(syscall, "barrier_seq", None)
            self.barrier.wait_for_seq(user_id, target_seq)

        try:
            if op in ('get_memory', 'update_memory', 'remove_memory'):
                mid = params.get('memory_id') or params.get('id') or ''
                with self._lock:
                    note = self._notes.get(mid)
                    permitted = note is not None and note.user_id == user_id and (
                        note.agent_id == agent_id or op == 'get_memory' and note.metadata.get('policy') == 'shared')
                if not permitted:
                    return MemoryResponse(error='Memory access denied', status_code=403)
            if op == "add_memory":
                content = params.get("content") or params.get("text") or ""
                note = self.add_memory(
                    content=content,
                    user_id=user_id,
                    agent_id=agent_id,
                    keywords=params.get("keywords"),
                    tags=params.get("tags"),
                    metadata=params.get("metadata"),
                )
                return MemoryResponse(
                    response_message=f"Memory added: {note.memory_id}",
                    memory_id=note.memory_id,
                    finished=True,
                )

            if op == "get_memory":
                mid = params.get("memory_id") or params.get("id") or ""
                note = self.get_memory(mid)
                if note is None:
                    return MemoryResponse(
                        response_message="Memory not found",
                        finished=True,
                        status_code=404,
                    )
                return MemoryResponse(
                    response_message=note.content,
                    memory_id=note.memory_id,
                    search_results=[note.to_dict()],
                    finished=True,
                )

            if op == "update_memory":
                mid = params.get("memory_id") or params.get("id") or ""
                content = params.get("content") or ""
                note = self.update_memory(mid, content)
                if note is None:
                    return MemoryResponse(
                        response_message="Memory not found",
                        finished=True,
                        status_code=404,
                    )
                return MemoryResponse(
                    response_message=f"Memory updated: {note.memory_id}",
                    memory_id=note.memory_id,
                    finished=True,
                )

            if op == "remove_memory":
                mid = params.get("memory_id") or params.get("id") or ""
                ok = self.remove_memory(mid)
                return MemoryResponse(
                    response_message="Memory removed" if ok else "Memory not found",
                    memory_id=mid if ok else None,
                    finished=True,
                    status_code=200 if ok else 404,
                )

            if op in ("retrieve_memory", "retrieve_memory_raw"):
                q_text = params.get("query") or params.get("content") or ""
                k = int(params.get("k", 5))
                results = self.search_notes(query_text=q_text, user_id=user_id, agent_id=agent_id, k=k)
                return MemoryResponse(
                    response_message=results,
                    search_results=results,
                    finished=True,
                )

            if op == "clear_memories":
                count = self._clear_memories(user_id, agent_id)
                return MemoryResponse(
                    response_message=f"Cleared {count} memories for user '{user_id}'",
                    finished=True,
                )

            return MemoryResponse(
                response_message=f"Unsupported memory operation: {op}",
                finished=True,
                error=f"Unsupported memory operation: {op}",
                status_code=400,
            )
        except Exception as exc:
            return MemoryResponse(
                response_message=str(exc),
                finished=True,
                error=str(exc),
                status_code=500,
            )

    def _clear_memories(self, user_id, agent_id):
        with self._lock:
            to_del = [mid for mid, n in self._notes.items() if n.user_id == user_id and n.agent_id == agent_id]
            for mid in to_del:
                victim = self._notes.pop(mid)
                self._used_bytes = max(0, self._used_bytes - victim.size_bytes)
            return len(to_del)


if native_extension is not None:
    def _record_edit(method):
        def edited(container, *args, **kwargs):
            try:
                return method(container, *args, **kwargs)
            finally:
                container.on_change()
        return edited


    class _TrackedList(list):
        def __init__(self, value, on_change):
            super().__init__(value)
            self.on_change = on_change

        __delitem__ = _record_edit(list.__delitem__)
        __iadd__ = _record_edit(list.__iadd__)
        __imul__ = _record_edit(list.__imul__)
        __setitem__ = _record_edit(list.__setitem__)
        append = _record_edit(list.append)
        clear = _record_edit(list.clear)
        extend = _record_edit(list.extend)
        insert = _record_edit(list.insert)
        pop = _record_edit(list.pop)
        remove = _record_edit(list.remove)
        reverse = _record_edit(list.reverse)
        sort = _record_edit(list.sort)


    class _TrackedDict(dict):
        def __init__(self, value, on_change):
            super().__init__(value)
            self.on_change = on_change

        __delitem__ = _record_edit(dict.__delitem__)
        __ior__ = _record_edit(dict.__ior__)
        __setitem__ = _record_edit(dict.__setitem__)
        clear = _record_edit(dict.clear)
        pop = _record_edit(dict.pop)
        popitem = _record_edit(dict.popitem)
        setdefault = _record_edit(dict.setdefault)
        update = _record_edit(dict.update)


    class _TrackedNote(MemoryNote):
        _collections = {
            "keywords": _TrackedList,
            "tags": _TrackedList,
            "links": _TrackedList,
            "access_history": _TrackedList,
            "metadata": _TrackedDict,
        }
        _fields = set(_collections) | {
            "user_id", "agent_id", "content", "context_summary", "updated_at", "evolution_count",
        }

        def attach(self, on_change):
            self._on_change = on_change
            for name, container in self._collections.items():
                super().__setattr__(name, container(getattr(self, name), on_change))

        def __setattr__(self, name, value):
            on_change = getattr(self, "_on_change", None)
            if on_change is not None and name in self._collections:
                container = self._collections[name]
                if not isinstance(value, container) or value.on_change is not on_change:
                    value = container(value, on_change)
            super().__setattr__(name, value)
            if on_change is not None and name in self._fields:
                on_change()


    class NativeMemoryManager(MemoryManager):
        """Keep live Python note handles and arbitrary metadata for SDK callers."""

        def __init__(self, memory_limit=None, eviction_k=None, log_mode="console", provider=None):
            super().__init__(memory_limit, eviction_k, log_mode, provider)
            self._native = native_extension.MemoryIndex(max(0, self.memory_limit), max(1, self.eviction_k))
            self._observed = {}
            self._dirty_ids = set()

        @property
        def known_user_ids(self):
            return set(self._native.users())

        @property
        def latest_user_id(self):
            return self._native.latest_user()

        def _sync(self, changes):
            removed, changed = changes
            for mid in removed:
                self._notes.pop(mid, None)
                self._observed.pop(mid, None)
                self._dirty_ids.discard(mid)
            for mid in changed:
                note = self._notes[mid]
                for name, value in self._native.state(mid).items():
                    setattr(note, name, value)
                self._observed[mid] = self._fields(note)
                self._dirty_ids.discard(mid)
            self._used_bytes = self._native.used_bytes()
            return len(removed)

        @staticmethod
        def _fields(note):
            return ((note.user_id, note.agent_id, note.metadata.get("policy") == "shared"),
                    (note.content, tuple(note.keywords), tuple(note.tags), note.context_summary),
                    (note.updated_at, tuple(note.access_history), tuple(note.links), note.evolution_count))

        def _refresh_handles(self, ids=None):
            dirty = self._dirty_ids if ids is None else self._dirty_ids.intersection(ids)
            for mid in tuple(dirty):
                if mid not in self._dirty_ids or mid not in self._notes:
                    continue
                fields = self._fields(self._notes[mid])
                if fields == self._observed[mid]:
                    self._dirty_ids.discard(mid)
                    continue
                try:
                    changes = self._native.edit_handle(mid, *fields)
                except ValueError:
                    indexed = self._observed[mid]
                    self._sync(([], [mid]))
                    # Policy metadata belongs to Python and may still differ after rollback.
                    self._observed[mid] = indexed
                    self._dirty_ids.add(mid)
                    raise
                self._sync(changes)

        def add_memory(self, content, user_id="default", agent_id="global", keywords=None, tags=None, metadata=None):
            note = _TrackedNote(content=str(content), user_id=user_id or "default", agent_id=agent_id or "global",
                              keywords=list(keywords or []), tags=list(tags or []), metadata=dict(metadata or {}))
            with self._lock:
                if note.size_bytes > self.memory_limit:
                    raise ValueError(f"Memory note size ({note.size_bytes}B) exceeds kernel memory_limit ({self.memory_limit}B)")
                self._refresh_handles()
                scope = (note.user_id, note.agent_id, note.metadata.get("policy") == "shared")
                changes = self._native.add(note.memory_id, note.content, *scope, note.keywords, note.tags,
                                           note.updated_at, time.monotonic_ns(), self.amem.similarity_threshold,
                                           self.amem.max_links_per_note)
                mid = note.memory_id
                manager = ref(self)

                def on_change():
                    owner = manager()
                    if owner is not None:
                        with owner._lock:
                            if mid in owner._notes:
                                owner._dirty_ids.add(mid)

                self._notes[mid] = note
                note.attach(on_change)
                self._sync(changes)
            return note

        def get_memory(self, memory_id):
            with self._lock:
                if memory_id not in self._notes:
                    return None
                self._refresh_handles((memory_id,))
                if self._native.touch(memory_id, time.monotonic_ns()):
                    note = self._notes[memory_id]
                    note.access_history = self._native.history(memory_id)
                    self._observed[memory_id] = self._fields(note)
                    self._dirty_ids.discard(memory_id)
                    return note
                return None

        def remove_memory(self, memory_id):
            with self._lock:
                if memory_id not in self._notes:
                    return False
                self._refresh_handles()
                return bool(self._sync(self._native.remove(memory_id)))

        def update_memory(self, memory_id, content):
            with self._lock:
                if memory_id not in self._notes:
                    return None
                self._refresh_handles()
                self._sync(self._native.update(memory_id, content, time.time(), time.monotonic_ns()))
                return self._notes.get(memory_id)

        def search_notes(self, query_text="", user_id=None, agent_id=None, k=5):
            with self._lock:
                self._refresh_handles()
                ids = self._native.search(query_text or "", user_id or None, agent_id or None,
                                          max(1, int(k)), time.monotonic_ns())
                for mid in ids:
                    self._notes[mid].access_history = self._native.history(mid)
                    self._observed[mid] = self._fields(self._notes[mid])
                    self._dirty_ids.discard(mid)
                return [self._notes[mid].to_dict() for mid in ids]

        def list_notes(self, user_id=None):
            with self._lock:
                self._refresh_handles()
                return [self._notes[mid].to_dict() for mid in self._native.list(user_id)]

        def _clear_memories(self, user_id, agent_id):
            with self._lock:
                self._refresh_handles()
                return self._sync(self._native.clear(user_id, agent_id))

    MemoryManager = NativeMemoryManager
