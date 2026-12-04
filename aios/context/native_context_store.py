"""Python object conversion and persistence adapters for the Rust context store."""

import json
import os
import sqlite3
import sys
import threading

from aios.backend import native_extension
from .context_store import _ORIG_SQLITE_CONNECT

_ORIG_UNLINK = os.unlink


class _LazyIndexConnection:
    """Open a Python SQLite connection only for a caller-supplied transaction adapter."""

    def __init__(self, path):
        self.path = path
        self.connection = None

    def execute(self, *args):
        if self.connection is None:
            self.connection = sqlite3.connect(self.path, timeout=5, check_same_thread=False)
            self.connection.execute("PRAGMA synchronous=FULL")
        return self.connection.execute(*args)

    def commit(self):
        if self.connection is not None:
            self.connection.commit()

    def rollback(self):
        if self.connection is not None:
            self.connection.rollback()

    def close(self):
        if self.connection is not None:
            self.connection.close()
            self.connection = None


class NativeContextStoreFacade:
    def __init__(self, storage_dir, gzip_threshold_bytes=256, cache_capacity=64, persistent_connection=False):
        self.storage_dir = os.path.abspath(storage_dir)
        self.gzip_threshold_bytes = gzip_threshold_bytes
        self.cache_capacity = cache_capacity
        self._persistent_connection = persistent_connection
        self._index_path = os.path.join(self.storage_dir, "context-index.sqlite3")
        self._native = native_extension.NativeContextStore(
            self.storage_dir, max(0, gzip_threshold_bytes), max(0, cache_capacity), persistent_connection
        )
        self._default_db = _LazyIndexConnection(self._index_path) if persistent_connection else None
        self._db = self._default_db
        self._transaction = threading.local()

    @property
    def _meta(self):
        return json.loads(self._native.metadata())

    def __getattr__(self, name):
        if name in ("logical_bytes_written", "physical_bytes_stored", "unique_objects", "dedup_hits", "cache_hits"):
            return self.stats()[name]
        raise AttributeError(name)

    def close(self):
        self._native.close()
        if self._db is not None:
            self._db.close()
        self._db = self._default_db = None

    def _persist_index(self, identity):
        db, values = self._transaction.row
        if values is None:
            db.execute("DELETE FROM objects WHERE id=?", (identity,))
        else:
            db.execute("INSERT OR REPLACE INTO objects VALUES(?,?,?)", (identity, *values))

    def _write_changes(self, changes):
        # When an embedding application supplies a connection or persistence
        # adapter, use its real transaction for the entire batch.
        with self._write_tx() as db:
            try:
                for identity, values in changes:
                    self._transaction.row = (db, values)
                    self._persist_index(identity)
            finally:
                self._transaction.__dict__.pop("row", None)

    def _writer(self):
        if (sqlite3.connect is _ORIG_SQLITE_CONNECT and self._db is self._default_db
                and getattr(self._persist_index, "__func__", None) is NativeContextStoreFacade._persist_index):
            return None
        return self._write_changes

    def put(self, owner_agent, data, authorized_agents=None, tags=None):
        return self._native.put(owner_agent, self._canonical_bytes(data), authorized_agents or (), tags or (), self._writer())

    def get(self, ctx_id, reader_agent):
        return json.loads(self._native.get(ctx_id, reader_agent))

    def build_budget_view(self, ctx_id, reader_agent, byte_budget=512):
        if type(byte_budget) is not int or byte_budget < 2:
            raise ValueError("Context byte budget must be at least two bytes")
        text, raw_bytes, view_bytes, truncated = self._native.budget_view(ctx_id, reader_agent, min(byte_budget, sys.maxsize))
        return {"ctx_id": ctx_id, "truncated": truncated, "raw_bytes": raw_bytes,
                "view_bytes": view_bytes, "content": json.loads(text)}

    def read_page(self, ctx_id, reader_agent, offset=0, limit=512):
        start = max(0, int(offset))
        page, chars, more = self._native.read_page(ctx_id, reader_agent, min(start, sys.maxsize),
                                                  min(max(1, int(limit)), sys.maxsize))
        return {"ctx_id": ctx_id, "offset": start, "limit": limit, "total_chars": chars,
                "has_more": more, "slice": page}

    def grant_access(self, ctx_id, grantor_agent, target_agent):
        self._native.grant([ctx_id], grantor_agent, target_agent, False, self._writer())

    def grant_access_batch(self, ctx_ids, granter_agent, grantee_agent, retain_holder=True):
        self._native.grant(list(ctx_ids), granter_agent, grantee_agent, retain_holder, self._writer())

    def release_agent(self, agent_name):
        for identity in self._native.held(agent_name):
            try:
                self.delete(identity, requester_agent=agent_name)
            except (PermissionError, OSError):
                pass

    def delete(self, ctx_id, requester_agent=None):
        unlink = None if os.unlink is _ORIG_UNLINK else os.unlink
        return self._native.delete(ctx_id, requester_agent, self._writer(), unlink)

    def stats(self):
        return json.loads(self._native.stats())
