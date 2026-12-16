"""Application-layer SQLite idempotency store used ONLY by `LangGraph-hardened` (composite baseline).

Explicitly separated from LangGraph itself to document the extra application-level
persistence glue needed when the orchestration framework checkpoints graph states
but does not manage external side-effect leases natively.
"""
from __future__ import annotations

import json
from pathlib import Path
import sqlite3
import time
from typing import Any, Dict, Optional


class AppIdempotencyStore:
    """Durable SQLite WAL idempotency table keyed by `publish_key`."""

    def __init__(self, db_path: Path):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=FULL;")
        return conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS publish_idempotency (
                    publish_key TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    receipt_json TEXT NOT NULL,
                    updated_at REAL NOT NULL
                )
                """
            )

    def get_committed(self, publish_key: str) -> Optional[Dict[str, Any]]:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT status, receipt_json FROM publish_idempotency WHERE publish_key = ?",
                (publish_key,),
            ).fetchone()
            if row and row[0] == "committed":
                return json.loads(row[1])
            return None

    def commit(self, publish_key: str, receipt: Dict[str, Any]) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO publish_idempotency(publish_key, status, receipt_json, updated_at)
                VALUES(?, 'committed', ?, ?)
                ON CONFLICT(publish_key) DO UPDATE SET
                    status = 'committed',
                    receipt_json = excluded.receipt_json,
                    updated_at = excluded.updated_at
                """,
                (publish_key, json.dumps(receipt, sort_keys=True), time.time()),
            )
            conn.commit()
