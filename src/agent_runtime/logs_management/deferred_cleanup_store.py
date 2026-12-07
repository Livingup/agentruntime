from __future__ import annotations

import json
import sqlite3
import time
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from agent_runtime.sqlite_engine import (
    CallContext,
    DatabaseHandle,
    DatabaseProfile,
    DatabaseTier,
    ReadLane,
    SqliteEngineService,
)

_DEFERRED_CTX = CallContext(caller_id="logs_deferred_cleanup")
_DEFAULT_SCHEDULER_KEY = "daily_logs_cleanup"

_SCHEMA_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS deferred_cleanup_queue (
        entry_key TEXT PRIMARY KEY,
        entity_type TEXT NOT NULL,
        entity_id TEXT NOT NULL,
        reason TEXT NOT NULL,
        enqueued_at REAL NOT NULL,
        delete_after_at REAL NOT NULL,
        status TEXT NOT NULL DEFAULT 'pending',
        attempts INTEGER NOT NULL DEFAULT 0,
        last_error TEXT,
        updated_at REAL NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_dcq_status_due ON deferred_cleanup_queue(status, delete_after_at)",
    """
    CREATE TABLE IF NOT EXISTS cleanup_scheduler_state (
        scheduler_key TEXT PRIMARY KEY,
        last_run_local_date TEXT,
        last_run_started_at TEXT,
        last_run_completed_at TEXT,
        last_run_status TEXT,
        last_run_summary_json TEXT
    )
    """,
)


def _init_deferred_cleanup_schema(conn: sqlite3.Connection) -> None:
    for stmt in _SCHEMA_STATEMENTS:
        conn.execute(stmt)


@dataclass(frozen=True, slots=True)
class DeferredCleanupEntry:
    entry_key: str
    entity_type: str
    entity_id: str
    reason: str
    enqueued_at: float
    delete_after_at: float
    status: str
    attempts: int
    last_error: str | None
    updated_at: float


@dataclass(frozen=True, slots=True)
class SchedulerStateSnapshot:
    scheduler_key: str
    last_run_local_date: str | None
    last_run_started_at: str | None
    last_run_completed_at: str | None
    last_run_status: str | None
    last_run_summary: dict[str, Any] | None


class DeferredCleanupStore:
    """Persistent deferred-deletion queue and scheduler state backed by sqlite_engine (DatabaseTier.COLD)."""

    def __init__(
        self,
        *,
        db_path_accessor: Callable[[], Path],
        sqlite_engine: SqliteEngineService,
        path_exists_fn: Callable[[Path], Awaitable[bool]],
        db_id: str = "logs_deferred_cleanup",
    ) -> None:
        self._db_path_accessor = db_path_accessor
        self._sqlite_engine = sqlite_engine
        self._path_exists_fn = path_exists_fn
        self._db_id = db_id
        self._handle: DatabaseHandle | None = None
        self._registered_path: Path | None = None
        self._owned_registration = False

    async def _get_handle(self, *, create_if_missing: bool) -> DatabaseHandle | None:
        target = self._db_path_accessor().expanduser().resolve(strict=False)
        if self._handle is not None and self._registered_path == target:
            return self._handle
        if self._handle is not None and self._registered_path != target:
            await self.aclose()
        if not create_if_missing and not await self._path_exists_fn(target):
            return None
        existing = self._sqlite_engine.find_database_by_path(target)
        if existing is not None:
            await existing.ensure_initialized()
            self._handle = existing
            self._registered_path = target
            self._owned_registration = False
            return existing
        handle = self._sqlite_engine.register_database(
            DatabaseProfile(
                db_id=self._db_id,
                path=target,
                tier=DatabaseTier.COLD,
                foreign_keys=True,
                schema_initializer=_init_deferred_cleanup_schema,
            )
        )
        await handle.ensure_initialized()
        self._handle = handle
        self._registered_path = target
        self._owned_registration = True
        return handle

    async def aenqueue(
        self,
        entity_type: str,
        entity_id: str,
        reason: str,
        delete_after_at: float,
        *,
        now_ts: float | None = None,
    ) -> None:
        handle = await self._get_handle(create_if_missing=True)
        assert handle is not None
        ts = time.time() if now_ts is None else float(now_ts)
        entry_key = f"{entity_type}:{entity_id}"
        await handle.execute_write(
            """
            INSERT INTO deferred_cleanup_queue (
                entry_key, entity_type, entity_id, reason,
                enqueued_at, delete_after_at, status, attempts, last_error, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, 'pending', 0, NULL, ?)
            ON CONFLICT(entry_key) DO UPDATE SET
                reason = excluded.reason,
                delete_after_at = excluded.delete_after_at,
                status = 'pending',
                last_error = NULL,
                updated_at = excluded.updated_at
            """,
            (entry_key, entity_type, entity_id, reason, ts, float(delete_after_at), ts),
            ctx=_DEFERRED_CTX,
        )

    async def alist_due(self, now_ts: float, *, limit: int = 500) -> list[DeferredCleanupEntry]:
        handle = await self._get_handle(create_if_missing=False)
        if handle is None:
            return []
        res = await handle.query_all(
            """
            SELECT entry_key, entity_type, entity_id, reason, enqueued_at,
                   delete_after_at, status, attempts, last_error, updated_at
            FROM deferred_cleanup_queue
            WHERE status IN ('pending', 'failed') AND delete_after_at <= ?
            ORDER BY delete_after_at ASC, enqueued_at ASC
            LIMIT ?
            """,
            (float(now_ts), max(1, int(limit))),
            lane=ReadLane.HEAVY,
            ctx=_DEFERRED_CTX,
        )
        return [
            DeferredCleanupEntry(
                entry_key=str(row[0]),
                entity_type=str(row[1]),
                entity_id=str(row[2]),
                reason=str(row[3]),
                enqueued_at=float(row[4]),
                delete_after_at=float(row[5]),
                status=str(row[6]),
                attempts=int(row[7]),
                last_error=(str(row[8]) if row[8] is not None else None),
                updated_at=float(row[9]),
            )
            for row in res.rows
        ]

    async def amark_completed(self, entry_keys: Iterable[str], *, now_ts: float | None = None) -> None:
        keys = [key for key in entry_keys if key]
        if not keys:
            return
        handle = await self._get_handle(create_if_missing=False)
        if handle is None:
            return
        ts = time.time() if now_ts is None else float(now_ts)
        placeholders = ", ".join("?" for _ in keys)
        await handle.execute_write(
            f"""
            UPDATE deferred_cleanup_queue
            SET status = 'completed', last_error = NULL, updated_at = ?
            WHERE entry_key IN ({placeholders})
            """,
            [ts, *keys],
            ctx=_DEFERRED_CTX,
        )

    async def amark_failed(
        self,
        entry_keys: Iterable[str],
        error_message: str,
        *,
        now_ts: float | None = None,
    ) -> None:
        keys = [key for key in entry_keys if key]
        if not keys:
            return
        handle = await self._get_handle(create_if_missing=False)
        if handle is None:
            return
        ts = time.time() if now_ts is None else float(now_ts)
        placeholders = ", ".join("?" for _ in keys)
        await handle.execute_write(
            f"""
            UPDATE deferred_cleanup_queue
            SET status = 'failed', attempts = attempts + 1, last_error = ?, updated_at = ?
            WHERE entry_key IN ({placeholders})
            """,
            [error_message[:500], ts, *keys],
            ctx=_DEFERRED_CTX,
        )

    async def acount_pending(self) -> int:
        handle = await self._get_handle(create_if_missing=False)
        if handle is None:
            return 0
        res = await handle.query_one(
            "SELECT COUNT(*) FROM deferred_cleanup_queue WHERE status IN ('pending', 'failed')",
            (),
            lane=ReadLane.HEAVY,
            ctx=_DEFERRED_CTX,
        )
        return int(res.rows[0][0]) if res.rows else 0

    async def apurge_completed_before(self, cutoff_ts: float) -> int:
        """Purge aged completed records from the deferred cleanup queue."""
        handle = await self._get_handle(create_if_missing=False)
        if handle is None:
            return 0
        receipt = await handle.execute_write(
            "DELETE FROM deferred_cleanup_queue WHERE status = 'completed' AND updated_at <= ?",
            (float(cutoff_ts),),
            ctx=_DEFERRED_CTX,
        )
        return int(getattr(receipt, "rowcount", 0) or 0)

    async def aget_scheduler_state(
        self, scheduler_key: str = _DEFAULT_SCHEDULER_KEY,
    ) -> SchedulerStateSnapshot | None:
        handle = await self._get_handle(create_if_missing=False)
        if handle is None:
            return None
        res = await handle.query_one(
            """
            SELECT scheduler_key, last_run_local_date, last_run_started_at,
                   last_run_completed_at, last_run_status, last_run_summary_json
            FROM cleanup_scheduler_state
            WHERE scheduler_key = ?
            """,
            (scheduler_key,),
            lane=ReadLane.HEAVY,
            ctx=_DEFERRED_CTX,
        )
        if not res.rows:
            return None
        row = res.rows[0]
        raw_summary = row[5]
        summary: dict[str, Any] | None = None
        if isinstance(raw_summary, str) and raw_summary:
            try:
                parsed = json.loads(raw_summary)
                if isinstance(parsed, dict):
                    summary = parsed
            except json.JSONDecodeError:
                summary = None
        return SchedulerStateSnapshot(
            scheduler_key=str(row[0]),
            last_run_local_date=(str(row[1]) if row[1] is not None else None),
            last_run_started_at=(str(row[2]) if row[2] is not None else None),
            last_run_completed_at=(str(row[3]) if row[3] is not None else None),
            last_run_status=(str(row[4]) if row[4] is not None else None),
            last_run_summary=summary,
        )

    async def arecord_scheduler_run(
        self,
        *,
        local_date: str,
        started_at: str,
        completed_at: str,
        status: str,
        summary: dict[str, Any],
        scheduler_key: str = _DEFAULT_SCHEDULER_KEY,
    ) -> None:
        handle = await self._get_handle(create_if_missing=True)
        assert handle is not None
        summary_json = json.dumps(summary, ensure_ascii=False)
        await handle.execute_write(
            """
            INSERT INTO cleanup_scheduler_state (
                scheduler_key, last_run_local_date, last_run_started_at,
                last_run_completed_at, last_run_status, last_run_summary_json
            ) VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(scheduler_key) DO UPDATE SET
                last_run_local_date = excluded.last_run_local_date,
                last_run_started_at = excluded.last_run_started_at,
                last_run_completed_at = excluded.last_run_completed_at,
                last_run_status = excluded.last_run_status,
                last_run_summary_json = excluded.last_run_summary_json
            """,
            (scheduler_key, local_date, started_at, completed_at, status, summary_json),
            ctx=_DEFERRED_CTX,
        )

    async def aclose(self) -> None:
        handle = self._handle
        owned = self._owned_registration
        self._handle = None
        self._registered_path = None
        self._owned_registration = False
        if handle is not None and owned and not self._sqlite_engine.is_closed:
            await self._sqlite_engine.unregister_database(handle.db_id)
