# -*- coding: utf-8 -*-
"""通用通信模块 SQLite 仓储实现。"""
from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
import time
import uuid
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from threading import RLock
from typing import Any, TypeVar

from agent_runtime.communication.communication_message import CommunicationMessage
from agent_runtime.communication.communication_stream import CommunicationStream
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.infrastructure.sqlite_maintenance import (
    configure_sqlite_connection,
    coordinated_sqlite_repository,
)
from agent_runtime.sqlite_engine import (
    CallContext,
    DatabaseHandle,
    DatabaseProfile,
    DatabaseTier,
    ReadLane,
    SqliteEngineService,
    WriteReceipt,
)

_T = TypeVar("_T")

logger = logging.getLogger(__name__)
_SQLITE_COMMUNICATION_SLOW_PHASE_SECONDS = 1.0


def _duration_ms_since(started_at: float) -> int:
    return int((time.perf_counter() - started_at) * 1000)


def _message_trace_id(message: CommunicationMessage) -> str | None:
    value = message.metadata.get("trace_id")
    return str(value) if value is not None else None


def _log_sqlite_append_diagnostic(
    level: int,
    message_text: str,
    *,
    message: CommunicationMessage,
    phase: str,
    duration_ms: int | None = None,
    seq: int | None = None,
    db_path: Path | None = None,
    timeout_seconds: float | None = None,
    rollback_duration_ms: int | None = None,
    error_type: str | None = None,
    error: str | None = None,
) -> None:
    if not logger.isEnabledFor(level):
        return
    logger.log(
        level,
        "%s: trace_id=%s stream_id=%s event_type=%s service_id=%s operation=%s phase=%s task_name=%s "
        "duration_ms=%s timeout_seconds=%s message_id=%s seq=%s correlation_id=%s "
        "db_path=%s rollback_duration_ms=%s error_type=%s error=%s",
        message_text,
        _message_trace_id(message),
        message.stream_id,
        message.type,
        None,
        "communication.sqlite.append_message",
        phase,
        None,
        duration_ms,
        timeout_seconds,
        message.message_id,
        seq if seq is not None else message.seq,
        message.correlation_id,
        str(db_path) if db_path is not None else None,
        rollback_duration_ms,
        error_type,
        error,
    )


def _slow_or_debug(duration_ms: int) -> int:
    return logging.WARNING if duration_ms >= int(_SQLITE_COMMUNICATION_SLOW_PHASE_SECONDS * 1000) else logging.DEBUG


_SCHEMA_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS communication_streams (
        stream_id  TEXT PRIMARY KEY,
        topic      TEXT NOT NULL,
        owner_id   TEXT,
        status     TEXT NOT NULL,
        metadata   TEXT NOT NULL,
        last_seq   INTEGER NOT NULL DEFAULT 0,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_communication_streams_topic ON communication_streams(topic)",
    "CREATE INDEX IF NOT EXISTS idx_communication_streams_owner ON communication_streams(owner_id)",
    "CREATE INDEX IF NOT EXISTS idx_communication_streams_status ON communication_streams(status)",
    """
    CREATE TABLE IF NOT EXISTS communication_messages (
        message_id        TEXT PRIMARY KEY,
        stream_id         TEXT NOT NULL,
        seq               INTEGER NOT NULL,
        type              TEXT NOT NULL,
        topic             TEXT NOT NULL,
        source            TEXT,
        actor_id          TEXT,
        correlation_id    TEXT,
        parent_message_id TEXT,
        payload           TEXT NOT NULL,
        metadata          TEXT NOT NULL,
        created_at        TEXT NOT NULL,
        schema_version    TEXT NOT NULL,
        UNIQUE(stream_id, seq),
        FOREIGN KEY(stream_id) REFERENCES communication_streams(stream_id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_communication_messages_stream_seq ON communication_messages(stream_id, seq)",
    "CREATE INDEX IF NOT EXISTS idx_communication_messages_type ON communication_messages(type)",
    "CREATE INDEX IF NOT EXISTS idx_communication_messages_correlation ON communication_messages(correlation_id)",
)

_SCHEMA = ";\n".join(stmt.strip() for stmt in _SCHEMA_STATEMENTS) + ";"

_GET_STREAM_SQL = """
SELECT stream_id, topic, owner_id, status, metadata, created_at, updated_at
FROM communication_streams WHERE stream_id = ?
"""

_LIST_MESSAGES_SQL = """
SELECT message_id, stream_id, seq, type, topic, source, actor_id,
       correlation_id, parent_message_id, payload, metadata, created_at, schema_version
FROM communication_messages
WHERE stream_id = ? AND seq > ?
ORDER BY seq ASC
LIMIT ?
"""

_LIST_LATEST_MESSAGES_SQL = """
SELECT message_id, stream_id, seq, type, topic, source, actor_id,
       correlation_id, parent_message_id, payload, metadata, created_at, schema_version
FROM (
    SELECT message_id, stream_id, seq, type, topic, source, actor_id,
           correlation_id, parent_message_id, payload, metadata, created_at, schema_version
    FROM communication_messages
    WHERE stream_id = ?
    ORDER BY seq DESC
    LIMIT ?
) AS latest_messages
ORDER BY seq ASC
"""


def _migrate_communication_schema(conn: sqlite3.Connection) -> None:
    columns = {
        row[1]
        for row in conn.execute("PRAGMA table_info(communication_streams)").fetchall()
    }
    if "last_seq" not in columns:
        conn.execute(
            "ALTER TABLE communication_streams ADD COLUMN last_seq INTEGER NOT NULL DEFAULT 0"
        )
    conn.execute(
        """
        UPDATE communication_streams
        SET last_seq = COALESCE((
            SELECT MAX(seq)
            FROM communication_messages
            WHERE communication_messages.stream_id = communication_streams.stream_id
        ), 0)
        WHERE last_seq = 0
        """
    )


def _init_communication_schema(conn: sqlite3.Connection) -> None:
    """Create communication tables, indexes, and idempotent schema backfill."""
    for stmt in _SCHEMA_STATEMENTS:
        conn.execute(stmt)
    _migrate_communication_schema(conn)


def _exec_get_stream(conn: sqlite3.Connection, stream_id: str) -> CommunicationStream | None:
    row = conn.execute(_GET_STREAM_SQL, (stream_id,)).fetchone()
    return _row_to_stream(row) if row else None


def _exec_create_stream(conn: sqlite3.Connection, stream: CommunicationStream) -> CommunicationStream:
    if _exec_get_stream(conn, stream.stream_id) is not None:
        raise ValueError(f"通信流已存在: {stream.stream_id}")
    try:
        conn.execute(
            """
            INSERT INTO communication_streams (
                stream_id, topic, owner_id, status, metadata, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            _stream_to_row(stream),
        )
    except sqlite3.IntegrityError as exc:
        raise ValueError(f"通信流已存在: {stream.stream_id}") from exc
    return stream


def _exec_save_stream(conn: sqlite3.Connection, stream: CommunicationStream) -> CommunicationStream:
    conn.execute(
        """
        INSERT INTO communication_streams (
            stream_id, topic, owner_id, status, metadata, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(stream_id) DO UPDATE SET
            topic = excluded.topic,
            owner_id = excluded.owner_id,
            status = excluded.status,
            metadata = excluded.metadata,
            created_at = excluded.created_at,
            updated_at = excluded.updated_at
        """,
        _stream_to_row(stream),
    )
    return stream


def _exec_append_message(conn: sqlite3.Connection, message: CommunicationMessage) -> CommunicationMessage:
    row = conn.execute(
        """
        SELECT MAX(
            COALESCE(
                (SELECT last_seq FROM communication_streams WHERE stream_id = ?),
                0
            ),
            COALESCE(MAX(seq), 0)
        ) + 1
        FROM communication_messages
        WHERE stream_id = ?
        """,
        (message.stream_id, message.stream_id),
    ).fetchone()
    next_seq = int(row[0])
    conn.execute(
        """
        UPDATE communication_streams
        SET last_seq = CASE WHEN last_seq < ? THEN ? ELSE last_seq END
        WHERE stream_id = ?
        """,
        (next_seq, next_seq, message.stream_id),
    )
    saved = CommunicationMessage(
        message_id=message.message_id,
        stream_id=message.stream_id,
        seq=next_seq,
        type=message.type,
        topic=message.topic,
        source=message.source,
        actor_id=message.actor_id,
        correlation_id=message.correlation_id,
        parent_message_id=message.parent_message_id,
        payload=dict(message.payload),
        metadata=dict(message.metadata),
        created_at=message.created_at,
        schema_version=message.schema_version,
    )
    conn.execute(
        """
        INSERT INTO communication_messages (
            message_id, stream_id, seq, type, topic, source, actor_id,
            correlation_id, parent_message_id, payload, metadata, created_at, schema_version
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        _message_to_row(saved),
    )
    return saved


def _exec_list_messages(
    conn: sqlite3.Connection,
    stream_id: str,
    *,
    after_seq: int = 0,
    limit: int = 500,
) -> list[CommunicationMessage]:
    rows = conn.execute(_LIST_MESSAGES_SQL, (stream_id, after_seq, limit)).fetchall()
    return [_row_to_message(row) for row in rows]


def _exec_list_latest_messages(
    conn: sqlite3.Connection,
    stream_id: str,
    *,
    limit: int = 500,
) -> list[CommunicationMessage]:
    rows = conn.execute(_LIST_LATEST_MESSAGES_SQL, (stream_id, limit)).fetchall()
    return [_row_to_message(row) for row in rows]


@coordinated_sqlite_repository(
    lambda repository: Path(repository._data_dir_accessor()).expanduser() / "communication.db",
    exclude=frozenset({"close", "aclose"}),
)
class SqliteCommunicationRepository:
    """通用通信 SQLite 仓储。

    流内消息 seq 在追加时由仓储事务原子分配，保证断线恢复读取顺序稳定。
    当注入 ``sqlite_engine`` 时作为 ``DatabaseTier.HOT`` 惰性登记，零磁盘提前落盘，
    异步读写通过单写线程与 ``DualReadPool`` 执行；未注入时保留 legacy 长连接与 ``RLock``。
    """

    def __init__(
        self,
        data_dir_accessor: Callable[[], str],
        *,
        sqlite_engine: SqliteEngineService | None = None,
        db_id: str = "communication",
    ) -> None:
        # 通信模块数据目录访问器。仓储每次使用前检查路径，支持 ConfigRegistry 热更新后切换目录。
        self._data_dir_accessor = data_dir_accessor
        self._sqlite_engine = sqlite_engine
        self._db_id = db_id
        self._conn: sqlite3.Connection | None = None
        self._db_path: Path | None = None
        self._lock = RLock()
        self._db_by_path: dict[Path, DatabaseHandle] = {}
        self._initialized_paths: set[Path] = set()
        self._last_write_epoch_by_path: dict[Path, int] = {}

        if sqlite_engine is not None:
            # 仅注册 Profile（零磁盘目录/文件创建，保证 default memory 模式不产生 communication.db）。
            self._ensure_registered_for_current_path()

    def _resolve_db_path(self) -> Path:
        return (Path(self._data_dir_accessor()).expanduser() / "communication.db").resolve()

    def _register_handle(self, resolved_path: Path) -> DatabaseHandle:
        assert self._sqlite_engine is not None
        with self._lock:
            existing = self._db_by_path.get(resolved_path)
            if existing is not None:
                return existing
            if self._db_id in self._sqlite_engine.list_databases():
                if self._sqlite_engine.get_profile(self._db_id).resolved_path == resolved_path:
                    handle = self._sqlite_engine.get_database(self._db_id)
                else:
                    unique_id = f"{self._db_id}:{uuid.uuid4().hex[:8]}"
                    handle = self._sqlite_engine.register_database(
                        DatabaseProfile(
                            db_id=unique_id,
                            path=resolved_path,
                            tier=DatabaseTier.HOT,
                            foreign_keys=True,
                            schema_initializer=_init_communication_schema,
                        )
                    )
            else:
                handle = self._sqlite_engine.register_database(
                    DatabaseProfile(
                        db_id=self._db_id,
                        path=resolved_path,
                        tier=DatabaseTier.HOT,
                        foreign_keys=True,
                        schema_initializer=_init_communication_schema,
                    )
                )
            self._db_by_path[resolved_path] = handle
            return handle

    def _ensure_registered_for_current_path(self) -> tuple[Path, DatabaseHandle]:
        resolved_path = self._resolve_db_path()
        return resolved_path, self._register_handle(resolved_path)

    @staticmethod
    def _sql_ctx(operation: str) -> CallContext:
        return CallContext(caller_id="communication", operation_name=operation)

    def _record_write_receipt(self, db_path: Path, receipt: WriteReceipt) -> None:
        self._initialized_paths.add(db_path)
        prev = self._last_write_epoch_by_path.get(db_path, 0)
        if receipt.write_epoch > prev:
            self._last_write_epoch_by_path[db_path] = receipt.write_epoch

    def _min_epoch(self, db_path: Path) -> int | None:
        return self._last_write_epoch_by_path.get(db_path) or None

    async def _ensure_initialized(self, db_path: Path, handle: DatabaseHandle) -> None:
        if db_path not in self._initialized_paths:
            await handle.ensure_initialized()
            self._initialized_paths.add(db_path)

    def close(self) -> None:
        """关闭底层 SQLite 连接（共享 sqlite_engine 由组合根统一回收）。"""
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None
                self._db_path = None

    async def aclose(self) -> None:
        if self._sqlite_engine is not None:
            return
        if self._conn is not None:
            await asyncio.to_thread(self.close)

    def _open_short_lived_writer_conn(self, db_path: Path, *, isolation_level: str | None = "") -> sqlite3.Connection:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(db_path), timeout=30, isolation_level=isolation_level)
        try:
            configure_sqlite_connection(conn, is_long_lived=False)
            conn.execute("PRAGMA foreign_keys=ON")
        except Exception:
            conn.close()
            raise
        return conn

    def _ensure_sync_schema_initialized(self, db_path: Path) -> None:
        with self._lock:
            if db_path in self._initialized_paths and db_path.exists():
                return
            conn = self._open_short_lived_writer_conn(db_path)
            try:
                _init_communication_schema(conn)
                conn.commit()
                self._initialized_paths.add(db_path)
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def _run_sync_read(self, fn: Callable[[sqlite3.Connection], _T]) -> _T:
        if self._sqlite_engine is None:
            with self._lock:
                return fn(self._connection())
        db_path = self._resolve_db_path()
        self._ensure_sync_schema_initialized(db_path)
        conn = sqlite3.connect(str(db_path), timeout=30)
        try:
            conn.execute("PRAGMA query_only=ON")
            conn.execute("PRAGMA temp_store=MEMORY")
            conn.execute("PRAGMA busy_timeout=30000")
            conn.execute("PRAGMA foreign_keys=ON")
            return fn(conn)
        finally:
            conn.close()

    def _run_sync_write(self, fn: Callable[[sqlite3.Connection], _T], *, begin_immediate: bool = False) -> _T:
        if self._sqlite_engine is None:
            with self._lock:
                conn = self._connection()
                try:
                    if begin_immediate:
                        conn.execute("BEGIN IMMEDIATE")
                    result = fn(conn)
                    conn.commit()
                    return result
                except BaseException:
                    conn.rollback()
                    raise
        db_path = self._resolve_db_path()
        with self._lock:
            conn = self._open_short_lived_writer_conn(
                db_path,
                isolation_level=None if begin_immediate else "",
            )
            try:
                if db_path not in self._initialized_paths or not db_path.exists():
                    if begin_immediate:
                        conn.execute("BEGIN IMMEDIATE")
                    _init_communication_schema(conn)
                    conn.commit()
                    self._initialized_paths.add(db_path)
                if begin_immediate:
                    conn.execute("BEGIN IMMEDIATE")
                result = fn(conn)
                conn.commit()
                self._initialized_paths.add(db_path)
                return result
            except BaseException:
                conn.rollback()
                raise
            finally:
                conn.close()

    # ── Sync Repository API ─────────────────────────────────────────────────

    def create_stream(self, stream: CommunicationStream) -> CommunicationStream:
        """创建通信流。"""
        return self._run_sync_write(lambda conn: _exec_create_stream(conn, stream))

    def save_stream(self, stream: CommunicationStream) -> CommunicationStream:
        """保存通信流当前状态。"""
        return self._run_sync_write(lambda conn: _exec_save_stream(conn, stream))

    def get_stream(self, stream_id: str) -> CommunicationStream | None:
        """按 stream_id 获取通信流。"""
        return self._run_sync_read(lambda conn: _exec_get_stream(conn, stream_id))

    def append_message(self, message: CommunicationMessage) -> CommunicationMessage:
        """追加通信消息，并在事务内分配流内递增 seq。"""
        append_started_at = time.perf_counter()
        lock_wait_started_at = time.perf_counter()
        self._lock.acquire()
        lock_wait_ms = _duration_ms_since(lock_wait_started_at)
        _log_sqlite_append_diagnostic(
            _slow_or_debug(lock_wait_ms),
            "SQLite communication append lock acquired",
            message=message,
            phase="sqlite.rlock.acquired",
            duration_ms=lock_wait_ms,
            db_path=self._db_path,
        )
        try:
            connection_started_at = time.perf_counter()
            if self._sqlite_engine is None:
                conn = self._connection()
                close_conn = False
                active_db_path = self._db_path
            else:
                active_db_path = self._resolve_db_path()
                conn = self._open_short_lived_writer_conn(active_db_path, isolation_level=None)
                if active_db_path not in self._initialized_paths or not active_db_path.exists():
                    conn.execute("BEGIN IMMEDIATE")
                    _init_communication_schema(conn)
                    conn.commit()
                    self._initialized_paths.add(active_db_path)
                close_conn = True
            connection_duration_ms = _duration_ms_since(connection_started_at)
            _log_sqlite_append_diagnostic(
                _slow_or_debug(connection_duration_ms),
                "SQLite communication connection ready",
                message=message,
                phase="sqlite.connection.ready",
                duration_ms=connection_duration_ms,
                db_path=active_db_path,
            )
            try:
                begin_started_at = time.perf_counter()
                conn.execute("BEGIN IMMEDIATE")
                begin_duration_ms = _duration_ms_since(begin_started_at)
                _log_sqlite_append_diagnostic(
                    _slow_or_debug(begin_duration_ms),
                    "SQLite communication BEGIN IMMEDIATE completed",
                    message=message,
                    phase="sqlite.begin_immediate.completed",
                    duration_ms=begin_duration_ms,
                    db_path=active_db_path,
                )
                saved = _exec_append_message(conn, message)
                commit_started_at = time.perf_counter()
                conn.commit()
                commit_duration_ms = _duration_ms_since(commit_started_at)
                _log_sqlite_append_diagnostic(
                    _slow_or_debug(commit_duration_ms),
                    "SQLite communication commit completed",
                    message=saved,
                    phase="sqlite.commit.completed",
                    duration_ms=commit_duration_ms,
                    seq=saved.seq,
                    db_path=active_db_path,
                )
                transaction_duration_ms = _duration_ms_since(begin_started_at)
                _log_sqlite_append_diagnostic(
                    _slow_or_debug(transaction_duration_ms),
                    "SQLite communication transaction completed",
                    message=saved,
                    phase="sqlite.transaction.completed",
                    duration_ms=transaction_duration_ms,
                    seq=saved.seq,
                    db_path=active_db_path,
                )
                total_duration_ms = _duration_ms_since(append_started_at)
                _log_sqlite_append_diagnostic(
                    _slow_or_debug(total_duration_ms),
                    "SQLite communication append completed",
                    message=saved,
                    phase="sqlite.append.completed",
                    duration_ms=total_duration_ms,
                    seq=saved.seq,
                    db_path=active_db_path,
                )
                return saved
            except Exception as exc:
                rollback_started_at = time.perf_counter()
                try:
                    conn.rollback()
                finally:
                    rollback_duration_ms = _duration_ms_since(rollback_started_at)
                logger.exception(
                    "SQLite communication append failed: trace_id=%s stream_id=%s event_type=%s service_id=%s operation=%s "
                    "phase=%s task_name=%s duration_ms=%s timeout_seconds=%s message_id=%s correlation_id=%s db_path=%s "
                    "rollback_duration_ms=%s error_type=%s error=%s",
                    _message_trace_id(message),
                    message.stream_id,
                    message.type,
                    None,
                    "communication.sqlite.append_message",
                    "sqlite.transaction.exception",
                    None,
                    _duration_ms_since(append_started_at),
                    None,
                    message.message_id,
                    message.correlation_id,
                    str(active_db_path) if active_db_path is not None else None,
                    rollback_duration_ms,
                    exc.__class__.__name__,
                    exc,
                )
                raise
            finally:
                if close_conn:
                    conn.close()
        finally:
            self._lock.release()

    def list_messages(
        self,
        stream_id: str,
        *,
        after_seq: int = 0,
        limit: int = 500,
    ) -> list[CommunicationMessage]:
        """按通信流和 seq 增量读取消息。"""
        return self._run_sync_read(lambda conn: _exec_list_messages(conn, stream_id, after_seq=after_seq, limit=limit))

    def list_latest_messages(
        self,
        stream_id: str,
        *,
        limit: int = 500,
    ) -> list[CommunicationMessage]:
        """读取通信流最新一段历史消息，并按 seq 升序返回。"""
        return self._run_sync_read(lambda conn: _exec_list_latest_messages(conn, stream_id, limit=limit))

    # ── Async Repository API (sqlite_engine HOT or COMMUNICATION fallback) ──

    async def acreate_stream(self, stream: CommunicationStream) -> CommunicationStream:
        if self._sqlite_engine is not None:
            db_path, handle = self._ensure_registered_for_current_path()
            created, receipt = await handle.write_transaction(
                lambda conn: _exec_create_stream(conn, stream),
                ctx=self._sql_ctx("communication.create_stream"),
            )
            self._record_write_receipt(db_path, receipt)
            return created
        return await monitored_to_thread(
            self.create_stream,
            stream,
            operation="communication_repo.create_stream",
            caller="SqliteCommunicationRepository.acreate_stream",
            pool=BlockingPool.COMMUNICATION,
            diagnostic_context={"stream_id": stream.stream_id},
        )

    async def asave_stream(self, stream: CommunicationStream) -> CommunicationStream:
        if self._sqlite_engine is not None:
            db_path, handle = self._ensure_registered_for_current_path()
            saved, receipt = await handle.write_transaction(
                lambda conn: _exec_save_stream(conn, stream),
                ctx=self._sql_ctx("communication.save_stream"),
            )
            self._record_write_receipt(db_path, receipt)
            return saved
        return await monitored_to_thread(
            self.save_stream,
            stream,
            operation="communication_repo.save_stream",
            caller="SqliteCommunicationRepository.asave_stream",
            pool=BlockingPool.COMMUNICATION,
            diagnostic_context={"stream_id": stream.stream_id},
        )

    async def aget_stream(self, stream_id: str) -> CommunicationStream | None:
        if self._sqlite_engine is not None:
            db_path, handle = self._ensure_registered_for_current_path()
            await self._ensure_initialized(db_path, handle)
            res = await handle.query_one(
                _GET_STREAM_SQL,
                (stream_id,),
                lane=ReadLane.FAST,
                min_write_epoch=self._min_epoch(db_path),
                ctx=self._sql_ctx("communication.get_stream"),
            )
            return _row_to_stream(res.rows[0]) if res.rows else None
        return await monitored_to_thread(
            self.get_stream,
            stream_id,
            operation="communication_repo.get_stream",
            caller="SqliteCommunicationRepository.aget_stream",
            pool=BlockingPool.COMMUNICATION,
            diagnostic_context={"stream_id": stream_id},
        )

    async def aappend_message(self, message: CommunicationMessage) -> CommunicationMessage:
        if self._sqlite_engine is not None:
            append_started_at = time.perf_counter()
            db_path, handle = self._ensure_registered_for_current_path()
            try:
                saved, receipt = await handle.write_transaction(
                    lambda conn: _exec_append_message(conn, message),
                    ctx=self._sql_ctx("communication.append_message"),
                )
            except Exception as exc:
                logger.exception(
                    "SQLite communication append failed: trace_id=%s stream_id=%s event_type=%s service_id=%s operation=%s "
                    "phase=%s task_name=%s duration_ms=%s timeout_seconds=%s message_id=%s correlation_id=%s db_path=%s "
                    "rollback_duration_ms=%s error_type=%s error=%s",
                    _message_trace_id(message),
                    message.stream_id,
                    message.type,
                    None,
                    "communication.sqlite.append_message",
                    "sqlite.transaction.exception",
                    None,
                    _duration_ms_since(append_started_at),
                    None,
                    message.message_id,
                    message.correlation_id,
                    str(db_path),
                    0,
                    exc.__class__.__name__,
                    exc,
                )
                raise
            self._record_write_receipt(db_path, receipt)
            total_duration_ms = _duration_ms_since(append_started_at)
            _log_sqlite_append_diagnostic(
                _slow_or_debug(total_duration_ms),
                "SQLite communication append completed",
                message=saved,
                phase="sqlite.append.completed",
                duration_ms=total_duration_ms,
                seq=saved.seq,
                db_path=db_path,
            )
            return saved
        return await monitored_to_thread(
            self.append_message,
            message,
            operation="communication_repo.append_message",
            caller="SqliteCommunicationRepository.aappend_message",
            pool=BlockingPool.COMMUNICATION,
            diagnostic_context={"stream_id": message.stream_id, "message_id": message.message_id},
        )

    async def alist_messages(
        self,
        stream_id: str,
        *,
        after_seq: int = 0,
        limit: int = 500,
    ) -> list[CommunicationMessage]:
        if self._sqlite_engine is not None:
            db_path, handle = self._ensure_registered_for_current_path()
            await self._ensure_initialized(db_path, handle)
            res = await handle.query_all(
                _LIST_MESSAGES_SQL,
                (stream_id, after_seq, limit),
                lane=ReadLane.FAST,
                min_write_epoch=self._min_epoch(db_path),
                ctx=self._sql_ctx("communication.list_messages"),
            )
            return [_row_to_message(row) for row in res.rows]
        return await monitored_to_thread(
            self.list_messages,
            stream_id,
            after_seq=after_seq,
            limit=limit,
            operation="communication_repo.list_messages",
            caller="SqliteCommunicationRepository.alist_messages",
            pool=BlockingPool.COMMUNICATION,
            diagnostic_context={"stream_id": stream_id},
        )

    async def alist_latest_messages(
        self,
        stream_id: str,
        *,
        limit: int = 500,
    ) -> list[CommunicationMessage]:
        if self._sqlite_engine is not None:
            db_path, handle = self._ensure_registered_for_current_path()
            await self._ensure_initialized(db_path, handle)
            res = await handle.query_all(
                _LIST_LATEST_MESSAGES_SQL,
                (stream_id, limit),
                lane=ReadLane.FAST,
                min_write_epoch=self._min_epoch(db_path),
                ctx=self._sql_ctx("communication.list_latest_messages"),
            )
            return [_row_to_message(row) for row in res.rows]
        return await monitored_to_thread(
            self.list_latest_messages,
            stream_id,
            limit=limit,
            operation="communication_repo.list_latest_messages",
            caller="SqliteCommunicationRepository.alist_latest_messages",
            pool=BlockingPool.COMMUNICATION,
            diagnostic_context={"stream_id": stream_id},
        )

    def _connection(self) -> sqlite3.Connection:
        """获取当前配置目录对应的 legacy 长连接，配置路径变化时自动重建连接。"""
        data_dir = Path(self._data_dir_accessor()).expanduser()
        data_dir.mkdir(parents=True, exist_ok=True)
        db_path = data_dir / "communication.db"
        if self._conn is not None and self._db_path == db_path:
            return self._conn
        if self._conn is not None:
            self._conn.close()
        self._conn = sqlite3.connect(str(db_path), timeout=30, check_same_thread=False)
        configure_sqlite_connection(self._conn)
        self._conn.execute("PRAGMA foreign_keys=ON")
        _init_communication_schema(self._conn)
        self._conn.commit()
        self._db_path = db_path
        return self._conn

    def _migrate_schema(self) -> None:
        assert self._conn is not None
        _migrate_communication_schema(self._conn)


def _stream_to_row(stream: CommunicationStream) -> tuple[Any, ...]:
    """把通信流实体转换为 SQLite 行参数。"""
    return (
        stream.stream_id,
        stream.topic,
        stream.owner_id,
        stream.status,
        json.dumps(stream.metadata, ensure_ascii=False),
        _datetime_to_text(stream.created_at),
        _datetime_to_text(stream.updated_at),
    )


def _row_to_stream(row: tuple[Any, ...]) -> CommunicationStream:
    """把 SQLite 行还原为通信流实体。"""
    return CommunicationStream(
        stream_id=row[0],
        topic=row[1],
        owner_id=row[2],
        status=row[3],
        metadata=json.loads(row[4]),
        created_at=_text_to_datetime(row[5]),
        updated_at=_text_to_datetime(row[6]),
    )


def _message_to_row(message: CommunicationMessage) -> tuple[Any, ...]:
    """把通信消息实体转换为 SQLite 行参数。"""
    return (
        message.message_id,
        message.stream_id,
        message.seq,
        message.type,
        message.topic,
        message.source,
        message.actor_id,
        message.correlation_id,
        message.parent_message_id,
        json.dumps(message.payload, ensure_ascii=False),
        json.dumps(message.metadata, ensure_ascii=False),
        _datetime_to_text(message.created_at),
        message.schema_version,
    )


def _row_to_message(row: tuple[Any, ...]) -> CommunicationMessage:
    """把 SQLite 行还原为通信消息实体。"""
    return CommunicationMessage(
        message_id=row[0],
        stream_id=row[1],
        seq=int(row[2]),
        type=row[3],
        topic=row[4],
        source=row[5],
        actor_id=row[6],
        correlation_id=row[7],
        parent_message_id=row[8],
        payload=json.loads(row[9]),
        metadata=json.loads(row[10]),
        created_at=_text_to_datetime(row[11]),
        schema_version=row[12],
    )


def _datetime_to_text(value: datetime) -> str:
    """将 datetime 转为 ISO 文本。"""
    return value.isoformat()


def _text_to_datetime(value: str) -> datetime:
    """将 ISO 文本还原为 datetime。"""
    return datetime.fromisoformat(value)
