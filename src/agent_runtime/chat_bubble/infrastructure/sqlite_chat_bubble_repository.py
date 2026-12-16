# -*- coding: utf-8 -*-
"""Chat Bubble 前端消息气泡 SQLite 仓储实现。"""
from __future__ import annotations

import asyncio
import json
import sqlite3
import uuid
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path
from threading import RLock
from typing import Any, TypeVar

from agent_runtime.chat_bubble.chat_bubble_message import (
    CHAT_BUBBLE_INTERACTION_STATE_NONE,
    ChatBubbleInteractionOption,
    ChatBubbleMessage,
)
from agent_runtime.chat_bubble.chat_bubble_repository import ChatBubbleTx
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.infrastructure.sqlite_maintenance import (
    configure_sqlite_connection,
    coordinated_sqlite_repository,
    sqlite_operation_lease,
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

_SCHEMA_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS chat_bubble_messages (
        bubble_id                TEXT PRIMARY KEY,
        scene_id                 TEXT NOT NULL,
        agent_instance_id        TEXT,
        task_id                  TEXT,
        conversation_id          TEXT,
        role                     TEXT NOT NULL,
        status                   TEXT NOT NULL,
        text                     TEXT NOT NULL,
        text_format              TEXT NOT NULL,
        channel                  TEXT,
        client_message_id        TEXT,
        backend_message_id       TEXT,
        pending_message_id       TEXT,
        interaction_options_json TEXT NOT NULL DEFAULT '[]',
        interaction_state        TEXT NOT NULL DEFAULT 'none',
        selected_option_id       TEXT,
        sort_order               INTEGER NOT NULL,
        created_at               TEXT NOT NULL,
        updated_at               TEXT NOT NULL,
        metadata_json            TEXT NOT NULL DEFAULT '{}'
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_chat_bubble_scene_sort ON chat_bubble_messages(scene_id, sort_order)",
    '''CREATE TABLE IF NOT EXISTS chat_storage (
        singleton INTEGER PRIMARY KEY CHECK(singleton=1), storage_id TEXT NOT NULL
    )''',
    'INSERT OR IGNORE INTO chat_storage VALUES (1,lower(hex(randomblob(16))))',
    '''CREATE TABLE IF NOT EXISTS chat_change_clock (
        scene_id TEXT PRIMARY KEY, position INTEGER NOT NULL
    ) WITHOUT ROWID''',
    '''CREATE TABLE IF NOT EXISTS chat_changes (
        bubble_id TEXT PRIMARY KEY, scene_id TEXT NOT NULL, owner TEXT,
        position INTEGER NOT NULL, deleted INTEGER NOT NULL
    ) WITHOUT ROWID''',
    'CREATE UNIQUE INDEX IF NOT EXISTS idx_chat_changes_page ON chat_changes(scene_id, position)',
    '''CREATE TRIGGER IF NOT EXISTS chat_prevent_resurrection BEFORE INSERT ON chat_bubble_messages
       WHEN EXISTS (SELECT 1 FROM chat_changes WHERE bubble_id=NEW.bubble_id AND deleted=1)
       BEGIN SELECT RAISE(ABORT, 'deleted chat bubble'); END''',
    *(f'''CREATE TRIGGER IF NOT EXISTS chat_change_{operation} AFTER {operation} ON chat_bubble_messages
       BEGIN
          INSERT INTO chat_change_clock(scene_id,position) VALUES({row}.scene_id,1)
          ON CONFLICT(scene_id) DO UPDATE SET position=position+1;
          INSERT INTO chat_changes(bubble_id,scene_id,owner,position,deleted)
          VALUES({row}.bubble_id,{row}.scene_id,{row}.agent_instance_id,
                 (SELECT position FROM chat_change_clock WHERE scene_id={row}.scene_id),{deleted})
          ON CONFLICT(bubble_id) DO UPDATE SET position=excluded.position,owner=excluded.owner,deleted=excluded.deleted;
       END''' for operation, row, deleted in (('INSERT','NEW',0), ('UPDATE','NEW',0), ('DELETE','OLD',1))),
    """
    CREATE TABLE IF NOT EXISTS chat_bubble_deleted_watermarks (
        scene_id TEXT PRIMARY KEY,
        last_sort_order INTEGER NOT NULL
    ) WITHOUT ROWID
    """,
    """
    CREATE TRIGGER IF NOT EXISTS chat_bubble_reserve_deleted_order
    AFTER DELETE ON chat_bubble_messages
    BEGIN
        INSERT INTO chat_bubble_deleted_watermarks(scene_id, last_sort_order)
        VALUES (OLD.scene_id, OLD.sort_order)
        ON CONFLICT(scene_id) DO UPDATE SET last_sort_order = excluded.last_sort_order
        WHERE excluded.last_sort_order > last_sort_order;
    END
    """,
    "CREATE INDEX IF NOT EXISTS idx_chat_bubble_scene_created ON chat_bubble_messages(scene_id, created_at)",
    "CREATE INDEX IF NOT EXISTS idx_chat_bubble_scene_agent ON chat_bubble_messages(scene_id, agent_instance_id)",
    "CREATE INDEX IF NOT EXISTS idx_chat_bubble_scene_agent_sort ON chat_bubble_messages(scene_id, agent_instance_id, sort_order)",
    "CREATE INDEX IF NOT EXISTS idx_chat_bubble_scene_client_message ON chat_bubble_messages(scene_id, client_message_id)",
    "CREATE INDEX IF NOT EXISTS idx_chat_bubble_scene_pending_message ON chat_bubble_messages(scene_id, pending_message_id)",
    "CREATE INDEX IF NOT EXISTS idx_chat_timeline_anchor ON chat_bubble_messages(scene_id, agent_instance_id, sort_order) "
    "WHERE json_extract(metadata_json, '$.bubble_kind') IN ('execution_process', 'task_boundary')",
    "CREATE INDEX IF NOT EXISTS idx_chat_open_execution ON chat_bubble_messages(status) "
    "WHERE status = 'streaming'",
)

_SCHEMA = ";\n".join(stmt.strip() for stmt in _SCHEMA_STATEMENTS) + ";"

_SELECT_COLUMNS = (
    "bubble_id, scene_id, agent_instance_id, task_id, conversation_id, "
    "role, status, text, text_format, channel, client_message_id, "
    "backend_message_id, pending_message_id, interaction_options_json, "
    "interaction_state, selected_option_id, sort_order, created_at, updated_at, metadata_json"
)

_UPSERT_SQL = """
INSERT INTO chat_bubble_messages (
    bubble_id, scene_id, agent_instance_id, task_id, conversation_id,
    role, status, text, text_format, channel, client_message_id,
    backend_message_id, pending_message_id, interaction_options_json,
    interaction_state, selected_option_id, sort_order, created_at, updated_at, metadata_json
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(bubble_id) DO UPDATE SET
    scene_id = excluded.scene_id,
    agent_instance_id = excluded.agent_instance_id,
    task_id = excluded.task_id,
    conversation_id = excluded.conversation_id,
    role = excluded.role,
    status = excluded.status,
    text = excluded.text,
    text_format = excluded.text_format,
    channel = excluded.channel,
    client_message_id = excluded.client_message_id,
    backend_message_id = excluded.backend_message_id,
    pending_message_id = excluded.pending_message_id,
    interaction_options_json = excluded.interaction_options_json,
    interaction_state = excluded.interaction_state,
    selected_option_id = excluded.selected_option_id,
    sort_order = excluded.sort_order,
    created_at = excluded.created_at,
    updated_at = excluded.updated_at,
    metadata_json = excluded.metadata_json
"""

_GET_MESSAGE_SQL = f"SELECT {_SELECT_COLUMNS} FROM chat_bubble_messages WHERE bubble_id = ?"
# Every allocated order is either still indexed or covered by the delete watermark.
# No full-table backfill on upgrade and no extra UPDATE for streaming snapshots.
_NEXT_SORT_ORDER_SQL = """
SELECT MAX(
    COALESCE((SELECT MAX(sort_order) FROM chat_bubble_messages WHERE scene_id = ?1), 0),
    COALESCE((SELECT last_sort_order FROM chat_bubble_deleted_watermarks WHERE scene_id = ?1), 0)
) + 1
"""
_TIMELINE_ANCHOR_SQL = (
    f"SELECT {_SELECT_COLUMNS} FROM chat_bubble_messages "
    "WHERE scene_id = ? AND agent_instance_id = ? "
    "AND json_extract(metadata_json, '$.bubble_kind') IN ('execution_process', 'task_boundary') "
    "ORDER BY sort_order DESC LIMIT 1"
)
_STREAMING_EXECUTION_BUBBLES_SQL = (
    f"SELECT {_SELECT_COLUMNS} FROM chat_bubble_messages "
    "WHERE status = 'streaming' AND json_extract(metadata_json, '$.bubble_kind') = 'execution_process'"
)
_IDENTITY_SQL = ('SELECT scene_id, sort_order, selected_option_id, created_at, interaction_state '
                 'FROM chat_bubble_messages WHERE bubble_id = ?')
_MATCH_CREATE_SQL = """
SELECT sort_order, selected_option_id, created_at, updated_at, interaction_options_json, metadata_json
FROM chat_bubble_messages WHERE bubble_id = ? AND scene_id = ? AND agent_instance_id IS ?
 AND task_id IS ? AND conversation_id IS ? AND role = ? AND status = ? AND text = ?
 AND text_format = ? AND channel IS ? AND client_message_id IS ? AND backend_message_id IS ?
 AND pending_message_id IS ? AND interaction_state = ? AND (? IS NULL OR selected_option_id IS ?)
 AND (? = 0 OR sort_order = ?)
"""


@dataclass(frozen=True, slots=True)
class _CreateIdentity:
    scene_id: str
    sort_order: int
    selected_option_id: str | None
    created_at: datetime
    interaction_state: str


def _match_params(m: ChatBubbleMessage) -> tuple[Any, ...]:
    return (m.bubble_id, m.scene_id, m.agent_instance_id, m.task_id, m.conversation_id, m.role, m.status,
            m.text, m.text_format, m.channel, m.client_message_id, m.backend_message_id, m.pending_message_id,
            m.interaction_state, m.selected_option_id, m.selected_option_id, m.sort_order, m.sort_order)


def _patch_probe_sql(bubble_id: str, scene_id: str, changes: dict[str, Any]) -> tuple[str, tuple]:
    columns = ('status', 'text_format', 'channel', 'backend_message_id', 'pending_message_id',
               'interaction_state', 'selected_option_id', 'text')
    supplied = [col for col in columns if changes.get(col) is not None]
    conditions = ''.join(f' AND {col} IS ?' for col in supplied)
    return (_GET_MESSAGE_SQL + ' AND scene_id = ?' + conditions,
            (bubble_id, scene_id, *(changes[col] for col in supplied)))


def _matched_create(m: ChatBubbleMessage, row) -> ChatBubbleMessage | None:
    if row is None or json.loads(row[4]) != [opt.to_json() for opt in m.interaction_options]:
        return None
    # Object member order is irrelevant, but JSON false and 0 are not interchangeable.
    if json.dumps(json.loads(row[5]), sort_keys=True) != json.dumps(m.metadata, sort_keys=True):
        return None
    return replace(m, sort_order=row[0], selected_option_id=row[1], created_at=_text_to_datetime(row[2]),
                   updated_at=_text_to_datetime(row[3]))


def _init_chat_bubble_schema(conn: sqlite3.Connection) -> None:
    """Create chat_bubble_messages table, indexes, and idempotent column upgrades."""
    for stmt in _SCHEMA_STATEMENTS:
        conn.execute(stmt)
    _ensure_schema_columns(conn)


def _list_scene_query(
    scene_id: str,
    *,
    limit: int,
    before_sort_order: int | None,
    agent_instance_id: str | None,
) -> tuple[str, tuple[Any, ...]]:
    filters = ["scene_id = ?"]
    params: list[Any] = [scene_id]
    if before_sort_order is not None:
        filters.append("sort_order < ?")
        params.append(before_sort_order)
    if agent_instance_id is not None:
        filters.append("agent_instance_id = ?")
        params.append(agent_instance_id)
    where_clause = " AND ".join(filters)
    sql = f"""
    SELECT {_SELECT_COLUMNS}
    FROM (
        SELECT {_SELECT_COLUMNS}
        FROM chat_bubble_messages
        WHERE {where_clause}
        ORDER BY sort_order DESC
        LIMIT ?
    ) AS latest_bubbles
    ORDER BY sort_order ASC
    """
    return sql, (*params, limit)


def _exec_save_message(conn: sqlite3.Connection, message: ChatBubbleMessage) -> ChatBubbleMessage:
    conn.execute(_UPSERT_SQL, _message_to_row(message))
    return message


def _exec_get_message(conn: sqlite3.Connection, bubble_id: str) -> ChatBubbleMessage | None:
    row = conn.execute(_GET_MESSAGE_SQL, (bubble_id,)).fetchone()
    return _row_to_message(row) if row else None


def _exec_list_scene_messages(
    conn: sqlite3.Connection,
    scene_id: str,
    *,
    limit: int = 100,
    before_sort_order: int | None = None,
    agent_instance_id: str | None = None,
) -> list[ChatBubbleMessage]:
    sql, params = _list_scene_query(
        scene_id,
        limit=limit,
        before_sort_order=before_sort_order,
        agent_instance_id=agent_instance_id,
    )
    rows = conn.execute(sql, params).fetchall()
    return [_row_to_message(row) for row in rows]


def _exec_delete_message(conn: sqlite3.Connection, bubble_id: str) -> bool:
    cursor = conn.execute("DELETE FROM chat_bubble_messages WHERE bubble_id = ?", (bubble_id,))
    return cursor.rowcount > 0


def _exec_next_sort_order(conn: sqlite3.Connection, scene_id: str) -> int:
    row = conn.execute(_NEXT_SORT_ORDER_SQL, (scene_id,)).fetchone()
    return int(row[0])


def _first_timeline_anchor(rows: list[tuple[Any, ...]] | tuple[Any, ...]) -> ChatBubbleMessage | None:
    for row in rows:
        message = _row_to_message(row)
        if message.metadata.get("bubble_kind") in {"execution_process", "task_boundary"}:
            return message
    return None


def _exec_find_latest_timeline_anchor(
    conn: sqlite3.Connection,
    scene_id: str,
    agent_instance_id: str,
) -> ChatBubbleMessage | None:
    rows = conn.execute(_TIMELINE_ANCHOR_SQL, (scene_id, agent_instance_id)).fetchall()
    return _first_timeline_anchor(rows)


def _exec_list_streaming_execution_bubbles(conn: sqlite3.Connection) -> list[ChatBubbleMessage]:
    rows = conn.execute(_STREAMING_EXECUTION_BUBBLES_SQL).fetchall()
    return [_row_to_message(row) for row in rows]


class _SqliteConnectionChatBubbleTx:
    """Adapter exposing ChatBubbleTx over an active sqlite3 transaction connection."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def save_message(self, message: ChatBubbleMessage) -> ChatBubbleMessage:
        return _exec_save_message(self._conn, message)

    def get_message(self, bubble_id: str) -> ChatBubbleMessage | None:
        return _exec_get_message(self._conn, bubble_id)

    def was_deleted(self, scene_id: str, bubble_id: str) -> bool:
        return self._conn.execute(
            'SELECT 1 FROM chat_changes WHERE scene_id=? AND bubble_id=? AND deleted=1', (scene_id, bubble_id),
        ).fetchone() is not None

    def get_create_identity(self, bubble_id: str) -> _CreateIdentity | None:
        row = self._conn.execute(_IDENTITY_SQL, (bubble_id,)).fetchone()
        return _CreateIdentity(row[0], row[1], row[2], _text_to_datetime(row[3]), row[4]) if row else None

    def find_unchanged_create(self, message: ChatBubbleMessage) -> ChatBubbleMessage | None:
        return _matched_create(message, self._conn.execute(_MATCH_CREATE_SQL, _match_params(message)).fetchone())

    def delete_message(self, bubble_id: str) -> bool:
        return _exec_delete_message(self._conn, bubble_id)

    def next_sort_order(self, scene_id: str) -> int:
        return _exec_next_sort_order(self._conn, scene_id)

    def list_streaming_execution_bubbles(self) -> list[ChatBubbleMessage]:
        return _exec_list_streaming_execution_bubbles(self._conn)


@coordinated_sqlite_repository(
    lambda repository: Path(repository._data_dir_accessor()).expanduser() / "chat_bubbles.db",
    exclude=frozenset({'close', 'aclose', 'run_tx', 'find_patch_candidate', 'find_unchanged_create'}),
)
class SqliteChatBubbleRepository:
    """Chat Bubble SQLite 仓储。

    仓储直接读写本机 SQLite 数据库，负责把前端消息气泡展示状态持久化为
    scene_id + sort_order 可分页读取的数据。当注入 ``sqlite_engine`` 时接入
    ``DatabaseTier.HOT``（单写线程 Group Commit + DualReadPool 异步读写）；未注入时
    保持进程内连接与 ``RLock`` 兼容，异步接口通过 ``BlockingPool.DB_TRACE_LOG`` 委派。
    """

    def __init__(
        self,
        data_dir_accessor: Callable[[], str],
        *,
        sqlite_engine: SqliteEngineService | None = None,
        db_id: str = "chat_bubbles",
    ) -> None:
        # 运行态数据目录访问器；支持 ConfigRegistry 热更新后切换数据目录。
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
            self._ensure_registered_for_current_path()

    def _resolve_db_path(self) -> Path:
        return (Path(self._data_dir_accessor()).expanduser() / "chat_bubbles.db").resolve()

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
                            schema_initializer=_init_chat_bubble_schema,
                        )
                    )
            else:
                handle = self._sqlite_engine.register_database(
                    DatabaseProfile(
                        db_id=self._db_id,
                        path=resolved_path,
                        tier=DatabaseTier.HOT,
                        foreign_keys=True,
                        schema_initializer=_init_chat_bubble_schema,
                    )
                )
            self._db_by_path[resolved_path] = handle
            return handle

    def _ensure_registered_for_current_path(self) -> tuple[Path, DatabaseHandle]:
        resolved_path = self._resolve_db_path()
        return resolved_path, self._register_handle(resolved_path)

    @staticmethod
    def _sql_ctx(operation: str) -> CallContext:
        return CallContext(caller_id="chat_bubbles", operation_name=operation)

    def _record_write_receipt(self, db_path: Path, receipt: WriteReceipt) -> None:
        with self._lock:
            self._initialized_paths.add(db_path)
            self._last_write_epoch_by_path[db_path] = max(self._last_write_epoch_by_path.get(db_path, 0), receipt.write_epoch)

    def _min_epoch(self, db_path: Path) -> int | None:
        with self._lock:
            return self._last_write_epoch_by_path.get(db_path) or None

    async def _ensure_initialized(self, db_path: Path, handle: DatabaseHandle) -> None:
        with self._lock:
            if db_path in self._initialized_paths:
                return
        await handle.ensure_initialized()
        with self._lock:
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

    def _open_short_lived_writer_conn(self, db_path: Path) -> sqlite3.Connection:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(db_path), timeout=30)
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
                _init_chat_bubble_schema(conn)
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

    def _run_sync_write(self, fn: Callable[[sqlite3.Connection], _T]) -> _T:
        if self._sqlite_engine is None:
            with self._lock:
                conn = self._connection()
                result = fn(conn)
                conn.commit()
                return result
        db_path = self._resolve_db_path()
        with self._lock:
            conn = self._open_short_lived_writer_conn(db_path)
            try:
                if db_path not in self._initialized_paths or not db_path.exists():
                    _init_chat_bubble_schema(conn)
                result = fn(conn)
                conn.commit()
                self._initialized_paths.add(db_path)
                return result
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    # ── Sync Repository API ─────────────────────────────────────────────────

    def save_message(self, message: ChatBubbleMessage) -> ChatBubbleMessage:
        """保存一条前端消息气泡，已存在时覆盖展示状态。"""
        return self._run_sync_write(lambda conn: _exec_save_message(conn, message))

    def get_message(self, bubble_id: str) -> ChatBubbleMessage | None:
        """按 bubble_id 查询前端消息气泡。"""
        return self._run_sync_read(lambda conn: _exec_get_message(conn, bubble_id))

    def list_scene_messages(
        self,
        scene_id: str,
        *,
        limit: int = 100,
        before_sort_order: int | None = None,
        agent_instance_id: str | None = None,
    ) -> list[ChatBubbleMessage]:
        """读取 Scene 最新一段消息气泡，并按 sort_order 升序返回。"""
        return self._run_sync_read(
            lambda conn: _exec_list_scene_messages(
                conn,
                scene_id,
                limit=limit,
                before_sort_order=before_sort_order,
                agent_instance_id=agent_instance_id,
            )
        )

    def delete_message(self, bubble_id: str) -> bool:
        """删除一条前端消息气泡。"""
        return self._run_sync_write(lambda conn: _exec_delete_message(conn, bubble_id))

    def next_sort_order(self, scene_id: str) -> int:
        """为 Scene 分配下一条消息气泡排序号。"""
        return self._run_sync_read(lambda conn: _exec_next_sort_order(conn, scene_id))

    def find_latest_timeline_anchor(
        self,
        scene_id: str,
        agent_instance_id: str,
    ) -> ChatBubbleMessage | None:
        """同步查询最近一条时间线锚点气泡（execution_process 或 task_boundary）。"""
        return self._run_sync_read(
            lambda conn: _exec_find_latest_timeline_anchor(conn, scene_id, agent_instance_id)
        )

    def list_streaming_execution_bubbles(self) -> list[ChatBubbleMessage]:
        """同步查询所有仍处于 streaming 状态的 execution_process 气泡。"""
        return self._run_sync_read(_exec_list_streaming_execution_bubbles)

    def _preflight_row(self, sql: str, params: tuple, operation: str):
        if self._sqlite_engine is not None:
            if self._sqlite_engine.has_running_loop:
                try:
                    asyncio.get_running_loop()
                except RuntimeError:
                    return self._sqlite_engine.run_on_loop_sync(lambda: self._apreflight_row(sql, params, operation))
            return None  # no worker-to-loop bridge: recheck in the writer
        with sqlite_operation_lease(self._resolve_db_path()):
            return self._run_sync_read(lambda conn: conn.execute(sql, params).fetchone())

    async def _apreflight_row(self, sql: str, params: tuple, operation: str):
        if self._sqlite_engine is None:
            return await monitored_to_thread(self._preflight_row, sql, params, operation,
                                             operation=operation, caller='chat_bubbles', pool=BlockingPool.DB_TRACE_LOG)
        path, db = self._ensure_registered_for_current_path()
        await self._ensure_initialized(path, db)
        result = await db.query_one(sql, params, lane=ReadLane.FAST, min_write_epoch=self._min_epoch(path),
                                    ctx=self._sql_ctx(operation))
        return result.rows[0] if result.rows else None

    def find_unchanged_create(self, message: ChatBubbleMessage) -> ChatBubbleMessage | None:
        row = self._preflight_row(_MATCH_CREATE_SQL, _match_params(message), 'chat_bubble.match_create')
        return _matched_create(message, row)

    def find_patch_candidate(self, *, bubble_id: str, scene_id: str, **changes) -> ChatBubbleMessage | None:
        row = self._preflight_row(*_patch_probe_sql(bubble_id, scene_id, changes), 'chat_bubble.match_patch')
        return _row_to_message(row) if row else None

    async def afind_patch_candidate(self, *, bubble_id: str, scene_id: str, **changes) -> ChatBubbleMessage | None:
        row = await self._apreflight_row(*_patch_probe_sql(bubble_id, scene_id, changes), 'chat_bubble.match_patch')
        return _row_to_message(row) if row else None

    def run_tx(self, operation: str, fn: Callable[[ChatBubbleTx], _T]) -> _T:
        def write(conn: sqlite3.Connection) -> _T:
            conn.execute('BEGIN IMMEDIATE')
            try:
                return fn(_SqliteConnectionChatBubbleTx(conn))
            except BaseException:
                conn.rollback()
                raise
        if self._sqlite_engine is not None:
            path, handle = self._ensure_registered_for_current_path()
            result, receipt = handle.write_transaction_sync(
                lambda conn: fn(_SqliteConnectionChatBubbleTx(conn)), ctx=self._sql_ctx(operation),
            )
            self._record_write_receipt(path, receipt)
            return result
        with sqlite_operation_lease(self._resolve_db_path()):
            return self._run_sync_write(write)

    async def afind_unchanged_create(self, message: ChatBubbleMessage) -> ChatBubbleMessage | None:
        row = await self._apreflight_row(_MATCH_CREATE_SQL, _match_params(message), 'chat_bubble.match_create')
        return _matched_create(message, row)

    # ── Async Repository API (sqlite_engine HOT or DB_TRACE_LOG fallback) ───

    async def arun_tx(self, operation: str, fn: Callable[[ChatBubbleTx], _T]) -> _T:
        if self._sqlite_engine is not None:
            db_path, handle = self._ensure_registered_for_current_path()
            result, receipt = await handle.write_transaction(
                lambda conn: fn(_SqliteConnectionChatBubbleTx(conn)),
                ctx=self._sql_ctx(operation),
            )
            self._record_write_receipt(db_path, receipt)
            return result

        return await monitored_to_thread(
            self.run_tx, operation, fn,
            operation=f"chat_bubble_repo.{operation}",
            caller="SqliteChatBubbleRepository.arun_tx",
            pool=BlockingPool.DB_TRACE_LOG,
        )

    async def asave_message(self, message: ChatBubbleMessage) -> ChatBubbleMessage:
        if self._sqlite_engine is not None:
            db_path, handle = self._ensure_registered_for_current_path()
            saved, receipt = await handle.write_transaction(
                lambda conn: _exec_save_message(conn, message),
                ctx=self._sql_ctx("chat_bubble.save_message"),
            )
            self._record_write_receipt(db_path, receipt)
            return saved
        return await monitored_to_thread(
            self.save_message,
            message,
            operation="chat_bubble_repo.save_message",
            caller="SqliteChatBubbleRepository.asave_message",
            pool=BlockingPool.DB_TRACE_LOG,
            diagnostic_context={"scene_id": message.scene_id, "bubble_id": message.bubble_id},
        )

    async def aget_message(self, bubble_id: str) -> ChatBubbleMessage | None:
        if self._sqlite_engine is not None:
            db_path, handle = self._ensure_registered_for_current_path()
            await self._ensure_initialized(db_path, handle)
            res = await handle.query_one(
                _GET_MESSAGE_SQL,
                (bubble_id,),
                lane=ReadLane.FAST,
                min_write_epoch=self._min_epoch(db_path),
                ctx=self._sql_ctx("chat_bubble.get_message"),
            )
            return _row_to_message(res.rows[0]) if res.rows else None
        return await monitored_to_thread(
            self.get_message,
            bubble_id,
            operation="chat_bubble_repo.get_message",
            caller="SqliteChatBubbleRepository.aget_message",
            pool=BlockingPool.DB_TRACE_LOG,
            diagnostic_context={"bubble_id": bubble_id},
        )

    async def achange_cursor(self, scene_id: str) -> tuple[str, int]:
        row = await self._apreflight_row(
            'SELECT storage_id,COALESCE((SELECT position FROM chat_change_clock WHERE scene_id=?),0) '
            'FROM chat_storage WHERE singleton=1', (scene_id,), 'chat_bubble.change_cursor',
        )
        return row[0], int(row[1])

    async def achange_page(self, scene_id: str, after: int, limit: int):
        # A single snapshot covers both the clock and the current row for each key.
        # A newer change to a not-yet-read key moves it forward; it cannot be lost.
        columns = ','.join('m.' + name.strip() for name in _SELECT_COLUMNS.split(','))
        sql = f'''SELECT clock.tip,c.position,c.bubble_id,c.owner,c.deleted,{columns},clock.storage_id
                  FROM (SELECT storage_id,COALESCE((SELECT position FROM chat_change_clock WHERE scene_id=?1),0) tip
                        FROM chat_storage WHERE singleton=1) clock
                  LEFT JOIN chat_changes c ON c.scene_id=?1 AND c.position>?2
                  LEFT JOIN chat_bubble_messages m ON m.bubble_id=c.bubble_id AND m.scene_id=?1
                  ORDER BY c.position LIMIT ?3'''
        args = (scene_id, after, limit + 1)
        if self._sqlite_engine is not None:
            path, db = self._ensure_registered_for_current_path()
            await self._ensure_initialized(path, db)
            result = await db.query_all(sql, args, lane=ReadLane.FAST, min_write_epoch=self._min_epoch(path),
                                        ctx=self._sql_ctx('chat_bubble.changes'))
            rows = result.rows
        else:
            def read():
                with sqlite_operation_lease(self._resolve_db_path()):
                    return self._run_sync_read(lambda conn: conn.execute(sql, args).fetchall())
            rows = await monitored_to_thread(read, caller='chat_bubbles', operation='changes',
                                             pool=BlockingPool.DB_TRACE_LOG)
        tip = int(rows[0][0])
        more = len(rows) > limit
        page = rows[:limit]
        cursor = int(page[-1][1]) if more else tip
        messages, deleted = [], []
        for row in page:
            if row[1] is None:
                continue
            if row[4]:
                deleted.append({'bubble_id': row[2], 'agent_instance_id': row[3]})
            elif row[5] is not None:
                messages.append(_row_to_message(row[5:-1]))
            else:
                raise RuntimeError('Inconsistent chat change index')
        return rows[0][-1], cursor, more, messages, deleted

    async def alast_visible_message(
        self, scene_id: str, instance_id: str, task_id: str, conversation_id: str | None,
        task_created_at: str, is_root: bool,
    ) -> ChatBubbleMessage | None:
        """仅在冷启动升级旧实例时查询，不能先筛 pending 再找最新。"""
        sql = f'''
            SELECT {_SELECT_COLUMNS} FROM chat_bubble_messages
            WHERE scene_id = ? AND agent_instance_id IS ?
              AND (task_id = ? OR (task_id IS NULL AND julianday(created_at) >= julianday(?)))
              AND (conversation_id IS NULL OR conversation_id = ?)
              AND (agent_instance_id IS NOT NULL
                   OR (conversation_id IS NOT NULL AND conversation_id = ?)
                   OR json_extract(metadata_json, '$.agent_instance_id') = ?
                   OR (task_id = ? AND json_extract(metadata_json, '$.is_root') = 1))
              AND status IN ('accepted','completed')
              AND role IN ('agent','assistant','user','local_agent','remote_agent')
              AND COALESCE(json_extract(metadata_json, '$.queued_for_later'), 0) NOT IN (1, 'true')
              AND COALESCE(json_extract(metadata_json, '$.kind'), '') NOT IN ('timeline','execution_timeline')
              AND COALESCE(json_extract(metadata_json, '$.type'), '') NOT IN ('timeline','execution_timeline')
              AND json_type(metadata_json, '$.timeline') IS NULL
            ORDER BY sort_order DESC, created_at DESC, bubble_id DESC LIMIT 1
        '''
        latest = None
        for scope in ((instance_id, None) if is_root else (instance_id,)):
            params = (scene_id, scope, task_id, task_created_at, conversation_id, conversation_id, instance_id, task_id)
            row = await self._apreflight_row(sql, params, 'chat_bubble.legacy_latest_visible')
            if row is not None:
                item = _row_to_message(row)
                if latest is None or (item.sort_order, item.created_at) > (latest.sort_order, latest.created_at):
                    latest = item
        return latest

    async def alist_scene_messages(
        self,
        scene_id: str,
        *,
        limit: int = 100,
        before_sort_order: int | None = None,
        agent_instance_id: str | None = None,
    ) -> list[ChatBubbleMessage]:
        if self._sqlite_engine is not None:
            db_path, handle = self._ensure_registered_for_current_path()
            await self._ensure_initialized(db_path, handle)
            sql, params = _list_scene_query(
                scene_id,
                limit=limit,
                before_sort_order=before_sort_order,
                agent_instance_id=agent_instance_id,
            )
            res = await handle.query_all(
                sql,
                params,
                lane=ReadLane.FAST,
                min_write_epoch=self._min_epoch(db_path),
                ctx=self._sql_ctx("chat_bubble.list_scene_messages"),
            )
            return [_row_to_message(row) for row in res.rows]
        return await monitored_to_thread(
            self.list_scene_messages,
            scene_id,
            limit=limit,
            before_sort_order=before_sort_order,
            agent_instance_id=agent_instance_id,
            operation="chat_bubble_repo.list_scene_messages",
            caller="SqliteChatBubbleRepository.alist_scene_messages",
            pool=BlockingPool.DB_TRACE_LOG,
            diagnostic_context={"scene_id": scene_id},
        )

    async def adelete_message(self, bubble_id: str) -> bool:
        if self._sqlite_engine is not None:
            db_path, handle = self._ensure_registered_for_current_path()
            deleted, receipt = await handle.write_transaction(
                lambda conn: _exec_delete_message(conn, bubble_id),
                ctx=self._sql_ctx("chat_bubble.delete_message"),
            )
            self._record_write_receipt(db_path, receipt)
            return deleted
        return await monitored_to_thread(
            self.delete_message,
            bubble_id,
            operation="chat_bubble_repo.delete_message",
            caller="SqliteChatBubbleRepository.adelete_message",
            pool=BlockingPool.DB_TRACE_LOG,
            diagnostic_context={"bubble_id": bubble_id},
        )

    async def anext_sort_order(self, scene_id: str) -> int:
        if self._sqlite_engine is not None:
            db_path, handle = self._ensure_registered_for_current_path()
            await self._ensure_initialized(db_path, handle)
            res = await handle.query_one(
                _NEXT_SORT_ORDER_SQL,
                (scene_id,),
                lane=ReadLane.FAST,
                min_write_epoch=self._min_epoch(db_path),
                ctx=self._sql_ctx("chat_bubble.next_sort_order"),
            )
            return int(res.rows[0][0]) if res.rows else 1
        return await monitored_to_thread(
            self.next_sort_order,
            scene_id,
            operation="chat_bubble_repo.next_sort_order",
            caller="SqliteChatBubbleRepository.anext_sort_order",
            pool=BlockingPool.DB_TRACE_LOG,
            diagnostic_context={"scene_id": scene_id},
        )

    async def afind_latest_timeline_anchor(
        self,
        scene_id: str,
        agent_instance_id: str,
    ) -> ChatBubbleMessage | None:
        """异步查询最近一条时间线锚点气泡（execution_process 或 task_boundary）。"""
        if self._sqlite_engine is not None:
            db_path, handle = self._ensure_registered_for_current_path()
            await self._ensure_initialized(db_path, handle)
            res = await handle.query_all(
                _TIMELINE_ANCHOR_SQL,
                (scene_id, agent_instance_id),
                lane=ReadLane.FAST,
                min_write_epoch=self._min_epoch(db_path),
                ctx=self._sql_ctx("chat_bubble.find_latest_timeline_anchor"),
            )
            return _first_timeline_anchor(res.rows)
        return await monitored_to_thread(
            self.find_latest_timeline_anchor,
            scene_id,
            agent_instance_id,
            operation="chat_bubble_repo.find_latest_timeline_anchor",
            caller="SqliteChatBubbleRepository.afind_latest_timeline_anchor",
            pool=BlockingPool.DB_TRACE_LOG,
            diagnostic_context={"scene_id": scene_id, "agent_instance_id": agent_instance_id},
        )

    def _connection(self) -> sqlite3.Connection:
        """获取当前配置目录对应的 legacy 长连接，配置路径变化时自动重建连接。"""
        data_dir = Path(self._data_dir_accessor()).expanduser()
        data_dir.mkdir(parents=True, exist_ok=True)
        db_path = data_dir / "chat_bubbles.db"
        if self._conn is not None and self._db_path == db_path:
            return self._conn
        if self._conn is not None:
            self._conn.close()
        self._conn = sqlite3.connect(str(db_path), timeout=30, check_same_thread=False)
        configure_sqlite_connection(self._conn)
        self._conn.execute("PRAGMA foreign_keys=ON")
        _init_chat_bubble_schema(self._conn)
        self._conn.commit()
        self._db_path = db_path
        return self._conn


def _ensure_schema_columns(conn: sqlite3.Connection) -> None:
    """幂等补齐历史 chat_bubble_messages 表缺失的后端权威交互状态列。"""
    columns = {str(row[1]) for row in conn.execute("PRAGMA table_info(chat_bubble_messages)").fetchall()}
    if "interaction_state" not in columns:
        conn.execute(
            "ALTER TABLE chat_bubble_messages "
            "ADD COLUMN interaction_state TEXT NOT NULL "
            f"DEFAULT '{CHAT_BUBBLE_INTERACTION_STATE_NONE}'"
        )


def _message_to_row(message: ChatBubbleMessage) -> tuple[Any, ...]:
    """把消息气泡领域对象转换为 SQLite 行参数。"""
    return (
        message.bubble_id,
        message.scene_id,
        message.agent_instance_id,
        message.task_id,
        message.conversation_id,
        message.role,
        message.status,
        message.text,
        message.text_format,
        message.channel,
        message.client_message_id,
        message.backend_message_id,
        message.pending_message_id,
        json.dumps([option.to_json() for option in message.interaction_options], ensure_ascii=False),
        message.interaction_state,
        message.selected_option_id,
        message.sort_order,
        _datetime_to_text(message.created_at),
        _datetime_to_text(message.updated_at),
        json.dumps(message.metadata, ensure_ascii=False),
    )


def _row_to_message(row: tuple[Any, ...]) -> ChatBubbleMessage:
    """把 SQLite 行还原为消息气泡领域对象。"""
    return ChatBubbleMessage(
        bubble_id=row[0],
        scene_id=row[1],
        agent_instance_id=row[2],
        task_id=row[3],
        conversation_id=row[4],
        role=row[5],
        status=row[6],
        text=row[7],
        text_format=row[8],
        channel=row[9],
        client_message_id=row[10],
        backend_message_id=row[11],
        pending_message_id=row[12],
        interaction_options=tuple(
            ChatBubbleInteractionOption.from_json(option)
            for option in json.loads(row[13] or "[]")
        ),
        interaction_state=row[14],
        selected_option_id=row[15],
        sort_order=int(row[16]),
        created_at=_text_to_datetime(row[17]),
        updated_at=_text_to_datetime(row[18]),
        metadata=json.loads(row[19] or "{}"),
    )


def _datetime_to_text(value: datetime) -> str:
    """将 datetime 转为 ISO 文本。"""
    return value.isoformat()


def _text_to_datetime(value: str) -> datetime:
    """将 ISO 文本还原为 datetime。"""
    return datetime.fromisoformat(value)
