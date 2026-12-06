from __future__ import annotations

import atexit
import json
import logging
import re
import sqlite3
import threading
import time
import uuid
import weakref
from collections import OrderedDict
from datetime import datetime
from pathlib import Path
from threading import RLock
from typing import TYPE_CHECKING, Any, Callable

from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.infrastructure.sqlite_maintenance import (
    coordinated_sqlite_repository,
    configure_sqlite_connection,
    sqlite_operation_lease,
)
from agent_runtime.sqlite_engine import (
    CallContext,
    DatabaseHandle,
    DatabaseProfile,
    DatabaseTier,
    ReadLane,
)
from agent_runtime.terminal.terminal import (
    TERMINAL_STATUS_BUSY,
    TERMINAL_STATUS_DELETED,
    TERMINAL_STATUS_ERROR,
    TERMINAL_STATUS_IDLE,
    TerminalInstance,
    utc_now,
)
from agent_runtime.terminal.terminal_command import (
    TERMINAL_COMMAND_STATUS_ACCEPTED,
    TERMINAL_COMMAND_STATUS_CANCELLED,
    TERMINAL_COMMAND_STATUS_FAILED,
    TERMINAL_COMMAND_STATUS_RUNNING,
    TerminalCommand,
)
from agent_runtime.terminal.terminal_errors import TerminalOutputPersistenceError
from agent_runtime.terminal.terminal_output import TerminalOutputChunk

if TYPE_CHECKING:
    from agent_runtime.sqlite_engine import SqliteEngineService

logger = logging.getLogger(__name__)

_TERMINAL_OUTPUT_LINE_RETENTION_LIMIT = 500
_LINE_BREAK_PATTERN = re.compile(r"\r\n|\r|\n")
_LEGACY_TERMINAL_STATUS_CLOSED = "closed"
_LEGACY_TERMINAL_STATUS_WAITING_INPUT = "waiting_input"

# 输出 chunk 微批参数：后台写线程按时间窗口或条数阈值合并为单事务 executemany + 1 次 commit。
_CHUNK_FLUSH_INTERVAL_SECONDS = 0.1
_CHUNK_FLUSH_BATCH_SIZE = 64
# 待写缓冲上限：超过后入队线程同步溢写，防止写线程卡死时内存无界增长。
_CHUNK_PENDING_MAX = 8192
# 裁剪间隔：每终端累计落库 N 个 chunk 执行一次行数裁剪；命令完成边界总是裁剪。
_CHUNK_PRUNE_INTERVAL = 512
_WRITER_JOIN_TIMEOUT_SECONDS = 5.0

_SCHEMA_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS terminals (
        terminal_id        TEXT PRIMARY KEY,
        owner_type         TEXT NOT NULL,
        owner_id           TEXT NOT NULL,
        cwd                TEXT,
        shell              TEXT NOT NULL,
        status             TEXT NOT NULL,
        current_command_id TEXT,
        created_at         TEXT NOT NULL,
        updated_at         TEXT NOT NULL,
        last_active_at     TEXT NOT NULL,
        metadata_json      TEXT NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_terminals_owner ON terminals(owner_type, owner_id, status, last_active_at)",
    """
    CREATE TABLE IF NOT EXISTS terminal_commands (
        command_id        TEXT PRIMARY KEY,
        terminal_id       TEXT NOT NULL,
        command_line      TEXT NOT NULL,
        requested_cwd     TEXT,
        actual_cwd        TEXT NOT NULL,
        shell             TEXT NOT NULL,
        status            TEXT NOT NULL,
        tool_call_id      TEXT,
        agent_instance_id TEXT,
        trace_id          TEXT,
        started_at        TEXT,
        completed_at      TEXT,
        exit_code         INTEGER,
        duration_ms       INTEGER,
        stdout_bytes      INTEGER NOT NULL,
        stderr_bytes      INTEGER NOT NULL,
        error_message     TEXT,
        created_at        TEXT NOT NULL,
        updated_at        TEXT NOT NULL,
        FOREIGN KEY(terminal_id) REFERENCES terminals(terminal_id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_terminal_commands_terminal ON terminal_commands(terminal_id, created_at)",
    "CREATE INDEX IF NOT EXISTS idx_terminal_commands_status ON terminal_commands(status)",
    """
    CREATE TABLE IF NOT EXISTS terminal_output_chunks (
        terminal_id  TEXT NOT NULL,
        command_id   TEXT NOT NULL,
        chunk_index  INTEGER NOT NULL,
        byte_offset  INTEGER NOT NULL,
        stream       TEXT NOT NULL,
        chunk        TEXT NOT NULL,
        encoding     TEXT NOT NULL,
        created_at   TEXT NOT NULL,
        PRIMARY KEY(terminal_id, command_id, chunk_index),
        FOREIGN KEY(terminal_id) REFERENCES terminals(terminal_id) ON DELETE CASCADE,
        FOREIGN KEY(command_id) REFERENCES terminal_commands(command_id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_terminal_output_terminal ON terminal_output_chunks(terminal_id, chunk_index)",
    "CREATE INDEX IF NOT EXISTS idx_terminal_output_time ON terminal_output_chunks(terminal_id, created_at)",
    "CREATE INDEX IF NOT EXISTS idx_terminal_output_command ON terminal_output_chunks(command_id, chunk_index)",
)

_SCHEMA = ";\n".join(stmt.strip() for stmt in _SCHEMA_STATEMENTS) + ";"

_SELECT_TERMINAL_COLUMNS = (
    "terminal_id, owner_type, owner_id, cwd, shell, status, "
    "current_command_id, created_at, updated_at, last_active_at, metadata_json"
)
_SELECT_COMMAND_COLUMNS = (
    "command_id, terminal_id, command_line, requested_cwd, actual_cwd, shell, status, "
    "tool_call_id, agent_instance_id, trace_id, started_at, completed_at, exit_code, "
    "duration_ms, stdout_bytes, stderr_bytes, error_message, created_at, updated_at"
)
_SELECT_CHUNK_COLUMNS = (
    "terminal_id, command_id, chunk_index, byte_offset, stream, chunk, encoding, created_at"
)

_UPSERT_TERMINAL_SQL = """
INSERT INTO terminals (
    terminal_id, owner_type, owner_id, cwd, shell, status,
    current_command_id, created_at, updated_at, last_active_at, metadata_json
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(terminal_id) DO UPDATE SET
    owner_type = excluded.owner_type,
    owner_id = excluded.owner_id,
    cwd = excluded.cwd,
    shell = excluded.shell,
    status = excluded.status,
    current_command_id = excluded.current_command_id,
    created_at = excluded.created_at,
    updated_at = excluded.updated_at,
    last_active_at = excluded.last_active_at,
    metadata_json = excluded.metadata_json
"""

_UPSERT_COMMAND_SQL = """
INSERT INTO terminal_commands (
    command_id, terminal_id, command_line, requested_cwd, actual_cwd, shell, status,
    tool_call_id, agent_instance_id, trace_id, started_at, completed_at, exit_code,
    duration_ms, stdout_bytes, stderr_bytes, error_message, created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(command_id) DO UPDATE SET
    terminal_id = excluded.terminal_id,
    command_line = excluded.command_line,
    requested_cwd = excluded.requested_cwd,
    actual_cwd = excluded.actual_cwd,
    shell = excluded.shell,
    status = excluded.status,
    tool_call_id = excluded.tool_call_id,
    agent_instance_id = excluded.agent_instance_id,
    trace_id = excluded.trace_id,
    started_at = excluded.started_at,
    completed_at = excluded.completed_at,
    exit_code = excluded.exit_code,
    duration_ms = excluded.duration_ms,
    stdout_bytes = excluded.stdout_bytes,
    stderr_bytes = excluded.stderr_bytes,
    error_message = excluded.error_message,
    created_at = excluded.created_at,
    updated_at = excluded.updated_at
"""

# INSERT OR IGNORE：后台写线程与读路径触发的同步 flush 并发落库同一批次时幂等，无重复行。
_INSERT_CHUNK_SQL = """
INSERT OR IGNORE INTO terminal_output_chunks (
    terminal_id, command_id, chunk_index, byte_offset, stream, chunk, encoding, created_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
"""

_INSERT_CHUNK_STRICT_SQL = """
INSERT INTO terminal_output_chunks (
    terminal_id, command_id, chunk_index, byte_offset, stream, chunk, encoding, created_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
"""

_NEXT_CHUNK_INDEX_SQL = """
SELECT COALESCE(MAX(chunk_index), -1) + 1
FROM terminal_output_chunks
WHERE terminal_id = ? AND command_id = ?
"""


def _init_terminal_schema(conn: sqlite3.Connection) -> None:
    """Create terminal tables and indexes inside HotDatabaseWriter initialization tx."""
    for stmt in _SCHEMA_STATEMENTS:
        conn.execute(stmt)


def _exec_reset_runtime_state(conn: sqlite3.Connection, now: str | None) -> int:
    terminal_result = conn.execute(
        """
        UPDATE terminals
        SET status = ?, current_command_id = NULL, updated_at = ?
        WHERE status IN (?, ?, ?, ?) OR (status = ? AND current_command_id IS NOT NULL)
        """,
        (
            TERMINAL_STATUS_IDLE,
            now,
            TERMINAL_STATUS_BUSY,
            _LEGACY_TERMINAL_STATUS_WAITING_INPUT,
            TERMINAL_STATUS_ERROR,
            _LEGACY_TERMINAL_STATUS_CLOSED,
            TERMINAL_STATUS_IDLE,
        ),
    )
    command_result = conn.execute(
        """
        UPDATE terminal_commands
        SET status = ?, completed_at = COALESCE(completed_at, ?), updated_at = ?, error_message = COALESCE(error_message, ?)
        WHERE status IN (?, ?)
        """,
        (
            TERMINAL_COMMAND_STATUS_FAILED,
            now,
            now,
            "AgentRuntime restarted; terminal runtime state was reset.",
            TERMINAL_COMMAND_STATUS_ACCEPTED,
            TERMINAL_COMMAND_STATUS_RUNNING,
        ),
    )
    return int(terminal_result.rowcount or 0) + int(command_result.rowcount or 0)


def _exec_save_terminal(conn: sqlite3.Connection, row: tuple[Any, ...]) -> None:
    conn.execute(_UPSERT_TERMINAL_SQL, row)


def _exec_delete_terminal_data(conn: sqlite3.Connection, terminal_id: str) -> int:
    chunk_result = conn.execute(
        "DELETE FROM terminal_output_chunks WHERE terminal_id = ?",
        (terminal_id,),
    )
    command_result = conn.execute(
        "DELETE FROM terminal_commands WHERE terminal_id = ?",
        (terminal_id,),
    )
    return int(chunk_result.rowcount or 0) + int(command_result.rowcount or 0)


def _exec_save_command(conn: sqlite3.Connection, row: tuple[Any, ...]) -> None:
    conn.execute(_UPSERT_COMMAND_SQL, row)


def _finish_unwritten(conn: sqlite3.Connection, completed: TerminalCommand) -> bool:
    if (completed.status not in (TERMINAL_COMMAND_STATUS_CANCELLED, TERMINAL_COMMAND_STATUS_FAILED)
            or completed.completed_at is None or completed.exit_code is not None):
        raise ValueError("An unwritten command must be cancelled or failed without a shell exit code.")
    tid, cid = completed.terminal_id, completed.command_id
    updated = _datetime_to_text(completed.updated_at)
    changed = conn.execute(
        "UPDATE terminal_commands SET status=?, completed_at=?, updated_at=?, duration_ms=?, "
        "error_message=?, exit_code=NULL WHERE command_id=? AND terminal_id=? AND status=? "
        "AND EXISTS (SELECT 1 FROM terminals WHERE terminal_id=? AND status<>?)",
        (completed.status, _datetime_to_text(completed.completed_at), updated, completed.duration_ms,
         completed.error_message, cid, tid, TERMINAL_COMMAND_STATUS_RUNNING, tid, TERMINAL_STATUS_DELETED),
    ).rowcount
    if not changed:
        return False
    conn.execute(
        "UPDATE terminals SET status=?, current_command_id=NULL, updated_at=?, last_active_at=? "
        "WHERE terminal_id=? AND status=? AND current_command_id=?",
        (TERMINAL_STATUS_IDLE, updated, updated, tid, TERMINAL_STATUS_BUSY, cid),
    )
    return True


def _exec_append_output_chunk(conn: sqlite3.Connection, row: tuple[Any, ...], terminal_id: str) -> None:
    conn.execute(_INSERT_CHUNK_STRICT_SQL, row)
    _prune_terminal_output_lines(conn, terminal_id, _TERMINAL_OUTPUT_LINE_RETENTION_LIMIT)


def _build_list_output_chunks_query(
    terminal_id: str,
    *,
    command_id: str | None = None,
    after_chunk_index: int | None = None,
    offset: int = 0,
    limit: int = 500,
) -> tuple[str, tuple[Any, ...]]:
    clauses = ["terminal_id = ?"]
    params: list[Any] = [terminal_id]
    if command_id is not None:
        clauses.append("command_id = ?")
        params.append(command_id)
    if after_chunk_index is not None:
        clauses.append("chunk_index > ?")
        params.append(after_chunk_index)
    params.extend([max(1, min(limit, 5000)), max(offset, 0)])
    order_by = "chunk_index ASC" if command_id is not None else "created_at ASC, rowid ASC"
    sql = f"""
    SELECT {_SELECT_CHUNK_COLUMNS}
    FROM terminal_output_chunks
    WHERE {' AND '.join(clauses)}
    ORDER BY {order_by}
    LIMIT ? OFFSET ?
    """
    return sql, tuple(params)


def _build_search_output_chunks_query(
    terminal_id: str,
    query: str,
    *,
    command_id: str | None = None,
    case_sensitive: bool = False,
    limit: int = 100,
) -> tuple[str, tuple[Any, ...]]:
    clauses = ["terminal_id = ?"]
    params: list[Any] = [terminal_id]
    if command_id is not None:
        clauses.append("command_id = ?")
        params.append(command_id)
    if case_sensitive:
        clauses.append("instr(chunk, ?) > 0")
        params.append(query)
    else:
        clauses.append("lower(chunk) LIKE ?")
        params.append(f"%{query.lower()}%")
    params.append(max(1, min(limit, 1000)))
    order_by = "chunk_index ASC" if command_id is not None else "created_at ASC, rowid ASC"
    sql = f"""
    SELECT {_SELECT_CHUNK_COLUMNS}
    FROM terminal_output_chunks
    WHERE {' AND '.join(clauses)}
    ORDER BY {order_by}
    LIMIT ?
    """
    return sql, tuple(params)


def _close_repository_at_exit(
    repository_ref: "weakref.ReferenceType[SqliteTerminalRepository]",
) -> None:
    repository = repository_ref()
    if repository is None:
        return
    try:
        repository.close()
    except Exception:  # noqa: BLE001 - atexit 兜底不得抛出
        pass


@coordinated_sqlite_repository(
    lambda repository: repository._resolve_db_path(),
    exclude=frozenset({
        "close",
        "aclose",
        "output_persistence_snapshot",
        "reset_runtime_state",
        "save_terminal",
        "delete_terminal_data",
        "save_command",
        "finish_unwritten_command",
        "append_output_chunk",
        "append_output_chunk_auto",
        "list_output_chunks",
        "search_output_chunks",
    }),
)
class SqliteTerminalRepository:
    """终端仓储：输出 chunk 走「pending 内存缓冲 + 微批事务合并写」。

    - 注入 ``sqlite_engine`` 时接入 ``DatabaseTier.HOT``（``HotDatabaseWriter`` 单写线程
      Group Commit + ``DualReadPool`` ``FAST``/``HEAVY`` 双泳道异步读取），``append_output_chunk_auto`` /
      ``aappend_output_chunk_auto`` 通过 ``enqueue_write_nowait`` 合批落库；
    - 未注入 ``sqlite_engine`` 时保持独立后台单写线程微批与 ``RLock`` 本地连接兼容；
    - ``list_output_chunks`` / ``search_output_chunks`` / ``save_command`` / ``delete_terminal_data`` /
      ``close``（及对应 ``a*`` 异步方法）在读取或完成边界触发对应终端 flush，保证读己之写；
    - 行数裁剪保持「每 ``_CHUNK_PRUNE_INTERVAL`` 个落库 chunk + 命令完成边界」。
    """

    def __init__(
        self,
        data_dir_accessor: Callable[[], str],
        *,
        sqlite_engine: SqliteEngineService | None = None,
        db_id: str = "terminal",
    ) -> None:
        self._data_dir_accessor = data_dir_accessor
        self._sqlite_engine = sqlite_engine
        self._db_id = db_id
        self._conn: sqlite3.Connection | None = None
        self._db_path: Path | None = None
        self._path_cache: tuple[str, Path] | None = None
        # _lock 统一保护内存结构（pending/索引计数/写状态）与 standalone 连接 SQL 执行。
        self._lock = RLock()
        self._pending: OrderedDict[int, TerminalOutputChunk] = OrderedDict()
        self._pending_terminals: dict[str, int] = {}
        self._pending_terminal_bytes: dict[str, int] = {}
        self._pending_bytes = 0
        self._pending_seq_counter = 0
        self._next_index: dict[tuple[str, str], int] = {}
        self._chunks_since_prune: dict[str, int] = {}
        self._dirty_terminals: set[str] = set()
        self._writer_thread: threading.Thread | None = None
        self._writer_wake = threading.Event()
        self._writer_failures = 0
        self._last_output_error: str | None = None
        self._last_output_error_at: str | None = None
        self._last_writer_error_log_at = 0.0
        self._closed = False
        self._db_by_path: dict[Path, DatabaseHandle] = {}
        self._initialized_paths: set[Path] = set()
        self._last_committed_epoch_by_path: dict[Path, int] = {}
        self._inflight_engine_seqs: set[int] = set()
        self._retry_timer: threading.Timer | None = None
        if sqlite_engine is not None:
            self._ensure_registered_for_current_path()
        # atexit 持弱引用：仓储可被正常回收，进程退出时仍兜底 flush。
        atexit.register(_close_repository_at_exit, weakref.ref(self))

    def _resolve_db_path(self) -> Path:
        with self._lock:
            raw = self._data_dir_accessor()
            if self._path_cache is None or self._path_cache[0] != raw:
                self._path_cache = (raw, (Path(raw).expanduser() / 'terminal.db').resolve())
            return self._path_cache[1]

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
                            schema_initializer=_init_terminal_schema,
                        )
                    )
            else:
                handle = self._sqlite_engine.register_database(
                    DatabaseProfile(
                        db_id=self._db_id,
                        path=resolved_path,
                        tier=DatabaseTier.HOT,
                        foreign_keys=True,
                        schema_initializer=_init_terminal_schema,
                    )
                )
            self._db_by_path[resolved_path] = handle
            return handle

    def _ensure_registered_for_current_path(self) -> DatabaseHandle:
        return self._register_handle(self._resolve_db_path())

    def _record_committed_epoch(self, db_path: Path, epoch: int) -> None:
        self._initialized_paths.add(db_path)
        prev = self._last_committed_epoch_by_path.get(db_path, 0)
        if epoch > prev:
            self._last_committed_epoch_by_path[db_path] = epoch

    def _read_epoch_for(self, db_path: Path) -> int | None:
        return self._last_committed_epoch_by_path.get(db_path)

    def _engine_readonly_query(
        self,
        db_path: Path,
        sql: str,
        params: tuple[Any, ...],
        *,
        fetch_one: bool = False,
    ) -> Any:
        if not db_path.exists():
            return None if fetch_one else []
        conn = sqlite3.connect(str(db_path), timeout=30)
        try:
            conn.execute("PRAGMA query_only=ON")
            cur = conn.execute(sql, params)
            return cur.fetchone() if fetch_one else cur.fetchall()
        except sqlite3.OperationalError as exc:
            if "no such table" in str(exc).lower():
                return None if fetch_one else []
            raise
        finally:
            conn.close()

    def _cancel_retry_timer_locked(self) -> None:
        timer = self._retry_timer
        if timer is not None:
            self._retry_timer = None
            try:
                timer.cancel()
            except Exception:
                pass

    def _schedule_engine_retry_timer(self) -> None:
        with self._lock:
            if self._closed or self._sqlite_engine is None or self._sqlite_engine.is_closed:
                return
            if self._retry_timer is not None or not self._pending:
                return
            timer = threading.Timer(0.2, self._retry_pending_engine)
            timer.daemon = True
            self._retry_timer = timer
            timer.start()

    def _retry_pending_engine(self) -> None:
        if self._sqlite_engine is None or self._sqlite_engine.is_closed:
            return
        with self._lock:
            self._retry_timer = None
            if self._closed:
                return
            handle = self._ensure_registered_for_current_path()
            candidates = [
                (seq, chunk)
                for seq, chunk in list(self._pending.items())[:_CHUNK_FLUSH_BATCH_SIZE]
                if seq not in self._inflight_engine_seqs
            ]
            if not candidates:
                if self._pending:
                    has_uninflight = any(seq not in self._inflight_engine_seqs for seq in self._pending)
                    if has_uninflight:
                        timer = threading.Timer(0.2, self._retry_pending_engine)
                        timer.daemon = True
                        self._retry_timer = timer
                        timer.start()
                return
            for seq, _ in candidates:
                self._inflight_engine_seqs.add(seq)
        # Re-submit under write_transaction_sync so FIFO barrier and retry failure tracking apply cleanly.
        self._write_chunks_engine_sync(handle, candidates, prune_terminals=False)
        with self._lock:
            if self._pending and not self._closed:
                has_uninflight = any(seq not in self._inflight_engine_seqs for seq in self._pending)
                if has_uninflight and self._retry_timer is None:
                    timer = threading.Timer(0.2, self._retry_pending_engine)
                    timer.daemon = True
                    self._retry_timer = timer
                    timer.start()

    def output_persistence_snapshot(self) -> dict[str, Any]:
        """返回 O(1) 无磁盘 IO 快照，供读取背压和既有健康诊断使用。"""
        writer_running = False
        if self._sqlite_engine is not None:
            if not self._sqlite_engine.is_closed:
                db_path = self._resolve_db_path()
                handle = self._db_by_path.get(db_path)
                if handle is not None:
                    writer_running = handle.writer_running
        with self._lock:
            if self._sqlite_engine is None:
                writer_running = self._writer_thread is not None and self._writer_thread.is_alive()
            return {
                "pending_count": len(self._pending),
                "pending_bytes": self._pending_bytes,
                "pending_terminal_count": len(self._pending_terminals),
                "pending_count_limit": _CHUNK_PENDING_MAX,
                "consecutive_failures": self._writer_failures,
                "last_error": self._last_output_error,
                "last_error_at": self._last_output_error_at,
                "writer_running": writer_running,
            }

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._cancel_retry_timer_locked()
            writer = self._writer_thread
            self._writer_wake.set()
        if self._sqlite_engine is not None:
            if not self._sqlite_engine.is_closed:
                handle = self._ensure_registered_for_current_path()
                try:
                    handle.flush_sync()
                except Exception:
                    logger.exception("终端关闭前 flush_sync 失败")
                self._drain_pending_batches_engine_sync(handle)
                with self._lock:
                    if self._pending:
                        pending_terminal = next(iter(self._pending.values())).terminal_id
                        raise TerminalOutputPersistenceError(
                            pending_terminal,
                            pending_count=len(self._pending),
                            pending_bytes=self._pending_bytes,
                        )
                    dirty_terminals = tuple(self._dirty_terminals)
                    self._dirty_terminals.clear()
                if dirty_terminals:
                    self._prune_terminals_engine_sync(handle, dirty_terminals)
            return
        if writer is not None and writer is not threading.current_thread():
            writer.join(timeout=_WRITER_JOIN_TIMEOUT_SECONDS)
        try:
            # 兜底：写线程可能因 join 超时仍有残留 chunk，同步排空后关连接。
            self._drain_pending_batches()
            with self._lock:
                if self._pending:
                    pending_terminal = next(iter(self._pending.values())).terminal_id
                    raise TerminalOutputPersistenceError(
                        pending_terminal,
                        pending_count=len(self._pending),
                        pending_bytes=self._pending_bytes,
                    )
            # 最终裁剪：写入过程中的周期裁剪只对已落库行数生效，排空完成后对齐保留上限。
            with self._lock:
                dirty_terminals = tuple(self._dirty_terminals)
                self._dirty_terminals.clear()
            for terminal_id in dirty_terminals:
                self._prune_terminal(terminal_id)
        finally:
            with self._lock:
                if self._conn is not None:
                    self._conn.close()
                    self._conn = None
                    self._db_path = None

    async def aclose(self) -> None:
        if self._sqlite_engine is None:
            await monitored_to_thread(
                self.close,
                operation="terminal.repo.aclose",
                caller="SqliteTerminalRepository.aclose",
                pool=BlockingPool.DB_TRACE_LOG,
                log=logger,
            )
            return
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._cancel_retry_timer_locked()
        if self._sqlite_engine.is_closed:
            return
        handle = self._ensure_registered_for_current_path()
        try:
            await handle.flush()
        except Exception:
            logger.exception("终端关闭前 async flush 失败")
        await self._adrain_pending_batches_engine(handle)
        with self._lock:
            if self._pending:
                pending_terminal = next(iter(self._pending.values())).terminal_id
                raise TerminalOutputPersistenceError(
                    pending_terminal,
                    pending_count=len(self._pending),
                    pending_bytes=self._pending_bytes,
                )
            dirty_terminals = tuple(self._dirty_terminals)
            self._dirty_terminals.clear()
        if dirty_terminals:
            await self._aprune_terminals_engine(handle, dirty_terminals)

    def _drain_pending_batches(self) -> None:
        while True:
            with self._lock:
                if not self._pending:
                    return
                failed = self._writer_failures > 0
            if failed:
                # 持续失败时停止本轮 close 排空，pending 仍保留，由 close 显式报错。
                return
            self._flush_pending_batch()

    def _drain_pending_batches_engine_sync(self, handle: DatabaseHandle) -> None:
        while True:
            with self._lock:
                if not self._pending:
                    return
                batch = list(self._pending.items())[:_CHUNK_FLUSH_BATCH_SIZE]
            if not batch:
                return
            if not self._write_chunks_engine_sync(handle, batch, prune_terminals=False):
                return

    async def _adrain_pending_batches_engine(self, handle: DatabaseHandle) -> None:
        while True:
            with self._lock:
                if not self._pending:
                    return
                batch = list(self._pending.items())[:_CHUNK_FLUSH_BATCH_SIZE]
            if not batch:
                return
            if not await self._awrite_chunks_engine(handle, batch, prune_terminals=False):
                return

    # ------------------------------------------------------------------
    # 输出 chunk 微批缓冲与落库
    # ------------------------------------------------------------------
    def append_output_chunk_auto(
        self,
        *,
        terminal_id: str,
        command_id: str,
        stream: str,
        text: str,
        byte_offset: int,
    ) -> int:
        """分配 chunk_index、构造并缓冲输出块，返回分配到的 chunk_index（0 磁盘 IO）。"""
        if self._sqlite_engine is not None:
            return self._append_output_chunk_auto_engine_sync(
                terminal_id=terminal_id,
                command_id=command_id,
                stream=stream,
                text=text,
                byte_offset=byte_offset,
            )
        with self._lock:
            chunk_index = self._allocate_chunk_index_locked(terminal_id, command_id)
        chunk = TerminalOutputChunk(
            terminal_id=terminal_id,
            command_id=command_id,
            chunk_index=chunk_index,
            byte_offset=byte_offset,
            stream=stream,
            chunk=text,
        )
        self._buffer_chunk(chunk)
        return chunk_index

    def _try_record_engine_chunk(
        self, key: tuple[str, str], db_next_known: int | None, *, stream: str, text: str, byte_offset: int,
    ) -> tuple[TerminalOutputChunk, int, bool] | None:
        """Reserve and buffer atomically; None asks the caller to query outside the lock."""
        terminal_id, command_id = key
        with self._lock:
            chunk_index = self._next_index.get(key)
            if chunk_index is None:
                if db_next_known is None:
                    return None
                pending_max = max(
                    (item.chunk_index for item in self._pending.values()
                     if item.terminal_id == terminal_id and item.command_id == command_id),
                    default=-1,
                )
                chunk_index = max(db_next_known, pending_max + 1)
            chunk = TerminalOutputChunk(
                terminal_id=terminal_id, command_id=command_id, chunk_index=chunk_index,
                byte_offset=byte_offset, stream=stream, chunk=text,
            )
            # Recording also advances _next_index[key] under this same lock.
            seq, overflow = self._record_pending_chunk_locked(chunk, mark_engine_inflight=True)
            return chunk, seq, overflow

    async def aappend_output_chunk_auto(
        self,
        *,
        terminal_id: str,
        command_id: str,
        stream: str,
        text: str,
        byte_offset: int,
    ) -> int:
        if self._sqlite_engine is None:
            return await monitored_to_thread(
                self.append_output_chunk_auto,
                terminal_id=terminal_id,
                command_id=command_id,
                stream=stream,
                text=text,
                byte_offset=byte_offset,
                operation="terminal.repo.append_output_chunk_auto",
                caller="SqliteTerminalRepository.aappend_output_chunk_auto",
                pool=BlockingPool.DB_TRACE_LOG,
                log=logger,
            )
        key = (terminal_id, command_id)
        handle = self._ensure_registered_for_current_path()
        db_path = handle.profile.resolved_path
        db_next_known: int | None = None
        while True:
            recorded = self._try_record_engine_chunk(
                key, db_next_known, stream=stream, text=text, byte_offset=byte_offset,
            )
            if recorded is not None:
                chunk, seq, overflow = recorded
                break
            if db_path not in self._initialized_paths and not db_path.exists():
                db_next_known = 0
            else:
                result = await handle.query_one(
                    _NEXT_CHUNK_INDEX_SQL,
                    (terminal_id, command_id),
                    lane=ReadLane.FAST,
                    min_write_epoch=self._read_epoch_for(db_path),
                    ctx=CallContext(caller_id="terminal", operation_name="terminal.next_chunk_index"),
                )
                db_next_known = int(result.rows[0][0]) if result.rows else 0
        ack = self._submit_chunk_to_engine(handle, seq, chunk)
        if ack is not None and ack.dropped:
            await self._aflush_pending_batch_engine(handle)
        elif overflow:
            await self._aflush_pending_batch_engine(handle)
        return chunk.chunk_index

    def _append_output_chunk_auto_engine_sync(
        self,
        *,
        terminal_id: str,
        command_id: str,
        stream: str,
        text: str,
        byte_offset: int,
    ) -> int:
        handle = self._ensure_registered_for_current_path()
        db_path = handle.profile.resolved_path
        key = (terminal_id, command_id)
        db_next_known: int | None = None
        while True:
            recorded = self._try_record_engine_chunk(
                key, db_next_known, stream=stream, text=text, byte_offset=byte_offset,
            )
            if recorded is not None:
                chunk, seq, overflow = recorded
                break
            row = self._engine_readonly_query(db_path, _NEXT_CHUNK_INDEX_SQL, key, fetch_one=True)
            db_next_known = int(row[0]) if row is not None else 0
        ack = self._submit_chunk_to_engine(handle, seq, chunk)
        if (ack is not None and ack.dropped) or overflow:
            self._flush_pending_batch_engine_sync(handle)
        return chunk.chunk_index

    def _record_pending_chunk_locked(
        self,
        chunk: TerminalOutputChunk,
        *,
        mark_engine_inflight: bool,
    ) -> tuple[int, bool]:
        self._pending_seq_counter += 1
        seq = self._pending_seq_counter
        self._pending[seq] = chunk
        self._pending_terminals[chunk.terminal_id] = self._pending_terminals.get(chunk.terminal_id, 0) + 1
        chunk_bytes = len(chunk.chunk.encode("utf-8", errors="replace"))
        self._pending_terminal_bytes[chunk.terminal_id] = (
            self._pending_terminal_bytes.get(chunk.terminal_id, 0) + chunk_bytes
        )
        self._pending_bytes += chunk_bytes
        self._next_index[(chunk.terminal_id, chunk.command_id)] = chunk.chunk_index + 1
        if mark_engine_inflight:
            self._inflight_engine_seqs.add(seq)
        return seq, len(self._pending) > _CHUNK_PENDING_MAX

    def _submit_chunk_to_engine(
        self,
        handle: DatabaseHandle,
        seq: int,
        chunk: TerminalOutputChunk,
    ):
        if self._sqlite_engine is None or self._sqlite_engine.is_closed:
            with self._lock:
                self._inflight_engine_seqs.discard(seq)
            return None
        db_path = handle.profile.resolved_path
        row = _chunk_to_row(chunk)
        try:
            ack = handle.enqueue_write_nowait(
                _INSERT_CHUNK_SQL,
                row,
                ctx=CallContext(caller_id="terminal", operation_name="terminal.append_output_chunk"),
                on_complete=lambda ok, exc, s=seq, ch=chunk, p=db_path, h=handle: self._on_engine_chunk_complete(
                    s, ch, p, h, ok, exc
                ),
            )
        except Exception as exc:
            with self._lock:
                self._inflight_engine_seqs.discard(seq)
            self._record_chunk_write_failure(1, exc)
            self._schedule_engine_retry_timer()
            return None
        if ack.dropped:
            with self._lock:
                self._inflight_engine_seqs.discard(seq)
            self._schedule_engine_retry_timer()
        return ack

    def _on_engine_chunk_complete(
        self,
        seq: int,
        chunk: TerminalOutputChunk,
        db_path: Path,
        handle: DatabaseHandle,
        ok: bool,
        exc: BaseException | None,
    ) -> None:
        if ok:
            committed_epoch = handle.metrics_snapshot().current_write_epoch
            prune_terminal_id: str | None = None
            with self._lock:
                self._inflight_engine_seqs.discard(seq)
                self._record_committed_epoch(db_path, committed_epoch)
                self._writer_failures = 0
                if self._pending.get(seq) is chunk:
                    self._dirty_terminals.add(chunk.terminal_id)
                    self._remove_pending_chunk_locked(seq, chunk)
                    total = self._chunks_since_prune.get(chunk.terminal_id, 0) + 1
                    if total >= _CHUNK_PRUNE_INTERVAL:
                        self._chunks_since_prune.pop(chunk.terminal_id, None)
                        prune_terminal_id = chunk.terminal_id
                    else:
                        self._chunks_since_prune[chunk.terminal_id] = total
                if not self._pending:
                    self._last_output_error = None
                    self._last_output_error_at = None
            if prune_terminal_id is not None and not self._closed and not self._sqlite_engine.is_closed:
                try:
                    handle.enqueue_write_nowait(
                        tx_fn=lambda conn, tid=prune_terminal_id: _prune_terminal_output_lines(
                            conn, tid, _TERMINAL_OUTPUT_LINE_RETENTION_LIMIT
                        ),
                        ctx=CallContext(caller_id="terminal", operation_name="terminal.prune_lines"),
                    )
                except Exception:
                    logger.exception("终端输出周期裁剪入队失败: terminal_id=%s", prune_terminal_id)
            return
        with self._lock:
            self._inflight_engine_seqs.discard(seq)
        self._record_chunk_write_failure(1, exc or RuntimeError("sqlite_engine write failed"))
        self._schedule_engine_retry_timer()

    def _record_chunk_write_failure(self, row_count: int, exc: BaseException) -> None:
        now = time.monotonic()
        with self._lock:
            self._writer_failures += 1
            failures = self._writer_failures
            self._last_output_error = f"{exc.__class__.__name__}: {exc}"
            self._last_output_error_at = utc_now().isoformat()
            should_log = failures == 1 or now - self._last_writer_error_log_at >= 5.0
            if should_log:
                self._last_writer_error_log_at = now
        if should_log:
            logger.error(
                "终端输出 chunk 微批落库失败，pending 将保留并由后台重试: records=%d consecutive_failures=%d error=%s",
                row_count,
                failures,
                exc,
                exc_info=(type(exc), exc, exc.__traceback__) if exc.__traceback__ is not None else False,
            )

    def _apply_chunks_commit_success(
        self,
        batch: list[tuple[int, TerminalOutputChunk]],
        *,
        db_path: Path,
        epoch: int,
    ) -> list[str]:
        inserted_terminals: dict[str, int] = {}
        for _, chunk in batch:
            inserted_terminals[chunk.terminal_id] = inserted_terminals.get(chunk.terminal_id, 0) + 1
        with self._lock:
            self._writer_failures = 0
            self._record_committed_epoch(db_path, epoch)
            self._dirty_terminals.update(inserted_terminals.keys())
            for seq, chunk in batch:
                self._inflight_engine_seqs.discard(seq)
                self._remove_pending_chunk_locked(seq, chunk)
            if not self._pending:
                self._last_output_error = None
                self._last_output_error_at = None
            prune_due: list[str] = []
            for terminal_id, count in inserted_terminals.items():
                total = self._chunks_since_prune.get(terminal_id, 0) + count
                if total >= _CHUNK_PRUNE_INTERVAL:
                    prune_due.append(terminal_id)
                    self._chunks_since_prune.pop(terminal_id, None)
                else:
                    self._chunks_since_prune[terminal_id] = total
            return prune_due

    def _flush_pending_batch_engine_sync(self, handle: DatabaseHandle) -> int:
        with self._lock:
            if not self._pending:
                return 0
            batch = list(self._pending.items())[:_CHUNK_FLUSH_BATCH_SIZE]
        if not batch:
            return 0
        wrote = self._write_chunks_engine_sync(handle, batch, prune_terminals=False)
        return len(batch) if wrote else 0

    async def _aflush_pending_batch_engine(self, handle: DatabaseHandle) -> int:
        with self._lock:
            if not self._pending:
                return 0
            batch = list(self._pending.items())[:_CHUNK_FLUSH_BATCH_SIZE]
        if not batch:
            return 0
        wrote = await self._awrite_chunks_engine(handle, batch, prune_terminals=False)
        return len(batch) if wrote else 0

    def _write_chunks_engine_sync(
        self,
        handle: DatabaseHandle,
        batch: list[tuple[int, TerminalOutputChunk]],
        *,
        prune_terminals: bool,
        terminals_for_prune: tuple[str, ...] = (),
    ) -> bool:
        if self._sqlite_engine is None or self._sqlite_engine.is_closed:
            return False
        rows = [_chunk_to_row(chunk) for _, chunk in batch]
        db_path = handle.profile.resolved_path

        def _tx(conn: sqlite3.Connection) -> None:
            conn.executemany(_INSERT_CHUNK_SQL, rows)
            if prune_terminals:
                for tid in terminals_for_prune:
                    _prune_terminal_output_lines(conn, tid, _TERMINAL_OUTPUT_LINE_RETENTION_LIMIT)

        try:
            _, receipt = handle.write_transaction_sync(
                _tx,
                ctx=CallContext(caller_id="terminal", operation_name="terminal.flush_chunks_batch"),
            )
        except Exception as exc:
            with self._lock:
                for seq, _ in batch:
                    self._inflight_engine_seqs.discard(seq)
            self._record_chunk_write_failure(len(rows), exc)
            return False
        prune_due = self._apply_chunks_commit_success(batch, db_path=db_path, epoch=receipt.write_epoch)
        if not prune_terminals and prune_due:
            self._prune_terminals_engine_sync(handle, tuple(prune_due))
        return True

    async def _awrite_chunks_engine(
        self,
        handle: DatabaseHandle,
        batch: list[tuple[int, TerminalOutputChunk]],
        *,
        prune_terminals: bool,
        terminals_for_prune: tuple[str, ...] = (),
    ) -> bool:
        if self._sqlite_engine is None or self._sqlite_engine.is_closed:
            return False
        rows = [_chunk_to_row(chunk) for _, chunk in batch]
        db_path = handle.profile.resolved_path

        def _tx(conn: sqlite3.Connection) -> None:
            conn.executemany(_INSERT_CHUNK_SQL, rows)
            if prune_terminals:
                for tid in terminals_for_prune:
                    _prune_terminal_output_lines(conn, tid, _TERMINAL_OUTPUT_LINE_RETENTION_LIMIT)

        try:
            _, receipt = await handle.write_transaction(
                _tx,
                ctx=CallContext(caller_id="terminal", operation_name="terminal.flush_chunks_batch"),
            )
        except Exception as exc:
            with self._lock:
                for seq, _ in batch:
                    self._inflight_engine_seqs.discard(seq)
            self._record_chunk_write_failure(len(rows), exc)
            return False
        prune_due = self._apply_chunks_commit_success(batch, db_path=db_path, epoch=receipt.write_epoch)
        if not prune_terminals and prune_due:
            await self._aprune_terminals_engine(handle, tuple(prune_due))
        return True

    def _prune_terminals_engine_sync(self, handle: DatabaseHandle, terminal_ids: tuple[str, ...]) -> None:
        if self._sqlite_engine is None or self._sqlite_engine.is_closed or not terminal_ids:
            return
        db_path = handle.profile.resolved_path

        def _tx(conn: sqlite3.Connection) -> None:
            for tid in terminal_ids:
                _prune_terminal_output_lines(conn, tid, _TERMINAL_OUTPUT_LINE_RETENTION_LIMIT)

        try:
            _, receipt = handle.write_transaction_sync(
                _tx,
                ctx=CallContext(caller_id="terminal", operation_name="terminal.prune_lines"),
            )
            with self._lock:
                self._record_committed_epoch(db_path, receipt.write_epoch)
        except Exception:
            logger.exception("终端输出行数裁剪失败: terminal_ids=%s", terminal_ids)

    async def _aprune_terminals_engine(self, handle: DatabaseHandle, terminal_ids: tuple[str, ...]) -> None:
        if self._sqlite_engine is None or self._sqlite_engine.is_closed or not terminal_ids:
            return
        db_path = handle.profile.resolved_path

        def _tx(conn: sqlite3.Connection) -> None:
            for tid in terminal_ids:
                _prune_terminal_output_lines(conn, tid, _TERMINAL_OUTPUT_LINE_RETENTION_LIMIT)

        try:
            _, receipt = await handle.write_transaction(
                _tx,
                ctx=CallContext(caller_id="terminal", operation_name="terminal.prune_lines"),
            )
            with self._lock:
                self._record_committed_epoch(db_path, receipt.write_epoch)
        except Exception:
            logger.exception("终端输出行数裁剪失败: terminal_ids=%s", terminal_ids)

    def _allocate_chunk_index_locked(self, terminal_id: str, command_id: str) -> int:
        key = (terminal_id, command_id)
        cached = self._next_index.get(key)
        if cached is not None:
            self._next_index[key] = cached + 1
            return cached
        pending_max = max(
            (
                item.chunk_index
                for item in self._pending.values()
                if item.terminal_id == terminal_id and item.command_id == command_id
            ),
            default=-1,
        )
        row = self._connection().execute(
            _NEXT_CHUNK_INDEX_SQL,
            (terminal_id, command_id),
        ).fetchone()
        db_next = int(row[0]) if row is not None else 0
        next_index = max(db_next, pending_max + 1)
        self._next_index[key] = next_index + 1
        return next_index

    def _buffer_chunk(self, chunk: TerminalOutputChunk) -> None:
        with self._lock:
            _, overflow = self._record_pending_chunk_locked(chunk, mark_engine_inflight=False)
            self._ensure_writer_locked()
        self._writer_wake.set()
        if overflow:
            # 写线程卡死时的安全阀：入队线程同步溢写最旧批次，防止内存无界增长。
            self._flush_pending_batch()

    def _ensure_writer_locked(self) -> None:
        if self._writer_thread is not None and self._writer_thread.is_alive():
            return
        self._writer_thread = threading.Thread(
            target=self._writer_loop,
            name="terminal-output-db-writer",
            daemon=True,
        )
        self._writer_thread.start()

    def _writer_loop(self) -> None:
        while True:
            self._writer_wake.wait(timeout=_CHUNK_FLUSH_INTERVAL_SECONDS)
            self._writer_wake.clear()
            wrote = self._flush_pending_batch()
            with self._lock:
                closed = self._closed
                has_pending = bool(self._pending)
            if closed and not has_pending:
                return
            if wrote and has_pending:
                # 积压超过单批容量时立即继续排空，不等待下一个时间窗口。
                continue

    def _flush_pending_batch(self) -> int:
        with self._lock:
            if not self._pending:
                return 0
            batch = list(self._pending.items())[:_CHUNK_FLUSH_BATCH_SIZE]
        if not batch:
            return 0
        wrote = self._write_chunks_sync(batch, prune_terminals=False)
        return len(batch) if wrote else 0

    def _flush_terminal_chunks(self, terminal_id: str, *, prune: bool = True) -> None:
        """同步 flush 指定终端的待写 chunk，保证读己之写与命令完成边界持久化。"""
        if self._sqlite_engine is not None:
            self._flush_terminal_chunks_engine_sync(terminal_id, prune=prune)
            return
        with self._lock:
            batch = [
                (seq, item)
                for seq, item in self._pending.items()
                if item.terminal_id == terminal_id
            ]
        if not batch:
            if prune:
                # 无待写数据时命令完成边界仍需裁剪一次。
                self._prune_terminal(terminal_id)
            return
        wrote = self._write_chunks_sync(batch, prune_terminals=prune, terminals_for_prune=(terminal_id,))
        if not wrote:
            with self._lock:
                pending_count = self._pending_terminals.get(terminal_id, 0)
                pending_bytes = self._pending_terminal_bytes.get(terminal_id, 0)
            if pending_count > 0:
                raise TerminalOutputPersistenceError(
                    terminal_id,
                    pending_count=pending_count,
                    pending_bytes=pending_bytes,
                )

    def _flush_terminal_chunks_engine_sync(self, terminal_id: str, *, prune: bool = True) -> None:
        assert self._sqlite_engine is not None
        if self._sqlite_engine.is_closed:
            return
        handle = self._ensure_registered_for_current_path()
        db_path = handle.profile.resolved_path
        with self._lock:
            has_pending = self._pending_terminals.get(terminal_id, 0) > 0
            is_dirty = terminal_id in self._dirty_terminals
        if has_pending:
            handle.flush_sync()
            with self._lock:
                batch = [
                    (seq, item)
                    for seq, item in self._pending.items()
                    if item.terminal_id == terminal_id
                ]
            if batch:
                wrote = self._write_chunks_engine_sync(
                    handle,
                    batch,
                    prune_terminals=prune,
                    terminals_for_prune=(terminal_id,),
                )
                if not wrote:
                    with self._lock:
                        pending_count = self._pending_terminals.get(terminal_id, 0)
                        pending_bytes = self._pending_terminal_bytes.get(terminal_id, 0)
                    if pending_count > 0:
                        raise TerminalOutputPersistenceError(
                            terminal_id,
                            pending_count=pending_count,
                            pending_bytes=pending_bytes,
                        )
            elif prune:
                self._prune_terminals_engine_sync(handle, (terminal_id,))
        elif prune and (is_dirty or db_path in self._initialized_paths or db_path.exists()):
            self._prune_terminals_engine_sync(handle, (terminal_id,))

    async def _aflush_terminal_chunks_engine(self, terminal_id: str, *, prune: bool = True) -> None:
        assert self._sqlite_engine is not None
        if self._sqlite_engine.is_closed:
            return
        handle = self._ensure_registered_for_current_path()
        db_path = handle.profile.resolved_path
        with self._lock:
            has_pending = self._pending_terminals.get(terminal_id, 0) > 0
            is_dirty = terminal_id in self._dirty_terminals
        if has_pending:
            await handle.flush()
            with self._lock:
                batch = [
                    (seq, item)
                    for seq, item in self._pending.items()
                    if item.terminal_id == terminal_id
                ]
            if batch:
                wrote = await self._awrite_chunks_engine(
                    handle,
                    batch,
                    prune_terminals=prune,
                    terminals_for_prune=(terminal_id,),
                )
                if not wrote:
                    with self._lock:
                        pending_count = self._pending_terminals.get(terminal_id, 0)
                        pending_bytes = self._pending_terminal_bytes.get(terminal_id, 0)
                    if pending_count > 0:
                        raise TerminalOutputPersistenceError(
                            terminal_id,
                            pending_count=pending_count,
                            pending_bytes=pending_bytes,
                        )
            elif prune:
                await self._aprune_terminals_engine(handle, (terminal_id,))
        elif prune and (is_dirty or db_path in self._initialized_paths or db_path.exists()):
            await self._aprune_terminals_engine(handle, (terminal_id,))

    def _write_chunks_sync(
        self,
        batch: list[tuple[int, TerminalOutputChunk]],
        *,
        prune_terminals: bool,
        terminals_for_prune: tuple[str, ...] = (),
    ) -> bool:
        # 快照式 flush：批次写入成功前不从 pending 移除，INSERT OR IGNORE 保证
        # 后台写线程与读路径触发的同步 flush 并发落库时幂等，无读缺口。
        rows = [_chunk_to_row(chunk) for _, chunk in batch]
        inserted_terminals: dict[str, int] = {}
        for _, chunk in batch:
            inserted_terminals[chunk.terminal_id] = inserted_terminals.get(chunk.terminal_id, 0) + 1
        db_path = self._resolve_db_path()
        try:
            with sqlite_operation_lease(db_path):
                with self._lock:
                    conn = self._connection()
                    conn.executemany(_INSERT_CHUNK_SQL, rows)
                    conn.commit()
        except Exception as exc:
            self._record_chunk_write_failure(len(rows), exc)
            return False
        prune_due = self._apply_chunks_commit_success(batch, db_path=db_path, epoch=0)
        if prune_terminals:
            for terminal_id in terminals_for_prune:
                self._prune_terminal(terminal_id)
            return True
        for terminal_id in prune_due:
            self._prune_terminal(terminal_id)
        return True

    def _remove_pending_chunk_locked(self, seq: int, chunk: TerminalOutputChunk) -> None:
        if self._pending.get(seq) is not chunk:
            return
        self._pending.pop(seq)
        remaining = self._pending_terminals.get(chunk.terminal_id, 1) - 1
        if remaining > 0:
            self._pending_terminals[chunk.terminal_id] = remaining
        else:
            self._pending_terminals.pop(chunk.terminal_id, None)
        chunk_bytes = len(chunk.chunk.encode("utf-8", errors="replace"))
        remaining_bytes = self._pending_terminal_bytes.get(chunk.terminal_id, chunk_bytes) - chunk_bytes
        if remaining_bytes > 0:
            self._pending_terminal_bytes[chunk.terminal_id] = remaining_bytes
        else:
            self._pending_terminal_bytes.pop(chunk.terminal_id, None)
        self._pending_bytes = max(0, self._pending_bytes - chunk_bytes)

    def _discard_terminal_pending(self, terminal_id: str) -> None:
        """丢弃指定终端的待写 chunk 与索引计数（删除终端时防止后台写线程写回复活数据）。"""
        with self._lock:
            stale_seqs = [
                seq for seq, item in self._pending.items()
                if item.terminal_id == terminal_id
            ]
            for seq in stale_seqs:
                chunk = self._pending[seq]
                self._inflight_engine_seqs.discard(seq)
                self._remove_pending_chunk_locked(seq, chunk)
            for key in [key for key in self._next_index if key[0] == terminal_id]:
                self._next_index.pop(key, None)
            self._chunks_since_prune.pop(terminal_id, None)
            self._dirty_terminals.discard(terminal_id)
            if not self._pending:
                self._cancel_retry_timer_locked()
                self._writer_failures = 0
                self._last_output_error = None
                self._last_output_error_at = None

    def _prune_terminal(self, terminal_id: str) -> None:
        db_path = self._resolve_db_path()
        try:
            with sqlite_operation_lease(db_path):
                with self._lock:
                    conn = self._connection()
                    _prune_terminal_output_lines(conn, terminal_id, _TERMINAL_OUTPUT_LINE_RETENTION_LIMIT)
                    conn.commit()
        except Exception:
            logger.exception("终端输出行数裁剪失败: terminal_id=%s", terminal_id)

    def reset_runtime_state(self) -> int:
        now = _datetime_to_text(utc_now())
        if self._sqlite_engine is not None:
            if self._sqlite_engine.is_closed:
                return 0
            handle = self._ensure_registered_for_current_path()
            db_path = handle.profile.resolved_path
            if not db_path.exists() and db_path not in self._initialized_paths:
                return 0
            count, receipt = handle.write_transaction_sync(
                lambda conn: _exec_reset_runtime_state(conn, now),
                ctx=CallContext(caller_id="terminal", operation_name="terminal.reset_runtime_state"),
            )
            with self._lock:
                self._record_committed_epoch(db_path, receipt.write_epoch)
            return count
        with sqlite_operation_lease(self._resolve_db_path()):
            with self._lock:
                conn = self._connection()
                count = _exec_reset_runtime_state(conn, now)
                conn.commit()
                return count

    async def areset_runtime_state(self) -> int:
        if self._sqlite_engine is None:
            return await monitored_to_thread(
                self.reset_runtime_state,
                operation="terminal.repo.areset_runtime_state",
                caller="SqliteTerminalRepository.areset_runtime_state",
                pool=BlockingPool.DB_TRACE_LOG,
                log=logger,
            )
        if self._sqlite_engine.is_closed:
            return 0
        handle = self._ensure_registered_for_current_path()
        db_path = handle.profile.resolved_path
        if not db_path.exists() and db_path not in self._initialized_paths:
            return 0
        now = _datetime_to_text(utc_now())
        count, receipt = await handle.write_transaction(
            lambda conn: _exec_reset_runtime_state(conn, now),
            ctx=CallContext(caller_id="terminal", operation_name="terminal.reset_runtime_state"),
        )
        with self._lock:
            self._record_committed_epoch(db_path, receipt.write_epoch)
        return count

    def save_terminal(self, terminal: TerminalInstance) -> TerminalInstance:
        row = _terminal_to_row(terminal)
        if self._sqlite_engine is not None:
            handle = self._ensure_registered_for_current_path()
            db_path = handle.profile.resolved_path
            _, receipt = handle.write_transaction_sync(
                lambda conn: _exec_save_terminal(conn, row),
                ctx=CallContext(caller_id="terminal", operation_name="terminal.save_terminal"),
            )
            with self._lock:
                self._record_committed_epoch(db_path, receipt.write_epoch)
            return terminal
        with sqlite_operation_lease(self._resolve_db_path()):
            with self._lock:
                conn = self._connection()
                _exec_save_terminal(conn, row)
                conn.commit()
                return terminal

    async def asave_terminal(self, terminal: TerminalInstance) -> TerminalInstance:
        if self._sqlite_engine is None:
            return await monitored_to_thread(
                self.save_terminal,
                terminal,
                operation="terminal.repo.asave_terminal",
                caller="SqliteTerminalRepository.asave_terminal",
                pool=BlockingPool.DB_TRACE_LOG,
                log=logger,
            )
        handle = self._ensure_registered_for_current_path()
        db_path = handle.profile.resolved_path
        row = _terminal_to_row(terminal)
        _, receipt = await handle.write_transaction(
            lambda conn: _exec_save_terminal(conn, row),
            ctx=CallContext(caller_id="terminal", operation_name="terminal.save_terminal"),
        )
        with self._lock:
            self._record_committed_epoch(db_path, receipt.write_epoch)
        return terminal

    def delete_terminal_data(self, terminal_id: str) -> int:
        # 删除前丢弃该终端的待写 chunk，防止后台写线程/FIFO队列写回复活数据。
        self._discard_terminal_pending(terminal_id)
        if self._sqlite_engine is not None:
            if self._sqlite_engine.is_closed:
                return 0
            handle = self._ensure_registered_for_current_path()
            db_path = handle.profile.resolved_path
            if not db_path.exists() and db_path not in self._initialized_paths:
                return 0
            count, receipt = handle.write_transaction_sync(
                lambda conn: _exec_delete_terminal_data(conn, terminal_id),
                ctx=CallContext(caller_id="terminal", operation_name="terminal.delete_terminal_data"),
            )
            self._discard_terminal_pending(terminal_id)
            with self._lock:
                self._record_committed_epoch(db_path, receipt.write_epoch)
            return count
        with sqlite_operation_lease(self._resolve_db_path()):
            with self._lock:
                conn = self._connection()
                count = _exec_delete_terminal_data(conn, terminal_id)
                conn.commit()
                return count

    async def adelete_terminal_data(self, terminal_id: str) -> int:
        if self._sqlite_engine is None:
            return await monitored_to_thread(
                self.delete_terminal_data,
                terminal_id,
                operation="terminal.repo.adelete_terminal_data",
                caller="SqliteTerminalRepository.adelete_terminal_data",
                pool=BlockingPool.DB_TRACE_LOG,
                log=logger,
            )
        self._discard_terminal_pending(terminal_id)
        if self._sqlite_engine.is_closed:
            return 0
        handle = self._ensure_registered_for_current_path()
        db_path = handle.profile.resolved_path
        if not db_path.exists() and db_path not in self._initialized_paths:
            return 0
        count, receipt = await handle.write_transaction(
            lambda conn: _exec_delete_terminal_data(conn, terminal_id),
            ctx=CallContext(caller_id="terminal", operation_name="terminal.delete_terminal_data"),
        )
        self._discard_terminal_pending(terminal_id)
        with self._lock:
            self._record_committed_epoch(db_path, receipt.write_epoch)
        return count

    def get_terminal(self, terminal_id: str) -> TerminalInstance | None:
        sql = f"SELECT {_SELECT_TERMINAL_COLUMNS} FROM terminals WHERE terminal_id = ?"
        if self._sqlite_engine is not None:
            row = self._engine_readonly_query(self._resolve_db_path(), sql, (terminal_id,), fetch_one=True)
            return _row_to_terminal(row) if row else None
        with self._lock:
            row = self._connection().execute(sql, (terminal_id,)).fetchone()
            return _row_to_terminal(row) if row else None

    async def aget_terminal(self, terminal_id: str) -> TerminalInstance | None:
        if self._sqlite_engine is None:
            return await monitored_to_thread(
                self.get_terminal,
                terminal_id,
                operation="terminal.repo.aget_terminal",
                caller="SqliteTerminalRepository.aget_terminal",
                pool=BlockingPool.DB_TRACE_LOG,
                log=logger,
            )
        db_path = self._resolve_db_path()
        if db_path not in self._initialized_paths and not db_path.exists():
            return None
        handle = self._register_handle(db_path)
        result = await handle.query_one(
            f"SELECT {_SELECT_TERMINAL_COLUMNS} FROM terminals WHERE terminal_id = ?",
            (terminal_id,),
            lane=ReadLane.FAST,
            min_write_epoch=self._read_epoch_for(db_path),
            ctx=CallContext(caller_id="terminal", operation_name="terminal.get_terminal"),
        )
        return _row_to_terminal(result.rows[0]) if result.rows else None

    def list_terminals_by_owner(
        self,
        owner_type: str,
        owner_id: str,
        *,
        include_deleted: bool = False,
    ) -> list[TerminalInstance]:
        if include_deleted:
            sql = f"SELECT {_SELECT_TERMINAL_COLUMNS} FROM terminals WHERE owner_type = ? AND owner_id = ? ORDER BY last_active_at DESC"
            params: tuple[Any, ...] = (owner_type, owner_id)
        else:
            sql = f"SELECT {_SELECT_TERMINAL_COLUMNS} FROM terminals WHERE owner_type = ? AND owner_id = ? AND status != ? ORDER BY last_active_at DESC"
            params = (owner_type, owner_id, TERMINAL_STATUS_DELETED)
        if self._sqlite_engine is not None:
            rows = self._engine_readonly_query(self._resolve_db_path(), sql, params)
            return [_row_to_terminal(row) for row in rows]
        with self._lock:
            rows = self._connection().execute(sql, params).fetchall()
            return [_row_to_terminal(row) for row in rows]

    async def alist_terminals_by_owner(
        self,
        owner_type: str,
        owner_id: str,
        *,
        include_deleted: bool = False,
    ) -> list[TerminalInstance]:
        if self._sqlite_engine is None:
            return await monitored_to_thread(
                self.list_terminals_by_owner,
                owner_type,
                owner_id,
                include_deleted=include_deleted,
                operation="terminal.repo.alist_terminals_by_owner",
                caller="SqliteTerminalRepository.alist_terminals_by_owner",
                pool=BlockingPool.DB_TRACE_LOG,
                log=logger,
            )
        db_path = self._resolve_db_path()
        if not db_path.exists() and db_path not in self._initialized_paths:
            return []
        if include_deleted:
            sql = f"SELECT {_SELECT_TERMINAL_COLUMNS} FROM terminals WHERE owner_type = ? AND owner_id = ? ORDER BY last_active_at DESC"
            params: tuple[Any, ...] = (owner_type, owner_id)
        else:
            sql = f"SELECT {_SELECT_TERMINAL_COLUMNS} FROM terminals WHERE owner_type = ? AND owner_id = ? AND status != ? ORDER BY last_active_at DESC"
            params = (owner_type, owner_id, TERMINAL_STATUS_DELETED)
        handle = self._ensure_registered_for_current_path()
        result = await handle.query_all(
            sql,
            params,
            lane=ReadLane.FAST,
            min_write_epoch=self._read_epoch_for(db_path),
            ctx=CallContext(caller_id="terminal", operation_name="terminal.list_terminals_by_owner"),
        )
        return [_row_to_terminal(row) for row in result.rows]

    def list_terminals_by_task_id(
        self,
        task_id: str,
        *,
        include_deleted: bool = False,
    ) -> list[TerminalInstance]:
        if include_deleted:
            sql = f"SELECT {_SELECT_TERMINAL_COLUMNS} FROM terminals WHERE json_extract(metadata_json, '$.task_id') = ? ORDER BY last_active_at DESC"
            params: tuple[Any, ...] = (task_id,)
        else:
            sql = f"SELECT {_SELECT_TERMINAL_COLUMNS} FROM terminals WHERE json_extract(metadata_json, '$.task_id') = ? AND status != ? ORDER BY last_active_at DESC"
            params = (task_id, TERMINAL_STATUS_DELETED)
        if self._sqlite_engine is not None:
            rows = self._engine_readonly_query(self._resolve_db_path(), sql, params)
            return [_row_to_terminal(row) for row in rows]
        with self._lock:
            rows = self._connection().execute(sql, params).fetchall()
            return [_row_to_terminal(row) for row in rows]

    async def alist_terminals_by_task_id(
        self,
        task_id: str,
        *,
        include_deleted: bool = False,
    ) -> list[TerminalInstance]:
        if self._sqlite_engine is None:
            return await monitored_to_thread(
                self.list_terminals_by_task_id,
                task_id,
                include_deleted=include_deleted,
                operation="terminal.repo.alist_terminals_by_task_id",
                caller="SqliteTerminalRepository.alist_terminals_by_task_id",
                pool=BlockingPool.DB_TRACE_LOG,
                log=logger,
            )
        db_path = self._resolve_db_path()
        if not db_path.exists() and db_path not in self._initialized_paths:
            return []
        if include_deleted:
            sql = f"SELECT {_SELECT_TERMINAL_COLUMNS} FROM terminals WHERE json_extract(metadata_json, '$.task_id') = ? ORDER BY last_active_at DESC"
            params: tuple[Any, ...] = (task_id,)
        else:
            sql = f"SELECT {_SELECT_TERMINAL_COLUMNS} FROM terminals WHERE json_extract(metadata_json, '$.task_id') = ? AND status != ? ORDER BY last_active_at DESC"
            params = (task_id, TERMINAL_STATUS_DELETED)
        handle = self._ensure_registered_for_current_path()
        result = await handle.query_all(
            sql,
            params,
            lane=ReadLane.FAST,
            min_write_epoch=self._read_epoch_for(db_path),
            ctx=CallContext(caller_id="terminal", operation_name="terminal.list_terminals_by_task_id"),
        )
        return [_row_to_terminal(row) for row in result.rows]

    def find_idle_terminal(self, owner_type: str, owner_id: str) -> TerminalInstance | None:
        sql = f"SELECT {_SELECT_TERMINAL_COLUMNS} FROM terminals WHERE owner_type = ? AND owner_id = ? AND status = 'idle' ORDER BY last_active_at DESC LIMIT 1"
        if self._sqlite_engine is not None:
            row = self._engine_readonly_query(self._resolve_db_path(), sql, (owner_type, owner_id), fetch_one=True)
            return _row_to_terminal(row) if row else None
        with self._lock:
            row = self._connection().execute(sql, (owner_type, owner_id)).fetchone()
            return _row_to_terminal(row) if row else None

    async def afind_idle_terminal(self, owner_type: str, owner_id: str) -> TerminalInstance | None:
        if self._sqlite_engine is None:
            return await monitored_to_thread(
                self.find_idle_terminal,
                owner_type,
                owner_id,
                operation="terminal.repo.afind_idle_terminal",
                caller="SqliteTerminalRepository.afind_idle_terminal",
                pool=BlockingPool.DB_TRACE_LOG,
                log=logger,
            )
        db_path = self._resolve_db_path()
        if not db_path.exists() and db_path not in self._initialized_paths:
            return None
        handle = self._ensure_registered_for_current_path()
        result = await handle.query_one(
            f"SELECT {_SELECT_TERMINAL_COLUMNS} FROM terminals WHERE owner_type = ? AND owner_id = ? AND status = 'idle' ORDER BY last_active_at DESC LIMIT 1",
            (owner_type, owner_id),
            lane=ReadLane.FAST,
            min_write_epoch=self._read_epoch_for(db_path),
            ctx=CallContext(caller_id="terminal", operation_name="terminal.find_idle_terminal"),
        )
        return _row_to_terminal(result.rows[0]) if result.rows else None

    def save_command(self, command: TerminalCommand) -> TerminalCommand:
        # 命令完成边界：先尝试同步落库该终端的待写 chunk；日志故障独立暴露，
        # 但不得把 Shell Integration 已确认的命令终态改写成失败或阻止终态保存。
        try:
            self._flush_terminal_chunks(command.terminal_id, prune=True)
        except TerminalOutputPersistenceError as exc:
            logger.error(
                "命令输出尚未完整落库，仍按真实执行结果保存命令终态: %s",
                exc,
            )
        row = _command_to_row(command)
        if self._sqlite_engine is not None:
            handle = self._ensure_registered_for_current_path()
            db_path = handle.profile.resolved_path
            _, receipt = handle.write_transaction_sync(
                lambda conn: _exec_save_command(conn, row),
                ctx=CallContext(caller_id="terminal", operation_name="terminal.save_command"),
            )
            with self._lock:
                self._record_committed_epoch(db_path, receipt.write_epoch)
            return command
        with sqlite_operation_lease(self._resolve_db_path()):
            with self._lock:
                conn = self._connection()
                _exec_save_command(conn, row)
                conn.commit()
                return command

    async def asave_command(self, command: TerminalCommand) -> TerminalCommand:
        if self._sqlite_engine is None:
            return await monitored_to_thread(
                self.save_command,
                command,
                operation="terminal.repo.asave_command",
                caller="SqliteTerminalRepository.asave_command",
                pool=BlockingPool.DB_TRACE_LOG,
                log=logger,
            )
        try:
            await self._aflush_terminal_chunks_engine(command.terminal_id, prune=True)
        except TerminalOutputPersistenceError as exc:
            logger.error(
                "命令输出尚未完整落库，仍按真实执行结果保存命令终态: %s",
                exc,
            )
        handle = self._ensure_registered_for_current_path()
        db_path = handle.profile.resolved_path
        row = _command_to_row(command)
        _, receipt = await handle.write_transaction(
            lambda conn: _exec_save_command(conn, row),
            ctx=CallContext(caller_id="terminal", operation_name="terminal.save_command"),
        )
        with self._lock:
            self._record_committed_epoch(db_path, receipt.write_epoch)
        return command

    def finish_unwritten_command(self, completed: TerminalCommand) -> bool:
        if self._sqlite_engine is not None:
            handle = self._ensure_registered_for_current_path()
            changed, receipt = handle.write_transaction_sync(
                lambda conn: _finish_unwritten(conn, completed),
                ctx=CallContext(caller_id="terminal", operation_name="terminal.finish_unwritten"),
            )
            with self._lock:
                self._record_committed_epoch(handle.profile.resolved_path, receipt.write_epoch)
            return changed
        with sqlite_operation_lease(self._resolve_db_path()), self._lock:
            conn = self._connection()
            with conn:
                return _finish_unwritten(conn, completed)

    async def afinish_unwritten_command(self, completed: TerminalCommand) -> bool:
        if self._sqlite_engine is None:
            return await monitored_to_thread(
                self.finish_unwritten_command, completed, operation="terminal.repo.finish_unwritten",
                caller="SqliteTerminalRepository", pool=BlockingPool.DB_TRACE_LOG, log=logger,
            )
        handle = self._ensure_registered_for_current_path()
        changed, receipt = await handle.write_transaction(
            lambda conn: _finish_unwritten(conn, completed),
            ctx=CallContext(caller_id="terminal", operation_name="terminal.finish_unwritten"),
        )
        with self._lock:
            self._record_committed_epoch(handle.profile.resolved_path, receipt.write_epoch)
        return changed

    def get_command(self, command_id: str) -> TerminalCommand | None:
        sql = f"SELECT {_SELECT_COMMAND_COLUMNS} FROM terminal_commands WHERE command_id = ?"
        if self._sqlite_engine is not None:
            row = self._engine_readonly_query(self._resolve_db_path(), sql, (command_id,), fetch_one=True)
            return _row_to_command(row) if row else None
        with self._lock:
            row = self._connection().execute(sql, (command_id,)).fetchone()
            return _row_to_command(row) if row else None

    async def aget_command(self, command_id: str) -> TerminalCommand | None:
        if self._sqlite_engine is None:
            return await monitored_to_thread(
                self.get_command,
                command_id,
                operation="terminal.repo.aget_command",
                caller="SqliteTerminalRepository.aget_command",
                pool=BlockingPool.DB_TRACE_LOG,
                log=logger,
            )
        db_path = self._resolve_db_path()
        if db_path not in self._initialized_paths and not db_path.exists():
            return None
        handle = self._register_handle(db_path)
        result = await handle.query_one(
            f"SELECT {_SELECT_COMMAND_COLUMNS} FROM terminal_commands WHERE command_id = ?",
            (command_id,),
            lane=ReadLane.FAST,
            min_write_epoch=self._read_epoch_for(db_path),
            ctx=CallContext(caller_id="terminal", operation_name="terminal.get_command"),
        )
        return _row_to_command(result.rows[0]) if result.rows else None

    def list_commands_by_terminal(self, terminal_id: str, *, limit: int = 100) -> list[TerminalCommand]:
        sql = f"SELECT {_SELECT_COMMAND_COLUMNS} FROM terminal_commands WHERE terminal_id = ? ORDER BY created_at DESC LIMIT ?"
        params = (terminal_id, max(1, min(limit, 500)))
        if self._sqlite_engine is not None:
            rows = self._engine_readonly_query(self._resolve_db_path(), sql, params)
            return [_row_to_command(row) for row in rows]
        with self._lock:
            rows = self._connection().execute(sql, params).fetchall()
            return [_row_to_command(row) for row in rows]

    async def alist_commands_by_terminal(self, terminal_id: str, *, limit: int = 100) -> list[TerminalCommand]:
        if self._sqlite_engine is None:
            return await monitored_to_thread(
                self.list_commands_by_terminal,
                terminal_id,
                limit=limit,
                operation="terminal.repo.alist_commands_by_terminal",
                caller="SqliteTerminalRepository.alist_commands_by_terminal",
                pool=BlockingPool.DB_TRACE_LOG,
                log=logger,
            )
        db_path = self._resolve_db_path()
        if not db_path.exists() and db_path not in self._initialized_paths:
            return []
        handle = self._ensure_registered_for_current_path()
        result = await handle.query_all(
            f"SELECT {_SELECT_COMMAND_COLUMNS} FROM terminal_commands WHERE terminal_id = ? ORDER BY created_at DESC LIMIT ?",
            (terminal_id, max(1, min(limit, 500))),
            lane=ReadLane.FAST,
            min_write_epoch=self._read_epoch_for(db_path),
            ctx=CallContext(caller_id="terminal", operation_name="terminal.list_commands_by_terminal"),
        )
        return [_row_to_command(row) for row in result.rows]

    def append_output_chunk(self, chunk: TerminalOutputChunk) -> TerminalOutputChunk:
        row = _chunk_to_row(chunk)
        if self._sqlite_engine is not None:
            handle = self._ensure_registered_for_current_path()
            db_path = handle.profile.resolved_path
            _, receipt = handle.write_transaction_sync(
                lambda conn: _exec_append_output_chunk(conn, row, chunk.terminal_id),
                ctx=CallContext(caller_id="terminal", operation_name="terminal.append_output_chunk"),
            )
            with self._lock:
                self._record_committed_epoch(db_path, receipt.write_epoch)
            return chunk
        with sqlite_operation_lease(self._resolve_db_path()):
            with self._lock:
                conn = self._connection()
                _exec_append_output_chunk(conn, row, chunk.terminal_id)
                conn.commit()
                return chunk

    async def aappend_output_chunk(self, chunk: TerminalOutputChunk) -> TerminalOutputChunk:
        if self._sqlite_engine is None:
            return await monitored_to_thread(
                self.append_output_chunk,
                chunk,
                operation="terminal.repo.aappend_output_chunk",
                caller="SqliteTerminalRepository.aappend_output_chunk",
                pool=BlockingPool.DB_TRACE_LOG,
                log=logger,
            )
        handle = self._ensure_registered_for_current_path()
        db_path = handle.profile.resolved_path
        row = _chunk_to_row(chunk)
        _, receipt = await handle.write_transaction(
            lambda conn: _exec_append_output_chunk(conn, row, chunk.terminal_id),
            ctx=CallContext(caller_id="terminal", operation_name="terminal.append_output_chunk"),
        )
        with self._lock:
            self._record_committed_epoch(db_path, receipt.write_epoch)
        return chunk

    def save_command_output_snapshot(
        self,
        terminal_id: str,
        command_id: str,
        chunks: list[TerminalOutputChunk],
        *,
        retention_lines: int = _TERMINAL_OUTPUT_LINE_RETENTION_LIMIT,
    ) -> int:
        """命令结束时一次性写入不超过 retention_lines 行的输出快照并裁剪旧行。"""
        if not chunks:
            return 0
        rows = [_chunk_to_row(chunk) for chunk in chunks]
        if self._sqlite_engine is not None:
            handle = self._ensure_registered_for_current_path()
            db_path = handle.profile.resolved_path
            written, receipt = handle.write_transaction_sync(
                lambda conn: _exec_save_command_output_snapshot(
                    conn, rows, terminal_id, command_id, retention_lines,
                ),
                ctx=CallContext(caller_id="terminal", operation_name="terminal.save_command_output_snapshot"),
            )
            with self._lock:
                self._record_committed_epoch(db_path, receipt.write_epoch)
            return int(written)
        with sqlite_operation_lease(self._resolve_db_path()):
            with self._lock:
                conn = self._connection()
                written = _exec_save_command_output_snapshot(
                    conn, rows, terminal_id, command_id, retention_lines,
                )
                conn.commit()
                return int(written)

    async def asave_command_output_snapshot(
        self,
        terminal_id: str,
        command_id: str,
        chunks: list[TerminalOutputChunk],
        *,
        retention_lines: int = _TERMINAL_OUTPUT_LINE_RETENTION_LIMIT,
    ) -> int:
        if not chunks:
            return 0
        if self._sqlite_engine is None:
            return await monitored_to_thread(
                self.save_command_output_snapshot,
                terminal_id,
                command_id,
                chunks,
                retention_lines=retention_lines,
                operation="terminal.repo.asave_command_output_snapshot",
                caller="SqliteTerminalRepository.asave_command_output_snapshot",
                pool=BlockingPool.DB_TRACE_LOG,
                log=logger,
            )
        handle = self._ensure_registered_for_current_path()
        db_path = handle.profile.resolved_path
        rows = [_chunk_to_row(chunk) for chunk in chunks]
        written, receipt = await handle.write_transaction(
            lambda conn: _exec_save_command_output_snapshot(
                conn, rows, terminal_id, command_id, retention_lines,
            ),
            ctx=CallContext(caller_id="terminal", operation_name="terminal.save_command_output_snapshot"),
        )
        with self._lock:
            self._record_committed_epoch(db_path, receipt.write_epoch)
        return int(written)

    def next_output_chunk_index(self, terminal_id: str, command_id: str) -> int:
        if self._sqlite_engine is not None:
            row = self._engine_readonly_query(
                self._resolve_db_path(),
                _NEXT_CHUNK_INDEX_SQL,
                (terminal_id, command_id),
                fetch_one=True,
            )
            return int(row[0]) if row is not None else 0
        with self._lock:
            row = self._connection().execute(_NEXT_CHUNK_INDEX_SQL, (terminal_id, command_id)).fetchone()
            return int(row[0])

    async def anext_output_chunk_index(self, terminal_id: str, command_id: str) -> int:
        if self._sqlite_engine is None:
            return await monitored_to_thread(
                self.next_output_chunk_index,
                terminal_id,
                command_id,
                operation="terminal.repo.anext_output_chunk_index",
                caller="SqliteTerminalRepository.anext_output_chunk_index",
                pool=BlockingPool.DB_TRACE_LOG,
                log=logger,
            )
        db_path = self._resolve_db_path()
        if not db_path.exists() and db_path not in self._initialized_paths:
            return 0
        handle = self._ensure_registered_for_current_path()
        result = await handle.query_one(
            _NEXT_CHUNK_INDEX_SQL,
            (terminal_id, command_id),
            lane=ReadLane.FAST,
            min_write_epoch=self._read_epoch_for(db_path),
            ctx=CallContext(caller_id="terminal", operation_name="terminal.next_chunk_index"),
        )
        return int(result.rows[0][0]) if result.rows else 0

    def list_output_chunks(
        self,
        terminal_id: str,
        *,
        command_id: str | None = None,
        after_chunk_index: int | None = None,
        offset: int = 0,
        limit: int = 500,
    ) -> list[TerminalOutputChunk]:
        # 读己之写：回放/续读前先同步落库该终端的待写 chunk。
        self._flush_terminal_chunks(terminal_id, prune=False)
        sql, params = _build_list_output_chunks_query(
            terminal_id,
            command_id=command_id,
            after_chunk_index=after_chunk_index,
            offset=offset,
            limit=limit,
        )
        db_path = self._resolve_db_path()
        if self._sqlite_engine is not None:
            with sqlite_operation_lease(db_path):
                rows = self._engine_readonly_query(db_path, sql, params)
            return [_row_to_chunk(row) for row in rows]
        with sqlite_operation_lease(db_path):
            with self._lock:
                rows = self._connection().execute(sql, params).fetchall()
                return [_row_to_chunk(row) for row in rows]

    async def alist_output_chunks(
        self,
        terminal_id: str,
        *,
        command_id: str | None = None,
        after_chunk_index: int | None = None,
        offset: int = 0,
        limit: int = 500,
    ) -> list[TerminalOutputChunk]:
        if self._sqlite_engine is None:
            return await monitored_to_thread(
                self.list_output_chunks,
                terminal_id,
                command_id=command_id,
                after_chunk_index=after_chunk_index,
                offset=offset,
                limit=limit,
                operation="terminal.repo.alist_output_chunks",
                caller="SqliteTerminalRepository.alist_output_chunks",
                pool=BlockingPool.DB_TRACE_LOG,
                log=logger,
            )
        await self._aflush_terminal_chunks_engine(terminal_id, prune=False)
        db_path = self._resolve_db_path()
        if db_path not in self._initialized_paths and not db_path.exists():
            return []
        sql, params = _build_list_output_chunks_query(
            terminal_id,
            command_id=command_id,
            after_chunk_index=after_chunk_index,
            offset=offset,
            limit=limit,
        )
        handle = self._register_handle(db_path)
        result = await handle.query_all(
            sql,
            params,
            lane=ReadLane.FAST,
            min_write_epoch=self._read_epoch_for(db_path),
            ctx=CallContext(caller_id="terminal", operation_name="terminal.list_output_chunks"),
        )
        return [_row_to_chunk(row) for row in result.rows]

    def search_output_chunks(
        self,
        terminal_id: str,
        query: str,
        *,
        command_id: str | None = None,
        case_sensitive: bool = False,
        limit: int = 100,
    ) -> list[TerminalOutputChunk]:
        # 读己之写：搜索前先同步落库该终端的待写 chunk。
        self._flush_terminal_chunks(terminal_id, prune=False)
        sql, params = _build_search_output_chunks_query(
            terminal_id,
            query,
            command_id=command_id,
            case_sensitive=case_sensitive,
            limit=limit,
        )
        db_path = self._resolve_db_path()
        if self._sqlite_engine is not None:
            with sqlite_operation_lease(db_path):
                rows = self._engine_readonly_query(db_path, sql, params)
            return [_row_to_chunk(row) for row in rows]
        with sqlite_operation_lease(db_path):
            with self._lock:
                rows = self._connection().execute(sql, params).fetchall()
                return [_row_to_chunk(row) for row in rows]

    async def asearch_output_chunks(
        self,
        terminal_id: str,
        query: str,
        *,
        command_id: str | None = None,
        case_sensitive: bool = False,
        limit: int = 100,
    ) -> list[TerminalOutputChunk]:
        if self._sqlite_engine is None:
            return await monitored_to_thread(
                self.search_output_chunks,
                terminal_id,
                query,
                command_id=command_id,
                case_sensitive=case_sensitive,
                limit=limit,
                operation="terminal.repo.asearch_output_chunks",
                caller="SqliteTerminalRepository.asearch_output_chunks",
                pool=BlockingPool.DB_TRACE_LOG,
                log=logger,
            )
        await self._aflush_terminal_chunks_engine(terminal_id, prune=False)
        db_path = self._resolve_db_path()
        if db_path not in self._initialized_paths and not db_path.exists():
            return []
        sql, params = _build_search_output_chunks_query(
            terminal_id,
            query,
            command_id=command_id,
            case_sensitive=case_sensitive,
            limit=limit,
        )
        handle = self._register_handle(db_path)
        result = await handle.query_all(
            sql,
            params,
            lane=ReadLane.HEAVY,
            min_write_epoch=self._read_epoch_for(db_path),
            ctx=CallContext(caller_id="terminal", operation_name="terminal.search_output_chunks"),
        )
        return [_row_to_chunk(row) for row in result.rows]

    def _connection(self) -> sqlite3.Connection:
        db_path = self._resolve_db_path()
        if self._conn is not None and self._db_path == db_path:
            return self._conn
        db_path.parent.mkdir(parents=True, exist_ok=True)
        if self._conn is not None:
            self._conn.close()
        self._conn = sqlite3.connect(str(db_path), timeout=30, check_same_thread=False)
        configure_sqlite_connection(self._conn)
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.executescript(_SCHEMA)
        self._conn.commit()
        self._db_path = db_path
        return self._conn


def _terminal_to_row(terminal: TerminalInstance) -> tuple[Any, ...]:
    return (
        terminal.terminal_id,
        terminal.owner_type,
        terminal.owner_id,
        terminal.cwd,
        terminal.shell,
        terminal.status,
        terminal.current_command_id,
        _datetime_to_text(terminal.created_at),
        _datetime_to_text(terminal.updated_at),
        _datetime_to_text(terminal.last_active_at),
        json.dumps(terminal.metadata or {}, ensure_ascii=False),
    )


def _row_to_terminal(row: tuple[Any, ...]) -> TerminalInstance:
    status = row[5]
    current_command_id = row[6]
    if status in {_LEGACY_TERMINAL_STATUS_CLOSED, _LEGACY_TERMINAL_STATUS_WAITING_INPUT}:
        status = TERMINAL_STATUS_IDLE
        current_command_id = None
    return TerminalInstance(
        terminal_id=row[0],
        owner_type=row[1],
        owner_id=row[2],
        cwd=row[3],
        shell=row[4],
        status=status,
        current_command_id=current_command_id,
        created_at=_text_to_datetime(row[7]),
        updated_at=_text_to_datetime(row[8]),
        last_active_at=_text_to_datetime(row[9]),
        metadata=json.loads(row[10]),
    )


def _command_to_row(command: TerminalCommand) -> tuple[Any, ...]:
    return (
        command.command_id,
        command.terminal_id,
        command.command_line,
        command.requested_cwd,
        command.actual_cwd,
        command.shell,
        command.status,
        command.tool_call_id,
        command.agent_instance_id,
        command.trace_id,
        _datetime_to_text(command.started_at),
        _datetime_to_text(command.completed_at),
        command.exit_code,
        command.duration_ms,
        command.stdout_bytes,
        command.stderr_bytes,
        command.error_message,
        _datetime_to_text(command.created_at),
        _datetime_to_text(command.updated_at),
    )


def _row_to_command(row: tuple[Any, ...]) -> TerminalCommand:
    return TerminalCommand(
        command_id=row[0],
        terminal_id=row[1],
        command_line=row[2],
        requested_cwd=row[3],
        actual_cwd=row[4],
        shell=row[5],
        status=row[6],
        tool_call_id=row[7],
        agent_instance_id=row[8],
        trace_id=row[9],
        started_at=_text_to_datetime(row[10]),
        completed_at=_text_to_datetime(row[11]),
        exit_code=row[12],
        duration_ms=row[13],
        stdout_bytes=int(row[14]),
        stderr_bytes=int(row[15]),
        error_message=row[16],
        created_at=_text_to_datetime(row[17]),
        updated_at=_text_to_datetime(row[18]),
    )


def _chunk_to_row(chunk: TerminalOutputChunk) -> tuple[Any, ...]:
    return (
        chunk.terminal_id,
        chunk.command_id,
        chunk.chunk_index,
        chunk.byte_offset,
        chunk.stream,
        chunk.chunk,
        chunk.encoding,
        _datetime_to_text(chunk.created_at),
    )


def _row_to_chunk(row: tuple[Any, ...]) -> TerminalOutputChunk:
    return TerminalOutputChunk(
        terminal_id=row[0],
        command_id=row[1],
        chunk_index=int(row[2]),
        byte_offset=int(row[3]),
        stream=row[4],
        chunk=row[5],
        encoding=row[6],
        created_at=_text_to_datetime(row[7]),
    )


def _exec_save_command_output_snapshot(
    conn: sqlite3.Connection,
    rows: list[tuple[Any, ...]],
    terminal_id: str,
    command_id: str,
    retention_lines: int,
) -> int:
    conn.execute(
        "DELETE FROM terminal_output_chunks WHERE terminal_id = ? AND command_id = ?",
        (terminal_id, command_id),
    )
    if rows:
        conn.executemany(_INSERT_CHUNK_SQL, rows)
    _prune_terminal_output_lines(conn, terminal_id, retention_lines)
    return len(rows)


def _prune_terminal_output_lines(conn: sqlite3.Connection, terminal_id: str, max_lines: int) -> None:
    if max_lines <= 0:
        conn.execute('DELETE FROM terminal_output_chunks WHERE terminal_id = ?', (terminal_id,))
        return
    remaining = max_lines
    cursor = conn.execute(
        'SELECT created_at, rowid, chunk FROM terminal_output_chunks WHERE terminal_id = ? '
        'ORDER BY created_at DESC, rowid DESC', (terminal_id,),
    )
    try:
        for stamp, rowid, chunk in cursor:
            lines = _count_output_lines(chunk)
            if lines >= remaining:
                break
            remaining -= lines
        else:
            return
    finally:
        cursor.close()
    if lines > remaining:
        conn.execute('UPDATE terminal_output_chunks SET chunk = ? WHERE rowid = ?',
                     (_trim_text_to_latest_lines(chunk, remaining), rowid))
    conn.execute(
        'DELETE FROM terminal_output_chunks WHERE terminal_id = ? AND (created_at, rowid) < (?, ?)',
        (terminal_id, stamp, rowid),
    )


def _count_output_lines(text: str) -> int:
    if text == "":
        return 0
    lines = len(_LINE_BREAK_PATTERN.findall(text))
    if not _LINE_BREAK_PATTERN.search(text[-1]):
        lines += 1
    return lines


def _trim_text_to_latest_lines(text: str, max_lines: int) -> str:
    if max_lines <= 0:
        return ""
    line_count = _count_output_lines(text)
    if line_count <= max_lines:
        return text
    lines_to_drop = line_count - max_lines
    for match in _LINE_BREAK_PATTERN.finditer(text):
        lines_to_drop -= 1
        if lines_to_drop <= 0:
            return text[match.end():]
    return ""


def _datetime_to_text(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _text_to_datetime(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value else None
