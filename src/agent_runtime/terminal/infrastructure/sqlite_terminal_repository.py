from __future__ import annotations

import atexit
import json
import logging
import re
import sqlite3
import threading
import time
import weakref
from collections import OrderedDict
from datetime import datetime
from pathlib import Path
from threading import RLock
from typing import Any, Callable

from agent_runtime.infrastructure.sqlite_maintenance import (
    coordinated_sqlite_repository,
    configure_sqlite_connection,
    sqlite_operation_lease,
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
    TERMINAL_COMMAND_STATUS_FAILED,
    TERMINAL_COMMAND_STATUS_RUNNING,
    TerminalCommand,
)
from agent_runtime.terminal.terminal_errors import TerminalOutputPersistenceError
from agent_runtime.terminal.terminal_output import TerminalOutputChunk

logger = logging.getLogger(__name__)

_TERMINAL_OUTPUT_LINE_RETENTION_LIMIT = 5000
_SQLITE_DELETE_BATCH_SIZE = 500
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

_SCHEMA = """\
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
);
CREATE INDEX IF NOT EXISTS idx_terminals_owner ON terminals(owner_type, owner_id, status, last_active_at);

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
);
CREATE INDEX IF NOT EXISTS idx_terminal_commands_terminal ON terminal_commands(terminal_id, created_at);
CREATE INDEX IF NOT EXISTS idx_terminal_commands_status ON terminal_commands(status);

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
);
CREATE INDEX IF NOT EXISTS idx_terminal_output_terminal ON terminal_output_chunks(terminal_id, chunk_index);
CREATE INDEX IF NOT EXISTS idx_terminal_output_command ON terminal_output_chunks(command_id, chunk_index);
"""

# INSERT OR IGNORE：后台写线程与读路径触发的同步 flush 并发落库同一批次时幂等，无重复行。
_INSERT_CHUNK_SQL = """
INSERT OR IGNORE INTO terminal_output_chunks (
    terminal_id, command_id, chunk_index, byte_offset, stream, chunk, encoding, created_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
"""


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
    lambda repository: Path(repository._data_dir_accessor()).expanduser() / "terminal.db",
 )
class SqliteTerminalRepository:
    """终端仓储：输出 chunk 走「pending 内存缓冲 + 后台微批事务合并写」。

    - ``append_output_chunk_auto`` 在仓储内分配 chunk_index 并缓冲输出块（0 磁盘 IO），
      由后台单写线程按 ``_CHUNK_FLUSH_INTERVAL_SECONDS`` 窗口或 ``_CHUNK_FLUSH_BATCH_SIZE``
      条合并为单个 SQLite 事务 ``executemany`` 落库；
    - ``list_output_chunks`` / ``search_output_chunks`` / ``save_command`` /
      ``delete_terminal_data`` / ``close`` 触发对应终端的同步 flush，保证读己之写；
    - 行数裁剪从「每次插入」降频为「每 ``_CHUNK_PRUNE_INTERVAL`` 个落库 chunk + 命令完成边界」。
    """

    def __init__(self, data_dir_accessor: Callable[[], str]) -> None:
        self._data_dir_accessor = data_dir_accessor
        self._conn: sqlite3.Connection | None = None
        self._db_path: Path | None = None
        # _lock 统一保护内存结构（pending/索引计数/写线程状态）与连接上的 SQL 执行，
        # 与存量方法一致；后台写线程仅短暂持锁做批次快照与落库。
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
        # atexit 持弱引用：仓储可被正常回收，进程退出时仍兜底 flush。
        atexit.register(_close_repository_at_exit, weakref.ref(self))

    def output_persistence_snapshot(self) -> dict[str, Any]:
        """返回 O(1) 无磁盘 IO 快照，供读取背压和既有健康诊断使用。"""
        with self._lock:
            return {
                "pending_count": len(self._pending),
                "pending_bytes": self._pending_bytes,
                "pending_terminal_count": len(self._pending_terminals),
                "pending_count_limit": _CHUNK_PENDING_MAX,
                "consecutive_failures": self._writer_failures,
                "last_error": self._last_output_error,
                "last_error_at": self._last_output_error_at,
                "writer_running": self._writer_thread is not None and self._writer_thread.is_alive(),
            }

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            writer = self._writer_thread
            self._writer_wake.set()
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
                """
                SELECT COALESCE(MAX(chunk_index), -1) + 1
                FROM terminal_output_chunks
                WHERE terminal_id = ? AND command_id = ?
                """,
                (terminal_id, command_id),
            ).fetchone()
        db_next = int(row[0]) if row is not None else 0
        next_index = max(db_next, pending_max + 1)
        self._next_index[key] = next_index + 1
        return next_index

    def _buffer_chunk(self, chunk: TerminalOutputChunk) -> None:
        with self._lock:
            self._pending_seq_counter += 1
            seq = self._pending_seq_counter
            self._pending[seq] = chunk
            self._pending_terminals[chunk.terminal_id] = self._pending_terminals.get(chunk.terminal_id, 0) + 1
            chunk_bytes = len(chunk.chunk.encode("utf-8", errors="replace"))
            self._pending_terminal_bytes[chunk.terminal_id] = self._pending_terminal_bytes.get(chunk.terminal_id, 0) + chunk_bytes
            self._pending_bytes += chunk_bytes
            self._next_index[(chunk.terminal_id, chunk.command_id)] = chunk.chunk_index + 1
            self._ensure_writer_locked()
            overflow = len(self._pending) > _CHUNK_PENDING_MAX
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
        db_path = Path(self._data_dir_accessor()).expanduser() / "terminal.db"
        try:
            with sqlite_operation_lease(db_path):
                with self._lock:
                    conn = self._connection()
                    conn.executemany(_INSERT_CHUNK_SQL, rows)
                    conn.commit()
        except Exception as exc:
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
                logger.exception(
                    "终端输出 chunk 微批落库失败，pending 将保留并由后台重试: records=%d consecutive_failures=%d",
                    len(rows),
                    failures,
                )
            return False
        with self._lock:
            self._writer_failures = 0
            self._dirty_terminals.update(inserted_terminals.keys())
            for seq, chunk in batch:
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
                self._remove_pending_chunk_locked(seq, chunk)
            for key in [key for key in self._next_index if key[0] == terminal_id]:
                self._next_index.pop(key, None)
            self._chunks_since_prune.pop(terminal_id, None)
            if not self._pending:
                self._writer_failures = 0
                self._last_output_error = None
                self._last_output_error_at = None

    def _prune_terminal(self, terminal_id: str) -> None:
        db_path = Path(self._data_dir_accessor()).expanduser() / "terminal.db"
        try:
            with sqlite_operation_lease(db_path):
                with self._lock:
                    conn = self._connection()
                    _prune_terminal_output_lines(conn, terminal_id, _TERMINAL_OUTPUT_LINE_RETENTION_LIMIT)
                    conn.commit()
        except Exception:
            logger.exception("终端输出行数裁剪失败: terminal_id=%s", terminal_id)

    def reset_runtime_state(self) -> int:
        with self._lock:
            now = _datetime_to_text(utc_now())
            conn = self._connection()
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
            conn.commit()
            return int(terminal_result.rowcount or 0) + int(command_result.rowcount or 0)

    def save_terminal(self, terminal: TerminalInstance) -> TerminalInstance:
        with self._lock:
            conn = self._connection()
            conn.execute(
                """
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
                """,
                _terminal_to_row(terminal),
            )
            conn.commit()
            return terminal

    def delete_terminal_data(self, terminal_id: str) -> int:
        # 删除前丢弃该终端的待写 chunk，防止后台写线程在 DELETE 之后把 pending 写回复活数据。
        self._discard_terminal_pending(terminal_id)
        with self._lock:
            conn = self._connection()
            chunk_result = conn.execute(
                "DELETE FROM terminal_output_chunks WHERE terminal_id = ?",
                (terminal_id,),
            )
            command_result = conn.execute(
                "DELETE FROM terminal_commands WHERE terminal_id = ?",
                (terminal_id,),
            )
            conn.commit()
            return int(chunk_result.rowcount or 0) + int(command_result.rowcount or 0)

    def get_terminal(self, terminal_id: str) -> TerminalInstance | None:
        with self._lock:
            row = self._connection().execute(
                """
                SELECT terminal_id, owner_type, owner_id, cwd, shell, status,
                       current_command_id, created_at, updated_at, last_active_at, metadata_json
                FROM terminals WHERE terminal_id = ?
                """,
                (terminal_id,),
            ).fetchone()
            return _row_to_terminal(row) if row else None

    def list_terminals_by_owner(
        self,
        owner_type: str,
        owner_id: str,
        *,
        include_deleted: bool = False,
    ) -> list[TerminalInstance]:
        with self._lock:
            if include_deleted:
                rows = self._connection().execute(
                    """
                    SELECT terminal_id, owner_type, owner_id, cwd, shell, status,
                           current_command_id, created_at, updated_at, last_active_at, metadata_json
                    FROM terminals
                    WHERE owner_type = ? AND owner_id = ?
                    ORDER BY last_active_at DESC
                    """,
                    (owner_type, owner_id),
                ).fetchall()
            else:
                rows = self._connection().execute(
                    """
                    SELECT terminal_id, owner_type, owner_id, cwd, shell, status,
                           current_command_id, created_at, updated_at, last_active_at, metadata_json
                    FROM terminals
                    WHERE owner_type = ? AND owner_id = ? AND status != ?
                    ORDER BY last_active_at DESC
                    """,
                    (owner_type, owner_id, TERMINAL_STATUS_DELETED),
                ).fetchall()
            return [_row_to_terminal(row) for row in rows]

    def list_terminals_by_task_id(
        self,
        task_id: str,
        *,
        include_deleted: bool = False,
    ) -> list[TerminalInstance]:
        with self._lock:
            if include_deleted:
                rows = self._connection().execute(
                    """
                    SELECT terminal_id, owner_type, owner_id, cwd, shell, status,
                           current_command_id, created_at, updated_at, last_active_at, metadata_json
                    FROM terminals
                    WHERE json_extract(metadata_json, '$.task_id') = ?
                    ORDER BY last_active_at DESC
                    """,
                    (task_id,),
                ).fetchall()
            else:
                rows = self._connection().execute(
                    """
                    SELECT terminal_id, owner_type, owner_id, cwd, shell, status,
                           current_command_id, created_at, updated_at, last_active_at, metadata_json
                    FROM terminals
                    WHERE json_extract(metadata_json, '$.task_id') = ? AND status != ?
                    ORDER BY last_active_at DESC
                    """,
                    (task_id, TERMINAL_STATUS_DELETED),
                ).fetchall()
            return [_row_to_terminal(row) for row in rows]

    def find_idle_terminal(self, owner_type: str, owner_id: str) -> TerminalInstance | None:
        with self._lock:
            row = self._connection().execute(
                """
                SELECT terminal_id, owner_type, owner_id, cwd, shell, status,
                       current_command_id, created_at, updated_at, last_active_at, metadata_json
                FROM terminals
                WHERE owner_type = ? AND owner_id = ? AND status = 'idle'
                ORDER BY last_active_at DESC
                LIMIT 1
                """,
                (owner_type, owner_id),
            ).fetchone()
            return _row_to_terminal(row) if row else None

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
        with self._lock:
            conn = self._connection()
            conn.execute(
                """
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
                """,
                _command_to_row(command),
            )
            conn.commit()
            return command

    def get_command(self, command_id: str) -> TerminalCommand | None:
        with self._lock:
            row = self._connection().execute(
                """
                SELECT command_id, terminal_id, command_line, requested_cwd, actual_cwd, shell, status,
                       tool_call_id, agent_instance_id, trace_id, started_at, completed_at, exit_code,
                       duration_ms, stdout_bytes, stderr_bytes, error_message, created_at, updated_at
                FROM terminal_commands WHERE command_id = ?
                """,
                (command_id,),
            ).fetchone()
            return _row_to_command(row) if row else None

    def list_commands_by_terminal(self, terminal_id: str, *, limit: int = 100) -> list[TerminalCommand]:
        with self._lock:
            rows = self._connection().execute(
                """
                SELECT command_id, terminal_id, command_line, requested_cwd, actual_cwd, shell, status,
                       tool_call_id, agent_instance_id, trace_id, started_at, completed_at, exit_code,
                       duration_ms, stdout_bytes, stderr_bytes, error_message, created_at, updated_at
                FROM terminal_commands
                WHERE terminal_id = ?
                ORDER BY created_at DESC
                LIMIT ?
                """,
                (terminal_id, max(1, min(limit, 500))),
            ).fetchall()
            return [_row_to_command(row) for row in rows]

    def append_output_chunk(self, chunk: TerminalOutputChunk) -> TerminalOutputChunk:
        with self._lock:
            conn = self._connection()
            conn.execute(
                """
                INSERT INTO terminal_output_chunks (
                    terminal_id, command_id, chunk_index, byte_offset, stream, chunk, encoding, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                _chunk_to_row(chunk),
            )
            _prune_terminal_output_lines(conn, chunk.terminal_id, _TERMINAL_OUTPUT_LINE_RETENTION_LIMIT)
            conn.commit()
            return chunk

    def next_output_chunk_index(self, terminal_id: str, command_id: str) -> int:
        with self._lock:
            row = self._connection().execute(
                """
                SELECT COALESCE(MAX(chunk_index), -1) + 1
                FROM terminal_output_chunks
                WHERE terminal_id = ? AND command_id = ?
                """,
                (terminal_id, command_id),
            ).fetchone()
            return int(row[0])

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
        with self._lock:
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
            rows = self._connection().execute(
                f"""
                SELECT terminal_id, command_id, chunk_index, byte_offset, stream, chunk, encoding, created_at
                FROM terminal_output_chunks
                WHERE {' AND '.join(clauses)}
                ORDER BY {order_by}
                LIMIT ? OFFSET ?
                """,
                tuple(params),
            ).fetchall()
            return [_row_to_chunk(row) for row in rows]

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
        with self._lock:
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
            rows = self._connection().execute(
                f"""
                SELECT terminal_id, command_id, chunk_index, byte_offset, stream, chunk, encoding, created_at
                FROM terminal_output_chunks
                WHERE {' AND '.join(clauses)}
                ORDER BY {order_by}
                LIMIT ?
                """,
                tuple(params),
            ).fetchall()
            return [_row_to_chunk(row) for row in rows]

    def _connection(self) -> sqlite3.Connection:
        data_dir = Path(self._data_dir_accessor()).expanduser()
        data_dir.mkdir(parents=True, exist_ok=True)
        db_path = data_dir / "terminal.db"
        if self._conn is not None and self._db_path == db_path:
            return self._conn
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


def _prune_terminal_output_lines(conn: sqlite3.Connection, terminal_id: str, max_lines: int) -> None:
    rows = conn.execute(
        """
        SELECT rowid, chunk
        FROM terminal_output_chunks
        WHERE terminal_id = ?
        ORDER BY created_at DESC, rowid DESC
        """,
        (terminal_id,),
    ).fetchall()
    remaining_lines = max_lines
    rowids_to_delete: list[int] = []
    replacement_rowid: int | None = None
    replacement_chunk: str | None = None

    for rowid, chunk in rows:
        actual_rowid = int(rowid)
        line_count = _count_output_lines(chunk)
        if remaining_lines <= 0:
            rowids_to_delete.append(actual_rowid)
            continue
        if line_count <= remaining_lines:
            remaining_lines -= line_count
            continue
        replacement_rowid = actual_rowid
        replacement_chunk = _trim_text_to_latest_lines(chunk, remaining_lines)
        remaining_lines = 0

    if rowids_to_delete:
        for rowid_batch in _batched(rowids_to_delete, _SQLITE_DELETE_BATCH_SIZE):
            conn.execute(
                f"DELETE FROM terminal_output_chunks WHERE rowid IN ({','.join('?' for _ in rowid_batch)})",
                tuple(rowid_batch),
            )
    if replacement_rowid is not None and replacement_chunk is not None:
        if replacement_chunk:
            conn.execute(
                "UPDATE terminal_output_chunks SET chunk = ? WHERE rowid = ?",
                (replacement_chunk, replacement_rowid),
            )
        else:
            conn.execute("DELETE FROM terminal_output_chunks WHERE rowid = ?", (replacement_rowid,))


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


def _batched(values: list[int], batch_size: int) -> list[list[int]]:
    return [values[index:index + batch_size] for index in range(0, len(values), batch_size)]


def _datetime_to_text(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _text_to_datetime(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value else None
