# -*- coding: utf-8 -*-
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
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, nullcontext
from datetime import datetime
from pathlib import Path
from threading import RLock
from typing import TYPE_CHECKING, Any, Callable

from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.infrastructure.sqlite_maintenance import (
    configure_sqlite_connection,
    get_sqlite_maintenance_coordinator,
    measure_sqlite_store,
    sqlite_operation_lease,
    try_acquire_runtime_presence_exclusive,
)
from agent_runtime.llm_http_trace.config import LlmHttpTraceConfig
from agent_runtime.sqlite_engine.sqlite_engine_errors import DatabaseNotRegisteredError, SqliteEngineClosedError
from agent_runtime.llm_http_trace.models import (
    LlmHttpTraceLifecycleEvent,
    LlmHttpTraceRecord,
    LlmHttpTraceUpstreamAttempt,
)
from agent_runtime.sqlite_engine import (
    CallContext,
    DatabaseHandle,
    DatabaseProfile,
    DatabaseTier,
    ReadLane,
)

if TYPE_CHECKING:
    from agent_runtime.sqlite_engine import SqliteEngineService

logger = logging.getLogger(__name__)

_SCHEMA_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS llm_http_traces (
        llm_request_id TEXT PRIMARY KEY,
        llm_call_id TEXT NOT NULL,
        conversation_id TEXT,
        task_id TEXT,
        instance_id TEXT,
        trace_id TEXT,
        provider_id TEXT,
        binding_id TEXT,
        model_id TEXT,
        model_alias TEXT,
        api_format TEXT,
        candidate_index INTEGER,
        api_key_index INTEGER,
        retry_index INTEGER,
        attempt_count INTEGER,
        status TEXT NOT NULL,
        method TEXT NOT NULL,
        url TEXT NOT NULL,
        request_headers TEXT NOT NULL,
        request_body_text TEXT NOT NULL,
        request_body_bytes INTEGER NOT NULL,
        request_body_truncated INTEGER NOT NULL,
        status_code INTEGER,
        response_headers TEXT NOT NULL,
        response_body_text TEXT,
        response_body_bytes INTEGER NOT NULL,
        response_body_truncated INTEGER NOT NULL,
        response_content_type TEXT,
        is_stream INTEGER NOT NULL,
        sse_event_count INTEGER,
        error_type TEXT,
        error_message TEXT,
        started_at TEXT NOT NULL,
        completed_at TEXT,
        duration_ms INTEGER,
        raw_request_text TEXT,
        raw_response_text TEXT,
        request_body_redacted INTEGER NOT NULL DEFAULT 0,
        response_body_redacted INTEGER NOT NULL DEFAULT 0,
        upstream_attempts TEXT NOT NULL DEFAULT '[]'
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_llm_http_traces_call ON llm_http_traces(llm_call_id)",
    "CREATE INDEX IF NOT EXISTS idx_llm_http_traces_started ON llm_http_traces(started_at)",
    "CREATE INDEX IF NOT EXISTS idx_llm_http_traces_status ON llm_http_traces(status)",
)

_SCHEMA = ";\n".join(stmt.strip() for stmt in _SCHEMA_STATEMENTS) + ";"

_SELECT_BY_ID_SQL = """
SELECT llm_request_id, llm_call_id, conversation_id, task_id, instance_id,
       trace_id, provider_id, binding_id, model_id, model_alias, api_format,
       candidate_index, api_key_index, retry_index, attempt_count, status,
       method, url, request_headers, request_body_text, request_body_bytes,
       request_body_truncated, status_code, response_headers, response_body_text,
       response_body_bytes, response_body_truncated, response_content_type,
       is_stream, sse_event_count, error_type, error_message, started_at,
       completed_at, duration_ms, raw_request_text, raw_response_text,
       request_body_redacted, response_body_redacted, upstream_attempts
FROM llm_http_traces
WHERE llm_request_id = ?
"""


def _init_llm_http_trace_schema(conn: sqlite3.Connection) -> None:
    """Create llm_http_traces table, indexes, and idempotent upgrade columns inside writer tx."""
    for stmt in _SCHEMA_STATEMENTS:
        conn.execute(stmt)
    _ensure_schema_columns(conn)


_UPSERT_SQL = """
INSERT INTO llm_http_traces (
    llm_request_id, llm_call_id, conversation_id, task_id, instance_id,
    trace_id, provider_id, binding_id, model_id, model_alias, api_format,
    candidate_index, api_key_index, retry_index, attempt_count, status,
    method, url, request_headers, request_body_text, request_body_bytes,
    request_body_truncated, status_code, response_headers, response_body_text,
    response_body_bytes, response_body_truncated, response_content_type,
    is_stream, sse_event_count, error_type, error_message, started_at,
    completed_at, duration_ms, raw_request_text, raw_response_text,
    request_body_redacted, response_body_redacted, upstream_attempts
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(llm_request_id) DO UPDATE SET
    llm_call_id = excluded.llm_call_id,
    conversation_id = excluded.conversation_id,
    task_id = excluded.task_id,
    instance_id = excluded.instance_id,
    trace_id = excluded.trace_id,
    provider_id = excluded.provider_id,
    binding_id = excluded.binding_id,
    model_id = excluded.model_id,
    model_alias = excluded.model_alias,
    api_format = excluded.api_format,
    candidate_index = excluded.candidate_index,
    api_key_index = excluded.api_key_index,
    retry_index = excluded.retry_index,
    attempt_count = excluded.attempt_count,
    status = excluded.status,
    method = excluded.method,
    url = excluded.url,
    request_headers = excluded.request_headers,
    request_body_text = excluded.request_body_text,
    request_body_bytes = excluded.request_body_bytes,
    request_body_truncated = excluded.request_body_truncated,
    status_code = excluded.status_code,
    response_headers = excluded.response_headers,
    response_body_text = excluded.response_body_text,
    response_body_bytes = excluded.response_body_bytes,
    response_body_truncated = excluded.response_body_truncated,
    response_content_type = excluded.response_content_type,
    is_stream = excluded.is_stream,
    sse_event_count = excluded.sse_event_count,
    error_type = excluded.error_type,
    error_message = excluded.error_message,
    started_at = excluded.started_at,
    completed_at = excluded.completed_at,
    duration_ms = excluded.duration_ms,
    raw_request_text = excluded.raw_request_text,
    raw_response_text = excluded.raw_response_text,
    request_body_redacted = excluded.request_body_redacted,
    response_body_redacted = excluded.response_body_redacted,
    upstream_attempts = excluded.upstream_attempts
"""

# 微批落库参数：后台写线程按时间窗口或条数阈值合并为单事务 executemany + 1 次 commit。
_FLUSH_INTERVAL_SECONDS = 0.2
_FLUSH_BATCH_SIZE = 32
_PRUNE_INTERVAL_SECONDS = 60.0
# 有界终态队列，避免存储故障让调用线程无限积压大正文。
_PENDING_MAX_RECORDS = 4096
# 连续失败停止路由，保留待写内容并向 flush/close 显式报告。
_WRITER_MAX_CONSECUTIVE_FAILURES = 3


def _close_repository_at_exit(
    repository_ref: "weakref.ReferenceType[SqliteLlmHttpTraceRepository]",
) -> None:
    repository = repository_ref()
    if repository is None:
        return
    try:
        repository.close()
    except Exception:  # noqa: BLE001 - atexit 兜底不得抛出
        pass


_SHARD_NAME = re.compile(r"llm_http_traces-([0-9]{20})-([0-9a-f]{8})\.db\Z")
_LEGACY_NAME = "llm_http_traces.db"


class TraceShardCatalog:
    """Disk catalog shared by the writer, point lookup and log management.

    One process owns the writer lease. The greatest shard name is the only file it
    may reopen for writing. Publishing a greater name *after* unregister seals the
    previous file forever, including across restarts. No mutable manifest to tear.
    """

    def __init__(self, directory: Path) -> None:
        self.directory = directory.expanduser().resolve()
        self.legacy = self.directory / _LEGACY_NAME

    def shards(self) -> list[Path]:
        return sorted(p for p in self.directory.glob('llm_http_traces-*.db')
                      if _SHARD_NAME.fullmatch(p.name) and not p.is_symlink() and p.is_file())

    def files_newest_first(self) -> list[Path]:
        paths = self.shards()[::-1]
        if not self.legacy.is_symlink() and self.legacy.is_file():
            paths.append(self.legacy)
        return paths

    def successor(self, previous: Path | None) -> Path:
        stamp = time.time_ns()
        if previous is not None:
            stamp = max(stamp, int(_SHARD_NAME.fullmatch(previous.name)[1]) + 1)
        return self.directory / f'llm_http_traces-{stamp:020d}-{uuid.uuid4().hex[:8]}.db'

    def _gate(self, path: Path) -> Path:
        # Fixed identities: a stale reader can race eviction without recreating a
        # deleted DB or an unbounded collection of per-shard reader lock files.
        return self.directory / ('.trace-read-' + (path.stem[-1] if path != self.legacy else 'legacy'))

    def _read_lease(self, path: Path):
        return nullcontext() if path == self.legacy else sqlite_operation_lease(self._gate(path))

    def _read(self, path: Path, operation: Callable[[sqlite3.Connection], Any], *, sealed: bool) -> Any:
        if not path.is_file() or path.is_symlink():
            return None
        uri = path.as_uri() + '?mode=ro'
        if sealed and not Path(str(path) + '-wal').exists():
            uri += '&immutable=1'
        with closing(sqlite3.connect(uri, uri=True, timeout=5)) as conn:
            try:
                return operation(conn)
            except sqlite3.OperationalError as exc:
                if 'no such table' in str(exc).lower():
                    return None
                raise

    def _point(self, path: Path, request_id: str, *, sealed: bool):
        def fetch(conn: sqlite3.Connection):
            sql = _SELECT_BY_ID_SQL
            if path == self.legacy:
                # Old schemas are projected, never migrated by a read.
                columns = {row[1] for row in conn.execute('PRAGMA table_info(llm_http_traces)')}
                if not columns:
                    return None
                for name, default in (('request_body_redacted', '0'), ('response_body_redacted', '0'),
                                      ('upstream_attempts', "'[]'")):
                    if name not in columns:
                        sql = sql.replace(name, default)
            return conn.execute(sql, (request_id,)).fetchone()
        with self._read_lease(path):
            return self._read(path, fetch, sealed=sealed)

    def find(self, request_id: str, *, skip: Path | None = None) -> LlmHttpTraceRecord | None:
        for i, path in enumerate(self.files_newest_first()):
            if path != skip:
                row = self._point(path, request_id, sealed=i != 0 or path == self.legacy)
                if row is not None:
                    return _row_to_record(row)
        return None

    def overview(self) -> dict[str, Any]:
        paths = self.files_newest_first()
        size = rows = 0
        for i, path in enumerate(paths):
            with self._read_lease(path):
                size += measure_sqlite_store(path).total_size_bytes
                rows += self._read(
                    path, lambda conn: conn.execute('SELECT count(*) FROM llm_http_traces').fetchone()[0],
                    sealed=i != 0 or path == self.legacy,
                ) or 0
        return {'size_bytes': size, 'record_count': rows, 'path': str(self.directory), 'available': bool(paths)}

    @staticmethod
    def _eligible_rows(conn: sqlite3.Connection, tasks: frozenset[str]) -> int:
        # Stream the narrow column; no unbounded SQL IN-list or NULL/NOT IN ambiguity.
        count = 0
        for (task,) in conn.execute('SELECT task_id FROM llm_http_traces'):
            if task is None or task not in tasks:
                return 0
            count += 1
        return count

    def _sealed_action(
        self, path: Path, newest: Path, *, tasks: frozenset[str] | None, delete: bool,
    ) -> tuple[int, int]:
        if path.parent != self.directory or not _SHARD_NAME.fullmatch(path.name) or path.name >= newest.name:
            return 0, 0
        gate = self._gate(path)
        lease = (get_sqlite_maintenance_coordinator().maintenance_lease(gate, timeout_seconds=0.25)
                 if delete else sqlite_operation_lease(gate))
        with lease as acquired:
            if (delete and not acquired) or path.is_symlink() or not path.is_file():
                return 0, 0
            count = 1 if tasks is None else (self._read(
                path, lambda conn: self._eligible_rows(conn, tasks), sealed=True,
            ) or 0)
            if not delete or not count:
                return count, 0
            try:
                # Never remove WAL/SHM if Windows rejects unlink of the primary.
                path.unlink()
            except FileNotFoundError:
                return 0, 0
            except OSError:
                logger.warning('Trace shard still in use: %s', path, exc_info=True)
                return count, 0
            self._remove_sidecars(path)
            return count, count

    @staticmethod
    def _remove_sidecars(path: Path) -> None:
        for suffix in ('-wal', '-shm', '.spread-ai-maintenance.lock'):
            try:
                Path(str(path) + suffix).unlink(missing_ok=True)
            except OSError:
                logger.warning('Could not remove retired trace sidecar: %s%s', path, suffix, exc_info=True)

    def _retry_orphans(self, newest: Path) -> None:
        # A process can exit between unlink(primary) and unlink(WAL). Never infer
        # a retired shard from a bare sidecar at/after the latest published name.
        candidates = set()
        for sidecar in self.directory.glob('llm_http_traces-*.db*'):
            for suffix in ('-wal', '-shm', '.spread-ai-maintenance.lock'):
                if sidecar.name.endswith(suffix):
                    base = sidecar.with_name(sidecar.name.removesuffix(suffix))
                    if base.name < newest.name and _SHARD_NAME.fullmatch(base.name) and not base.exists():
                        candidates.add(base)
                    break
        for path in candidates:
            with get_sqlite_maintenance_coordinator().maintenance_lease(self._gate(path), timeout_seconds=0.25) as ok:
                if ok and not path.exists() and not path.is_symlink():
                    self._remove_sidecars(path)

    def cleanup_scope(self, tasks: frozenset[str], *, execute: bool) -> tuple[int, int]:
        matched = deleted = 0
        if tasks:
            shards = self.shards()
            for path in shards[:-1]:
                m, d = self._sealed_action(path, shards[-1], tasks=tasks, delete=execute)
                matched += m
                deleted += d
        return matched, deleted

    def prune(self, config: LlmHttpTraceConfig, draining: bool = False) -> bool:
        # Budget is for rolling storage only. Charging an untouchable legacy file
        # against the rolling budget would evict *every* new trace indefinitely.
        shards = self.shards()
        if not shards:
            return False
        self._retry_orphans(shards[-1])
        sizes = {p: measure_sqlite_store(p).total_size_bytes for p in shards}
        total = sum(sizes.values())
        over_budget = draining or total >= config.high_watermark_bytes
        cutoff = None if config.retention_days is None else time.time() - config.retention_days * 86400
        for path in shards[:-1]:
            try:
                expired = cutoff is not None and path.stat().st_mtime < cutoff
            except FileNotFoundError:
                continue
            if expired or (over_budget and total > config.low_watermark_bytes):
                if not self._sealed_action(path, shards[-1], tasks=None, delete=True)[1]:
                    break
                total -= sizes[path]
        return over_budget and total > config.low_watermark_bytes


class SqliteLlmHttpTraceRepository:
    """LLM HTTP 留痕仓储：in-flight 内存驻留 + 微批事务合并写（Group Commit）。

    - ``save_started`` 仅写入内存 ``_in_flight``（0 磁盘 IO），请求运行态实时可见；
    - 路由线程在提交之间检查容量，只有当前分片可写；共享引擎负责 HOT 提交与 FAST 读取。
      历史读使用短只读连接；独立的回收线程不占用 HOT writer 或请求线程。
    - 未注入 ``sqlite_engine`` 时保持独立后台单写线程微批兼容行为；
    - ``get`` / ``aget`` 合并内存 in-flight / 待写态与 SQLite 查询，保证调用方读己之写；
    - ``close`` / ``aclose`` 排空待写批次并 flush 全部 in-flight 记录后收敛状态。
    """

    def __init__(
        self,
        data_dir_accessor: Callable[[], str],
        *,
        sqlite_engine: SqliteEngineService | None = None,
        db_id: str = "llm_http_traces",
        config: LlmHttpTraceConfig | None = None,
    ) -> None:
        self._config = config or LlmHttpTraceConfig()
        self._catalog = TraceShardCatalog(Path(data_dir_accessor()))
        self._owner = None
        self._handle: DatabaseHandle | None = None
        self._prune_pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix='llm-trace-retention')
        self._prune_running = self._prune_dirty = self._draining_budget = False
        self._last_prune_request = 0.0
        self._close_lock = RLock()
        self._sqlite_engine = sqlite_engine
        self._db_id = db_id
        self._conn: sqlite3.Connection | None = None
        self._db_path: Path | None = None
        # Only the routing thread writes; never hold the memory condition over IO.
        self._lock = threading.Condition(RLock())
        self._in_flight: dict[str, LlmHttpTraceRecord] = {}
        self._pending: dict[str, LlmHttpTraceRecord] = {}
        self._pending_seq: dict[str, int] = {}
        self._next_seq = 0
        self._dispatcher: threading.Thread | None = None
        self._writer_wake = threading.Event()
        self._writer_failures = 0
        self._closed = False
        self._failure: Exception | None = None
        # atexit 持弱引用：仓储可被正常回收，进程退出时仍兜底 flush。
        atexit.register(_close_repository_at_exit, weakref.ref(self))

    def _write_target(self) -> tuple[Path, int]:
        if self._owner is None:
            self._owner = try_acquire_runtime_presence_exclusive(
                self._catalog.directory / '.trace-writer', deadline=time.monotonic() + 0.25,
            )
            if self._owner is None:
                raise RuntimeError('Another trace writer owns this directory.')
        path = self._db_path
        if path is None:
            existing = self._catalog.shards()
            path = existing[-1] if existing else self._catalog.successor(None)
        size = measure_sqlite_store(path).total_size_bytes
        if size >= self._config.shard_max_bytes:
            self._retire_active()
            path, size = self._catalog.successor(path), 0
        self._db_path = path
        return path, size

    def _retire_active(self) -> None:
        if self._handle is not None:
            if not self._sqlite_engine.unregister_database_sync(self._handle.db_id):
                raise RuntimeError('Trace HOT handle was not released by its owner.')
            self._handle = None
        if self._conn is not None:
            self._conn.close()
            self._conn = None
        self._db_path = None

    def close(self) -> None:
        with self._close_lock:
            with self._lock:
                self._closed = True
                self._lock.notify_all()
                for record in self._in_flight.values():
                    self._queue_locked(record)
                self._in_flight.clear()
                if self._pending:
                    self._ensure_writer_locked()
                self._writer_wake.set()
                writer = self._dispatcher
            if writer is not None:
                writer.join()
            self._prune_pool.shutdown(wait=True)
            self._retire_active()
            if self._owner is not None:
                self._owner.release()
                self._owner = None
            if self._failure is not None:
                raise RuntimeError('Could not persist pending HTTP traces.') from self._failure

    async def aclose(self) -> None:
        await self._offload(self.close, 'aclose')

    async def _offload(self, fn, operation, *args):
        return await monitored_to_thread(
            fn, *args, operation=f'llm_http_trace.repo.{operation}',
            caller=f'SqliteLlmHttpTraceRepository.{operation}', pool=BlockingPool.DB_TRACE_LOG, log=logger,
        )

    def save_started(self, record: LlmHttpTraceRecord) -> None:
        with self._lock:
            if self._closed:
                raise RuntimeError('Trace repository is closed.')
            self._in_flight[record.llm_request_id] = record

    def save_completed(self, record: LlmHttpTraceRecord) -> None:
        self._enqueue_final(record)

    def save_failed(self, record: LlmHttpTraceRecord) -> None:
        self._enqueue_final(record)

    def _memory_record(self, request_id: str) -> LlmHttpTraceRecord | None:
        with self._lock:
            return self._in_flight.get(request_id) or self._pending.get(request_id)

    def get(self, llm_request_id: str) -> LlmHttpTraceRecord | None:
        return self._memory_record(llm_request_id) or self._catalog.find(llm_request_id)

    async def aget(self, llm_request_id: str) -> LlmHttpTraceRecord | None:
        record = self._memory_record(llm_request_id)
        if record is not None:
            return record
        handle = self._handle
        skip = None
        if handle is not None:
            try:
                path = Path(handle.profile.path)
                result = await handle.query_one(
                    _SELECT_BY_ID_SQL, (llm_request_id,), lane=ReadLane.FAST,
                    ctx=CallContext(caller_id='llm_http_trace', operation_name='llm_http_trace.get'),
                )
                if result.rows:
                    return await self._offload(_row_to_record, 'decode', result.rows[0])
                skip = path
            except (DatabaseNotRegisteredError, SqliteEngineClosedError, KeyError):
                # Rotation won the race; search the disk snapshot including this generation.
                pass
        return await self._offload(lambda: self._catalog.find(llm_request_id, skip=skip), 'aget')

    def flush(self) -> None:
        with self._lock:
            barrier = self._next_seq
            self._writer_wake.set()
            self._lock.wait_for(lambda: self._failure is not None or
                                not any(s <= barrier for s in self._pending_seq.values()))
            if self._failure is not None:
                raise RuntimeError('HTTP trace flush failed.') from self._failure

    async def aflush(self) -> None:
        await self._offload(self.flush, 'aflush')

    def _queue_locked(self, record: LlmHttpTraceRecord) -> None:
        self._next_seq += 1
        self._pending[record.llm_request_id] = record
        self._pending_seq[record.llm_request_id] = self._next_seq

    def _enqueue_final(self, record: LlmHttpTraceRecord) -> None:
        with self._lock:
            if record.llm_request_id not in self._pending and len(self._pending) >= _PENDING_MAX_RECORDS:
                self._writer_wake.set()
                self._lock.wait_for(lambda: len(self._pending) < _PENDING_MAX_RECORDS or self._closed
                                    or self._failure is not None or record.llm_request_id in self._pending)
            if self._closed:
                raise RuntimeError('Trace repository is closed.')
            if self._failure is not None:
                raise RuntimeError('HTTP trace writer failed.') from self._failure
            self._in_flight.pop(record.llm_request_id, None)
            self._queue_locked(record)
            self._ensure_writer_locked()
            if len(self._pending) >= _FLUSH_BATCH_SIZE:
                self._writer_wake.set()

    def _snapshot_pending_batch(
        self,
        *,
        limit: int | None = _FLUSH_BATCH_SIZE,
    ) -> tuple[list[LlmHttpTraceRecord], dict[str, int]]:
        with self._lock:
            if not self._pending:
                return [], {}
            ordered = sorted(self._pending_seq.items(), key=lambda item: item[1])
            batch = ordered[:limit] if limit is not None else ordered
            batch_seq = dict(batch)
            records = [self._pending[llm_request_id] for llm_request_id, _ in batch]
            return records, batch_seq

    def _commit_batch(self, records: list[LlmHttpTraceRecord], versions: dict[str, int]) -> None:
        path, size = self._write_target()
        rows: list[tuple[Any, ...]] = []
        for record in records:
            row = _record_to_row(record)
            rows.append(row)
            # Do not duplicate large bodies to compute their byte length. UTF-8
            # at most four bytes per code point; actual usage is re-statted next commit.
            size += sum(4 * len(v) if isinstance(v, str) else 8 for v in row)
            if size >= self._config.shard_max_bytes:
                break

        def write(conn: sqlite3.Connection) -> None:
            conn.executemany(_UPSERT_SQL, rows)

        if self._sqlite_engine is not None:
            if self._handle is None:
                self._handle = self._sqlite_engine.register_database(DatabaseProfile(
                    db_id=f'{self._db_id}:{path.stem}:{uuid.uuid4().hex[:8]}', path=path, tier=DatabaseTier.HOT,
                    foreign_keys=False, schema_initializer=_init_llm_http_trace_schema,
                ))
            self._handle.write_transaction_sync(write, ctx=CallContext(
                caller_id='llm_http_trace', operation_name='llm_http_trace.upsert_batch',
            ))
        else:
            with sqlite_operation_lease(path):
                if self._conn is None:
                    conn = sqlite3.connect(str(path), timeout=30, check_same_thread=False)
                    try:
                        configure_sqlite_connection(conn)
                        _init_llm_http_trace_schema(conn)
                        conn.commit()
                    except BaseException:
                        conn.close()
                        raise
                    self._conn = conn
                with self._conn:
                    write(self._conn)
        self._schedule_prune()
        with self._lock:
            for record in records[:len(rows)]:
                rid = record.llm_request_id
                if self._pending_seq.get(rid) == versions[rid]:
                    del self._pending[rid], self._pending_seq[rid]
            self._lock.notify_all()

    def _ensure_writer_locked(self) -> None:
        if self._dispatcher is None:
            self._dispatcher = threading.Thread(target=self._writer_loop, name='llm-trace-router', daemon=True)
            self._dispatcher.start()

    def _writer_loop(self) -> None:
        while True:
            self._writer_wake.wait(timeout=_FLUSH_INTERVAL_SECONDS)
            self._writer_wake.clear()
            while True:
                records, versions = self._snapshot_pending_batch()
                if not records:
                    with self._lock:
                        if self._closed and not self._pending:
                            return
                    if self._owner is not None and time.monotonic() - self._last_prune_request >= _PRUNE_INTERVAL_SECONDS:
                        self._schedule_prune()
                    break
                try:
                    self._commit_batch(records, versions)
                    self._writer_failures = 0
                except Exception as exc:
                    logger.exception('Trace writer failed; retaining pending records')
                    self._writer_failures += 1
                    if self._writer_failures >= _WRITER_MAX_CONSECUTIVE_FAILURES:
                        with self._lock:
                            self._failure = exc
                            self._lock.notify_all()
                        return
                    break

    def _schedule_prune(self) -> None:
        with self._lock:
            self._last_prune_request = time.monotonic()
            if self._prune_running:
                self._prune_dirty = True
                return
            self._prune_running = True
        try:
            self._prune_pool.submit(self._prune_loop)
        except RuntimeError:  # executor shutdown during interpreter exit
            with self._lock:
                self._prune_running = False
            logger.warning('Trace retention unavailable during shutdown', exc_info=True)

    def _prune_loop(self) -> None:
        while True:
            try:
                self._draining_budget = self._catalog.prune(self._config, self._draining_budget)
            except Exception:
                logger.exception('Trace shard retention deferred')
            with self._lock:
                if self._prune_dirty:
                    self._prune_dirty = False
                else:
                    self._prune_running = False
                    return


def _ensure_schema_columns(conn: sqlite3.Connection) -> None:
    existing = {str(row[1]) for row in conn.execute("PRAGMA table_info(llm_http_traces)")}
    additions = {
        "request_body_redacted": "INTEGER NOT NULL DEFAULT 0",
        "response_body_redacted": "INTEGER NOT NULL DEFAULT 0",
        "upstream_attempts": "TEXT NOT NULL DEFAULT '[]'",
    }
    for name, declaration in additions.items():
        if name not in existing:
            conn.execute(f"ALTER TABLE llm_http_traces ADD COLUMN {name} {declaration}")


def _attempts_to_json(attempts: tuple[LlmHttpTraceUpstreamAttempt, ...]) -> str:
    return json.dumps([_attempt_to_dict(item) for item in attempts], ensure_ascii=False)


def _attempts_from_json(value: Any) -> tuple[LlmHttpTraceUpstreamAttempt, ...]:
    if not isinstance(value, str) or not value:
        return ()
    try:
        items = json.loads(value)
    except (TypeError, json.JSONDecodeError):
        return ()
    if not isinstance(items, list):
        return ()
    result: list[LlmHttpTraceUpstreamAttempt] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        try:
            result.append(_attempt_from_dict(item))
        except (KeyError, TypeError, ValueError):
            continue
    return tuple(result)


def _attempt_to_dict(attempt: LlmHttpTraceUpstreamAttempt) -> dict[str, Any]:
    return {
        "sdk_request_id": attempt.sdk_request_id,
        "attempt_id": attempt.attempt_id,
        "attempt_index": attempt.attempt_index,
        "attempt_kind": attempt.attempt_kind,
        "account_fingerprint": attempt.account_fingerprint,
        "status": attempt.status,
        "method": attempt.method,
        "url": attempt.url,
        "request_headers": attempt.request_headers,
        "request_body_text": attempt.request_body_text,
        "request_body_bytes": attempt.request_body_bytes,
        "request_body_truncated": attempt.request_body_truncated,
        "request_body_redacted": attempt.request_body_redacted,
        "status_code": attempt.status_code,
        "response_headers": attempt.response_headers,
        "response_body_text": attempt.response_body_text,
        "response_body_bytes": attempt.response_body_bytes,
        "response_body_truncated": attempt.response_body_truncated,
        "response_body_redacted": attempt.response_body_redacted,
        "response_content_type": attempt.response_content_type,
        "is_stream": attempt.is_stream,
        "sse_event_count": attempt.sse_event_count,
        "error_type": attempt.error_type,
        "error_message": attempt.error_message,
        "started_at": _datetime_to_text(attempt.started_at),
        "completed_at": _datetime_to_text(attempt.completed_at) if attempt.completed_at is not None else None,
        "duration_ms": attempt.duration_ms,
        "raw_request_text": attempt.raw_request_text,
        "raw_response_text": attempt.raw_response_text,
        "lifecycle_events": [_lifecycle_to_dict(item) for item in attempt.lifecycle_events],
        "lifecycle_event_count": attempt.lifecycle_event_count,
        "lifecycle_truncated": attempt.lifecycle_truncated,
        "account_id": attempt.account_id,
        "request_header_pairs": [list(item) for item in attempt.request_header_pairs],
        "request_body_base64": attempt.request_body_base64,
        "response_header_pairs": [list(item) for item in attempt.response_header_pairs],
        "response_body_chunks_base64": list(attempt.response_body_chunks_base64),
        "sse_frames_base64": list(attempt.sse_frames_base64),
        "sse_data_base64": list(attempt.sse_data_base64),
        "sse_frame_bytes": attempt.sse_frame_bytes,
        "sse_data_bytes": attempt.sse_data_bytes,
        "terminal_error": attempt.terminal_error,
        "callback_events": list(attempt.callback_events),
        "capture_complete": attempt.capture_complete,
        "capture_error": attempt.capture_error,
        "capture_source": attempt.capture_source,
        "socket_level_wire": attempt.socket_level_wire,
    }


def _attempt_from_dict(value: dict[str, Any]) -> LlmHttpTraceUpstreamAttempt:
    lifecycle = value.get("lifecycle_events")
    return LlmHttpTraceUpstreamAttempt(
        sdk_request_id=str(value["sdk_request_id"]),
        attempt_id=str(value["attempt_id"]),
        attempt_index=int(value["attempt_index"]),
        attempt_kind=str(value["attempt_kind"]),
        account_fingerprint=_optional_text(value.get("account_fingerprint")),
        status=str(value["status"]),
        method=str(value["method"]),
        url=str(value["url"]),
        request_headers=_string_dict(value.get("request_headers")),
        request_body_text=str(value.get("request_body_text") or ""),
        request_body_bytes=int(value.get("request_body_bytes") or 0),
        request_body_truncated=bool(value.get("request_body_truncated")),
        request_body_redacted=bool(value.get("request_body_redacted")),
        status_code=int(value["status_code"]) if value.get("status_code") is not None else None,
        response_headers=_string_dict(value.get("response_headers")),
        response_body_text=_optional_text(value.get("response_body_text")),
        response_body_bytes=int(value.get("response_body_bytes") or 0),
        response_body_truncated=bool(value.get("response_body_truncated")),
        response_body_redacted=bool(value.get("response_body_redacted")),
        response_content_type=_optional_text(value.get("response_content_type")),
        is_stream=bool(value.get("is_stream")),
        sse_event_count=int(value.get("sse_event_count") or 0),
        error_type=_optional_text(value.get("error_type")),
        error_message=_optional_text(value.get("error_message")),
        started_at=_text_to_datetime(str(value["started_at"])),
        completed_at=(
            _text_to_datetime(str(value["completed_at"]))
            if value.get("completed_at") is not None
            else None
        ),
        duration_ms=int(value["duration_ms"]) if value.get("duration_ms") is not None else None,
        raw_request_text=_optional_text(value.get("raw_request_text")),
        raw_response_text=_optional_text(value.get("raw_response_text")),
        lifecycle_events=tuple(
            _lifecycle_from_dict(item)
            for item in lifecycle or ()
            if isinstance(item, dict)
        ),
        lifecycle_event_count=int(value.get("lifecycle_event_count") or 0),
        lifecycle_truncated=bool(value.get("lifecycle_truncated")),
        account_id=_optional_text(value.get("account_id")),
        request_header_pairs=_header_pairs(value.get("request_header_pairs")),
        request_body_base64=_optional_text(value.get("request_body_base64")),
        response_header_pairs=_header_pairs(value.get("response_header_pairs")),
        response_body_chunks_base64=_string_tuple(value.get("response_body_chunks_base64")),
        sse_frames_base64=_string_tuple(value.get("sse_frames_base64")),
        sse_data_base64=_optional_string_tuple(value.get("sse_data_base64")),
        sse_frame_bytes=int(value.get("sse_frame_bytes") or 0),
        sse_data_bytes=int(value.get("sse_data_bytes") or 0),
        terminal_error=value.get("terminal_error") if isinstance(value.get("terminal_error"), dict) else None,
        callback_events=tuple(item for item in (value.get("callback_events") or ()) if isinstance(item, dict)),
        capture_complete=bool(value.get("capture_complete")),
        capture_error=_optional_text(value.get("capture_error")),
        capture_source=str(value.get("capture_source") or "unknown"),
        socket_level_wire=(
            bool(value["socket_level_wire"])
            if value.get("socket_level_wire") is not None
            else None
        ),
    )


def _lifecycle_to_dict(event: LlmHttpTraceLifecycleEvent) -> dict[str, Any]:
    return {
        "sequence": event.sequence,
        "kind": event.kind,
        "timestamp": _datetime_to_text(event.timestamp),
        "redacted": event.redacted,
        "byte_count": event.byte_count,
        "data_byte_count": event.data_byte_count,
        "status": event.status,
        "error_code": event.error_code,
    }


def _lifecycle_from_dict(value: dict[str, Any]) -> LlmHttpTraceLifecycleEvent:
    return LlmHttpTraceLifecycleEvent(
        sequence=int(value["sequence"]),
        kind=str(value["kind"]),
        timestamp=_text_to_datetime(str(value["timestamp"])),
        redacted=bool(value.get("redacted")),
        byte_count=int(value["byte_count"]) if value.get("byte_count") is not None else None,
        data_byte_count=(
            int(value["data_byte_count"])
            if value.get("data_byte_count") is not None
            else None
        ),
        status=_optional_text(value.get("status")),
        error_code=_optional_text(value.get("error_code")),
    )


def _string_dict(value: Any) -> dict[str, str]:
    if not isinstance(value, dict):
        return {}
    return {str(key): str(item) for key, item in value.items()}


def _header_pairs(value: Any) -> tuple[tuple[str, str], ...]:
    return tuple(
        (str(item[0]), str(item[1]))
        for item in (value or ())
        if isinstance(item, (list, tuple)) and len(item) >= 2
    )


def _string_tuple(value: Any) -> tuple[str, ...]:
    return tuple(str(item) for item in (value or ()) if item is not None)


def _optional_string_tuple(value: Any) -> tuple[str | None, ...]:
    return tuple(None if item is None else str(item) for item in (value or ()))


def _optional_text(value: Any) -> str | None:
    return None if value is None else str(value)


def _record_to_row(record: LlmHttpTraceRecord) -> tuple[Any, ...]:
    # 大文本去重：raw 与正文完全相同时只存正文一份，读回时回填，消除双倍大字段写盘。
    raw_request_text = record.raw_request_text
    if raw_request_text is not None and raw_request_text == record.request_body_text:
        raw_request_text = None
    raw_response_text = record.raw_response_text
    if raw_response_text is not None and raw_response_text == record.response_body_text:
        raw_response_text = None
    return (
        record.llm_request_id,
        record.llm_call_id,
        record.conversation_id,
        record.task_id,
        record.instance_id,
        record.trace_id,
        record.provider_id,
        record.binding_id,
        record.model_id,
        record.model_alias,
        record.api_format,
        record.candidate_index,
        record.api_key_index,
        record.retry_index,
        record.attempt_count,
        record.status,
        record.method,
        record.url,
        json.dumps(record.request_headers, ensure_ascii=False),
        record.request_body_text,
        record.request_body_bytes,
        1 if record.request_body_truncated else 0,
        record.status_code,
        json.dumps(record.response_headers, ensure_ascii=False),
        record.response_body_text,
        record.response_body_bytes,
        1 if record.response_body_truncated else 0,
        record.response_content_type,
        1 if record.is_stream else 0,
        record.sse_event_count,
        record.error_type,
        record.error_message,
        _datetime_to_text(record.started_at),
        _datetime_to_text(record.completed_at) if record.completed_at is not None else None,
        record.duration_ms,
        raw_request_text,
        raw_response_text,
        1 if record.request_body_redacted else 0,
        1 if record.response_body_redacted else 0,
        _attempts_to_json(record.upstream_attempts),
    )


def _row_to_record(row: tuple[Any, ...]) -> LlmHttpTraceRecord:
    return LlmHttpTraceRecord(
        llm_request_id=row[0],
        llm_call_id=row[1],
        conversation_id=row[2],
        task_id=row[3],
        instance_id=row[4],
        trace_id=row[5],
        provider_id=row[6],
        binding_id=row[7],
        model_id=row[8],
        model_alias=row[9],
        api_format=row[10],
        candidate_index=row[11],
        api_key_index=row[12],
        retry_index=row[13],
        attempt_count=row[14],
        status=row[15],
        method=row[16],
        url=row[17],
        request_headers=json.loads(row[18]),
        request_body_text=row[19],
        request_body_bytes=int(row[20]),
        request_body_truncated=bool(row[21]),
        status_code=row[22],
        response_headers=json.loads(row[23]),
        response_body_text=row[24],
        response_body_bytes=int(row[25]),
        response_body_truncated=bool(row[26]),
        response_content_type=row[27],
        is_stream=bool(row[28]),
        sse_event_count=row[29],
        error_type=row[30],
        error_message=row[31],
        started_at=_text_to_datetime(row[32]),
        completed_at=_text_to_datetime(row[33]) if row[33] is not None else None,
        duration_ms=row[34],
        # 读回填：raw 列为 NULL 时表示与正文完全相同（写入侧去重），回填正文保持语义不变。
        raw_request_text=row[35] if row[35] is not None else row[19],
        raw_response_text=row[36] if row[36] is not None else row[24],
        request_body_redacted=bool(row[37]),
        response_body_redacted=bool(row[38]),
        upstream_attempts=_attempts_from_json(row[39]),
    )


def _datetime_to_text(value: datetime) -> str:
    return value.isoformat()


def _text_to_datetime(value: str) -> datetime:
    return datetime.fromisoformat(value)
