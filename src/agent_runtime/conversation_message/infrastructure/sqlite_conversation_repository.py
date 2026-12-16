"""SQLite metadata and reference configuration, live JSONL and append-only audit."""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import sqlite3
import sys
import threading
import uuid
import weakref
import zlib
from collections import OrderedDict, deque
from collections.abc import AsyncIterator, Callable, Collection
from contextlib import asynccontextmanager, suppress
from dataclasses import asdict, dataclass
from pathlib import Path
from threading import RLock
from typing import Any, TypeVar

from agent_runtime.file_resource.north_gateway.resource_access_contracts import call_file_resource_async
from agent_runtime.file_resource.shared_service import resolve_file_resource_service
from agent_runtime.file_io.file_io_models import CallContext as FileIoCallContext
from agent_runtime.file_io.file_io_models import Durability
from agent_runtime.sqlite_engine import (
    CallContext as SqliteCallContext,
    DatabaseHandle,
    DatabaseProfile,
    DatabaseTier,
    ReadLane,
    SqliteEngineService,
    WriteReceipt,
)

from ..message.message_codec import (
    json_line_to_message,
    message_to_json_line,
    part_from_dict,
    part_to_dict,
)
from ..message.models import (
    Conversation,
    ConversationState,
    Message,
    MessageHistory,
    ToolResultPart,
    conversation_resource_ids,
)
from ...infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from ...infrastructure.sqlite_maintenance import configure_sqlite_connection
from ...infrastructure import sqlite_projection_source as projections
from ...infrastructure.projection_fact import ProjectionFact, ProjectionRelay

_T = TypeVar("_T")
_AuditIndex = dict[str, bytes]
_INDEX_BUDGET = 64 * 1024 * 1024  # Per projection: audit digests and decoded live facts.
_FILE_IO_CALLER_BUCKETS = 16

class _WeightedLRU:
    def __init__(self, budget):
        self.budget = budget
        self.weight = 0
        self._entries = OrderedDict()
        self._guard = threading.Lock()

    def get(self, key):
        with self._guard:
            entry = self._entries.get(key)
            if entry is not None:
                self._entries.move_to_end(key)
                return entry[0]
        return None

    def put(self, key, value, weight):
        with self._guard:
            old = self._entries.pop(key, None)
            if old is not None:
                self.weight -= old[1]
            if weight > self.budget:
                return
            self._entries[key] = (value, weight)
            self.weight += weight
            while self.weight > self.budget:
                _, (_, removed) = self._entries.popitem(last=False)
                self.weight -= removed

    def pop(self, key, default=None):
        with self._guard:
            old = self._entries.pop(key, None)
            if old is not None:
                self.weight -= old[1]
                return old[0]
        return default

    def pop_matching(self, predicate: Callable[[Any], bool]) -> int:
        with self._guard:
            matched_keys = [key for key in self._entries if predicate(key)]
            for key in matched_keys:
                old = self._entries.pop(key, None)
                if old is not None:
                    self.weight = max(0, self.weight - old[1])
            return len(matched_keys)

    def clear(self):
        with self._guard:
            self._entries.clear()
            self.weight = 0

_LIST_BY_FIELDS = frozenset({"task_id", "thread_id", "agent_id", "agent_instance_id"})

_SCHEMA_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS conversations (
        id TEXT PRIMARY KEY,
        task_id TEXT NOT NULL,
        thread_id TEXT NOT NULL,
        agent_id TEXT NOT NULL,
        agent_instance_id TEXT NOT NULL
    )
    """,
    '''CREATE TABLE IF NOT EXISTS history_redo (
        conversation_id TEXT PRIMARY KEY REFERENCES conversations(id) ON DELETE RESTRICT,
        task_id TEXT NOT NULL, audit_offset INTEGER NOT NULL, audit_delta BLOB NOT NULL,
        live_offset INTEGER NOT NULL, live_delta BLOB
    ) WITHOUT ROWID''',
    "CREATE INDEX IF NOT EXISTS idx_conv_task ON conversations(task_id)",
    "CREATE INDEX IF NOT EXISTS idx_conv_thread ON conversations(thread_id)",
    "CREATE INDEX IF NOT EXISTS idx_conv_agent ON conversations(agent_id)",
    "CREATE INDEX IF NOT EXISTS idx_conv_agent_instance ON conversations(agent_instance_id)",
    """
    CREATE TABLE IF NOT EXISTS conversation_state (
        conversation_id TEXT PRIMARY KEY REFERENCES conversations(id) ON DELETE CASCADE,
        providers TEXT NOT NULL,
        vendors TEXT NOT NULL,
        modalities TEXT NOT NULL,
        image_count INTEGER NOT NULL,
        pdf_page_count INTEGER NOT NULL,
        audio_duration_seconds REAL NOT NULL DEFAULT 0,
        video_duration_seconds REAL NOT NULL DEFAULT 0,
        last_context_usage TEXT,
        focus_state TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS provider_state (
        conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
        provider TEXT NOT NULL,
        state TEXT NOT NULL,
        PRIMARY KEY(conversation_id, provider)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS pending_tool_results (
        conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
        assistant_message_index INTEGER NOT NULL,
        tool_use_id TEXT NOT NULL,
        result_part TEXT NOT NULL,
        PRIMARY KEY(conversation_id, assistant_message_index, tool_use_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS conversation_configuration (
        conversation_id TEXT PRIMARY KEY REFERENCES conversations(id) ON DELETE CASCADE,
        general_system_prompt_template_id TEXT NOT NULL,
        tool_ids TEXT NOT NULL
    )
    """,
)

_SCHEMA = ";\n".join(stmt.strip() for stmt in _SCHEMA_STATEMENTS) + ";"


def _init_conversation_schema(conn: sqlite3.Connection) -> None:
    """Create conversation tables and indexes inside caller transaction."""
    projections.init_projection_schema(conn)
    for stmt in _SCHEMA_STATEMENTS:
        conn.execute(stmt)


def _row_dict(columns: tuple[str, ...], row: tuple[Any, ...]) -> dict[str, Any]:
    return {col: row[idx] for idx, col in enumerate(columns)}


def _exec_upsert_state(conn: sqlite3.Connection, cid: str, state: ConversationState) -> None:
    values = asdict(state)
    for key in ("providers", "vendors", "modalities", "last_context_usage", "focus_state"):
        values[key] = json.dumps(values[key], ensure_ascii=False) if values[key] is not None else None
    keys = tuple(values)
    columns = ",".join(("conversation_id", *keys))
    placeholders = ",".join("?" for _ in range(len(keys) + 1))
    conn.execute(
        f"INSERT OR REPLACE INTO conversation_state({columns}) VALUES ({placeholders})",
        (cid, *(values[key] for key in keys)),
    )


def _exec_save_configuration_and_providers(conn: sqlite3.Connection, conv: Conversation) -> None:
    conn.execute(
        "INSERT OR REPLACE INTO conversation_configuration(conversation_id,general_system_prompt_template_id,tool_ids) "
        "VALUES (?,?,?)",
        (conv.id, conv.general_system_prompt_template_id, json.dumps(conv.tool_ids, ensure_ascii=False)),
    )
    conn.execute("DELETE FROM provider_state WHERE conversation_id=?", (conv.id,))
    if conv.provider_state:
        conn.executemany(
            "INSERT INTO provider_state VALUES (?,?,?)",
            [(conv.id, key, json.dumps(value, ensure_ascii=False)) for key, value in conv.provider_state.items()],
        )


def _exec_save_metadata(conn: sqlite3.Connection, conv: Conversation) -> None:
    _exec_upsert_state(conn, conv.id, conv.state)
    _exec_save_configuration_and_providers(conn, conv)


def _exec_create_conversation(
    conn: sqlite3.Connection,
    conv: Conversation,
    *,
    task_id: str,
    thread_id: str,
    agent_id: str,
    agent_instance_id: str,
) -> None:
    conn.execute(
        "INSERT INTO conversations(id,task_id,thread_id,agent_id,agent_instance_id) VALUES (?,?,?,?,?)",
        (conv.id, task_id, thread_id, agent_id, agent_instance_id),
    )
    _exec_save_metadata(conn, conv)


def _exec_save_provider_state(conn: sqlite3.Connection, conversation_id: str, provider: str, state: Any) -> None:
    conn.execute(
        "INSERT OR REPLACE INTO provider_state VALUES (?,?,?)",
        (conversation_id, provider, json.dumps(state, ensure_ascii=False)),
    )


def _exec_save_pending_tool_result(
    conn: sqlite3.Connection,
    conversation_id: str,
    assistant_message_index: int,
    result_part: ToolResultPart,
) -> None:
    conn.execute(
        "INSERT OR REPLACE INTO pending_tool_results(conversation_id,assistant_message_index,tool_use_id,result_part) "
        "VALUES (?,?,?,?)",
        (
            conversation_id,
            assistant_message_index,
            result_part.tool_use_id,
            json.dumps(part_to_dict(result_part), ensure_ascii=False),
        ),
    )


def _exec_clear_pending_tool_results(
    conn: sqlite3.Connection,
    conversation_id: str,
    assistant_message_index: int,
) -> None:
    conn.execute(
        "DELETE FROM pending_tool_results WHERE conversation_id=? AND assistant_message_index=?",
        (conversation_id, assistant_message_index),
    )


def _build_conversation_from_rows(
    conversation_id: str,
    joined_row: dict[str, Any] | None,
    provider_rows: list[tuple[str, str]],
    messages: tuple[list[Message], object],
) -> Conversation:
    if joined_row is None:
        raise KeyError(conversation_id)
    if joined_row["cfg_id"] is None:
        raise KeyError(f"Configuration missing for conversation: {conversation_id}")
    if joined_row["st_id"] is None:
        raise KeyError(f"State missing for conversation: {conversation_id}")
    state_values = {
        key: joined_row[key]
        for key in (
            "providers",
            "vendors",
            "modalities",
            "image_count",
            "pdf_page_count",
            "audio_duration_seconds",
            "video_duration_seconds",
            "last_context_usage",
            "focus_state",
        )
    }
    for key in ("providers", "vendors", "modalities", "last_context_usage", "focus_state"):
        state_values[key] = json.loads(state_values[key]) if state_values[key] is not None else None
    facts, version = messages
    conv = Conversation(
        id=conversation_id,
        general_system_prompt_template_id=joined_row["general_system_prompt_template_id"],
        tool_ids=tuple(json.loads(joined_row["tool_ids"])),
        messages=facts,
        state=ConversationState(**state_values),
        provider_state={provider: json.loads(raw_state) for provider, raw_state in provider_rows},
    )
    conv.messages.storage_base = version, len(facts)
    return conv


def _stamp(stat):
    if stat is None:
        return None
    if isinstance(stat, os.stat_result):
        return stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns, stat.st_dev, stat.st_ino
    return stat.size, stat.mtime_ns, stat.ctime_ns, stat.dev, stat.ino


def _disk_stamp(path):
    try:
        return _stamp(path.stat())
    except FileNotFoundError:
        return None


def _decode_live_file(data):
    return [json_line_to_message(s) for line in data.decode('utf-8').split('\n') if (s := line.strip())]


@dataclass(frozen=True, slots=True)
class _Audit:
    stamp: tuple | None
    lines: _AuditIndex
    weight: int
    terminated: bool = True


@dataclass(frozen=True, slots=True)
class _Live:
    stamp: tuple
    audit_stamp: tuple | None
    version: object
    count: int
    decoded: list[Message] | None = None
    terminated: bool = True

    @property
    def weight(self):
        # Conservative charge in serialized bytes plus object/container overhead.
        return 512 + (2 * self.stamp[0] + 256 * self.count if self.decoded is not None else 0)


@dataclass(slots=True)
class _FileLog:
    key: tuple[str, str]
    path: Path
    audit: _Audit
    updates: _AuditIndex
    weight: int
    additions: bytes
    previous: _Live | None
    live_stamp: tuple | None
    append: bool
    data: bytes | None
    suffix: bool
    facts: tuple[Message, ...]
    count: int
    token: object
    terminated: bool
    journaled: bool = False


def _canonical_fact_digest(value: object) -> bytes:
    """Return a compact 32-byte canonical SHA-256 digest for immutable fact verification."""
    encoded = json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return hashlib.sha256(encoded).digest()


def _index_weight(lines: _AuditIndex) -> int:
    return sum(128 + sys.getsizeof(k) + sys.getsizeof(v) for k, v in lines.items())


def _encode_file_log(key, path, audit_stamp, audit, raw_audit, live, live_stamp, raw_live,
                     suffix, facts, count, token):
    # No published cache is mutated by a cancellable codec worker.
    if audit is None:
        base: _AuditIndex = {}
        for line in raw_audit.decode('utf-8').split('\n'):
            if line := line.strip():
                value = json.loads(line)
                identity = value['message_id']
                digest = _canonical_fact_digest(value)
                previous = base.setdefault(identity, digest)
                if previous != digest:
                    raise ValueError(f'Message identity reused for changed facts: {identity}')
        audit = _Audit(audit_stamp, base, 512 + _index_weight(base), not raw_audit or raw_audit.endswith(b'\n'))
    updates: _AuditIndex = {}
    lines, additions = [], []
    for msg in facts:
        line = message_to_json_line(msg)
        lines.append(line)
        digest = _canonical_fact_digest(json.loads(line))
        old = updates[msg.message_id] if msg.message_id in updates else audit.lines.get(msg.message_id)
        if old is None:
            updates[msg.message_id] = digest
            additions.append(line)
        elif old != digest:
            raise ValueError(f'Message identity reused for changed facts: {msg.message_id}')
    append = suffix
    if not suffix and raw_live is not None:
        previous = [s for row in raw_live.decode('utf-8').split('\n') if (s := row.strip())]
        if len(previous) <= len(lines) and previous == lines[:len(previous)]:
            append = True
            lines = lines[len(previous):]
    terminated = (live.terminated if suffix else not raw_live or raw_live.endswith(b'\n'))
    def encode(rows, prepend_separator=False):
        return (('\n' if prepend_separator else '') + ''.join(line + '\n' for line in rows)).encode('utf-8')
    data = None if append and not lines else encode(lines, append and not terminated)
    audit_bytes = encode(additions, bool(additions) and not audit.terminated)
    return _FileLog(key, path, audit, updates, audit.weight + _index_weight(updates), audit_bytes,
                    live, live_stamp, append, data, suffix, facts, count, token, data is not None or terminated)


_REDO_SQL = ('SELECT task_id,audit_offset,audit_delta,live_offset,live_delta '
             'FROM history_redo WHERE conversation_id=?')
_REDO_DONE = 'DELETE FROM history_redo WHERE conversation_id=?'


def _journal_history(conn: sqlite3.Connection, plan: _FileLog) -> None:
    task, cid = plan.key
    conn.execute('INSERT INTO history_redo VALUES (?,?,?,?,?,?)', (
        cid, task, plan.audit.stamp[0] if plan.audit.stamp else 0, plan.additions,
        (plan.live_stamp[0] if plan.live_stamp else 0) if plan.append else -1, plan.data,
    ))


def _redo_bytes(old: bytes, offset: int, delta: bytes) -> bytes:
    if offset == -1:  # An atomic replacement, not an append.
        return delta
    if len(old) < offset or not delta.startswith(old[offset:]):
        raise RuntimeError('Conversation journal does not match the on-disk suffix')
    return old[:offset] + delta


async def _history_codec(operation: str, fn: Callable[..., _T], *args: Any) -> _T:
    return await monitored_to_thread(fn, *args, operation=f'conversation_repo.{operation}',
                                     caller='SqliteConversationRepository', pool=BlockingPool.CPU_RENDER)


async def _finish_commit(awaitable) -> None:
    """Cancellation may abandon preparation, but not an admitted SQL/audit/live write."""
    commit = asyncio.create_task(awaitable)
    try:
        await asyncio.shield(commit)
    except asyncio.CancelledError:
        # A thread or queued append cannot be stopped by cancelling its awaiting task.
        # Do not let the next lease observe/replay a partially committed pair of files.
        while not commit.done():
            try:
                await asyncio.shield(commit)
            except asyncio.CancelledError:
                continue
        if not commit.cancelled():
            commit.result()
        raise


class _AsyncRWLock:
    """Loop-local FIFO lock: grant adjacent readers together, never past a writer."""

    def __init__(self) -> None:
        self._readers = 0
        self._writer_active = False
        self._waiting_writers = 0
        self._waiters: deque[tuple[str, asyncio.Future[None]]] = deque()

    async def acquire_read(self) -> None:
        if not self._writer_active and self._waiting_writers == 0 and not self._waiters:
            self._readers += 1
            return
        await self._wait("r")

    async def acquire_write(self) -> None:
        if not self._writer_active and self._readers == 0 and not self._waiters:
            self._writer_active = True
            return
        await self._wait("w")

    async def _wait(self, mode: str) -> None:
        fut = asyncio.get_running_loop().create_future()
        waiter = (mode, fut)
        self._waiters.append(waiter)
        if mode == "w":
            self._waiting_writers += 1
        try:
            await fut
        except asyncio.CancelledError:
            if fut.done() and not fut.cancelled():
                # Ownership was already reserved by _wake_next, before we resumed.
                if mode == "r":
                    self.release_read()
                else:
                    self.release_write()
            else:
                try:
                    self._waiters.remove(waiter)
                except ValueError:
                    pass  # _wake_next already discarded this cancelled future.
                else:
                    if mode == "w":
                        self._waiting_writers -= 1
                self._wake_next()
            raise

    def _wake_next(self) -> None:
        while self._waiters and not self._writer_active:
            mode, fut = self._waiters[0]
            if mode == "w" and self._readers and not fut.cancelled():
                return
            self._waiters.popleft()
            if mode == "w":
                self._waiting_writers -= 1
            if fut.cancelled():
                continue
            if mode == "w":
                self._writer_active = True
            else:
                self._readers += 1
            fut.set_result(None)

    def release_read(self) -> None:
        if not self._readers:
            raise RuntimeError("read lock not held")
        self._readers -= 1
        self._wake_next()

    def release_write(self) -> None:
        if not self._writer_active:
            raise RuntimeError("write lock not held")
        self._writer_active = False
        self._wake_next()

    @asynccontextmanager
    async def read_lock(self) -> AsyncIterator[None]:
        await self.acquire_read()
        try:
            yield
        finally:
            self.release_read()

    @asynccontextmanager
    async def write_lock(self) -> AsyncIterator[None]:
        await self.acquire_write()
        try:
            yield
        finally:
            self.release_write()


class SqliteConversationRepository:
    def __init__(
        self,
        data_dir: str | Path,
        file_resource_service_getter: Any | None = None,
        *,
        sqlite_engine: SqliteEngineService | None = None,
        file_io_service: Any | None = None,
        db_id: str = "conversations",
    ) -> None:
        self._data_dir = Path(data_dir)
        self._data_dir.mkdir(parents=True, exist_ok=True)
        self._db_path = (self._data_dir / "conversations.db").expanduser().resolve()
        self._lock = RLock()
        self._conv_locks_guard = threading.Lock()
        self._conv_locks_by_loop: weakref.WeakKeyDictionary[
            asyncio.AbstractEventLoop,
            weakref.WeakValueDictionary[str, _AsyncRWLock],
        ] = weakref.WeakKeyDictionary()
        self._sqlite_engine = sqlite_engine
        self._file_io_service = file_io_service
        self._db: DatabaseHandle | None = None
        self._conn: sqlite3.Connection | None = None
        self._initialized = False
        self._last_write_epoch = 0
        self._message_log_seen = _WeightedLRU(_INDEX_BUDGET)
        self._messages_file_lines = _WeightedLRU(_INDEX_BUDGET)
        self._file_resource_service_getter = file_resource_service_getter
        self._relay: ProjectionRelay | None = None
        self._redo_pending: set[str] = set()
        self._redo_loaded = False
        self._redo_loading = asyncio.Lock()

        if sqlite_engine is not None:
            if db_id in sqlite_engine.list_databases():
                if sqlite_engine.get_profile(db_id).resolved_path == self._db_path:
                    self._db = sqlite_engine.get_database(db_id)
                else:
                    unique_id = f"{db_id}:{uuid.uuid4().hex[:8]}"
                    self._db = sqlite_engine.register_database(
                        DatabaseProfile(
                            db_id=unique_id,
                            path=self._db_path,
                            tier=DatabaseTier.HOT,
                            foreign_keys=True,
                            schema_initializer=_init_conversation_schema,
                        )
                    )
            else:
                self._db = sqlite_engine.register_database(
                    DatabaseProfile(
                        db_id=db_id,
                        path=self._db_path,
                        tier=DatabaseTier.HOT,
                        foreign_keys=True,
                        schema_initializer=_init_conversation_schema,
                    )
                )
        else:
            conn = sqlite3.connect(str(self._db_path), timeout=30, check_same_thread=False)
            conn.row_factory = sqlite3.Row
            configure_sqlite_connection(conn)
            conn.execute("PRAGMA foreign_keys=ON")
            _init_conversation_schema(conn)
            conn.commit()
            self._conn = conn
            self._initialized = True

    @staticmethod
    def _sql_ctx(operation: str) -> SqliteCallContext:
        return SqliteCallContext(caller_id="conversation_repository", operation_name=operation)

    @staticmethod
    def _fio_ctx(conversation_id: str | None = None) -> FileIoCallContext:
        if conversation_id:
            bucket = zlib.crc32(conversation_id.encode("utf-8")) % _FILE_IO_CALLER_BUCKETS
            return FileIoCallContext(caller_id=f"conversation_repository:{bucket}")
        return FileIoCallContext(caller_id="conversation_repository")

    def _record_write_receipt(self, receipt: WriteReceipt) -> None:
        self._initialized = True
        if receipt.write_epoch > self._last_write_epoch:
            self._last_write_epoch = receipt.write_epoch

    def _min_epoch(self) -> int | None:
        return self._last_write_epoch or None

    async def _ensure_initialized(self) -> None:
        if self._db is not None and not self._initialized:
            await self._db.ensure_initialized()
            self._initialized = True

    async def _run_write_tx(self, operation: str, fn: Callable[[sqlite3.Connection], _T]) -> _T:
        assert self._db is not None
        result, receipt = await self._db.write_transaction(fn, ctx=self._sql_ctx(operation))
        self._record_write_receipt(receipt)
        return result

    async def _run_write_sql(self, operation: str, sql: str, params: tuple[Any, ...]) -> None:
        assert self._db is not None
        receipt = await self._db.execute_write(sql, params, ctx=self._sql_ctx(operation))
        self._record_write_receipt(receipt)

    def _conversation_lock(self, conversation_id: str) -> _AsyncRWLock:
        loop = asyncio.get_running_loop()
        with self._conv_locks_guard:
            locks = self._conv_locks_by_loop.get(loop)
            if locks is None:
                locks = weakref.WeakValueDictionary()
                self._conv_locks_by_loop[loop] = locks
            lock = locks.get(conversation_id)
            if lock is None:
                lock = _AsyncRWLock()
                locks[conversation_id] = lock
            return lock

    def _resolve_file_resource_service(self) -> Any | None:
        getter = self._file_resource_service_getter
        if getter is None:
            try:
                from agent_runtime.file_resource.shared_service import get_shared_file_resource_service

                getter = get_shared_file_resource_service
            except Exception:
                return None
        try:
            return getter()
        except Exception:
            return None

    def _bind_conversation_file_resources(self, conv: Conversation) -> None:
        resource_ids = conversation_resource_ids(conv)
        if not resource_ids:
            return
        service = self._resolve_file_resource_service()
        if service is not None and hasattr(service, "bind_conversation_resources"):
            try:
                service.bind_conversation_resources(conv.id, resource_ids)
            except Exception:
                pass

    async def _bind_conversation_file_resources_async(self, conv: Conversation, task_id: str) -> None:
        ids = conversation_resource_ids(conv)
        if ids:
            await self._touch_resource_bindings('bind_conversation_resources', conv.id, ids, task_id)

    async def _touch_resource_bindings(self, operation: str, conversation_id: str, *args: Any) -> None:
        try:
            service = await resolve_file_resource_service(self._file_resource_service_getter, caller='conversation_repository')
            if service is not None:
                if operation == 'bind_conversation_resources' and not hasattr(service, 'areclamation_page'):
                    args = args[:1]
                await call_file_resource_async(service, operation, conversation_id, *args, caller='conversation_repository')
                # Binding runs outside the conversation lock. A delete can have
                # committed and released its references before this late bind.
                if (operation == 'bind_conversation_resources' and len(args) == 2
                        and await self._get_task_id_async(conversation_id) is None):
                    await call_file_resource_async(service, 'release_conversation_resources', conversation_id,
                                                   caller='conversation_repository')
        except Exception as exc:
            # Ancillary bookkeeping is not part of the conversation transaction. Do not hide cancellation.
            logging.getLogger(__name__).warning('会话资源引用更新失败: operation=%s conversation_id=%s error_type=%s',
                                                operation, conversation_id, type(exc).__name__)

    def _release_conversation_file_resources(self, conversation_id: str) -> None:
        service = self._resolve_file_resource_service()
        if service is not None and hasattr(service, "release_conversation_resources"):
            try:
                service.release_conversation_resources(conversation_id)
            except Exception:
                pass

    async def _release_conversation_file_resources_async(self, conversation_id: str) -> None:
        await self._touch_resource_bindings('release_conversation_resources', conversation_id)

    def close(self) -> None:
        with self._lock:
            self._message_log_seen.clear()
            self._messages_file_lines.clear()
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    async def aclose(self) -> None:
        with self._lock:
            self._message_log_seen.clear()
            self._messages_file_lines.clear()
        if self._db is not None:
            return
        if self._conn is not None:
            await asyncio.to_thread(self.close)

    def evict_task_caches(self, task_ids: Collection[str]) -> int:
        """仅从进程内 LRU 缓存卸载指定任务的会话消息与审计摘要，不修改磁盘持久化数据。"""
        target_ids = frozenset(task_id for task_id in task_ids if isinstance(task_id, str) and task_id)
        if not target_ids:
            return 0
        removed_live = self._messages_file_lines.pop_matching(lambda key: key[0] in target_ids)
        removed_audit = self._message_log_seen.pop_matching(lambda key: key[0] in target_ids)
        return removed_live + removed_audit

    # ── File I/O helpers (async via file_io or off-loop fallback) ───────────

    def _msg_path(self, task_id: str, conversation_id: str) -> Path:
        return self._data_dir / "messages" / task_id / f"{conversation_id}.jsonl"

    def _msg_log_path(self, task_id: str, conversation_id: str) -> Path:
        return self._data_dir / "messages_log" / task_id / f"{conversation_id}.jsonl"

    async def _file_stamp(self, path, *, conversation_id: str | None = None):
        try:
            return _stamp(await self._file_io_service.stat(path, ctx=self._fio_ctx(conversation_id)))
        except FileNotFoundError:
            return None

    def _live_at(self, key, stamp):
        live = self._messages_file_lines.get(key)
        return live if live is not None and live.stamp == stamp else None

    def _cache_live(self, key, live):
        if live.weight > self._messages_file_lines.budget:
            live = _Live(live.stamp, live.audit_stamp, live.version, live.count, None, live.terminated)
        self._messages_file_lines.put(key, live, live.weight)

    def _remember_read(self, key, stamp, facts, terminated):
        live = self._live_at(key, stamp)
        version = live.version if live else object()
        entry = _Live(stamp, live.audit_stamp if live else None, version, len(facts), facts, terminated)
        self._cache_live(key, entry)
        return facts, version

    async def _read_messages_file_async(self, task_id: str, conversation_id: str):
        if self._file_io_service is not None:
            key = task_id, conversation_id
            path = self._msg_path(*key)
            ctx = self._fio_ctx(conversation_id)
            live = self._live_at(key, await self._file_stamp(path, conversation_id=conversation_id))
            if live is not None and live.decoded is not None:
                return live.decoded, live.version
            res = await self._file_io_service.read(path, use_cache=False, ctx=ctx)
            facts = await _history_codec('decode_live_file', _decode_live_file, res.data)
            return self._remember_read(key, _stamp(res.stat), facts, not res.data or res.data.endswith(b'\n'))
        return await monitored_to_thread(
            self._read_messages_file,
            task_id,
            conversation_id,
            operation="conversation_repo.read_messages_file",
            caller="SqliteConversationRepository._read_messages_file_async",
            pool=BlockingPool.FILE_RESOURCE,
            diagnostic_context={"conversation_id": conversation_id, "task_id": task_id},
        )

    def _select_history(self, key, messages, audit_stamp, live_stamp):
        audit = self._message_log_seen.get(key)
        if audit is not None and audit.stamp != audit_stamp:
            audit = None
        live = self._live_at(key, live_stamp)
        tracked = isinstance(messages, MessageHistory)
        while True:
            token = messages.prefix_token if tracked else None
            count = len(messages)
            suffix = bool(tracked and live and audit_stamp is not None and live.audit_stamp == audit_stamp
                          and messages.storage_base == (live.version, live.count) and live.count <= count)
            facts = tuple(messages[live.count:count] if suffix else messages[:count])
            if not tracked or token is messages.prefix_token:
                return audit, live, suffix, facts, count, token

    def _prepare_message_log_sync(self, task_id, conversation_id, messages):
        key = task_id, conversation_id
        path, active = self._msg_log_path(*key), self._msg_path(*key)
        a, b = _disk_stamp(path), _disk_stamp(active)
        audit, live, suffix, facts, count, token = self._select_history(key, messages, a, b)
        if suffix and not facts:
            return None
        raw = path.read_bytes() if a is not None and audit is None else b''
        old = active.read_bytes() if b is not None and not suffix else None
        return _encode_file_log(key, path, a, audit, raw, live, b, old, suffix, facts, count, token)

    def _publish_audit(self, plan, stamp):
        plan.audit.lines.update(plan.updates)
        plan.audit = _Audit(stamp, plan.audit.lines, plan.weight, bool(plan.additions) or plan.audit.terminated)
        self._message_log_seen.put(plan.key, plan.audit, plan.weight)

    def _commit_message_log_sync(self, plan):
        stamp = plan.audit.stamp
        if plan.additions or stamp is None:
            plan.path.parent.mkdir(parents=True, exist_ok=True)
            with plan.path.open('ab') as handle:
                handle.write(plan.additions)
                if plan.journaled:
                    handle.flush()
                    os.fsync(handle.fileno())
            stamp = _disk_stamp(plan.path)
        self._publish_audit(plan, stamp)

    async def _prepare_message_log_async(
        self,
        task_id: str,
        conversation_id: str,
        messages: list[Message],
    ) -> _FileLog | None:
        if self._file_io_service is None:
            return await monitored_to_thread(
                self._prepare_message_log_sync,
                task_id,
                conversation_id,
                messages,
                operation="conversation_repo.prepare_message_log",
                caller="SqliteConversationRepository._prepare_message_log_async",
                pool=BlockingPool.FILE_RESOURCE,
                diagnostic_context={"conversation_id": conversation_id, "task_id": task_id},
            )

        key = task_id, conversation_id
        path, active = self._msg_log_path(*key), self._msg_path(*key)
        ctx = self._fio_ctx(conversation_id)
        a, b = await asyncio.gather(
            self._file_stamp(path, conversation_id=conversation_id),
            self._file_stamp(active, conversation_id=conversation_id),
        )
        audit, live, suffix, facts, count, token = self._select_history(key, messages, a, b)
        if suffix and not facts:
            return None
        raw, old = b'', None
        if a is not None and audit is None:
            res = await self._file_io_service.read(path, use_cache=False, ctx=ctx)
            raw = res.data
        if b is not None and not suffix:
            old = (await self._file_io_service.read(active, use_cache=False, ctx=ctx)).data
        return await _history_codec('encode_file_log', _encode_file_log, key, path, a, audit, raw,
                                    live, b, old, suffix, facts, count, token)

    async def _commit_message_log_async(self, prepared: _FileLog) -> None:
        if self._file_io_service is None:
            cache_key = prepared.key
            await monitored_to_thread(
                self._commit_message_log_sync,
                prepared,
                operation="conversation_repo.commit_message_log",
                caller="SqliteConversationRepository._commit_message_log_async",
                pool=BlockingPool.FILE_RESOURCE,
                diagnostic_context={"conversation_id": cache_key[1], "task_id": cache_key[0]},
            )
            return

        stamp = prepared.audit.stamp
        if prepared.additions or stamp is None:
            receipt = await self._file_io_service.append_bytes(
                prepared.path, prepared.additions,
                durability=Durability.GROUP_SYNC if prepared.journaled else Durability.BUFFERED,
                create_parents=True, compute_hash=False, ctx=self._fio_ctx(prepared.key[1]),
            )
            stamp = _stamp(receipt.stat)
        self._publish_audit(prepared, stamp)

    def _publish_live(self, plan, messages, stamp):
        prior = plan.previous
        version = prior.version if prior and plan.data is None else object()
        decoded = None
        if prior is not None and prior.decoded is not None:
            if plan.suffix:
                decoded = prior.decoded
                decoded.extend(plan.facts)
            elif plan.data is None:
                decoded = prior.decoded
        live = _Live(stamp, plan.audit.stamp, version, plan.count, decoded, plan.terminated)
        self._cache_live(plan.key, live)
        if isinstance(messages, MessageHistory) and messages.prefix_token is plan.token:
            messages.storage_base = version, plan.count

    async def _write_messages_file_async(
        self, task_id: str, conversation_id: str, messages: list[Message], prepared: _FileLog,
    ) -> None:
        if self._file_io_service is None:
            await monitored_to_thread(
                self._write_messages_file,
                messages,
                prepared,
                operation="conversation_repo.write_messages_file",
                caller="SqliteConversationRepository._write_messages_file_async",
                pool=BlockingPool.FILE_RESOURCE,
                diagnostic_context={"conversation_id": conversation_id, "task_id": task_id},
            )
            return

        path = self._msg_path(task_id, conversation_id)
        ctx = self._fio_ctx(conversation_id)
        stamp = prepared.live_stamp
        if prepared.data is not None:
            if prepared.append:
                receipt = await self._file_io_service.append_bytes(
                    path, prepared.data,
                    durability=Durability.GROUP_SYNC if prepared.journaled else Durability.BUFFERED,
                    create_parents=True, compute_hash=False, ctx=ctx)
            else:
                receipt = await self._file_io_service.atomic_write(
                    path, prepared.data, durability=Durability.STRICT_ATOMIC, create_parents=True, ctx=ctx)
            stamp = _stamp(receipt.stat)
        self._publish_live(prepared, messages, stamp)

    async def _delete_messages_file_async(self, task_id: str, conversation_id: str) -> None:
        path = self._msg_path(task_id, conversation_id)
        if self._file_io_service is not None:
            await self._file_io_service.atomic_delete(path, ctx=self._fio_ctx(conversation_id))
            return
        await monitored_to_thread(
            path.unlink,
            missing_ok=True,
            operation="conversation_repo.delete_messages_file",
            caller="SqliteConversationRepository._delete_messages_file_async",
            pool=BlockingPool.FILE_RESOURCE,
            diagnostic_context={"conversation_id": conversation_id, "task_id": task_id},
        )

    # ── Async query helpers for sqlite_engine mode ──────────────────────────

    async def _get_task_id_async(self, conversation_id: str) -> str | None:
        assert self._db is not None
        res = await self._db.query_one(
            "SELECT task_id FROM conversations WHERE id=?",
            (conversation_id,),
            lane=ReadLane.FAST,
            min_write_epoch=self._min_epoch(),
            ctx=self._sql_ctx("conversation.get_task_id"),
        )
        return res.rows[0][0] if res.rows else None

    async def _get_unlocked(self, conversation_id: str) -> Conversation:
        assert self._db is not None
        await self._ensure_initialized()
        meta_res = await self._db.query_one(
            """
            SELECT
                c.id AS conv_id,
                c.task_id AS task_id,
                cfg.conversation_id AS cfg_id,
                cfg.general_system_prompt_template_id AS general_system_prompt_template_id,
                cfg.tool_ids AS tool_ids,
                st.conversation_id AS st_id,
                st.providers AS providers,
                st.vendors AS vendors,
                st.modalities AS modalities,
                st.image_count AS image_count,
                st.pdf_page_count AS pdf_page_count,
                st.audio_duration_seconds AS audio_duration_seconds,
                st.video_duration_seconds AS video_duration_seconds,
                st.last_context_usage AS last_context_usage,
                st.focus_state AS focus_state
            FROM conversations AS c
            LEFT JOIN conversation_configuration AS cfg ON cfg.conversation_id = c.id
            LEFT JOIN conversation_state AS st ON st.conversation_id = c.id
            WHERE c.id = ?
            """,
            (conversation_id,),
            lane=ReadLane.FAST,
            min_write_epoch=self._min_epoch(),
            ctx=self._sql_ctx("conversation.get_meta"),
        )
        if not meta_res.rows:
            raise KeyError(conversation_id)
        joined_row = _row_dict(meta_res.columns, meta_res.rows[0])
        if joined_row["cfg_id"] is None:
            raise KeyError(f"Configuration missing for conversation: {conversation_id}")
        if joined_row["st_id"] is None:
            raise KeyError(f"State missing for conversation: {conversation_id}")
        task_id = joined_row["task_id"]
        providers_res, messages = await asyncio.gather(
            self._db.query_all(
                "SELECT provider,state FROM provider_state WHERE conversation_id=?",
                (conversation_id,),
                lane=ReadLane.FAST,
                min_write_epoch=self._min_epoch(),
                ctx=self._sql_ctx("conversation.get_providers"),
            ),
            self._read_messages_file_async(task_id, conversation_id),
        )
        provider_rows = [(str(row[0]), str(row[1])) for row in providers_res.rows]
        return await _history_codec('decode_conversation_state', _build_conversation_from_rows,
                                    conversation_id, joined_row, provider_rows, messages)

    def _repair_file_sync(self, path: Path, offset: int, delta: bytes) -> None:
        old = path.read_bytes() if offset >= 0 and path.exists() else b''
        data = _redo_bytes(old, offset, delta)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f'.{path.name}.{uuid.uuid4().hex}.tmp')
        try:
            with tmp.open('wb') as out:
                out.write(data)
                out.flush()
                os.fsync(out.fileno())
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)

    def _repair_sync(self, cid: str) -> None:
        assert self._conn is not None
        row = self._conn.execute(_REDO_SQL, (cid,)).fetchone()
        if row is None:
            return
        task, audit_at, audit, live_at, live = row
        self._message_log_seen.pop((task, cid))
        self._messages_file_lines.pop((task, cid))
        self._repair_file_sync(self._msg_log_path(task, cid), audit_at, audit)
        if live is not None:
            self._repair_file_sync(self._msg_path(task, cid), live_at, live)
        with self._conn:
            self._conn.execute(_REDO_DONE, (cid,))

    async def _repair_file(self, path: Path, offset: int, delta: bytes, cid: str) -> None:
        io = self._file_io_service
        if io is None:
            await monitored_to_thread(self._repair_file_sync, path, offset, delta,
                                      caller='conversation', operation='redo_file', pool=BlockingPool.FILE_RESOURCE)
            return
        ctx = self._fio_ctx(cid)
        old = b''
        if offset >= 0 and await self._file_stamp(path, conversation_id=cid) is not None:
            old = (await io.read(path, use_cache=False, ctx=ctx)).data
        data = await _history_codec('redo', _redo_bytes, old, offset, delta)
        await io.atomic_write(path, data, durability=Durability.STRICT_ATOMIC, create_parents=True, ctx=ctx)

    async def _load_redo(self) -> None:
        if self._redo_loaded or self._db is None:
            return
        async with self._redo_loading:
            if not self._redo_loaded:
                await self._ensure_initialized()
                ids = await self._db.query_all('SELECT conversation_id FROM history_redo', (),
                                               lane=ReadLane.FAST, min_write_epoch=self._min_epoch(),
                                               ctx=self._sql_ctx('conversation.redo_list'))
                self._redo_pending.update(row[0] for row in ids.rows)
                self._redo_loaded = True

    async def _repair_unlocked(self, cid: str) -> None:
        assert self._db is not None
        await self._load_redo()
        if cid not in self._redo_pending:
            return
        rows = await self._db.query_one(_REDO_SQL, (cid,), lane=ReadLane.FAST, min_write_epoch=self._min_epoch(),
                                        ctx=self._sql_ctx('conversation.redo'))
        if rows.rows:
            task, audit_at, audit, live_at, live = rows.rows[0]
            self._message_log_seen.pop((task, cid))
            self._messages_file_lines.pop((task, cid))
            await self._repair_file(self._msg_log_path(task, cid), audit_at, audit, cid)
            if live is not None:
                await self._repair_file(self._msg_path(task, cid), live_at, live, cid)
            await self._run_write_sql('conversation.redo_done', _REDO_DONE, (cid,))
        self._redo_pending.discard(cid)

    async def _ensure_materialized(self, cid: str) -> None:
        await self._load_redo()
        if cid in self._redo_pending:
            async with self._conversation_lock(cid).write_lock():
                await _finish_commit(self._repair_unlocked(cid))

    async def _persist_prepared(self, operation, metadata_write, messages, plan, *, creating=False, journal=False):
        if journal and plan is not None:
            plan.journaled = True
            self._redo_pending.add(plan.key[1])
            def prepare(conn):
                metadata_write(conn)
                _journal_history(conn, plan)
            await self._run_write_tx(operation, prepare)
        else:
            await self._run_write_tx(operation, metadata_write)
        if plan is None:
            return
        task_id, conversation_id = plan.key
        try:
            await self._commit_message_log_async(plan)
            await self._write_messages_file_async(task_id, conversation_id, messages, plan)
            if journal:
                await self._run_write_sql('conversation.redo_done', _REDO_DONE, (conversation_id,))
                self._redo_pending.discard(conversation_id)
        except BaseException:
            self._messages_file_lines.pop(plan.key)
            self._message_log_seen.pop(plan.key)
            if creating:
                with suppress(Exception):
                    await self._run_write_sql('conversation.create_rollback',
                                              'DELETE FROM conversations WHERE id=?', (conversation_id,))
                with suppress(Exception):
                    await self._delete_messages_file_async(task_id, conversation_id)
            raise

    def bind_projection(self, relay: ProjectionRelay) -> None:
        self._relay = relay

    async def pending_scenes(self, after: str, limit: int) -> list[str]:
        args = (after, limit)
        if self._db is None:
            def read() -> list[str]:
                with self._lock:
                    assert self._conn is not None
                    return [row[0] for row in self._conn.execute(projections.SCENE_PAGE, args)]
            return await monitored_to_thread(read, caller='conversation', operation='projection_scenes',
                                             pool=BlockingPool.DB_CORE)
        await self._ensure_initialized()
        page = await self._db.query_all(projections.SCENE_PAGE, args, lane=ReadLane.FAST,
                                        min_write_epoch=self._min_epoch(),
                                        ctx=self._sql_ctx('conversation.projection_scenes'))
        return [row[0] for row in page.rows]

    async def next_fact(self, scene_id: str | None = None) -> ProjectionFact | None:
        sql, args = projections.head_query(scene_id)
        if self._db is None:
            def read():
                with self._lock:
                    assert self._conn is not None
                    head = projections.decode_head(self._conn.execute(sql, args).fetchall())
                    if head and head.conversation_id:
                        self._repair_sync(head.conversation_id)
                    return head
            return await monitored_to_thread(read, caller='conversation', operation='pending_projection',
                                             pool=BlockingPool.DB_CORE)
        await self._ensure_initialized()
        result = await self._db.query_one(sql, args, lane=ReadLane.FAST, min_write_epoch=self._min_epoch(),
                                          ctx=self._sql_ctx('conversation.pending_projection'))
        head = projections.decode_head(result.rows)
        if head and head.conversation_id:
            await self._ensure_materialized(head.conversation_id)
        return head

    async def confirm_fact(self, fact: ProjectionFact) -> None:
        if self._db is not None:
            await self._run_write_tx('conversation.confirm_projection', lambda c: projections.confirm_fact(c, fact))
            return
        def confirm():
            assert self._conn is not None
            with self._lock, self._conn:
                projections.confirm_fact(self._conn, fact)
        await monitored_to_thread(confirm, caller='conversation', operation='confirm_projection',
                                  pool=BlockingPool.DB_CORE)

    @staticmethod
    def _save_with_facts(conn, conv, facts):
        _exec_save_metadata(conn, conv)
        if facts:
            scope = conn.execute('SELECT task_id,agent_instance_id FROM conversations WHERE id=?',
                                 (conv.id,)).fetchone()
            for fact in facts:
                if (not scope or fact.conversation_id != conv.id or scope[0] != fact.task_id
                        or (scope[1] and scope[1] != fact.owner) or fact.scene_id != facts[0].scene_id):
                    raise ValueError('Conversation projection scope mismatch')
                projections.append_fact(conn, fact)

    async def _save_unlocked(self, conv: Conversation, facts: tuple[ProjectionFact, ...] = ()) -> str:
        assert self._db is not None
        await self._ensure_initialized()
        await _finish_commit(self._repair_unlocked(conv.id))
        task_id = await self._get_task_id_async(conv.id)
        if task_id is None:
            raise KeyError(conv.id)
        messages = conv.messages
        prepared = await self._prepare_message_log_async(task_id, conv.id, messages)
        await _finish_commit(self._persist_prepared(
            'conversation.save', lambda conn: self._save_with_facts(conn, conv, facts), messages, prepared,
            journal=bool(facts),
        ))
        return task_id

    # ── Public async Repository API ─────────────────────────────────────────

    def _create_sync(
        self,
        conv: Conversation,
        *,
        task_id: str,
        thread_id: str,
        agent_id: str,
        agent_instance_id: str,
    ) -> None:
        assert self._conn is not None
        with self._lock:
            try:
                self._conn.execute(
                    "INSERT INTO conversations(id,task_id,thread_id,agent_id,agent_instance_id) VALUES (?,?,?,?,?)",
                    (conv.id, task_id, thread_id, agent_id, agent_instance_id),
                )
                self._save_metadata(conv)
                self._save_history_sync(task_id, conv)
                self._conn.commit()
            except BaseException:
                self._conn.rollback()
                raise
        self._bind_conversation_file_resources(conv)

    async def create(
        self,
        conv: Conversation,
        *,
        task_id: str,
        thread_id: str,
        agent_id: str,
        agent_instance_id: str,
    ) -> None:
        if self._db is not None:
            async with self._conversation_lock(conv.id).write_lock():
                await self._ensure_initialized()
                messages = conv.messages
                prepared = await self._prepare_message_log_async(task_id, conv.id, messages)
                await _finish_commit(self._persist_prepared(
                    'conversation.create', lambda conn: _exec_create_conversation(
                        conn, conv, task_id=task_id, thread_id=thread_id, agent_id=agent_id,
                        agent_instance_id=agent_instance_id,
                    ), messages, prepared, creating=True,
                ))
            await self._bind_conversation_file_resources_async(conv, task_id)
            return

        await monitored_to_thread(
            self._create_sync,
            conv,
            task_id=task_id,
            thread_id=thread_id,
            agent_id=agent_id,
            agent_instance_id=agent_instance_id,
            operation="conversation_repo.create",
            caller="SqliteConversationRepository.create",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"conversation_id": conv.id, "task_id": task_id},
        )

    def _get_sync(self, conversation_id: str) -> Conversation:
        assert self._conn is not None
        with self._lock:
            self._repair_sync(conversation_id)
            task_id = self._get_task_id(conversation_id)
            if task_id is None:
                raise KeyError(conversation_id)
            config = self._conn.execute(
                "SELECT general_system_prompt_template_id,tool_ids FROM conversation_configuration WHERE conversation_id=?",
                (conversation_id,),
            ).fetchone()
            if config is None:
                raise KeyError(f"Configuration missing for conversation: {conversation_id}")
            row = self._conn.execute(
                "SELECT providers,vendors,modalities,image_count,pdf_page_count,audio_duration_seconds,"
                "video_duration_seconds,last_context_usage,focus_state FROM conversation_state WHERE conversation_id=?",
                (conversation_id,),
            ).fetchone()
            if row is None:
                raise KeyError(f"State missing for conversation: {conversation_id}")
            values = dict(row)
            for key in ("providers", "vendors", "modalities", "last_context_usage", "focus_state"):
                values[key] = json.loads(values[key]) if values[key] is not None else None
            providers = self._conn.execute(
                "SELECT provider,state FROM provider_state WHERE conversation_id=?",
                (conversation_id,),
            ).fetchall()
            facts, version = self._read_messages_file(task_id, conversation_id)
            conv = Conversation(
                id=conversation_id,
                general_system_prompt_template_id=config["general_system_prompt_template_id"],
                tool_ids=tuple(json.loads(config["tool_ids"])),
                messages=facts, state=ConversationState(**values),
                provider_state={r["provider"]: json.loads(r["state"]) for r in providers},
            )
            conv.messages.storage_base = version, len(facts)
            return conv

    async def get(self, conversation_id: str) -> Conversation:
        if self._db is not None:
            while True:
                await self._ensure_materialized(conversation_id)
                async with self._conversation_lock(conversation_id).read_lock():
                    if conversation_id not in self._redo_pending:
                        return await self._get_unlocked(conversation_id)

        return await monitored_to_thread(
            self._get_sync,
            conversation_id,
            operation="conversation_repo.get",
            caller="SqliteConversationRepository.get",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"conversation_id": conversation_id},
        )

    def _save_sync(self, conv: Conversation, facts: tuple[ProjectionFact, ...] = ()) -> None:
        assert self._conn is not None
        with self._lock:
            self._repair_sync(conv.id)
            task_id = self._get_task_id(conv.id)
            if task_id is None:
                raise KeyError(conv.id)
            try:
                plan = self._prepare_message_log_sync(task_id, conv.id, conv.messages)
                self._save_with_facts(self._conn, conv, facts)
                if facts and plan is not None:
                    plan.journaled = True
                    _journal_history(self._conn, plan)
                    self._conn.commit()
                if plan is not None:
                    self._commit_message_log_sync(plan)
                    self._write_messages_file(conv.messages, plan)
                    if facts:
                        self._conn.execute(_REDO_DONE, (conv.id,))
                self._conn.commit()
            except BaseException:
                self._conn.rollback()
                raise
        self._bind_conversation_file_resources(conv)

    async def save_with_projections(self, conv: Conversation, facts: tuple[ProjectionFact, ...]) -> None:
        await self.save(conv, facts=facts)
        if facts and self._relay is not None:
            await self._relay.committed(facts[0].scene_id)

    async def save(self, conv: Conversation, *, facts: tuple[ProjectionFact, ...] = ()) -> None:
        if self._db is not None:
            async with self._conversation_lock(conv.id).write_lock():
                task_id = await self._save_unlocked(conv, facts)
            await self._bind_conversation_file_resources_async(conv, task_id)
            return

        await monitored_to_thread(
            self._save_sync, conv, facts,
            operation="conversation_repo.save",
            caller="SqliteConversationRepository.save",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"conversation_id": conv.id},
        )

    def _delete_sync(self, conversation_id: str) -> None:
        assert self._conn is not None
        with self._lock:
            self._repair_sync(conversation_id)
            task_id = self._get_task_id(conversation_id)
            if task_id:
                cache_key = (task_id, conversation_id)
                self._message_log_seen.pop(cache_key, None)
                self._messages_file_lines.pop(cache_key, None)
                self._msg_path(task_id, conversation_id).unlink(missing_ok=True)
            self._conn.execute("DELETE FROM conversations WHERE id=?", (conversation_id,))
            self._conn.commit()
        self._release_conversation_file_resources(conversation_id)

    async def delete(self, conversation_id: str) -> None:
        if self._db is not None:
            async with self._conversation_lock(conversation_id).write_lock():
                await self._ensure_initialized()
                await _finish_commit(self._repair_unlocked(conversation_id))
                task_id = await self._get_task_id_async(conversation_id)
                if task_id:
                    cache_key = (task_id, conversation_id)
                    self._message_log_seen.pop(cache_key, None)
                    self._messages_file_lines.pop(cache_key, None)
                    await self._delete_messages_file_async(task_id, conversation_id)
                await self._run_write_sql(
                    "conversation.delete",
                    "DELETE FROM conversations WHERE id=?",
                    (conversation_id,),
                )
            await self._release_conversation_file_resources_async(conversation_id)
            return

        await monitored_to_thread(
            self._delete_sync,
            conversation_id,
            operation="conversation_repo.delete",
            caller="SqliteConversationRepository.delete",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"conversation_id": conversation_id},
        )

    def _append_message_sync(self, conversation_id: str, msg: Message) -> None:
        with self._lock:
            task_id = self._get_task_id(conversation_id)
            if task_id is None:
                raise KeyError(conversation_id)
            conversation = self._get_sync(conversation_id)
            conversation.append_message(msg)
            self._save_sync(conversation)

    async def append_message(self, conversation_id: str, msg: Message) -> None:
        if self._db is not None:
            async with self._conversation_lock(conversation_id).write_lock():
                await _finish_commit(self._repair_unlocked(conversation_id))
                conv = await self._get_unlocked(conversation_id)
                conv.append_message(msg)
                task_id = await self._save_unlocked(conv)
            await self._bind_conversation_file_resources_async(conv, task_id)
            return

        await monitored_to_thread(
            self._append_message_sync,
            conversation_id,
            msg,
            operation="conversation_repo.append_message",
            caller="SqliteConversationRepository.append_message",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"conversation_id": conversation_id, "message_id": msg.message_id},
        )

    def _save_state_sync(self, conversation_id: str, state: ConversationState) -> None:
        assert self._conn is not None
        with self._lock:
            self._upsert_state(conversation_id, state)
            self._conn.commit()

    async def save_state(self, conversation_id: str, state: ConversationState) -> None:
        if self._db is not None:
            async with self._conversation_lock(conversation_id).write_lock():
                await self._run_write_tx(
                    "conversation.save_state",
                    lambda conn: _exec_upsert_state(conn, conversation_id, state),
                )
            return

        await monitored_to_thread(
            self._save_state_sync,
            conversation_id,
            state,
            operation="conversation_repo.save_state",
            caller="SqliteConversationRepository.save_state",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"conversation_id": conversation_id},
        )

    def _save_provider_state_sync(self, conversation_id: str, provider: str, state: Any) -> None:
        assert self._conn is not None
        with self._lock:
            _exec_save_provider_state(self._conn, conversation_id, provider, state)
            self._conn.commit()

    async def save_provider_state(self, conversation_id: str, provider: str, state: Any) -> None:
        if self._db is not None:
            async with self._conversation_lock(conversation_id).write_lock():
                await self._run_write_tx(
                    "conversation.save_provider_state",
                    lambda conn: _exec_save_provider_state(conn, conversation_id, provider, state),
                )
            return

        await monitored_to_thread(
            self._save_provider_state_sync,
            conversation_id,
            provider,
            state,
            operation="conversation_repo.save_provider_state",
            caller="SqliteConversationRepository.save_provider_state",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"conversation_id": conversation_id, "provider": provider},
        )

    def _save_pending_tool_result_sync(
        self,
        conversation_id: str,
        assistant_message_index: int,
        result_part: ToolResultPart,
    ) -> None:
        assert self._conn is not None
        with self._lock:
            _exec_save_pending_tool_result(self._conn, conversation_id, assistant_message_index, result_part)
            self._conn.commit()

    async def save_pending_tool_result(
        self,
        conversation_id: str,
        assistant_message_index: int,
        result_part: ToolResultPart,
    ) -> None:
        if self._db is not None:
            await self._run_write_tx(
                "conversation.save_pending_tool_result",
                lambda conn: _exec_save_pending_tool_result(
                    conn,
                    conversation_id,
                    assistant_message_index,
                    result_part,
                ),
            )
            return

        await monitored_to_thread(
            self._save_pending_tool_result_sync,
            conversation_id,
            assistant_message_index,
            result_part,
            operation="conversation_repo.save_pending_tool_result",
            caller="SqliteConversationRepository.save_pending_tool_result",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"conversation_id": conversation_id, "tool_use_id": result_part.tool_use_id},
        )

    def _list_pending_tool_results_sync(
        self,
        conversation_id: str,
        assistant_message_index: int,
    ) -> list[ToolResultPart]:
        assert self._conn is not None
        with self._lock:
            rows = self._conn.execute(
                "SELECT result_part FROM pending_tool_results WHERE conversation_id=? AND assistant_message_index=?",
                (conversation_id, assistant_message_index),
            ).fetchall()
            return [part_from_dict(json.loads(row[0])) for row in rows]

    async def list_pending_tool_results(
        self,
        conversation_id: str,
        assistant_message_index: int,
    ) -> list[ToolResultPart]:
        if self._db is not None:
            await self._ensure_initialized()
            res = await self._db.query_all(
                "SELECT result_part FROM pending_tool_results WHERE conversation_id=? AND assistant_message_index=?",
                (conversation_id, assistant_message_index),
                lane=ReadLane.FAST,
                min_write_epoch=self._min_epoch(),
                ctx=self._sql_ctx("conversation.list_pending_tool_results"),
            )
            return [part_from_dict(json.loads(row[0])) for row in res.rows]

        return await monitored_to_thread(
            self._list_pending_tool_results_sync,
            conversation_id,
            assistant_message_index,
            operation="conversation_repo.list_pending_tool_results",
            caller="SqliteConversationRepository.list_pending_tool_results",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"conversation_id": conversation_id},
        )

    def _clear_pending_tool_results_sync(self, conversation_id: str, assistant_message_index: int) -> None:
        assert self._conn is not None
        with self._lock:
            _exec_clear_pending_tool_results(self._conn, conversation_id, assistant_message_index)
            self._conn.commit()

    async def clear_pending_tool_results(self, conversation_id: str, assistant_message_index: int) -> None:
        if self._db is not None:
            await self._run_write_tx(
                "conversation.clear_pending_tool_results",
                lambda conn: _exec_clear_pending_tool_results(conn, conversation_id, assistant_message_index),
            )
            return

        await monitored_to_thread(
            self._clear_pending_tool_results_sync,
            conversation_id,
            assistant_message_index,
            operation="conversation_repo.clear_pending_tool_results",
            caller="SqliteConversationRepository.clear_pending_tool_results",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"conversation_id": conversation_id},
        )

    def _has_pending_tool_results_sync(self, conversation_id: str) -> bool:
        assert self._conn is not None
        with self._lock:
            return (
                self._conn.execute(
                    "SELECT 1 FROM pending_tool_results WHERE conversation_id=? LIMIT 1",
                    (conversation_id,),
                ).fetchone()
                is not None
            )

    async def has_pending_tool_results(self, conversation_id: str) -> bool:
        if self._db is not None:
            await self._ensure_initialized()
            res = await self._db.query_one(
                "SELECT 1 FROM pending_tool_results WHERE conversation_id=? LIMIT 1",
                (conversation_id,),
                lane=ReadLane.FAST,
                min_write_epoch=self._min_epoch(),
                ctx=self._sql_ctx("conversation.has_pending_tool_results"),
            )
            return bool(res.rows)

        return await monitored_to_thread(
            self._has_pending_tool_results_sync,
            conversation_id,
            operation="conversation_repo.has_pending_tool_results",
            caller="SqliteConversationRepository.has_pending_tool_results",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"conversation_id": conversation_id},
        )

    def _list_metadata_sync(self) -> list[dict[str, str]]:
        assert self._conn is not None
        with self._lock:
            return [dict(r) for r in self._conn.execute("SELECT id,task_id,agent_instance_id FROM conversations")]

    async def list_metadata(self) -> list[dict[str, str]]:
        if self._db is not None:
            await self._ensure_initialized()
            res = await self._db.query_all(
                "SELECT id,task_id,agent_instance_id FROM conversations",
                (),
                lane=ReadLane.FAST,
                min_write_epoch=self._min_epoch(),
                ctx=self._sql_ctx("conversation.list_metadata"),
            )
            return [_row_dict(res.columns, row) for row in res.rows]

        return await monitored_to_thread(
            self._list_metadata_sync,
            operation="conversation_repo.list_metadata",
            caller="SqliteConversationRepository.list_metadata",
            pool=BlockingPool.DB_CORE,
        )

    def _list_by(self, field: str, value: str) -> list[str]:
        if field not in _LIST_BY_FIELDS:
            raise ValueError(f"Unsupported conversation filter field: {field}")
        assert self._conn is not None
        with self._lock:
            return [r[0] for r in self._conn.execute(f"SELECT id FROM conversations WHERE {field}=?", (value,))]

    async def _alist_by(self, field: str, value: str, *, operation: str) -> list[str]:
        if field not in _LIST_BY_FIELDS:
            raise ValueError(f"Unsupported conversation filter field: {field}")
        assert self._db is not None
        await self._ensure_initialized()
        res = await self._db.query_all(
            f"SELECT id FROM conversations WHERE {field}=?",
            (value,),
            lane=ReadLane.FAST,
            min_write_epoch=self._min_epoch(),
            ctx=self._sql_ctx(operation),
        )
        return [str(row[0]) for row in res.rows]

    async def task_for_conversation(self, conversation_id: str) -> str | None:
        if self._db is not None:
            await self._ensure_initialized()
            return await self._get_task_id_async(conversation_id)

        def lookup():
            with self._lock:
                return self._get_task_id(conversation_id)
        return await monitored_to_thread(lookup, operation='conversation.owner',
                                         caller='SqliteConversationRepository', pool=BlockingPool.DB_CORE)

    async def list_by_task(self, task_id: str) -> list[str]:
        if self._db is not None:
            return await self._alist_by("task_id", task_id, operation="conversation.list_by_task")
        return await monitored_to_thread(
            self._list_by,
            "task_id",
            task_id,
            operation="conversation_repo.list_by_task",
            caller="SqliteConversationRepository.list_by_task",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"task_id": task_id},
        )

    async def list_by_thread(self, thread_id: str) -> list[str]:
        if self._db is not None:
            return await self._alist_by("thread_id", thread_id, operation="conversation.list_by_thread")
        return await monitored_to_thread(
            self._list_by,
            "thread_id",
            thread_id,
            operation="conversation_repo.list_by_thread",
            caller="SqliteConversationRepository.list_by_thread",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"thread_id": thread_id},
        )

    async def list_by_agent(self, agent_id: str) -> list[str]:
        if self._db is not None:
            return await self._alist_by("agent_id", agent_id, operation="conversation.list_by_agent")
        return await monitored_to_thread(
            self._list_by,
            "agent_id",
            agent_id,
            operation="conversation_repo.list_by_agent",
            caller="SqliteConversationRepository.list_by_agent",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"agent_id": agent_id},
        )

    async def list_by_agent_instance(self, agent_instance_id: str) -> list[str]:
        if self._db is not None:
            return await self._alist_by(
                "agent_instance_id",
                agent_instance_id,
                operation="conversation.list_by_agent_instance",
            )
        return await monitored_to_thread(
            self._list_by,
            "agent_instance_id",
            agent_instance_id,
            operation="conversation_repo.list_by_agent_instance",
            caller="SqliteConversationRepository.list_by_agent_instance",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"agent_instance_id": agent_instance_id},
        )

    # ── Legacy sync connection/file helpers (also used as fallback) ─────────

    def _get_task_id(self, conversation_id: str) -> str | None:
        assert self._conn is not None
        row = self._conn.execute("SELECT task_id FROM conversations WHERE id=?", (conversation_id,)).fetchone()
        return row[0] if row else None

    def _read_messages_file(self, task_id, conversation_id):
        key = task_id, conversation_id
        path = self._msg_path(*key)
        stamp = _disk_stamp(path)
        live = self._live_at(key, stamp)
        if live is not None and live.decoded is not None:
            return live.decoded, live.version
        with path.open('rb') as handle:
            data = handle.read()
            facts = _decode_live_file(data)
            stamp = _stamp(os.fstat(handle.fileno()))
        return self._remember_read(key, stamp, facts, not data or data.endswith(b'\n'))

    def _save_history_sync(self, task_id, conv):
        messages = conv.messages
        plan = self._prepare_message_log_sync(task_id, conv.id, messages)
        if plan is not None:
            self._commit_message_log_sync(plan)
            self._write_messages_file(messages, plan)

    def _write_messages_file(self, messages, plan):
        path = self._msg_path(*plan.key)
        if plan.data is not None:
            path.parent.mkdir(parents=True, exist_ok=True)
            if plan.append:
                with path.open('ab') as handle:
                    handle.write(plan.data)
                    if plan.journaled:
                        handle.flush()
                        os.fsync(handle.fileno())
            else:
                tmp = path.with_name(f'.{path.name}.{uuid.uuid4().hex}.tmp')
                try:
                    with tmp.open('wb') as handle:
                        handle.write(plan.data)
                        handle.flush()
                        os.fsync(handle.fileno())
                    os.replace(tmp, path)
                finally:
                    tmp.unlink(missing_ok=True)
        self._publish_live(plan, messages, _disk_stamp(path))

    def _upsert_state(self, cid: str, state: ConversationState) -> None:
        assert self._conn is not None
        _exec_upsert_state(self._conn, cid, state)

    def _save_metadata(self, conv: Conversation) -> None:
        assert self._conn is not None
        self._upsert_state(conv.id, conv.state)
        _exec_save_configuration_and_providers(self._conn, conv)
