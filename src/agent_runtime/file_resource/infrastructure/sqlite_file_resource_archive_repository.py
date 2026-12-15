from __future__ import annotations

from datetime import datetime, timezone
import json
import sqlite3
from dataclasses import asdict
from pathlib import Path
from threading import RLock
from typing import Any, Callable, TypeVar

from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.infrastructure.sqlite_maintenance import configure_sqlite_connection
from agent_runtime.infrastructure.sqlite_repository_binding import LazyDatabaseBinding
from agent_runtime.sqlite_engine import CallContext, DatabaseTier, SqliteEngineService
from agent_runtime.file_resource.models import (
    FileResourceArchive,
    FileResourceMetadata,
    ImageResourceMetadata,
    PdfResourceMetadata, AudioResourceMetadata, VideoResourceMetadata,
)

_T = TypeVar('_T')
_NAME = 'file_resource'
_COLUMNS = ('resource_id', 'resource_content_hash', 'resource_category', 'resource_mime_type',
            'resource_size_in_bytes', 'local_storage_path', 'object_storage_url',
            'resource_metadata_json', 'resource_created_at_iso8601')
_SELECT = f"SELECT {', '.join(_COLUMNS)} FROM file_resource_archives"
_BY_ID = _SELECT + ' WHERE resource_id = ?'
_BY_HASH = _SELECT + ' WHERE resource_content_hash = ?'
_BY_URL = _SELECT + " WHERE object_storage_url = ? AND object_storage_url != ''"
_HAS_BINDING = 'SELECT 1 FROM file_resource_conversation_bindings WHERE resource_id = ? LIMIT 1'
_UPSERT = (f"INSERT INTO file_resource_archives ({', '.join(_COLUMNS)}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
           'ON CONFLICT(resource_id) DO UPDATE SET ' + ', '.join(f'{c}=excluded.{c}' for c in _COLUMNS[1:]))


def _ensure_schema(conn: sqlite3.Connection) -> None:
    for statement in (
        '''CREATE TABLE IF NOT EXISTS file_resource_archives (
            resource_id TEXT PRIMARY KEY, resource_content_hash TEXT NOT NULL UNIQUE,
            resource_category TEXT NOT NULL, resource_mime_type TEXT NOT NULL,
            resource_size_in_bytes INTEGER NOT NULL, local_storage_path TEXT NOT NULL,
            object_storage_url TEXT NOT NULL, resource_metadata_json TEXT NOT NULL,
            resource_created_at_iso8601 TEXT NOT NULL)''',
        'CREATE INDEX IF NOT EXISTS idx_file_resource_archives_content_hash '
        'ON file_resource_archives(resource_content_hash)',
        'CREATE INDEX IF NOT EXISTS idx_file_resource_archives_object_storage_url '
        'ON file_resource_archives(object_storage_url)',
        '''CREATE TABLE IF NOT EXISTS file_resource_conversation_bindings (
            conversation_id TEXT NOT NULL, resource_id TEXT NOT NULL, PRIMARY KEY (conversation_id, resource_id))''',
        'CREATE INDEX IF NOT EXISTS idx_file_resource_conversation_bindings_resource_id '
        'ON file_resource_conversation_bindings(resource_id)',
    ):
        conn.execute(statement)
    columns = {r[1] for r in conn.execute('PRAGMA table_info(file_resource_conversation_bindings)')}
    if 'task_id' not in columns:
        conn.execute("ALTER TABLE file_resource_conversation_bindings ADD COLUMN task_id TEXT NOT NULL DEFAULT ''")
    if 'released' not in columns:
        conn.execute('ALTER TABLE file_resource_conversation_bindings ADD COLUMN released INTEGER NOT NULL DEFAULT 0')
    conn.execute('CREATE INDEX IF NOT EXISTS idx_resource_binding_task '
                 'ON file_resource_conversation_bindings(task_id, conversation_id)')
    conn.execute('''CREATE TABLE IF NOT EXISTS file_resource_evictions (
        resource_id TEXT NOT NULL, target TEXT NOT NULL, created REAL NOT NULL,
        due REAL, claim TEXT, attempts INTEGER NOT NULL DEFAULT 0, error TEXT,
        retired INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(resource_id, target))''')
    conn.execute('CREATE INDEX IF NOT EXISTS idx_resource_eviction_due ON file_resource_evictions(due)')
    archive_columns = {r[1] for r in conn.execute('PRAGMA table_info(file_resource_archives)')}
    if 'deferred_oss_upload' not in archive_columns:
        conn.execute('ALTER TABLE file_resource_archives ADD COLUMN deferred_oss_upload INTEGER NOT NULL DEFAULT 0')


def _save(conn: sqlite3.Connection, archive: FileResourceArchive) -> None:
    conn.execute(_UPSERT, (archive.resource_id, archive.resource_content_hash, archive.resource_category,
                           archive.resource_mime_type, archive.resource_size_in_bytes, archive.local_storage_path,
                           archive.object_storage_url, json.dumps(_metadata_to_dict(archive.resource_metadata), ensure_ascii=False),
                           archive.resource_created_at_iso8601))


def _delete(conn: sqlite3.Connection, rid: str) -> None:
    conn.execute('DELETE FROM file_resource_archives WHERE resource_id = ?', (rid,))
    conn.execute('DELETE FROM file_resource_conversation_bindings WHERE resource_id = ?', (rid,))


def _bind(conn: sqlite3.Connection, cid: str, resource_ids: tuple[str, ...], task_id: str = '') -> None:
    if task_id and conn.execute("SELECT 1 FROM file_resource_conversation_bindings "
                                "WHERE conversation_id=? AND task_id NOT IN ('', ?) LIMIT 1",
                                (cid, task_id)).fetchone():
        raise ValueError('Conflicting conversation owner')
    conn.executemany('''INSERT INTO file_resource_conversation_bindings(conversation_id, resource_id, task_id)
        VALUES (?, ?, ?) ON CONFLICT(conversation_id, resource_id) DO UPDATE SET task_id=excluded.task_id
        WHERE task_id='' AND excluded.task_id!='' ''', ((cid, rid, task_id) for rid in resource_ids))


_QUEUE_LIMIT = 4096
_CURRENT_URL = 'SELECT object_storage_url FROM file_resource_archives WHERE resource_id=?'


def _enqueue_eviction(conn: sqlite3.Connection, rid: str, target: str, now: float) -> bool:
    if not rid or not target:
        return False
    return bool(conn.execute(
        'INSERT OR IGNORE INTO file_resource_evictions(resource_id,target,created,due) VALUES (?,?,?,?)',
        (rid, target, now, now),
    ).rowcount)


def _set_url_if_empty(conn: sqlite3.Connection, rid: str, url: str) -> bool:
    normalized = (url or '').strip()
    if not normalized:
        return False
    return bool(conn.execute(
        "UPDATE file_resource_archives SET object_storage_url=? WHERE resource_id=? AND object_storage_url=''",
        (normalized, rid),
    ).rowcount)


def _mark_deferred_upload(conn: sqlite3.Connection, rid: str) -> None:
    conn.execute('UPDATE file_resource_archives SET deferred_oss_upload=1 WHERE resource_id=?', (rid,))


def _parse_iso_timestamp(value: str) -> float | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def _handoff_unbound_deferred(
    conn: sqlite3.Connection, cutoff_timestamp: float, now: float, limit: int,
) -> tuple[int, float, int, bool]:
    depth, oldest, blocked = conn.execute('''
        SELECT count(*), min(created), (SELECT count(*) FROM file_resource_evictions) - count(*)
        FROM file_resource_evictions WHERE due IS NOT NULL
    ''').fetchone()
    if depth >= _QUEUE_LIMIT:
        return depth, now - (oldest or now), blocked, True
    rows = conn.execute('''
        SELECT a.resource_id, a.object_storage_url, a.resource_created_at_iso8601
        FROM file_resource_archives a
        WHERE a.deferred_oss_upload = 1
          AND a.object_storage_url != ''
          AND NOT EXISTS (
            SELECT 1 FROM file_resource_conversation_bindings b WHERE b.resource_id = a.resource_id
          )
          AND NOT EXISTS (
            SELECT 1 FROM file_resource_evictions e
            WHERE e.resource_id = a.resource_id AND e.target = a.object_storage_url
          )
        LIMIT ?
    ''', (max(1, int(limit)),)).fetchall()
    for rid, url, created_iso in rows:
        if depth >= _QUEUE_LIMIT:
            break
        created_ts = _parse_iso_timestamp(str(created_iso or ''))
        if created_ts is not None and created_ts <= cutoff_timestamp:
            depth += conn.execute(
                'INSERT OR IGNORE INTO file_resource_evictions(resource_id,target,created,due) VALUES (?,?,?,?)',
                (rid, url, now, now),
            ).rowcount
    return depth, now - (oldest or now), blocked, depth >= _QUEUE_LIMIT


def _handoff(conn, rows, now):
    # Quarantined targets are retained for diagnosis, not work the dispatcher can drain.
    depth, oldest, blocked = conn.execute('''
        SELECT count(*), min(created), (SELECT count(*) FROM file_resource_evictions) - count(*)
        FROM file_resource_evictions WHERE due IS NOT NULL
    ''').fetchone()
    for rowid, cid, rid, owner, released in rows:
        if depth >= _QUEUE_LIMIT:
            break
        removed = conn.execute('''DELETE FROM file_resource_conversation_bindings
            WHERE rowid=? AND conversation_id=? AND resource_id=? AND task_id=? AND released=?''',
            (rowid, cid, rid, owner, released)).rowcount
        if removed and not conn.execute(_HAS_BINDING, (rid,)).fetchone():
            depth += conn.execute('''INSERT OR IGNORE INTO file_resource_evictions(resource_id,target,created,due)
                SELECT resource_id,object_storage_url,?,? FROM file_resource_archives
                WHERE resource_id=? AND object_storage_url!='' ''', (now, now, rid)).rowcount
    return depth, now - (oldest or now), blocked, depth >= _QUEUE_LIMIT


def _claim(conn, rid, target, token, now):
    # A timed-out caller may still finish remotely. Leases only protect local settlement;
    # remote retries are safe because the immutable key will never be uploaded again.
    state = conn.execute('''SELECT retired,attempts FROM file_resource_evictions
        WHERE resource_id=? AND target=? AND due<=?''', (rid, target, now)).fetchone()
    if not state:
        return None
    current = conn.execute(_CURRENT_URL, (rid,)).fetchone()
    if not state[0]:
        if not current or current[0] != target or conn.execute(_HAS_BINDING, (rid,)).fetchone():
            conn.execute('DELETE FROM file_resource_evictions WHERE resource_id=? AND target=?', (rid, target))
            return None
        conn.execute("UPDATE file_resource_archives SET object_storage_url='' "
                     "WHERE resource_id=? AND object_storage_url=?", (rid, target))
    elif current and current[0] == target:
        # Fail closed if an old writer restored the exact URL, even after a lease expired.
        conn.execute("UPDATE file_resource_evictions SET due=NULL,error='target_reactivated' "
                     "WHERE resource_id=? AND target=?", (rid, target))
        return None
    conn.execute('''UPDATE file_resource_evictions SET retired=1, claim=?, due=?, attempts=attempts+1
        WHERE resource_id=? AND target=?''', (token, now + 60, rid, target))
    return state[1] + 1


def _unbind(conn: sqlite3.Connection, cid: str) -> list[str]:
    # Classify and delete under the same write transaction. No unbounded SQL IN list.
    rows = conn.execute('''SELECT b.resource_id FROM file_resource_conversation_bindings b
        WHERE b.conversation_id = ? AND NOT EXISTS (
            SELECT 1 FROM file_resource_conversation_bindings other
            WHERE other.resource_id = b.resource_id AND other.conversation_id != b.conversation_id)
        ORDER BY b.resource_id''', (cid,)).fetchall()
    conn.execute('DELETE FROM file_resource_conversation_bindings WHERE conversation_id = ?', (cid,))
    return [str(row[0]) for row in rows]


def _resource_ids(values: list[str] | set[str]) -> tuple[str, ...]:
    return tuple(sorted({v.strip() for v in values if isinstance(v, str) and v.strip()}))


class SqliteFileResourceArchiveRepository:
    """Resource metadata and conversation references; never owns an injected engine."""

    def __init__(self, data_dir: str | Path, *, sqlite_engine: SqliteEngineService | None = None) -> None:
        self._data_dir = Path(data_dir)
        self._binding = (LazyDatabaseBinding(sqlite_engine, name=_NAME, path=self._path,
                                             tier=DatabaseTier.COLD, schema=_ensure_schema)
                         if sqlite_engine is not None else None)
        self._lock = RLock()
        self._conn: sqlite3.Connection | None = None
        self._closed = False

    def _path(self) -> Path:
        return self._data_dir.expanduser() / 'file_resource.db'

    def _connection_locked(self) -> sqlite3.Connection:
        if self._binding is not None:
            raise RuntimeError('Use the async archive API with an injected SQLite engine.')
        if self._closed:
            raise RuntimeError('File resource archive repository is closed.')
        if self._conn is None:
            path = self._path()
            path.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(path, timeout=30, check_same_thread=False)
            try:
                configure_sqlite_connection(conn)
                with conn:
                    conn.execute('BEGIN IMMEDIATE')
                    _ensure_schema(conn)
            except BaseException:
                conn.close()
                raise
            self._conn = conn
        return self._conn

    def close(self) -> None:
        if self._binding is not None:
            return  # Borrowed; engine shutdown and draining belong to the application.
        with self._lock:
            self._closed = True
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    def _one(self, sql: str, key: str) -> tuple | None:
        with self._lock:
            return self._connection_locked().execute(sql, (key,)).fetchone()

    def _tx(self, fn: Callable[[sqlite3.Connection], _T]) -> _T:
        with self._lock:
            conn = self._connection_locked()
            with conn:
                conn.execute('BEGIN IMMEDIATE')
                return fn(conn)

    async def _aone(self, sql: str, key: str, operation: str) -> tuple | None:
        if self._binding is None:
            return await monitored_to_thread(self._one, sql, key, caller=_NAME, operation=operation,
                                             pool=BlockingPool.DB_CORE)
        db = await self._binding.get()
        result = await db.query_one(sql, (key,), ctx=CallContext(_NAME, operation))
        return result.rows[0] if result.rows else None

    async def _atx(self, fn: Callable[[sqlite3.Connection], _T], operation: str) -> _T:
        if self._binding is None:
            return await monitored_to_thread(self._tx, fn, caller=_NAME, operation=operation,
                                             pool=BlockingPool.DB_CORE)
        db = await self._binding.get()
        result, _ = await db.write_transaction(fn, ctx=CallContext(_NAME, operation))
        return result

    def get_archive_by_id(self, resource_id: str) -> FileResourceArchive | None:
        return _row_to_archive(self._one(_BY_ID, resource_id))

    async def aget_archive_by_id(self, resource_id: str) -> FileResourceArchive | None:
        return _row_to_archive(await self._aone(_BY_ID, resource_id, 'archive.by_id'))

    def get_archive_by_content_hash(self, content_hash: str) -> FileResourceArchive | None:
        return _row_to_archive(self._one(_BY_HASH, content_hash))

    async def aget_archive_by_content_hash(self, content_hash: str) -> FileResourceArchive | None:
        return _row_to_archive(await self._aone(_BY_HASH, content_hash, 'archive.by_hash'))

    def get_archive_by_object_storage_url(self, object_storage_url: str) -> FileResourceArchive | None:
        return _row_to_archive(self._one(_BY_URL, object_storage_url)) if object_storage_url else None

    async def aget_archive_by_object_storage_url(self, object_storage_url: str) -> FileResourceArchive | None:
        if not object_storage_url:
            return None
        return _row_to_archive(await self._aone(_BY_URL, object_storage_url, 'archive.by_url'))

    def save_archive(self, archive: FileResourceArchive) -> None:
        self._tx(lambda conn: _save(conn, archive))

    async def asave_archive(self, archive: FileResourceArchive) -> None:
        await self._atx(lambda conn: _save(conn, archive), 'archive.save')

    def delete_archive(self, resource_id: str) -> None:
        self._tx(lambda conn: _delete(conn, resource_id))

    async def adelete_archive(self, resource_id: str) -> None:
        await self._atx(lambda conn: _delete(conn, resource_id), 'archive.delete')

    def bind_conversation_resources(self, conversation_id: str, resource_ids: list[str] | set[str]) -> None:
        cid = (conversation_id or '').strip()
        if cid and (ids := _resource_ids(resource_ids)):
            self._tx(lambda conn: _bind(conn, cid, ids))

    async def abind_conversation_resources(self, conversation_id: str, resource_ids: list[str] | set[str]) -> None:
        cid = (conversation_id or '').strip()
        if cid and (ids := _resource_ids(resource_ids)):
            await self._atx(lambda conn: _bind(conn, cid, ids), 'archive.bind')

    async def abind_task_resources(self, cid, ids, task_id):
        if not task_id or not cid:
            raise ValueError('Task and conversation IDs are required')
        resource_ids = _resource_ids(ids)
        try:
            await self._atx(lambda conn: _bind(conn, cid, resource_ids, task_id), 'archive.bind_task')
        except sqlite3.OperationalError:
            # Prefer a durable reference to an unprotected URL. Reconciliation obtains
            # the missing owner from the committed conversation, also after restart.
            await self._atx(lambda conn: _bind(conn, cid, resource_ids), 'archive.bind_reference')

    async def arequest_release(self, cid):
        def request(conn):
            conn.execute('UPDATE file_resource_conversation_bindings SET released=1 WHERE conversation_id=?', (cid,))
        await self._atx(request, 'archive.request_release')

    async def _read_page(self, sql, params, operation):
        if self._binding is None:
            def read():
                with self._lock:
                    return self._connection_locked().execute(sql, params).fetchall()
            return await monitored_to_thread(read, caller=_NAME, operation=operation, pool=BlockingPool.DB_CORE)
        db = await self._binding.get()
        return (await db.query_all(sql, params, ctx=CallContext(_NAME, operation))).rows

    async def abinding_page(self, cursor, limit):
        return await self._read_page('''SELECT rowid,conversation_id,resource_id,task_id,released
            FROM file_resource_conversation_bindings WHERE rowid>? ORDER BY rowid LIMIT ?''',
            (cursor, limit), 'archive.binding_page')

    async def ahandoff(self, rows, owners, now):
        def handoff(conn):
            for cid, task_id in owners.items():
                conn.execute("UPDATE file_resource_conversation_bindings SET task_id=? "
                             "WHERE conversation_id=? AND task_id=''", (task_id, cid))
            return _handoff(conn, rows, now)
        return await self._atx(handoff, 'archive.handoff')

    async def adue_versions(self, now, limit):
        return await self._read_page('SELECT resource_id,target FROM file_resource_evictions '
                                     'WHERE due<=? ORDER BY due LIMIT ?', (now, limit), 'archive.due')

    async def aclaim_version(self, rid, target, token, now):
        return await self._atx(lambda conn: _claim(conn, rid, target, token, now), 'archive.claim_version')

    async def asettle_version(self, rid, target, token, error, due):
        def settle(conn):
            keys = rid, target, token
            if error is None:
                conn.execute('DELETE FROM file_resource_evictions WHERE resource_id=? AND target=? AND claim=?', keys)
            else:
                conn.execute('UPDATE file_resource_evictions SET claim=NULL,error=?,due=? '
                             'WHERE resource_id=? AND target=? AND claim=?', (error, due, *keys))
        await self._atx(settle, 'archive.settle_version')

    def unbind_conversation(self, conversation_id: str) -> list[str]:
        cid = (conversation_id or '').strip()
        return self._tx(lambda conn: _unbind(conn, cid)) if cid else []

    async def aunbind_conversation(self, conversation_id: str) -> list[str]:
        cid = (conversation_id or '').strip()
        return await self._atx(lambda conn: _unbind(conn, cid), 'archive.unbind') if cid else []

    def has_conversation_bindings(self, resource_id: str) -> bool:
        rid = (resource_id or '').strip()
        return bool(rid and self._one(_HAS_BINDING, rid))

    async def ahas_conversation_bindings(self, resource_id: str) -> bool:
        rid = (resource_id or '').strip()
        return bool(rid and await self._aone(_HAS_BINDING, rid, 'archive.has_bindings'))

    def set_object_storage_url_if_empty(self, resource_id: str, object_storage_url: str) -> bool:
        return self._tx(lambda conn: _set_url_if_empty(conn, resource_id, object_storage_url))

    async def aset_object_storage_url_if_empty(self, resource_id: str, object_storage_url: str) -> bool:
        return await self._atx(
            lambda conn: _set_url_if_empty(conn, resource_id, object_storage_url),
            'archive.set_url_if_empty',
        )

    def mark_deferred_upload(self, resource_id: str) -> None:
        self._tx(lambda conn: _mark_deferred_upload(conn, resource_id))

    async def amark_deferred_upload(self, resource_id: str) -> None:
        await self._atx(lambda conn: _mark_deferred_upload(conn, resource_id), 'archive.mark_deferred_upload')

    async def aenqueue_eviction(self, resource_id: str, target: str, now: float) -> bool:
        return await self._atx(lambda conn: _enqueue_eviction(conn, resource_id, target, now), 'archive.enqueue_eviction')

    async def ahandoff_unbound_deferred(
        self, cutoff_timestamp: float, now: float, limit: int,
    ) -> tuple[int, float, int, bool]:
        return await self._atx(
            lambda conn: _handoff_unbound_deferred(conn, cutoff_timestamp, now, limit),
            'archive.handoff_unbound_deferred',
        )


def _row_to_archive(row: tuple | None) -> FileResourceArchive | None:
    if row is None:
        return None
    metadata_data = json.loads(row[7])
    return FileResourceArchive(
        resource_id=str(row[0]),
        resource_content_hash=str(row[1]),
        resource_category=str(row[2]),
        resource_mime_type=str(row[3]),
        resource_size_in_bytes=int(row[4]),
        local_storage_path=str(row[5]),
        object_storage_url=str(row[6]),
        resource_metadata=_metadata_from_dict(metadata_data),
        resource_created_at_iso8601=str(row[8]),
    )


def _metadata_to_dict(metadata: FileResourceMetadata) -> dict[str, Any]:
    return asdict(metadata)


def _metadata_from_dict(data: dict[str, Any]) -> FileResourceMetadata:
    category = data.get("resource_category")
    if category == "image":
        return ImageResourceMetadata(image_width=int(data["image_width"]), image_height=int(data["image_height"]))
    if category == "pdf":
        return PdfResourceMetadata(pdf_page_count=int(data["pdf_page_count"]))
    if category in {"audio", "video"}:
        cls = AudioResourceMetadata if category == "audio" else VideoResourceMetadata
        return cls(duration_seconds=float(data["duration_seconds"]))
    raise ValueError(f"不支持的文件资源元数据类型: {category}")
