from __future__ import annotations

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


def _save(conn: sqlite3.Connection, archive: FileResourceArchive) -> None:
    conn.execute(_UPSERT, (archive.resource_id, archive.resource_content_hash, archive.resource_category,
                           archive.resource_mime_type, archive.resource_size_in_bytes, archive.local_storage_path,
                           archive.object_storage_url, json.dumps(_metadata_to_dict(archive.resource_metadata), ensure_ascii=False),
                           archive.resource_created_at_iso8601))


def _delete(conn: sqlite3.Connection, rid: str) -> None:
    conn.execute('DELETE FROM file_resource_archives WHERE resource_id = ?', (rid,))
    conn.execute('DELETE FROM file_resource_conversation_bindings WHERE resource_id = ?', (rid,))


def _bind(conn: sqlite3.Connection, cid: str, resource_ids: tuple[str, ...]) -> None:
    conn.executemany('INSERT OR IGNORE INTO file_resource_conversation_bindings (conversation_id, resource_id) '
                     'VALUES (?, ?)', ((cid, rid) for rid in resource_ids))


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
