from __future__ import annotations

import asyncio
import sqlite3
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.infrastructure.sqlite_maintenance import configure_sqlite_connection
from agent_runtime.infrastructure.sqlite_repository_binding import LazyDatabaseBinding
from agent_runtime.sqlite_engine import CallContext, DatabaseHandle, DatabaseTier, SqliteEngineClosedError, SqliteEngineService

_CACHE_TTL_SECONDS = 1.0


_SCHEMA = """
CREATE TABLE IF NOT EXISTS skill_settings (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    skills_dir TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""


_GET = 'SELECT skills_dir, updated_at FROM skill_settings WHERE id = 1'
_UPSERT = (
    'INSERT INTO skill_settings (id, skills_dir, updated_at) VALUES (1, ?, ?) '
    'ON CONFLICT(id) DO UPDATE SET skills_dir = excluded.skills_dir, updated_at = excluded.updated_at'
)


def _init_schema(conn: sqlite3.Connection) -> None:
    conn.execute(_SCHEMA)


@dataclass(frozen=True, slots=True)
class SkillRuntimeSettings:
    skills_dir: str
    updated_at: str | None
    db_path: Path  # Origin of this result, not a second lookup of the live configuration.


def _settings_from_row(row, default: str, db_path: Path) -> SkillRuntimeSettings:
    if row is None:
        return SkillRuntimeSettings(default, None, db_path)
    root = str(row[0] or '').strip() or default
    return SkillRuntimeSettings(root, str(row[1]) if row[1] is not None else None, db_path)


def _normalized_root(skills_dir: str) -> str:
    normalized = skills_dir.strip()
    if not normalized:
        raise ValueError('Skill 根目录不能为空。')
    return normalized


@dataclass(frozen=True, slots=True)
class _Snapshot:
    directory: str
    write_epoch: int
    expires: float
    row: tuple | None
    path: Path


class SkillSettingsRepository:
    def __init__(self, data_dir_accessor: Callable[[], str], *, sqlite_engine: SqliteEngineService | None = None) -> None:
        self._data_dir_accessor = data_dir_accessor
        self._engine = sqlite_engine
        self._directory: str | None = None
        self._binding: LazyDatabaseBinding | None = None
        self._snapshot: _Snapshot | None = None
        self._lock = asyncio.Lock()

    async def _database(self, directory: str) -> DatabaseHandle:
        assert self._engine is not None
        if self._binding is None or directory != self._directory:
            self._snapshot = None
            self._binding = LazyDatabaseBinding(
                self._engine, name='skill_settings', path=lambda: Path(directory).expanduser() / 'skill_settings.db',
                tier=DatabaseTier.COLD, schema=_init_schema,
            )
            self._directory = directory
        return await self._binding.get()

    async def aget_settings(self, *, default_skills_dir: str) -> SkillRuntimeSettings:
        if self._engine is None:
            return await monitored_to_thread(self.get_settings, default_skills_dir=default_skills_dir,
                                             caller='skill_settings', operation='skill.settings.get', pool=BlockingPool.DB_CORE)
        async with self._lock:
            if self._engine.is_closed:
                raise SqliteEngineClosedError('SqliteEngineService is closed.')
            directory = self._data_dir_accessor()  # live in-memory config, not a filesystem lookup
            db = await self._database(directory)
            epoch = db.metrics_snapshot().current_write_epoch
            cached = self._snapshot
            if (cached is not None and cached.directory == directory and cached.write_epoch == epoch
                    and time.monotonic() < cached.expires):
                return _settings_from_row(cached.row, default_skills_dir, cached.path)
            result = await db.query_one(_GET, min_write_epoch=epoch, ctx=CallContext('skill_settings', 'skill.settings.get'))
            row = tuple(result.rows[0]) if result.rows else None
            self._snapshot = _Snapshot(directory, epoch, time.monotonic() + _CACHE_TTL_SECONDS, row, db.profile.resolved_path)
            return _settings_from_row(row, default_skills_dir, db.profile.resolved_path)

    async def asave_settings(self, *, skills_dir: str) -> SkillRuntimeSettings:
        if self._engine is None:
            return await monitored_to_thread(self.save_settings, skills_dir=skills_dir, caller='skill_settings',
                                             operation='skill.settings.save', pool=BlockingPool.DB_CORE)
        root = _normalized_root(skills_dir)
        async with self._lock:
            directory = self._data_dir_accessor()
            db = await self._database(directory)
            settings = SkillRuntimeSettings(root, _utc_now_text(), db.profile.resolved_path)
            row = (settings.skills_dir, settings.updated_at)
            self._snapshot = None
            await db.execute_write(_UPSERT, row, ctx=CallContext('skill_settings', 'skill.settings.save'))
            return settings

    def get_settings(self, *, default_skills_dir: str) -> SkillRuntimeSettings:
        path = self.db_path()
        conn = self._connect(path)
        try:
            row = conn.execute(_GET).fetchone()
        finally:
            conn.close()
        return _settings_from_row(row, default_skills_dir, path)

    def save_settings(self, *, skills_dir: str) -> SkillRuntimeSettings:
        root = _normalized_root(skills_dir)
        path = self.db_path()
        settings = SkillRuntimeSettings(root, _utc_now_text(), path)
        conn = self._connect(path)
        try:
            conn.execute(_UPSERT, (settings.skills_dir, settings.updated_at))
            conn.commit()
        finally:
            conn.close()
        return settings

    def db_path(self) -> Path:
        return Path(self._data_dir_accessor()).expanduser() / "skill_settings.db"

    def _connect(self, path: Path) -> sqlite3.Connection:
        if self._engine is not None:
            raise RuntimeError('Use the async Skill settings API with an injected SQLite engine.')
        path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(path))
        try:
            configure_sqlite_connection(conn, is_long_lived=False)
            _init_schema(conn)
            conn.commit()
        except BaseException:
            conn.close()
            raise
        return conn


def _utc_now_text() -> str:
    return datetime.now(timezone.utc).isoformat()
