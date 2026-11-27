# -*- coding: utf-8 -*-
"""LASP Client 设置 SQLite 仓储（COLD）。"""
from __future__ import annotations

import sqlite3
import uuid
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path
from threading import RLock
from typing import Any

from agent_runtime.infrastructure.sqlite_maintenance import configure_sqlite_connection
from agent_runtime.infrastructure.sqlite_repository_binding import ColdDatabaseSyncBridge
from agent_runtime.lasp_client.config import LaspClientConfig
from agent_runtime.lasp_client.models import LaspClientSettings
from agent_runtime.sqlite_engine import SqliteEngineService

_SCHEMA = """
CREATE TABLE IF NOT EXISTS lasp_client_settings (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    enabled INTEGER NOT NULL DEFAULT 1,
    use_local_hub INTEGER NOT NULL DEFAULT 1,
    registry_url TEXT NOT NULL DEFAULT '',
    api_key TEXT NOT NULL DEFAULT '',
    client_id TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""

_SELECT_SQL = (
    "SELECT enabled, use_local_hub, registry_url, api_key, client_id, updated_at "
    "FROM lasp_client_settings WHERE id = 1"
)
_UPSERT_SQL = (
    "INSERT INTO lasp_client_settings (id, enabled, use_local_hub, registry_url, api_key, client_id, updated_at) "
    "VALUES (1, ?, ?, ?, ?, ?, ?) "
    "ON CONFLICT(id) DO UPDATE SET "
    " enabled = excluded.enabled, "
    " use_local_hub = excluded.use_local_hub, "
    " registry_url = excluded.registry_url, "
    " api_key = excluded.api_key, "
    " client_id = excluded.client_id, "
    " updated_at = excluded.updated_at"
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _init_schema(conn: sqlite3.Connection) -> None:
    conn.execute(_SCHEMA)


def _from_row(row: tuple[Any, ...] | None) -> LaspClientSettings | None:
    if row is None:
        return None
    return LaspClientSettings(
        enabled=bool(row[0]),
        use_local_hub=bool(row[1]),
        registry_url=str(row[2] or "").strip(),
        api_key=str(row[3] or "").strip(),
        client_id=str(row[4] or "").strip(),
        updated_at=str(row[5]) if row[5] else None,
    )


class SqliteLaspClientSettingsRepository:
    def __init__(
        self,
        data_dir_accessor: Callable[[], str],
        *,
        config_accessor: Callable[[], LaspClientConfig] | None = None,
        sqlite_engine: SqliteEngineService | None = None,
    ) -> None:
        self._data_dir_accessor = data_dir_accessor
        self._config_accessor = config_accessor or LaspClientConfig
        self._lock = RLock()
        self._cached_entry: tuple[tuple[str, int | None, int | None], LaspClientSettings] | None = None
        self._initialized_db_paths: set[str] = set()
        self._bridge = (
            ColdDatabaseSyncBridge(sqlite_engine, name="lasp_client_settings", schema=_init_schema)
            if sqlite_engine is not None
            else None
        )

    def db_path(self) -> Path:
        return (Path(self._data_dir_accessor()).expanduser() / "lasp_client_settings.db").resolve()

    def _file_signature(self, path: Path) -> tuple[str, int | None, int | None]:
        try:
            st = path.stat()
            return (str(path), st.st_mtime_ns, st.st_size)
        except OSError:
            return (str(path), None, None)

    def _connect_sync(self, path: Path) -> sqlite3.Connection:
        path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(path), timeout=30.0)
        key = str(path)
        if key not in self._initialized_db_paths:
            configure_sqlite_connection(conn)
            _init_schema(conn)
            self._initialized_db_paths.add(key)
        return conn

    def _run_read(self, path: Path) -> LaspClientSettings | None:
        if self._bridge is not None and self._bridge.is_available():
            if not path.exists():
                return None
            result = self._bridge.query_one(
                path,
                _SELECT_SQL,
                operation="lasp_client.settings.get",
            )
            return _from_row(result.rows[0] if result.rows else None)
        if not path.exists():
            return None
        with self._connect_sync(path) as conn:
            return _from_row(conn.execute(_SELECT_SQL).fetchone())

    def _run_write(self, path: Path, settings: LaspClientSettings) -> LaspClientSettings:
        now = settings.updated_at or _utc_now_iso()
        cfg = self._config_accessor()
        cid = settings.client_id.strip() if settings.client_id else (cfg.client_id or f"spread-ai-{uuid.uuid4().hex[:8]}")
        stored = LaspClientSettings(
            enabled=settings.enabled,
            use_local_hub=settings.use_local_hub,
            registry_url=settings.registry_url.strip(),
            api_key=settings.api_key.strip(),
            client_id=cid,
            updated_at=now,
        )
        params = (
            1 if stored.enabled else 0,
            1 if stored.use_local_hub else 0,
            stored.registry_url,
            stored.api_key,
            stored.client_id,
            now,
        )
        if self._bridge is not None and self._bridge.is_available():
            self._bridge.execute_write(
                path,
                _UPSERT_SQL,
                params,
                operation="lasp_client.settings.save",
            )
        else:
            with self._connect_sync(path) as conn:
                conn.execute(_UPSERT_SQL, params)
                conn.commit()
        self._cached_entry = (self._file_signature(path), stored)
        return stored

    def get_settings(self) -> LaspClientSettings:
        path = self.db_path()
        sig = self._file_signature(path)
        with self._lock:
            use_bridge = self._bridge is not None and self._bridge.is_available()
            if not use_bridge and self._cached_entry is not None and self._cached_entry[0] == sig:
                return self._cached_entry[1]
            existing = self._run_read(path)
            if existing is None or not existing.client_id:
                cfg = self._config_accessor()
                initial = LaspClientSettings(
                    enabled=cfg.enabled if existing is None else existing.enabled,
                    use_local_hub=(not bool(cfg.registry_url.strip())) if existing is None else existing.use_local_hub,
                    registry_url=(cfg.registry_url.strip() if existing is None else existing.registry_url),
                    api_key=((cfg.api_key or "").strip() if existing is None else existing.api_key),
                    client_id=(cfg.client_id or f"spread-ai-{uuid.uuid4().hex[:8]}"),
                    updated_at=_utc_now_iso(),
                )
                return self._run_write(path, initial)
            self._cached_entry = (sig, existing)
            return existing

    def save_settings(self, settings: LaspClientSettings) -> LaspClientSettings:
        path = self.db_path()
        with self._lock:
            current = self._run_read(path)
            cid = settings.client_id or (current.client_id if current else "")
            return self._run_write(
                path,
                LaspClientSettings(
                    enabled=settings.enabled,
                    use_local_hub=settings.use_local_hub,
                    registry_url=settings.registry_url,
                    api_key=settings.api_key,
                    client_id=cid,
                    updated_at=_utc_now_iso(),
                ),
            )
