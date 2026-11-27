# -*- coding: utf-8 -*-
"""LASP 注册中心本机设置 SQLite 仓储（借用 COLD 通道）。"""
from __future__ import annotations

import secrets
import sqlite3
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path
from threading import RLock
from typing import Any

from agent_runtime.infrastructure.sqlite_maintenance import configure_sqlite_connection
from agent_runtime.infrastructure.sqlite_repository_binding import ColdDatabaseSyncBridge
from agent_runtime.lasp_hub.models import LaspHubSettings
from agent_runtime.sqlite_engine import SqliteEngineService

_SCHEMA = """
CREATE TABLE IF NOT EXISTS lasp_hub_settings (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    router_llm_policy_group_id TEXT,
    api_key TEXT NOT NULL,
    require_api_key_on_loopback INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);
"""

_SELECT_SQL = (
    "SELECT router_llm_policy_group_id, api_key, require_api_key_on_loopback, updated_at "
    "FROM lasp_hub_settings WHERE id = 1"
)
_UPSERT_SQL = (
    "INSERT INTO lasp_hub_settings (id, router_llm_policy_group_id, api_key, require_api_key_on_loopback, updated_at) "
    "VALUES (1, ?, ?, ?, ?) "
    "ON CONFLICT(id) DO UPDATE SET "
    " router_llm_policy_group_id = excluded.router_llm_policy_group_id, "
    " api_key = excluded.api_key, "
    " require_api_key_on_loopback = excluded.require_api_key_on_loopback, "
    " updated_at = excluded.updated_at"
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def generate_lasp_api_key() -> str:
    return f"lasp_{secrets.token_urlsafe(32)}"


def _init_schema(conn: sqlite3.Connection) -> None:
    conn.execute(_SCHEMA)


def _from_row(row: tuple[Any, ...] | None) -> LaspHubSettings | None:
    if row is None:
        return None
    policy = str(row[0]).strip() if row[0] else None
    api_key = str(row[1] or "").strip()
    return LaspHubSettings(
        router_llm_policy_group_id=policy or None,
        api_key=api_key,
        require_api_key_on_loopback=bool(row[2]),
        updated_at=str(row[3]) if row[3] else None,
    )


class SqliteLaspHubSettingsRepository:
    """LASP 注册中心本机持久化设置仓储（独立 API Key + 路由策略组）。"""

    def __init__(
        self,
        data_dir_accessor: Callable[[], str],
        *,
        sqlite_engine: SqliteEngineService | None = None,
    ) -> None:
        self._data_dir_accessor = data_dir_accessor
        self._lock = RLock()
        self._cached_entry: tuple[tuple[str, int | None, int | None], LaspHubSettings] | None = None
        self._initialized_db_paths: set[str] = set()
        self._bridge = (
            ColdDatabaseSyncBridge(sqlite_engine, name="lasp_hub_settings", schema=_init_schema)
            if sqlite_engine is not None
            else None
        )

    def db_path(self) -> Path:
        return (Path(self._data_dir_accessor()).expanduser() / "lasp_hub_settings.db").resolve()

    def _file_signature(self, path: Path) -> tuple[str, int | None, int | None]:
        try:
            st = path.stat()
            return (str(path), st.st_mtime_ns, st.st_size)
        except OSError:
            return (str(path), None, None)

    def _run_read(self, path: Path) -> LaspHubSettings | None:
        if self._bridge is not None and self._bridge.is_available():
            if not path.exists():
                return None
            result = self._bridge.query_one(
                path,
                _SELECT_SQL,
                operation="lasp_hub.settings.get",
            )
            return _from_row(result.rows[0] if result.rows else None)
        if not path.exists():
            return None
        with self._connect_sync(path) as conn:
            return _from_row(conn.execute(_SELECT_SQL).fetchone())

    def _run_write(self, path: Path, settings: LaspHubSettings) -> LaspHubSettings:
        now = settings.updated_at or _utc_now_iso()
        api_key = settings.api_key.strip() if settings.api_key and settings.api_key.strip() else generate_lasp_api_key()
        stored = LaspHubSettings(
            router_llm_policy_group_id=settings.router_llm_policy_group_id,
            api_key=api_key,
            require_api_key_on_loopback=settings.require_api_key_on_loopback,
            updated_at=now,
        )
        params = (
            stored.router_llm_policy_group_id,
            stored.api_key,
            1 if stored.require_api_key_on_loopback else 0,
            now,
        )
        if self._bridge is not None and self._bridge.is_available():
            self._bridge.execute_write(
                path,
                _UPSERT_SQL,
                params,
                operation="lasp_hub.settings.save",
            )
        else:
            with self._connect_sync(path) as conn:
                conn.execute(_UPSERT_SQL, params)
                conn.commit()
        self._cached_entry = (self._file_signature(path), stored)
        return stored

    def _connect_sync(self, path: Path) -> sqlite3.Connection:
        path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(path), timeout=30.0)
        key = str(path)
        if key not in self._initialized_db_paths:
            configure_sqlite_connection(conn)
            _init_schema(conn)
            self._initialized_db_paths.add(key)
        return conn

    def get_settings(self) -> LaspHubSettings:
        path = self.db_path()
        sig = self._file_signature(path)
        with self._lock:
            use_bridge = self._bridge is not None and self._bridge.is_available()
            if not use_bridge and self._cached_entry is not None and self._cached_entry[0] == sig:
                return self._cached_entry[1]
            existing = self._run_read(path)
            if existing is None or not existing.api_key:
                # 首次使用生成并持久化本机独立 LASP API Key
                policy = existing.router_llm_policy_group_id if existing is not None else None
                require_lb = existing.require_api_key_on_loopback if existing is not None else False
                return self._run_write(
                    path,
                    LaspHubSettings(
                        router_llm_policy_group_id=policy,
                        api_key=generate_lasp_api_key(),
                        require_api_key_on_loopback=require_lb,
                        updated_at=_utc_now_iso(),
                    ),
                )
            self._cached_entry = (sig, existing)
            return existing

    def save_settings(self, settings: LaspHubSettings) -> LaspHubSettings:
        path = self.db_path()
        with self._lock:
            return self._run_write(
                path,
                LaspHubSettings(
                    router_llm_policy_group_id=settings.router_llm_policy_group_id,
                    api_key=settings.api_key,
                    require_api_key_on_loopback=settings.require_api_key_on_loopback,
                    updated_at=_utc_now_iso(),
                ),
            )
