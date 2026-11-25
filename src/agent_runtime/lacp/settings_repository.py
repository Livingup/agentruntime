from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from threading import RLock
from typing import Any

from agent_runtime.infrastructure.sqlite_maintenance import configure_sqlite_connection
from agent_runtime.infrastructure.sqlite_repository_binding import ColdDatabaseSyncBridge
from agent_runtime.sqlite_engine import SqliteEngineService


_SCHEMA = """
CREATE TABLE IF NOT EXISTS lacp_settings (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    enabled INTEGER NOT NULL,
    registry_url TEXT NOT NULL,
    api_key TEXT,
    auto_register_definition_ids TEXT NOT NULL DEFAULT '[]',
    updated_at TEXT NOT NULL
);
"""

_AUTO_REGISTER_COLUMN = "auto_register_definition_ids"
_SELECT_SQL = (
    "SELECT enabled, registry_url, api_key, auto_register_definition_ids, updated_at "
    "FROM lacp_settings WHERE id = 1"
)
_UPSERT_SQL = (
    "INSERT INTO lacp_settings "
    " (id, enabled, registry_url, api_key, auto_register_definition_ids, updated_at) "
    "VALUES (1, ?, ?, ?, ?, ?) "
    "ON CONFLICT(id) DO UPDATE SET "
    " enabled = excluded.enabled, "
    " registry_url = excluded.registry_url, "
    " api_key = excluded.api_key, "
    " auto_register_definition_ids = excluded.auto_register_definition_ids, "
    " updated_at = excluded.updated_at"
)


def _default_settings() -> LacpRuntimeSettings:
    return LacpRuntimeSettings(
        enabled=False,
        registry_url="",
        api_key=None,
        updated_at=None,
    )


def _settings_from_row(row: tuple[Any, ...] | None) -> LacpRuntimeSettings:
    if row is None:
        return _default_settings()
    api_key = str(row[2]) if row[2] is not None else None
    return LacpRuntimeSettings(
        enabled=bool(row[0]),
        registry_url=str(row[1] or ""),
        api_key=api_key if api_key else None,
        updated_at=str(row[4]),
        auto_register_definition_ids=_normalize_definition_ids(json.loads(row[3] or "[]")),
    )


def _init_lacp_schema(conn: sqlite3.Connection) -> None:
    conn.execute(_SCHEMA)
    LacpSettingsRepository._ensure_auto_register_column(conn)


def _normalize_definition_ids(values: Sequence[str] | None) -> tuple[str, ...]:
    """去重保序地规范自动注册定义清单；None 视为空清单。"""
    if values is None:
        return ()
    return tuple(dict.fromkeys(str(value).strip() for value in values if str(value).strip()))


@dataclass(frozen=True, slots=True)
class LacpRuntimeSettings:
    enabled: bool
    registry_url: str
    api_key: str | None
    updated_at: str | None
    auto_register_definition_ids: tuple[str, ...] = ()


class LacpSettingsRepository:
    """LACP Registry 服务设置的本地 SQLite 仓储。"""

    def __init__(
        self,
        data_dir_accessor: Callable[[], str],
        *,
        sqlite_engine: SqliteEngineService | None = None,
    ) -> None:
        self._data_dir_accessor = data_dir_accessor
        self._lock = RLock()
        self._cached_entry: tuple[tuple[str, int | None, int | None], LacpRuntimeSettings] | None = None
        self._initialized_db_paths: set[str] = set()
        self._bridge = (
            ColdDatabaseSyncBridge(
                sqlite_engine,
                name="lacp_settings",
                schema=_init_lacp_schema,
            )
            if sqlite_engine is not None
            else None
        )

    def _file_signature(self, path: Path) -> tuple[str, int | None, int | None]:
        try:
            stat = path.stat()
            return (str(path), stat.st_mtime_ns, stat.st_size)
        except OSError:
            return (str(path), None, None)

    def get_settings(self) -> LacpRuntimeSettings:
        path = self.db_path()
        if self._bridge is not None and self._bridge.is_available():
            # WAL commits do not update .db mtime; always read live WAL snapshot when missing -> zero-disk default.
            if not path.exists():
                return _default_settings()
            result = self._bridge.query_one(
                path,
                _SELECT_SQL,
                operation="lacp.settings.get",
            )
            return _settings_from_row(result.rows[0] if result.rows else None)
        with self._lock:
            signature = self._file_signature(path)
            if self._cached_entry is not None and self._cached_entry[0] == signature:
                return self._cached_entry[1]
            if signature[1] is None:
                default_settings = _default_settings()
                self._cached_entry = (signature, default_settings)
                return default_settings
            conn = self._connect()
            try:
                row = conn.execute(_SELECT_SQL).fetchone()
            finally:
                conn.close()
            settings = _settings_from_row(row)
            self._cached_entry = (self._file_signature(path), settings)
            return settings

    def save_settings(
        self,
        *,
        enabled: bool,
        registry_url: str,
        api_key: str | None,
        auto_register_definition_ids: Sequence[str],
    ) -> LacpRuntimeSettings:
        normalized_url = registry_url.strip()
        normalized_api_key = api_key.strip() if isinstance(api_key, str) else None
        if normalized_api_key == "":
            normalized_api_key = None
        normalized_definition_ids = _normalize_definition_ids(auto_register_definition_ids)
        now = _utc_now_text()
        params = (
            1 if enabled else 0,
            normalized_url,
            normalized_api_key,
            json.dumps(list(normalized_definition_ids), ensure_ascii=False),
            now,
        )
        settings = LacpRuntimeSettings(
            enabled=bool(enabled),
            registry_url=normalized_url,
            api_key=normalized_api_key,
            updated_at=now,
            auto_register_definition_ids=normalized_definition_ids,
        )
        if self._bridge is not None and self._bridge.is_available():
            self._bridge.execute_write(
                self.db_path(),
                _UPSERT_SQL,
                params,
                operation="lacp.settings.save",
            )
            return settings
        with self._lock:
            conn = self._connect()
            try:
                conn.execute(_UPSERT_SQL, params)
                conn.commit()
            finally:
                conn.close()
            self._cached_entry = (self._file_signature(self.db_path()), settings)
            return settings

    def db_path(self) -> Path:
        return Path(self._data_dir_accessor()).expanduser() / "lacp_settings.db"

    def _connect(self) -> sqlite3.Connection:
        path = self.db_path()
        path_key = str(path)
        file_existed = path.exists()
        path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(path_key)
        configure_sqlite_connection(conn, is_long_lived=False)
        if not file_existed or path_key not in self._initialized_db_paths:
            conn.execute(_SCHEMA)
            self._ensure_auto_register_column(conn)
            conn.commit()
            self._initialized_db_paths.add(path_key)
        return conn

    @staticmethod
    def _ensure_auto_register_column(conn: sqlite3.Connection) -> None:
        """旧库迁移：为缺列的既有 lacp_settings 表补充自动注册清单列。"""
        columns = {row[1] for row in conn.execute("PRAGMA table_info(lacp_settings)").fetchall()}
        if _AUTO_REGISTER_COLUMN not in columns:
            conn.execute(
                f"ALTER TABLE lacp_settings ADD COLUMN {_AUTO_REGISTER_COLUMN} "
                "TEXT NOT NULL DEFAULT '[]'"
            )


class PostgresLacpSettingsRepository:
    """LACP Registry 服务设置的云端 PostgreSQL 仓储。

    只保存用户共享的 registry 服务配置；LACP 实例 registrations.json 仍由
    LacpRegistrationRegistry 本机保存，不进入云端用户共享配置。
    """

    _NAMESPACE = "lacp.registry_service_settings"
    _ITEM_ID = "default"

    def __init__(self, store_accessor: Callable[[], Any]) -> None:
        self._store_accessor = store_accessor

    def get_settings(self) -> LacpRuntimeSettings:
        payload = self._store_accessor().get_payload(self._NAMESPACE, self._ITEM_ID)
        if payload is None:
            return LacpRuntimeSettings(
                enabled=False,
                registry_url="",
                api_key=None,
                updated_at=None,
            )
        return LacpRuntimeSettings(
            enabled=bool(payload.get("enabled", False)),
            registry_url=str(payload.get("registry_url") or ""),
            api_key=_nullable_text(payload.get("api_key")),
            updated_at=str(payload["updated_at"]) if payload.get("updated_at") is not None else None,
            auto_register_definition_ids=_normalize_definition_ids(
                payload.get("auto_register_definition_ids") or ()
            ),
        )

    def save_settings(
        self,
        *,
        enabled: bool,
        registry_url: str,
        api_key: str | None,
        auto_register_definition_ids: Sequence[str],
    ) -> LacpRuntimeSettings:
        settings = LacpRuntimeSettings(
            enabled=enabled,
            registry_url=registry_url.strip(),
            api_key=_nullable_text(api_key),
            updated_at=_utc_now_text(),
            auto_register_definition_ids=_normalize_definition_ids(auto_register_definition_ids),
        )
        self._store_accessor().save_payload(
            self._NAMESPACE,
            self._ITEM_ID,
            {
                "enabled": settings.enabled,
                "registry_url": settings.registry_url,
                "api_key": settings.api_key,
                "auto_register_definition_ids": list(settings.auto_register_definition_ids),
                "updated_at": settings.updated_at,
            },
        )
        return settings

    def contains_settings(self) -> bool:
        return self._store_accessor().contains_payload(self._NAMESPACE, self._ITEM_ID)

    def db_path(self) -> str:
        return "postgresql:cloud_user_config_items/lacp.registry_service_settings/default"


def create_lacp_settings_repository(
    data_dir_accessor: Callable[[], str],
    *,
    sqlite_engine: SqliteEngineService | None = None,
):
    """按当前配置模式创建 LACP Registry 服务设置仓储。

    PostgreSQL 云端用户配置启用时只装配云端仓储；未启用时只装配本地 SQLite 仓储。
    禁止云端失败后静默回退本地，避免形成双权威。
    """
    from agent_runtime.cloud_user_config.postgres_store import PostgresUserConfigStore
    from agent_runtime.config import ConfigRegistry

    if ConfigRegistry.instance().cloud_user_config_database.is_postgresql_enabled:
        config_accessor = lambda: ConfigRegistry.instance().cloud_user_config_database
        store = (
            PostgresUserConfigStore(config_accessor, sqlite_engine=sqlite_engine)
            if sqlite_engine is not None
            else PostgresUserConfigStore(config_accessor)
        )
        return PostgresLacpSettingsRepository(lambda: store)
    return LacpSettingsRepository(data_dir_accessor, sqlite_engine=sqlite_engine)


def _nullable_text(value: object) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _utc_now_text() -> str:
    return datetime.now(timezone.utc).isoformat()
