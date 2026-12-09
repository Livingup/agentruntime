from __future__ import annotations

import sqlite3
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from agent_runtime.infrastructure.sqlite_maintenance import configure_sqlite_connection
from agent_runtime.infrastructure.sqlite_repository_binding import ColdDatabaseSyncBridge
from agent_runtime.sqlite_engine import SqliteEngineService


_SCHEMA = """
CREATE TABLE IF NOT EXISTS object_storage_settings (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    gateway_provider TEXT NOT NULL,
    object_storage_endpoint TEXT NOT NULL,
    object_storage_region TEXT NOT NULL,
    object_storage_bucket_name TEXT NOT NULL,
    object_storage_public_base_url TEXT NOT NULL,
    object_storage_object_key_prefix TEXT NOT NULL,
    object_storage_access_key_id TEXT,
    object_storage_access_key_secret TEXT,
    connect_timeout_seconds INTEGER NOT NULL,
    replace_base64_with_url INTEGER NOT NULL DEFAULT 1,
    updated_at TEXT NOT NULL
);
"""

DEFAULT_OBJECT_STORAGE_GATEWAY_PROVIDER = "aliyun_oss"
DEFAULT_OBJECT_STORAGE_ENDPOINT = "https://oss-cn-hongkong.aliyuncs.com"
DEFAULT_OBJECT_STORAGE_REGION = "cn-hongkong"
DEFAULT_OBJECT_STORAGE_BUCKET_NAME = "agent-runtime-resources"
DEFAULT_OBJECT_STORAGE_PUBLIC_BASE_URL = "https://agent-runtime-resources.oss-cn-hongkong.aliyuncs.com/agent-runtime/file-resource"
DEFAULT_OBJECT_STORAGE_OBJECT_KEY_PREFIX = "agent-runtime/file-resource"
DEFAULT_OBJECT_STORAGE_CONNECT_TIMEOUT_SECONDS = 120
DEFAULT_OBJECT_STORAGE_REPLACE_BASE64_WITH_URL = True
OBJECT_STORAGE_SHARED_KEY = ('file_resource.object_storage_settings', 'default')


@dataclass(frozen=True, slots=True)
class ObjectStorageRuntimeSettings:
    gateway_provider: str
    object_storage_endpoint: str
    object_storage_region: str
    object_storage_bucket_name: str
    object_storage_public_base_url: str
    object_storage_object_key_prefix: str
    object_storage_access_key_id: str | None
    object_storage_access_key_secret: str | None
    connect_timeout_seconds: int
    updated_at: str | None
    replace_base64_with_url: bool = DEFAULT_OBJECT_STORAGE_REPLACE_BASE64_WITH_URL

    @property
    def configured(self) -> bool:
        return all((
            self.gateway_provider.strip(),
            self.object_storage_endpoint.strip(),
            self.object_storage_region.strip(),
            self.object_storage_bucket_name.strip(),
            self.object_storage_public_base_url.strip(),
            (self.object_storage_access_key_id or "").strip(),
            (self.object_storage_access_key_secret or "").strip(),
        ))


def _init_schema(conn: sqlite3.Connection) -> None:
    conn.execute(_SCHEMA)
    columns = {row[1] for row in conn.execute("PRAGMA table_info(object_storage_settings)").fetchall()}
    if "replace_base64_with_url" not in columns:
        conn.execute(
            "ALTER TABLE object_storage_settings ADD COLUMN replace_base64_with_url INTEGER NOT NULL DEFAULT 1"
        )


_SELECT_SQL = (
    "SELECT gateway_provider, object_storage_endpoint, object_storage_region, "
    "object_storage_bucket_name, object_storage_public_base_url, object_storage_object_key_prefix, "
    "object_storage_access_key_id, object_storage_access_key_secret, connect_timeout_seconds, updated_at, "
    "replace_base64_with_url "
    "FROM object_storage_settings WHERE id = 1"
)
_UPSERT_SQL = (
    "INSERT INTO object_storage_settings ("
    "id, gateway_provider, object_storage_endpoint, object_storage_region, "
    "object_storage_bucket_name, object_storage_public_base_url, object_storage_object_key_prefix, "
    "object_storage_access_key_id, object_storage_access_key_secret, connect_timeout_seconds, updated_at, "
    "replace_base64_with_url"
    ") VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
    "ON CONFLICT(id) DO UPDATE SET "
    "gateway_provider = excluded.gateway_provider, "
    "object_storage_endpoint = excluded.object_storage_endpoint, "
    "object_storage_region = excluded.object_storage_region, "
    "object_storage_bucket_name = excluded.object_storage_bucket_name, "
    "object_storage_public_base_url = excluded.object_storage_public_base_url, "
    "object_storage_object_key_prefix = excluded.object_storage_object_key_prefix, "
    "object_storage_access_key_id = excluded.object_storage_access_key_id, "
    "object_storage_access_key_secret = excluded.object_storage_access_key_secret, "
    "connect_timeout_seconds = excluded.connect_timeout_seconds, "
    "updated_at = excluded.updated_at, "
    "replace_base64_with_url = excluded.replace_base64_with_url"
)


def _settings_from_row(row: tuple[Any, ...] | None) -> ObjectStorageRuntimeSettings:
    if row is None:
        return _default_object_storage_settings()
    return ObjectStorageRuntimeSettings(
        gateway_provider=_normalize_gateway_provider(row[0]),
        object_storage_endpoint=str(row[1] or DEFAULT_OBJECT_STORAGE_ENDPOINT),
        object_storage_region=str(row[2] or DEFAULT_OBJECT_STORAGE_REGION),
        object_storage_bucket_name=str(row[3] or DEFAULT_OBJECT_STORAGE_BUCKET_NAME),
        object_storage_public_base_url=str(row[4] or DEFAULT_OBJECT_STORAGE_PUBLIC_BASE_URL),
        object_storage_object_key_prefix=str(row[5] or DEFAULT_OBJECT_STORAGE_OBJECT_KEY_PREFIX),
        object_storage_access_key_id=_nullable_text(row[6]),
        object_storage_access_key_secret=_nullable_text(row[7]),
        connect_timeout_seconds=max(
            int(row[8] or DEFAULT_OBJECT_STORAGE_CONNECT_TIMEOUT_SECONDS),
            DEFAULT_OBJECT_STORAGE_CONNECT_TIMEOUT_SECONDS,
        ),
        updated_at=str(row[9]) if row[9] is not None else None,
        replace_base64_with_url=_normalize_bool(
            row[10] if len(row) > 10 else DEFAULT_OBJECT_STORAGE_REPLACE_BASE64_WITH_URL,
            default=DEFAULT_OBJECT_STORAGE_REPLACE_BASE64_WITH_URL,
        ),
    )


class ObjectStorageSettingsRepository:
    def __init__(
        self,
        data_dir_accessor: Callable[[], str],
        *,
        sqlite_engine: SqliteEngineService | None = None,
    ) -> None:
        self._data_dir_accessor = data_dir_accessor
        self._bridge = (
            ColdDatabaseSyncBridge(
                sqlite_engine,
                name="object_storage_settings",
                schema=_init_schema,
            )
            if sqlite_engine is not None
            else None
        )

    def get_settings(self) -> ObjectStorageRuntimeSettings:
        if self._bridge is not None and self._bridge.is_available():
            result = self._bridge.query_one(
                self.db_path(),
                _SELECT_SQL,
                operation="file_resource.object_storage_settings.get",
            )
            return _settings_from_row(result.rows[0] if result.rows else None)
        conn = self._connect()
        try:
            row = conn.execute(_SELECT_SQL).fetchone()
        finally:
            conn.close()
        return _settings_from_row(row)

    def save_settings(
        self,
        *,
        gateway_provider: str,
        object_storage_endpoint: str,
        object_storage_region: str,
        object_storage_bucket_name: str,
        object_storage_public_base_url: str,
        object_storage_object_key_prefix: str,
        object_storage_access_key_id: str | None,
        object_storage_access_key_secret: str | None,
        connect_timeout_seconds: int,
        replace_base64_with_url: bool = DEFAULT_OBJECT_STORAGE_REPLACE_BASE64_WITH_URL,
    ) -> ObjectStorageRuntimeSettings:
        settings, _ = prepare_object_storage_save(
            gateway_provider=gateway_provider,
            object_storage_endpoint=object_storage_endpoint,
            object_storage_region=object_storage_region,
            object_storage_bucket_name=object_storage_bucket_name,
            object_storage_public_base_url=object_storage_public_base_url,
            object_storage_object_key_prefix=object_storage_object_key_prefix,
            object_storage_access_key_id=object_storage_access_key_id,
            object_storage_access_key_secret=object_storage_access_key_secret,
            connect_timeout_seconds=connect_timeout_seconds,
            replace_base64_with_url=replace_base64_with_url,
        )
        params = (
            settings.gateway_provider,
            settings.object_storage_endpoint,
            settings.object_storage_region,
            settings.object_storage_bucket_name,
            settings.object_storage_public_base_url,
            settings.object_storage_object_key_prefix,
            settings.object_storage_access_key_id,
            settings.object_storage_access_key_secret,
            settings.connect_timeout_seconds,
            settings.updated_at,
            1 if settings.replace_base64_with_url else 0,
        )
        if self._bridge is not None and self._bridge.is_available():
            self._bridge.execute_write(
                self.db_path(),
                _UPSERT_SQL,
                params,
                operation="file_resource.object_storage_settings.save",
            )
            return settings
        conn = self._connect()
        try:
            conn.execute(_UPSERT_SQL, params)
            conn.commit()
        finally:
            conn.close()
        return self.get_settings()

    def db_path(self) -> Path:
        return Path(self._data_dir_accessor()).expanduser() / "object_storage_settings.db"

    def _connect(self) -> sqlite3.Connection:
        path = self.db_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(path))
        configure_sqlite_connection(conn, is_long_lived=False)
        _init_schema(conn)
        conn.commit()
        return conn


class PostgresObjectStorageSettingsRepository:
    """对象存储用户设置的云端 PostgreSQL 仓储。"""

    _NAMESPACE, _ITEM_ID = OBJECT_STORAGE_SHARED_KEY

    def __init__(self, store_accessor) -> None:
        self._store_accessor = store_accessor

    def get_settings(self) -> ObjectStorageRuntimeSettings:
        payload = self._store_accessor().get_payload(self._NAMESPACE, self._ITEM_ID)
        return object_storage_settings_from_payload(payload)

    def save_settings(
        self,
        *,
        gateway_provider: str,
        object_storage_endpoint: str,
        object_storage_region: str,
        object_storage_bucket_name: str,
        object_storage_public_base_url: str,
        object_storage_object_key_prefix: str,
        object_storage_access_key_id: str | None,
        object_storage_access_key_secret: str | None,
        connect_timeout_seconds: int,
        replace_base64_with_url: bool = DEFAULT_OBJECT_STORAGE_REPLACE_BASE64_WITH_URL,
    ) -> ObjectStorageRuntimeSettings:
        settings, payload = prepare_object_storage_save(
            gateway_provider=gateway_provider, object_storage_endpoint=object_storage_endpoint,
            object_storage_region=object_storage_region, object_storage_bucket_name=object_storage_bucket_name,
            object_storage_public_base_url=object_storage_public_base_url,
            object_storage_object_key_prefix=object_storage_object_key_prefix,
            object_storage_access_key_id=object_storage_access_key_id,
            object_storage_access_key_secret=object_storage_access_key_secret,
            connect_timeout_seconds=connect_timeout_seconds,
            replace_base64_with_url=replace_base64_with_url,
        )
        self._store_accessor().save_payload(self._NAMESPACE, self._ITEM_ID, payload)
        return settings

    def db_path(self) -> str:
        return "postgresql:cloud_user_config_items/file_resource.object_storage_settings/default"


def create_object_storage_settings_repository(
    data_dir_accessor: Callable[[], str],
    *,
    sqlite_engine: SqliteEngineService | None = None,
):
    """按当前配置模式创建对象存储设置仓储。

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
        return PostgresObjectStorageSettingsRepository(lambda: store)
    return ObjectStorageSettingsRepository(data_dir_accessor, sqlite_engine=sqlite_engine)


def _default_object_storage_settings() -> ObjectStorageRuntimeSettings:
    return ObjectStorageRuntimeSettings(
        gateway_provider=DEFAULT_OBJECT_STORAGE_GATEWAY_PROVIDER,
        object_storage_endpoint=DEFAULT_OBJECT_STORAGE_ENDPOINT,
        object_storage_region=DEFAULT_OBJECT_STORAGE_REGION,
        object_storage_bucket_name=DEFAULT_OBJECT_STORAGE_BUCKET_NAME,
        object_storage_public_base_url=DEFAULT_OBJECT_STORAGE_PUBLIC_BASE_URL,
        object_storage_object_key_prefix=DEFAULT_OBJECT_STORAGE_OBJECT_KEY_PREFIX,
        object_storage_access_key_id=None,
        object_storage_access_key_secret=None,
        connect_timeout_seconds=DEFAULT_OBJECT_STORAGE_CONNECT_TIMEOUT_SECONDS,
        updated_at=None,
        replace_base64_with_url=DEFAULT_OBJECT_STORAGE_REPLACE_BASE64_WITH_URL,
    )


def object_storage_settings_from_payload(
    payload: dict[str, Any] | None,
) -> ObjectStorageRuntimeSettings:
    if payload is None:
        return _default_object_storage_settings()
    return ObjectStorageRuntimeSettings(
        gateway_provider=_normalize_gateway_provider(payload.get("gateway_provider")),
        object_storage_endpoint=str(payload.get("object_storage_endpoint") or DEFAULT_OBJECT_STORAGE_ENDPOINT),
        object_storage_region=str(payload.get("object_storage_region") or DEFAULT_OBJECT_STORAGE_REGION),
        object_storage_bucket_name=str(payload.get("object_storage_bucket_name") or DEFAULT_OBJECT_STORAGE_BUCKET_NAME),
        object_storage_public_base_url=str(
            payload.get("object_storage_public_base_url") or DEFAULT_OBJECT_STORAGE_PUBLIC_BASE_URL
        ),
        object_storage_object_key_prefix=str(
            payload.get("object_storage_object_key_prefix") or DEFAULT_OBJECT_STORAGE_OBJECT_KEY_PREFIX
        ),
        object_storage_access_key_id=_nullable_text(payload.get("object_storage_access_key_id")),
        object_storage_access_key_secret=_nullable_text(payload.get("object_storage_access_key_secret")),
        connect_timeout_seconds=max(
            int(payload.get("connect_timeout_seconds") or DEFAULT_OBJECT_STORAGE_CONNECT_TIMEOUT_SECONDS),
            DEFAULT_OBJECT_STORAGE_CONNECT_TIMEOUT_SECONDS,
        ),
        updated_at=str(payload["updated_at"]) if payload.get("updated_at") is not None else None,
        replace_base64_with_url=_normalize_bool(
            payload.get("replace_base64_with_url"),
            default=DEFAULT_OBJECT_STORAGE_REPLACE_BASE64_WITH_URL,
        ),
    )


def prepare_object_storage_save(
    *, gateway_provider: str, object_storage_endpoint: str, object_storage_region: str,
    object_storage_bucket_name: str, object_storage_public_base_url: str, object_storage_object_key_prefix: str,
    object_storage_access_key_id: str | None, object_storage_access_key_secret: str | None, connect_timeout_seconds: int,
    replace_base64_with_url: bool = DEFAULT_OBJECT_STORAGE_REPLACE_BASE64_WITH_URL,
) -> tuple[ObjectStorageRuntimeSettings, dict[str, Any]]:
    """Normalize one shared setting and its PG payload, without touching the authority or the snapshot."""
    settings = ObjectStorageRuntimeSettings(
        gateway_provider=_normalize_gateway_provider(gateway_provider),
        object_storage_endpoint=object_storage_endpoint.strip() or DEFAULT_OBJECT_STORAGE_ENDPOINT,
        object_storage_region=object_storage_region.strip() or DEFAULT_OBJECT_STORAGE_REGION,
        object_storage_bucket_name=object_storage_bucket_name.strip() or DEFAULT_OBJECT_STORAGE_BUCKET_NAME,
        object_storage_public_base_url=(
            object_storage_public_base_url.strip() or DEFAULT_OBJECT_STORAGE_PUBLIC_BASE_URL
        ).rstrip('/'),
        object_storage_object_key_prefix=(
            object_storage_object_key_prefix.strip() or DEFAULT_OBJECT_STORAGE_OBJECT_KEY_PREFIX
        ).strip('/'),
        object_storage_access_key_id=_normalize_nullable_text(object_storage_access_key_id),
        object_storage_access_key_secret=_normalize_nullable_text(object_storage_access_key_secret),
        connect_timeout_seconds=max(int(connect_timeout_seconds), DEFAULT_OBJECT_STORAGE_CONNECT_TIMEOUT_SECONDS),
        updated_at=_utc_now_text(),
        replace_base64_with_url=bool(replace_base64_with_url),
    )
    return settings, _object_storage_settings_payload(settings)


def _object_storage_settings_payload(
    settings: ObjectStorageRuntimeSettings,
) -> dict[str, Any]:
    return {
        "gateway_provider": settings.gateway_provider,
        "object_storage_endpoint": settings.object_storage_endpoint,
        "object_storage_region": settings.object_storage_region,
        "object_storage_bucket_name": settings.object_storage_bucket_name,
        "object_storage_public_base_url": settings.object_storage_public_base_url,
        "object_storage_object_key_prefix": settings.object_storage_object_key_prefix,
        "object_storage_access_key_id": settings.object_storage_access_key_id,
        "object_storage_access_key_secret": settings.object_storage_access_key_secret,
        "connect_timeout_seconds": settings.connect_timeout_seconds,
        "replace_base64_with_url": settings.replace_base64_with_url,
        "updated_at": settings.updated_at,
    }

def _normalize_bool(value: object, *, default: bool) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    text = str(value).strip().lower()
    if text in {"1", "true", "yes", "on"}:
        return True
    if text in {"0", "false", "no", "off"}:
        return False
    return default


def _nullable_text(value: object) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _normalize_nullable_text(value: str | None) -> str | None:
    if value is None:
        return None
    text = value.strip()
    return text or None


def _normalize_gateway_provider(value: object) -> str:
    provider = str(value or "").strip()
    if provider == DEFAULT_OBJECT_STORAGE_GATEWAY_PROVIDER:
        return provider
    return DEFAULT_OBJECT_STORAGE_GATEWAY_PROVIDER


def _utc_now_text() -> str:
    return datetime.now(timezone.utc).isoformat()
