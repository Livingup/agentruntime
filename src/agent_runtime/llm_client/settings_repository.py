# -*- coding: utf-8 -*-
"""LLM 运行时共享设置以 PostgreSQL 为写权威；SQLite 类仅保留给显式的旧格式调用方。"""
from __future__ import annotations

import logging
import os
import sqlite3
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.infrastructure.sqlite_maintenance import configure_sqlite_connection

logger = logging.getLogger(__name__)

DEFAULT_RESPONSE_HEADER_TIMEOUT_MINUTES = 20
DEFAULT_STREAM_IDLE_TIMEOUT_MINUTES = 20
# 块间空闲超时的硬上限：必须小于 1 小时的 attempt watchdog（llm_request_service），
# 否则外层先杀请求，SDK 的 stream_idle 计时器永远不会触发，设置项会变成假开关。
MAX_STREAM_IDLE_TIMEOUT_MINUTES = 60

_SCHEMA = """
CREATE TABLE IF NOT EXISTS llm_client_settings (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    response_header_timeout_minutes INTEGER NOT NULL,
    stream_idle_timeout_minutes INTEGER NOT NULL DEFAULT 20,
    updated_at TEXT NOT NULL
);
"""


def _ensure_schema(conn: sqlite3.Connection) -> None:
    """建表并幂等补列：CREATE TABLE IF NOT EXISTS 不会给旧库补列。"""
    conn.execute(_SCHEMA)
    columns = {row[1] for row in conn.execute("PRAGMA table_info(llm_client_settings)").fetchall()}
    if "stream_idle_timeout_minutes" not in columns:
        conn.execute(
            "ALTER TABLE llm_client_settings ADD COLUMN "
            f"stream_idle_timeout_minutes INTEGER NOT NULL DEFAULT {DEFAULT_STREAM_IDLE_TIMEOUT_MINUTES}"
        )
    conn.commit()


def _utc_now_text() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass(frozen=True, slots=True)
class LlmClientRuntimeSettings:
    """LLM 客户端运行态通用配置实体。"""

    response_header_timeout_minutes: int = DEFAULT_RESPONSE_HEADER_TIMEOUT_MINUTES
    stream_idle_timeout_minutes: int = DEFAULT_STREAM_IDLE_TIMEOUT_MINUTES
    updated_at: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "response_header_timeout_minutes": self.response_header_timeout_minutes,
            "stream_idle_timeout_minutes": self.stream_idle_timeout_minutes,
            "updated_at": self.updated_at,
        }


class LlmClientSettingsRepository:
    """LLM 客户端运行时设置的本地 SQLite 仓储。"""

    def __init__(self, data_dir_accessor: Callable[[], str]) -> None:
        self._data_dir_accessor = data_dir_accessor

    def get_settings(self) -> LlmClientRuntimeSettings:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT response_header_timeout_minutes, stream_idle_timeout_minutes, updated_at "
                "FROM llm_client_settings WHERE id = 1"
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            return LlmClientRuntimeSettings()
        timeout_val = int(row[0]) if row[0] is not None and row[0] > 0 else DEFAULT_RESPONSE_HEADER_TIMEOUT_MINUTES
        idle_val = int(row[1]) if row[1] is not None and row[1] > 0 else DEFAULT_STREAM_IDLE_TIMEOUT_MINUTES
        return LlmClientRuntimeSettings(
            response_header_timeout_minutes=timeout_val,
            stream_idle_timeout_minutes=idle_val,
            updated_at=str(row[2]) if row[2] is not None else None,
        )

    def save_settings(
        self,
        *,
        response_header_timeout_minutes: int,
        stream_idle_timeout_minutes: int | None = None,
    ) -> LlmClientRuntimeSettings:
        if response_header_timeout_minutes <= 0:
            raise ValueError("response_header_timeout_minutes 必须为正整数。")
        if stream_idle_timeout_minutes is None:
            # 旧调用方只改首包超时：保留已有块间空闲设置，不被静默重置为默认值。
            stream_idle_timeout_minutes = self.get_settings().stream_idle_timeout_minutes
        if stream_idle_timeout_minutes <= 0:
            raise ValueError("stream_idle_timeout_minutes 必须为正整数。")
        now = _utc_now_text()
        conn = self._connect()
        try:
            conn.execute(
                "INSERT INTO llm_client_settings "
                "(id, response_header_timeout_minutes, stream_idle_timeout_minutes, updated_at) "
                "VALUES (1, ?, ?, ?) "
                "ON CONFLICT(id) DO UPDATE SET "
                "response_header_timeout_minutes = excluded.response_header_timeout_minutes, "
                "stream_idle_timeout_minutes = excluded.stream_idle_timeout_minutes, "
                "updated_at = excluded.updated_at",
                (int(response_header_timeout_minutes), int(stream_idle_timeout_minutes), now),
            )
            conn.commit()
        finally:
            conn.close()
        return self.get_settings()

    def db_path(self) -> Path:
        return Path(self._data_dir_accessor()).expanduser() / "llm_client_settings.db"

    def _connect(self) -> sqlite3.Connection:
        path = self.db_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(path))
        configure_sqlite_connection(conn, is_long_lived=False)
        _ensure_schema(conn)
        return conn


class _BootstrapLlmClientSettingsRepository:
    """引导未完成：内部调用可读取默认值，无本地写入目标。"""

    def get_settings(self) -> LlmClientRuntimeSettings:
        return LlmClientRuntimeSettings()

    def save_settings(
        self,
        *,
        response_header_timeout_minutes: int,
        stream_idle_timeout_minutes: int | None = None,
    ) -> LlmClientRuntimeSettings:
        from agent_runtime.cloud_user_config.postgres_store import CloudUserConfigWriteUnavailableError

        if response_header_timeout_minutes <= 0:
            raise ValueError("response_header_timeout_minutes 必须为正整数。")
        if stream_idle_timeout_minutes is not None and stream_idle_timeout_minutes <= 0:
            raise ValueError("stream_idle_timeout_minutes 必须为正整数。")
        raise CloudUserConfigWriteUnavailableError("尚未配置 PostgreSQL，无法保存 LLM 客户端共享设置。")


class PostgresLlmClientSettingsRepository:
    """LLM 客户端用户共享设置的云端 PostgreSQL 仓储。

    启用云端用户配置时，设置持久化至 cloud_user_config_items，
    多端设备共享同一份超时设置，本地 SQLite 不再接收写操作。
    """

    _NAMESPACE = "llm_client.runtime_settings"
    _ITEM_ID = "default"

    def __init__(self, store_accessor: Callable[[], Any]) -> None:
        self._store_accessor = store_accessor

    def get_settings(self) -> LlmClientRuntimeSettings:
        try:
            store = self._store_accessor()
            payload = store.get_payload(self._NAMESPACE, self._ITEM_ID)
        except Exception as exc:
            logger.warning("从云端用户配置读取 LLM 客户端设置失败，回退默认值: %s", exc)
            return LlmClientRuntimeSettings()

        if not payload or not isinstance(payload, dict):
            return LlmClientRuntimeSettings()

        raw_timeout = payload.get("response_header_timeout_minutes")
        try:
            timeout_val = int(raw_timeout) if raw_timeout is not None and int(raw_timeout) > 0 else DEFAULT_RESPONSE_HEADER_TIMEOUT_MINUTES
        except (ValueError, TypeError):
            timeout_val = DEFAULT_RESPONSE_HEADER_TIMEOUT_MINUTES

        raw_idle = payload.get("stream_idle_timeout_minutes")
        try:
            idle_val = int(raw_idle) if raw_idle is not None and int(raw_idle) > 0 else DEFAULT_STREAM_IDLE_TIMEOUT_MINUTES
        except (ValueError, TypeError):
            idle_val = DEFAULT_STREAM_IDLE_TIMEOUT_MINUTES

        return LlmClientRuntimeSettings(
            response_header_timeout_minutes=timeout_val,
            stream_idle_timeout_minutes=idle_val,
            updated_at=payload.get("updated_at"),
        )

    def save_settings(
        self,
        *,
        response_header_timeout_minutes: int,
        stream_idle_timeout_minutes: int | None = None,
    ) -> LlmClientRuntimeSettings:
        if response_header_timeout_minutes <= 0:
            raise ValueError("response_header_timeout_minutes 必须为正整数。")
        if stream_idle_timeout_minutes is None:
            # 旧调用方只改首包超时：保留云端已有块间空闲设置。
            stream_idle_timeout_minutes = self.get_settings().stream_idle_timeout_minutes
        if stream_idle_timeout_minutes <= 0:
            raise ValueError("stream_idle_timeout_minutes 必须为正整数。")

        now = _utc_now_text()
        payload = {
            "response_header_timeout_minutes": int(response_header_timeout_minutes),
            "stream_idle_timeout_minutes": int(stream_idle_timeout_minutes),
            "updated_at": now,
        }
        self._store_accessor().save_payload(self._NAMESPACE, self._ITEM_ID, payload)
        return self.get_settings()

    @property
    def storage_location(self) -> str:
        return f"postgresql:cloud_user_config_items/{self._NAMESPACE}/{self._ITEM_ID}"


# 全局单例持有引用，用于在无法方便传递 repository 的底层模块（如 pythonsdk_bridge）快速解析当前设置
_CURRENT_SETTINGS_REPOSITORY: Any | None = None


def set_current_llm_client_settings_repository(repo: Any) -> None:
    global _CURRENT_SETTINGS_REPOSITORY
    _CURRENT_SETTINGS_REPOSITORY = repo


def get_current_llm_client_settings_repository() -> Any | None:
    return _CURRENT_SETTINGS_REPOSITORY


def _timeout_override_seconds() -> float | None:
    raw_sec = os.environ.get("SPREAD_AI_LLM_RESPONSE_HEADER_TIMEOUT_SECONDS")
    if raw_sec is not None and raw_sec.strip():
        try:
            val_sec = float(raw_sec.strip())
            if val_sec > 0:
                return val_sec
        except ValueError:
            pass

    raw_min = os.environ.get("SPREAD_AI_LLM_RESPONSE_HEADER_TIMEOUT_MINUTES")
    if raw_min is not None and raw_min.strip():
        try:
            val_min = float(raw_min.strip())
            if val_min > 0:
                return val_min * 60.0
        except ValueError:
            pass

    return None


def _stream_idle_override_seconds() -> float | None:
    raw_sec = os.environ.get("SPREAD_AI_LLM_STREAM_IDLE_TIMEOUT_SECONDS")
    if raw_sec is not None and raw_sec.strip():
        try:
            val_sec = float(raw_sec.strip())
            if val_sec > 0:
                return val_sec
        except ValueError:
            pass

    raw_min = os.environ.get("SPREAD_AI_LLM_STREAM_IDLE_TIMEOUT_MINUTES")
    if raw_min is not None and raw_min.strip():
        try:
            val_min = float(raw_min.strip())
            if val_min > 0:
                return val_min * 60.0
        except ValueError:
            pass

    return None


def _read_timeout_seconds(repo: Any | None) -> float:
    if repo is not None:
        try:
            settings = repo.get_settings()
            if settings.response_header_timeout_minutes > 0:
                return float(settings.response_header_timeout_minutes * 60)
        except Exception as exc:
            logger.debug("获取 LLM 运行时设置异常，回退默认值: %s", exc)

    return float(DEFAULT_RESPONSE_HEADER_TIMEOUT_MINUTES * 60)


def _read_stream_idle_timeout_seconds(repo: Any | None) -> float:
    if repo is not None:
        try:
            settings = repo.get_settings()
            if settings.stream_idle_timeout_minutes > 0:
                return float(settings.stream_idle_timeout_minutes * 60)
        except Exception as exc:
            logger.debug("获取 LLM 运行时设置异常，回退默认值: %s", exc)

    return float(DEFAULT_STREAM_IDLE_TIMEOUT_MINUTES * 60)


def resolve_llm_stream_idle_timeout_seconds() -> float:
    """同步调用方：环境秒 → 环境分钟 → 当前仓储 → 默认 20 分钟。"""
    override = _stream_idle_override_seconds()
    return override if override is not None else _read_stream_idle_timeout_seconds(_CURRENT_SETTINGS_REPOSITORY)


def resolve_llm_response_header_timeout_seconds() -> float:
    """同步调用方：环境秒 → 环境分钟 → 当前仓储 → 默认 20 分钟。"""
    override = _timeout_override_seconds()
    return override if override is not None else _read_timeout_seconds(_CURRENT_SETTINGS_REPOSITORY)


async def aresolve_llm_response_header_timeout_seconds() -> float:
    """请求协程不能在事件循环执行同步仓储读取（包括首次加载共享设置快照）。"""
    override = _timeout_override_seconds()
    if override is not None:
        return override
    repo = _CURRENT_SETTINGS_REPOSITORY
    if repo is None:
        return float(DEFAULT_RESPONSE_HEADER_TIMEOUT_MINUTES * 60)
    return await monitored_to_thread(
        _read_timeout_seconds, repo, operation="llm.read_header_timeout",
        caller="llm_client_settings", pool=BlockingPool.DB_CORE,
    )


async def aresolve_llm_stream_idle_timeout_seconds() -> float:
    """请求协程不能在事件循环执行同步仓储读取（包括首次加载共享设置快照）。"""
    override = _stream_idle_override_seconds()
    if override is not None:
        return override
    repo = _CURRENT_SETTINGS_REPOSITORY
    if repo is None:
        return float(DEFAULT_STREAM_IDLE_TIMEOUT_MINUTES * 60)
    return await monitored_to_thread(
        _read_stream_idle_timeout_seconds, repo, operation="llm.read_stream_idle_timeout",
        caller="llm_client_settings", pool=BlockingPool.DB_CORE,
    )


def create_llm_client_settings_repository(
    data_dir_accessor: Callable[[], str] | None = None,
    *,
    sqlite_engine: Any | None = None,
) -> PostgresLlmClientSettingsRepository | _BootstrapLlmClientSettingsRepository:
    """旧调用签名可传本地路径函数；共享设置不得据此创建、读取或写入 SQLite。"""
    from agent_runtime.cloud_user_config.postgres_store import PostgresUserConfigStore
    from agent_runtime.config import ConfigRegistry

    if not ConfigRegistry.instance().cloud_user_config_database.is_postgresql_enabled:
        set_current_llm_client_settings_repository(None)
        return _BootstrapLlmClientSettingsRepository()

    config_accessor = lambda: ConfigRegistry.instance().cloud_user_config_database
    store = (
        PostgresUserConfigStore(config_accessor, sqlite_engine=sqlite_engine)
        if sqlite_engine is not None
        else PostgresUserConfigStore(config_accessor)
    )
    repo = PostgresLlmClientSettingsRepository(lambda: store)
    set_current_llm_client_settings_repository(repo)
    return repo
