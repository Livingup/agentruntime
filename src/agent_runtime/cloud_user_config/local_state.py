# -*- coding: utf-8 -*-
"""机器本地云端共享配置引导状态与共享配置快照存储。

PostgreSQL 仍然是共享配置写入权威；本模块只保存本机启动判断所需的引导完成状态，
以及 PostgreSQL 已成功拉取过的只读快照，用于后续桌面启动和共享配置读取脱离同步数据库连接。
"""
from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, TypeVar

from agent_runtime.cloud_user_config.bootstrap_settings import (
    BOOTSTRAP_SETTINGS_SCHEMA, BOOTSTRAP_SETTINGS_SELECT, BOOTSTRAP_SETTINGS_UPSERT,
    CloudUserConfigBootstrapSettings, bootstrap_settings_values,
)
from agent_runtime.cloud_user_config.config import CloudUserConfigDatabaseConfig
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.infrastructure.sqlite_maintenance import configure_sqlite_connection
from agent_runtime.infrastructure.sqlite_repository_binding import ColdDatabaseSyncBridge, LazyDatabaseBinding
from agent_runtime.sqlite_engine import CallContext, DatabaseHandle, DatabaseTier, ReadLane, SqliteEngineService, WriteReceipt


_STATE_SCHEMA = """
CREATE TABLE IF NOT EXISTS cloud_user_config_bootstrap_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    object_storage_decision TEXT NOT NULL DEFAULT 'pending',
    completed_at TEXT,
    updated_at TEXT NOT NULL
);
"""

_SNAPSHOT_SCHEMA = """
CREATE TABLE IF NOT EXISTS cloud_user_config_shared_snapshot (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    config_key_json TEXT NOT NULL,
    revision INTEGER NOT NULL,
    items_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""

_STATE_SELECT = 'SELECT object_storage_decision, completed_at, updated_at FROM cloud_user_config_bootstrap_state WHERE id = 1'
_SNAPSHOT_SELECT = (
    'SELECT config_key_json, revision, items_json, updated_at FROM cloud_user_config_shared_snapshot WHERE id = 1'
)
_STATE_UPSERT = (
    'INSERT INTO cloud_user_config_bootstrap_state (id, object_storage_decision, completed_at, updated_at) '
    'VALUES (1, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET object_storage_decision = excluded.object_storage_decision, '
    'completed_at = excluded.completed_at, updated_at = excluded.updated_at'
)

OBJECT_STORAGE_DECISION_PENDING = "pending"
OBJECT_STORAGE_DECISION_CONFIGURED = "configured"
OBJECT_STORAGE_DECISION_SKIPPED = "skipped"
_OBJECT_STORAGE_DECISIONS = {
    OBJECT_STORAGE_DECISION_PENDING,
    OBJECT_STORAGE_DECISION_CONFIGURED,
    OBJECT_STORAGE_DECISION_SKIPPED,
}


@dataclass(frozen=True, slots=True)
class CloudUserConfigBootstrapState:
    """本机云端共享配置引导状态。"""

    object_storage_decision: str
    completed_at: str | None
    updated_at: str | None

    @classmethod
    def from_row(cls, row: tuple) -> CloudUserConfigBootstrapState:
        return cls(
            object_storage_decision=_normalize_object_storage_decision(row[0]),
            completed_at=str(row[1]) if row[1] is not None else None,
            updated_at=str(row[2]) if row[2] is not None else None,
        )

    @property
    def object_storage_configured_or_skipped(self) -> bool:
        return self.object_storage_decision in {
            OBJECT_STORAGE_DECISION_CONFIGURED,
            OBJECT_STORAGE_DECISION_SKIPPED,
        }


@dataclass(frozen=True, slots=True)
class CloudUserConfigLocalSnapshot:
    """本机共享配置快照元数据与 payload。"""

    config_key: tuple[object, ...]
    revision: int
    items: dict[tuple[str, str], dict[str, Any]]
    updated_at: str

    @classmethod
    def from_row(
        cls, row: tuple, *, expected_config_key: tuple[object, ...] | None,
    ) -> CloudUserConfigLocalSnapshot | None:
        config_key = _config_key_from_json(str(row[0] or "[]"))
        if expected_config_key is not None and config_key != expected_config_key:
            return None
        return cls(
            config_key=config_key, revision=int(row[1] or 0),
            items=_items_from_json(str(row[2] or "[]")),
            updated_at=str(row[3]) if row[3] is not None else "",
        )


@dataclass(frozen=True, slots=True)
class CloudUserConfigLocalReadiness:
    """本机启动模式判定所需的只读状态。"""

    credentials_saved: bool
    shared_config_snapshot_ready: bool
    object_storage_configured_or_skipped: bool
    completed: bool
    completed_at: str | None
    snapshot_updated_at: str | None
    object_storage_decision: str
    error_message: str | None = None

    @classmethod
    def evaluate(
        cls, credentials_saved: bool, state: CloudUserConfigBootstrapState,
        snapshot: CloudUserConfigLocalSnapshot | None, *, error_message: str | None = None,
    ) -> CloudUserConfigLocalReadiness:
        return cls(
            credentials_saved=credentials_saved, shared_config_snapshot_ready=snapshot is not None,
            object_storage_configured_or_skipped=state.object_storage_configured_or_skipped,
            completed=bool(credentials_saved and snapshot is not None and state.object_storage_configured_or_skipped
                           and state.completed_at),
            completed_at=state.completed_at, object_storage_decision=state.object_storage_decision,
            snapshot_updated_at=snapshot.updated_at if snapshot is not None else None, error_message=error_message,
        )


class CloudUserConfigLocalStateRepository:
    """机器本地 bootstrap 状态与共享配置快照 SQLite 仓储。"""

    def __init__(self, data_dir_accessor: Callable[[], str]) -> None:
        self._data_dir_accessor = data_dir_accessor

    def get_state(self) -> CloudUserConfigBootstrapState:
        conn = self._connect()
        try:
            row = conn.execute(_STATE_SELECT).fetchone()
        finally:
            conn.close()
        if row is None:
            return CloudUserConfigBootstrapState(
                object_storage_decision=OBJECT_STORAGE_DECISION_PENDING,
                completed_at=None,
                updated_at=None,
            )
        return CloudUserConfigBootstrapState.from_row(row)

    def mark_object_storage_configured(self) -> CloudUserConfigBootstrapState:
        return self._save_state(object_storage_decision=OBJECT_STORAGE_DECISION_CONFIGURED)

    def mark_object_storage_skipped(self) -> CloudUserConfigBootstrapState:
        return self._save_state(object_storage_decision=OBJECT_STORAGE_DECISION_SKIPPED)

    def reset_object_storage_decision(self) -> CloudUserConfigBootstrapState:
        """重置 OSS 决策和完成标记，用于 PostgreSQL bootstrap 连接重新配置。"""
        return self._save_state(object_storage_decision=OBJECT_STORAGE_DECISION_PENDING)

    def save_snapshot(
        self,
        *,
        config_key: tuple[object, ...],
        revision: int,
        items: dict[tuple[str, str], dict[str, Any]],
    ) -> CloudUserConfigLocalSnapshot:
        now = _utc_now_text()
        conn = self._connect()
        try:
            _tx_write_shared_snapshot(conn, config_key=config_key, revision=revision, items=items, updated_at=now)
            conn.commit()
        finally:
            conn.close()
        snapshot = self.get_snapshot(expected_config_key=config_key)
        if snapshot is None:
            raise RuntimeError("本机共享配置快照保存后无法读取。")
        return snapshot

    def refresh_active_snapshot(
        self, *, config_key: tuple[object, ...], revision: int, items: dict[tuple[str, str], dict[str, Any]],
        previous_revision: int | None,
    ) -> None:
        """Only refresh our target, without undoing a newer concurrent publication."""
        self.refresh_prepared_active_snapshot(prepare_active_snapshot(config_key, revision, items, previous_revision))

    def refresh_prepared_active_snapshot(self, params: ActiveSnapshotParams) -> None:
        conn = self._connect()
        try:
            conn.execute(_REFRESH_ACTIVE_SNAPSHOT, params)
            conn.commit()
        finally:
            conn.close()

    def get_snapshot(
        self,
        *,
        expected_config_key: tuple[object, ...] | None = None,
    ) -> CloudUserConfigLocalSnapshot | None:
        conn = self._connect()
        try:
            row = conn.execute(_SNAPSHOT_SELECT).fetchone()
        finally:
            conn.close()
        if row is None:
            return None
        return CloudUserConfigLocalSnapshot.from_row(row, expected_config_key=expected_config_key)

    def get_readiness(
        self,
        *,
        credentials_saved: bool,
        expected_config_key: tuple[object, ...] | None,
    ) -> CloudUserConfigLocalReadiness:
        try:
            state = self.get_state()
            snapshot = (
                self.get_snapshot(expected_config_key=expected_config_key)
                if expected_config_key is not None
                else None
            )
        except Exception as exc:  # noqa: BLE001 - 状态接口和启动判断需要降级为未就绪
            return CloudUserConfigLocalReadiness(
                credentials_saved=credentials_saved,
                shared_config_snapshot_ready=False,
                object_storage_configured_or_skipped=False,
                completed=False,
                completed_at=None,
                snapshot_updated_at=None,
                object_storage_decision=OBJECT_STORAGE_DECISION_PENDING,
                error_message=str(exc),
            )
        return CloudUserConfigLocalReadiness.evaluate(credentials_saved, state, snapshot)

    def db_path(self) -> Path:
        return Path(self._data_dir_accessor()).expanduser() / "cloud_user_config_bootstrap.db"

    def _save_state(self, *, object_storage_decision: str) -> CloudUserConfigBootstrapState:
        params = _decision_values(object_storage_decision)
        conn = self._connect()
        try:
            conn.execute(_STATE_UPSERT, params)
            conn.commit()
        finally:
            conn.close()
        return self.get_state()

    def _connect(self) -> sqlite3.Connection:
        path = self.db_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(path))
        configure_sqlite_connection(conn, is_long_lived=False)
        conn.execute(_STATE_SCHEMA)
        conn.execute(_SNAPSHOT_SCHEMA)
        conn.commit()
        return conn


def _decision_values(value: str) -> tuple[str, str | None, str]:
    decision = _normalize_object_storage_decision(value)
    now = _utc_now_text()
    return decision, None if decision == OBJECT_STORAGE_DECISION_PENDING else now, now


def _normalize_object_storage_decision(value: object) -> str:
    decision = str(value or "").strip().lower()
    if decision in _OBJECT_STORAGE_DECISIONS:
        return decision
    return OBJECT_STORAGE_DECISION_PENDING


def _config_key_to_json(config_key: tuple[object, ...]) -> str:
    return json.dumps(list(config_key), ensure_ascii=False, separators=(",", ":"))


def _config_key_from_json(value: str) -> tuple[object, ...]:
    data = json.loads(value)
    if not isinstance(data, list):
        raise ValueError("本机共享配置快照 config_key_json 格式错误。")
    return tuple(data)


def _items_to_json(items: dict[tuple[str, str], dict[str, Any]]) -> str:
    serializable = [
        {"namespace": namespace, "item_id": item_id, "payload": payload}
        for (namespace, item_id), payload in sorted(items.items())
    ]
    return json.dumps(serializable, ensure_ascii=False, separators=(",", ":"))


def _items_from_json(value: str) -> dict[tuple[str, str], dict[str, Any]]:
    data = json.loads(value)
    if not isinstance(data, list):
        raise ValueError("本机共享配置快照 items_json 格式错误。")
    items: dict[tuple[str, str], dict[str, Any]] = {}
    for item in data:
        if not isinstance(item, dict):
            raise ValueError("本机共享配置快照条目格式错误。")
        namespace = str(item.get("namespace", ""))
        item_id = str(item.get("item_id", ""))
        payload = item.get("payload")
        if not namespace or not item_id or not isinstance(payload, dict):
            raise ValueError("本机共享配置快照条目缺少 namespace/item_id/payload。")
        items[(namespace, item_id)] = dict(payload)
    return items


def _utc_now_text() -> str:
    return datetime.now(timezone.utc).isoformat()


def initialize_bootstrap_schema(conn: sqlite3.Connection) -> None:
    conn.execute(BOOTSTRAP_SETTINGS_SCHEMA)
    conn.execute(_STATE_SCHEMA)
    conn.execute(_SNAPSHOT_SCHEMA)


_T = TypeVar('_T')


async def finish_bootstrap_write(operation: Coroutine[Any, Any, _T]) -> _T:
    """Join this one dispatched effect; cancelling an executor await cannot stop its commit."""
    task = asyncio.create_task(operation, name='cloud-config-bootstrap-write')
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                continue
            except Exception:
                break
        if not task.cancelled() and (error := task.exception()) is not None:
            logging.getLogger(__name__).warning('引导写入取消收尾失败: %s', type(error).__name__)
        raise


class BootstrapDatabaseBinding:
    """App-local access to the host's original bootstrap DB; never owns the engine."""

    def __init__(self, engine: SqliteEngineService) -> None:
        self._engine = engine
        self._directory: str | None = None
        self._binding: LazyDatabaseBinding | None = None
        self._sync_bridge = ColdDatabaseSyncBridge(
            engine,
            name='cloud_user_config_bootstrap',
            tier=DatabaseTier.COLD,
            schema=initialize_bootstrap_schema,
            foreign_keys=True,
        )

    def sync_ready(self) -> bool:
        return self._sync_bridge.is_available()

    def read_snapshot_sync(
        self,
        directory: str,
        *,
        expected_config_key: tuple[object, ...] | None = None,
    ) -> CloudUserConfigLocalSnapshot | None:
        path = Path(directory).expanduser() / 'cloud_user_config_bootstrap.db'
        result = self._sync_bridge.query_one(
            path,
            _SNAPSHOT_SELECT,
            lane=ReadLane.HEAVY,
            operation='bootstrap.read_snapshot_sync',
            caller_id='cloud_user_config',
        )
        if not result.rows:
            return None
        return CloudUserConfigLocalSnapshot.from_row(result.rows[0], expected_config_key=expected_config_key)

    def refresh_active_snapshot_sync(self, directory: str, params: ActiveSnapshotParams) -> WriteReceipt:
        path = Path(directory).expanduser() / 'cloud_user_config_bootstrap.db'
        return self._sync_bridge.execute_write(
            path,
            _REFRESH_ACTIVE_SNAPSHOT,
            params,
            operation='bootstrap.refresh_active_snapshot_sync',
            caller_id='cloud_user_config',
        )

    def save_snapshot_sync(
        self,
        directory: str,
        *,
        config_key: tuple[object, ...],
        revision: int,
        items: dict[tuple[str, str], dict[str, Any]],
    ) -> None:
        path = Path(directory).expanduser() / 'cloud_user_config_bootstrap.db'
        params = _snapshot_values(config_key, revision, items, _utc_now_text())
        self._sync_bridge.execute_write(
            path,
            _SNAPSHOT_UPSERT,
            params,
            operation='bootstrap.save_snapshot_sync',
            caller_id='cloud_user_config',
        )

    async def get(self, directory: str) -> DatabaseHandle:
        if self._binding is None or self._directory != directory:
            self._binding = LazyDatabaseBinding(
                self._engine, name='cloud_user_config_bootstrap', tier=DatabaseTier.COLD,
                path=lambda: Path(directory).expanduser() / 'cloud_user_config_bootstrap.db',
                schema=initialize_bootstrap_schema,
            )
            self._directory = directory
        return await self._binding.get()

    async def read_credentials(self, directory: str) -> CloudUserConfigBootstrapSettings | None:
        db = await self.get(directory)
        result = await db.query_one(BOOTSTRAP_SETTINGS_SELECT, ctx=CallContext('runtime_bootstrap', 'first_run.credentials'))
        return CloudUserConfigBootstrapSettings.from_row(result.rows[0]) if result.rows else None

    async def save_credentials(self, config: CloudUserConfigDatabaseConfig) -> None:
        db = await self.get(config.bootstrap_data_dir)
        receipt = await finish_bootstrap_write(db.execute_write(
            BOOTSTRAP_SETTINGS_UPSERT, bootstrap_settings_values(config),
            ctx=CallContext('runtime_bootstrap', 'first_run.save_credentials'),
        ))
        if receipt.rowcount != 1 or await self.read_credentials(config.bootstrap_data_dir) is None:
            raise RuntimeError('本机引导凭据保存后无法确认。')

    async def save_first_snapshot(
        self, directory: str, key: tuple[object, ...], revision: int, items: dict[tuple[str, str], dict[str, Any]],
    ) -> None:
        db = await self.get(directory)
        params = await monitored_to_thread(
            _snapshot_values, key, revision, items, _utc_now_text(), caller='runtime_bootstrap',
            operation='first_run.encode_snapshot', pool=BlockingPool.CPU_RENDER,
        )
        receipt = await finish_bootstrap_write(db.execute_write(
            _SNAPSHOT_UPSERT, params, ctx=CallContext('runtime_bootstrap', 'first_run.save_snapshot'),
        ))
        # A committed read, not a projection of the input. Don't advance on an invalid snapshot.
        result = await db.query_one(_SNAPSHOT_SELECT, lane=ReadLane.HEAVY,
                                    ctx=CallContext('runtime_bootstrap', 'first_run.confirm_snapshot'))

        def valid() -> bool:
            try:
                return bool(result.rows and CloudUserConfigLocalSnapshot.from_row(result.rows[0], expected_config_key=key))
            except (ValueError, TypeError, OverflowError, RecursionError):
                return False

        if receipt.rowcount != 1 or not await monitored_to_thread(
            valid, caller='runtime_bootstrap', operation='first_run.verify_snapshot', pool=BlockingPool.CPU_RENDER,
        ):
            raise RuntimeError('本机共享配置快照保存后无法确认。')

    async def save_decision(self, directory: str, decision: str) -> None:
        db = await self.get(directory)
        receipt = await finish_bootstrap_write(db.execute_write(
            _STATE_UPSERT, _decision_values(decision), ctx=CallContext('runtime_bootstrap', 'first_run.save_decision'),
        ))
        result = await db.query_one(_STATE_SELECT, ctx=CallContext('runtime_bootstrap', 'first_run.confirm_decision'))
        if receipt.rowcount != 1 or not result.rows or result.rows[0][0] != decision:
            raise RuntimeError('本机对象存储决定未写入。')

    async def read_state(self, directory: str) -> CloudUserConfigBootstrapState:
        db = await self.get(directory)
        result = await db.query_one(_STATE_SELECT, ctx=CallContext('runtime_bootstrap', 'database_settings.read_state'))
        if not result.rows:
            return CloudUserConfigBootstrapState(OBJECT_STORAGE_DECISION_PENDING, None, None)
        return CloudUserConfigBootstrapState.from_row(result.rows[0])

    async def atomic_commit_reconfigure(
        self,
        data_dir: str | Path,
        *,
        enabled: bool,
        backend: str,
        host: str,
        port: int,
        database: str,
        username: str,
        password: str | None,
        sslmode: str,
        pool_min_size: int,
        pool_max_size: int,
        connect_timeout_seconds: int,
        config_key: tuple[object, ...],
        revision: int,
        items: dict[tuple[str, str], dict[str, Any]],
        object_storage_decision: str | None = None,
    ) -> None:
        """Commit host Settings database reconfigure within one COLD write transaction."""
        now, password_text, decision, completed_at = _prepare_reconfigure_params(
            host=host,
            port=port,
            database=database,
            username=username,
            password=password,
            sslmode=sslmode,
            config_key=config_key,
            object_storage_decision=object_storage_decision,
        )
        snapshot_params = await monitored_to_thread(
            _snapshot_values, config_key, revision, items, now,
            caller='runtime_bootstrap', operation='database_settings.encode_snapshot', pool=BlockingPool.CPU_RENDER,
        )
        db = await self.get(str(data_dir))

        def _tx(conn: sqlite3.Connection) -> None:
            _tx_write_bootstrap_settings(
                conn,
                enabled=enabled,
                backend=backend,
                host=host,
                port=port,
                database=database,
                username=username,
                password_text=password_text,
                sslmode=sslmode,
                pool_min_size=pool_min_size,
                pool_max_size=pool_max_size,
                connect_timeout_seconds=connect_timeout_seconds,
                updated_at=now,
            )
            conn.execute(_SNAPSHOT_UPSERT, snapshot_params)
            if decision is not None:
                _tx_write_bootstrap_state(
                    conn,
                    object_storage_decision=decision,
                    completed_at=completed_at,
                    updated_at=now,
                )

        await finish_bootstrap_write(
            db.write_transaction(_tx, ctx=CallContext('runtime_bootstrap', 'database_settings.atomic_commit'))
        )

    async def refresh_active_snapshot(self, directory: str, params: ActiveSnapshotParams) -> WriteReceipt:
        db = await self.get(directory)
        return await db.execute_write(
            _REFRESH_ACTIVE_SNAPSHOT, params, ctx=CallContext('cloud_user_config', 'bootstrap.refresh_active_snapshot'),
        )


def _prepare_reconfigure_params(
    *,
    host: str,
    port: int,
    database: str,
    username: str,
    password: str | None,
    sslmode: str,
    config_key: tuple[object, ...],
    object_storage_decision: str | None,
) -> tuple[str, str | None, str | None, str | None]:
    expected_key = (
        host.strip(),
        int(port),
        database.strip(),
        username.strip(),
        (sslmode or "require").strip() or "require",
    )
    if tuple(config_key) != expected_key:
        raise ValueError("bootstrap credentials 与 shared snapshot config_key 不一致")
    now = _utc_now_text()
    password_text = (password or "").strip() or None
    decision = (
        _normalize_object_storage_decision(object_storage_decision)
        if object_storage_decision is not None
        else None
    )
    completed_at = (
        now
        if decision in {OBJECT_STORAGE_DECISION_CONFIGURED, OBJECT_STORAGE_DECISION_SKIPPED}
        else None
    )
    return now, password_text, decision, completed_at


def atomic_commit_database_reconfigure(
    data_dir: str | Path,
    *,
    enabled: bool,
    backend: str,
    host: str,
    port: int,
    database: str,
    username: str,
    password: str | None,
    sslmode: str,
    pool_min_size: int,
    pool_max_size: int,
    connect_timeout_seconds: int,
    config_key: tuple[object, ...],
    revision: int,
    items: dict[tuple[str, str], dict[str, Any]],
    object_storage_decision: str | None = None,
) -> None:
    """在同一 SQLite 事务中原子提交 bootstrap 凭据、共享快照与可选 OSS 决策。

    Settings 重配置必须保证这三项同进同退：任一写入失败则整体 rollback，
    避免出现“凭据已切到新目标但 snapshot/decision 仍是旧 key”的 readiness 失配。
    使用 BEGIN IMMEDIATE 串行化并发写者。
    """

    now, password_text, decision, completed_at = _prepare_reconfigure_params(
        host=host,
        port=port,
        database=database,
        username=username,
        password=password,
        sslmode=sslmode,
        config_key=config_key,
        object_storage_decision=object_storage_decision,
    )
    path = Path(data_dir).expanduser() / "cloud_user_config_bootstrap.db"
    path.parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(str(path))
    try:
        initialize_bootstrap_schema(conn)
        conn.execute("BEGIN IMMEDIATE")
        _tx_write_bootstrap_settings(
            conn,
            enabled=enabled,
            backend=backend,
            host=host,
            port=port,
            database=database,
            username=username,
            password_text=password_text,
            sslmode=sslmode,
            pool_min_size=pool_min_size,
            pool_max_size=pool_max_size,
            connect_timeout_seconds=connect_timeout_seconds,
            updated_at=now,
        )
        _tx_write_shared_snapshot(
            conn,
            config_key=config_key,
            revision=revision,
            items=items,
            updated_at=now,
        )
        if decision is not None:
            _tx_write_bootstrap_state(
                conn,
                object_storage_decision=decision,
                completed_at=completed_at,
                updated_at=now,
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _tx_write_bootstrap_settings(
    conn: sqlite3.Connection,
    *,
    enabled: bool,
    backend: str,
    host: str,
    port: int,
    database: str,
    username: str,
    password_text: str | None,
    sslmode: str,
    pool_min_size: int,
    pool_max_size: int,
    connect_timeout_seconds: int,
    updated_at: str,
) -> None:
    conn.execute(
        BOOTSTRAP_SETTINGS_UPSERT,
        (
            1 if enabled else 0,
            (backend or "postgresql").strip() or "postgresql",
            host.strip(),
            int(port),
            database.strip(),
            username.strip(),
            password_text,
            (sslmode or "require").strip() or "require",
            max(int(pool_min_size), 1),
            max(int(pool_max_size), 1),
            max(int(connect_timeout_seconds), 1),
            updated_at,
        ),
    )


_SNAPSHOT_UPSERT = (
    "INSERT INTO cloud_user_config_shared_snapshot (id, config_key_json, revision, items_json, updated_at) "
    "VALUES (1, ?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET "
    "config_key_json = excluded.config_key_json, revision = excluded.revision, "
    "items_json = excluded.items_json, updated_at = excluded.updated_at"
)
_REFRESH_ACTIVE_SNAPSHOT = _SNAPSHOT_UPSERT + (
    " WHERE cloud_user_config_shared_snapshot.config_key_json = excluded.config_key_json"
    " AND (cloud_user_config_shared_snapshot.revision <= excluded.revision"
    " OR cloud_user_config_shared_snapshot.revision = ?)"
)
ActiveSnapshotParams = tuple[str, int, str, str, int | None]


def _snapshot_values(
    config_key: tuple[object, ...], revision: int, items: dict[tuple[str, str], dict[str, Any]], updated_at: str,
) -> tuple[str, int, str, str]:
    return _config_key_to_json(config_key), int(revision), _items_to_json(items), updated_at


def prepare_active_snapshot(
    config_key: tuple[object, ...], revision: int, items: dict[tuple[str, str], dict[str, Any]],
    previous_revision: int | None,
) -> ActiveSnapshotParams:
    return (*_snapshot_values(config_key, revision, items, _utc_now_text()), previous_revision)


def _tx_write_shared_snapshot(
    conn: sqlite3.Connection, *, config_key: tuple[object, ...], revision: int,
    items: dict[tuple[str, str], dict[str, Any]], updated_at: str,
) -> None:
    conn.execute(_SNAPSHOT_UPSERT, _snapshot_values(config_key, revision, items, updated_at))


def _tx_write_bootstrap_state(
    conn: sqlite3.Connection,
    *,
    object_storage_decision: str,
    completed_at: str | None,
    updated_at: str,
) -> None:
    conn.execute(_STATE_UPSERT, (object_storage_decision, completed_at, updated_at))
