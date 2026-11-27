# -*- coding: utf-8 -*-
"""云端用户全局配置 PostgreSQL 通用 JSONB 存储。"""
from __future__ import annotations

import asyncio
import logging
import threading
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import dataclass
from typing import Any, Callable, Iterator, TypeVar

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from agent_runtime.cloud_user_config.config import CloudUserConfigDatabaseConfig
from agent_runtime.cloud_user_config.local_state import (
    ActiveSnapshotParams, BootstrapDatabaseBinding, CloudUserConfigLocalStateRepository,
    finish_bootstrap_write, prepare_active_snapshot,
)
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.infrastructure.runtime_resource_stages import ResourceStage, observe_stage
from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry
from agent_runtime.sqlite_engine import SqliteEngineService

logger = logging.getLogger("agent_runtime.cloud_user_config.postgres_store")

CONFIG_CENTER_POLL_INTERVAL_SECONDS = 5
# PostgreSQL advisory locks are scoped to the current database. 该常量只用于串行化
# cloud_user_config schema 初始化，避免多台 Runtime release 同时 CREATE OR REPLACE
# FUNCTION / CREATE TRIGGER 时并发更新 PostgreSQL 系统 catalog。
_SCHEMA_INITIALIZATION_ADVISORY_LOCK_ID = 732145908367451201

_SCHEMA_TABLE_SQL = """\
CREATE TABLE IF NOT EXISTS cloud_user_config_items (
    namespace   TEXT NOT NULL,
    item_id     TEXT NOT NULL,
    payload     JSONB NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (namespace, item_id)
);
"""

_SCHEMA_INDEX_SQL = """\
CREATE INDEX IF NOT EXISTS idx_cloud_user_config_items_namespace
    ON cloud_user_config_items(namespace);
"""

_SCHEMA_REVISION_SEQUENCE_SQL = """\
CREATE SEQUENCE IF NOT EXISTS cloud_user_config_revision_seq;
"""

_SCHEMA_REVISION_STATE_TABLE_SQL = """\
CREATE TABLE IF NOT EXISTS cloud_user_config_revision_state (
    id          BOOLEAN PRIMARY KEY DEFAULT TRUE,
    revision    BIGINT NOT NULL DEFAULT nextval('cloud_user_config_revision_seq'),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (id)
);
"""

_SCHEMA_REVISION_STATE_INIT_SQL = """\
INSERT INTO cloud_user_config_revision_state (id)
VALUES (TRUE)
ON CONFLICT (id) DO NOTHING;
"""

_SCHEMA_TOUCH_TRIGGER_FUNCTION_SQL = """\
CREATE OR REPLACE FUNCTION cloud_user_config_touch_revision()
RETURNS trigger AS $$
BEGIN
    UPDATE cloud_user_config_revision_state
    SET revision = nextval('cloud_user_config_revision_seq'),
        updated_at = now()
    WHERE id = TRUE;
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
"""

_SCHEMA_ITEM_UPDATED_AT_FUNCTION_SQL = """\
CREATE OR REPLACE FUNCTION cloud_user_config_set_item_updated_at()
RETURNS trigger AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
"""

_SCHEMA_ITEM_UPDATED_AT_TRIGGER_SQL = """\
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_trigger
        WHERE tgname = 'trg_cloud_user_config_set_item_updated_at'
    ) THEN
        CREATE TRIGGER trg_cloud_user_config_set_item_updated_at
        BEFORE UPDATE ON cloud_user_config_items
        FOR EACH ROW
        EXECUTE FUNCTION cloud_user_config_set_item_updated_at();
    END IF;
END
$$;
"""

_SCHEMA_TOUCH_TRIGGER_SQL = """\
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_trigger
        WHERE tgname = 'trg_cloud_user_config_touch_revision'
    ) THEN
        CREATE TRIGGER trg_cloud_user_config_touch_revision
        AFTER INSERT OR UPDATE OR DELETE ON cloud_user_config_items
        FOR EACH ROW
        EXECUTE FUNCTION cloud_user_config_touch_revision();
    END IF;
END
$$;
"""


@dataclass(frozen=True, slots=True)
class CloudUserConfigCacheSnapshot:
    """共享配置表当前数据和数据库侧版本号快照。"""

    revision: int
    items: dict[tuple[str, str], dict[str, Any]]
    config_key: tuple[object, ...] | None = None


@dataclass(frozen=True, slots=True, repr=False)
class _PollRefresh:
    directory: str
    key: tuple[object, ...]
    previous: int | None
    snapshot: CloudUserConfigCacheSnapshot


class CloudUserConfigWriteUnavailableError(RuntimeError):
    """PostgreSQL 写权威暂不可用，禁止把共享配置写入本地快照伪造成功。"""


_T = TypeVar('_T')


async def _first_run_pg(operation: str, work: Callable[[], _T]) -> _T:
    def safe() -> _T:
        try:
            return work()
        except Exception as exc:
            # Driver errors can include credentials/parameters; even scheduler diagnostics see only the type.
            raise CloudUserConfigWriteUnavailableError(f'引导数据库操作失败 ({type(exc).__name__})。') from None

    return await monitored_to_thread(safe, caller='runtime_bootstrap', operation=operation, pool=BlockingPool.DB_CORE)


def _config_key(config: CloudUserConfigDatabaseConfig) -> tuple[object, ...]:
    return (
        config.host,
        config.port,
        config.database,
        config.username,
        config.sslmode,
    )


class PostgresUserConfigStore:
    """面向仓储实现的 PostgreSQL JSONB 配置存储与本机缓存网关。

    PostgreSQL 的 cloud_user_config_items 是用户共享配置写权威；数据库侧 trigger 维护
    cloud_user_config_revision_state.revision。Runtime 本机通过机器本地持久化快照支持
    离线冷启动读取，再把快照加载为进程内热缓存。写入必须先成功落到 PostgreSQL，随后
    重新拉取权威快照并同步更新进程缓存与本地持久化快照，禁止离线写入本地快照形成双权威。
    """

    _cache_lock = threading.RLock()
    _cache_revision: int | None = None
    _cache_items: dict[tuple[str, str], dict[str, Any]] = {}
    _cache_config_key: tuple[object, ...] | None = None
    _schema_lock = threading.RLock()
    _schema_initialized_config_keys: set[tuple[object, ...]] = set()
    _revision_listener_lock = threading.RLock()
    _revision_listeners: list[Any] = []

    @classmethod
    def subscribe_revision_published(cls, listener: Any):
        """注册共享配置 revision 缓存刷新后的只读回调，返回取消订阅函数。"""
        with cls._revision_listener_lock:
            if listener not in cls._revision_listeners:
                cls._revision_listeners.append(listener)

        def _unsubscribe() -> None:
            with cls._revision_listener_lock:
                if listener in cls._revision_listeners:
                    cls._revision_listeners.remove(listener)

        return _unsubscribe

    @classmethod
    def _notify_revision_published(cls, revision: int | None) -> None:
        if revision is None:
            return
        with cls._revision_listener_lock:
            listeners = tuple(cls._revision_listeners)
        for listener in listeners:
            try:
                listener(revision)
            except Exception:
                logger.exception("cloud_user_config revision 刷新监听回调失败: revision=%s", revision)

    def __init__(
        self,
        config_accessor: Callable[[], CloudUserConfigDatabaseConfig],
        *,
        local_state_repository: CloudUserConfigLocalStateRepository | None = None,
        bootstrap_only: bool = False,
        sqlite_engine: SqliteEngineService | None = None,
    ) -> None:
        self._config_accessor = config_accessor
        self._local_state_repository = local_state_repository
        self._bootstrap_only = bootstrap_only
        self._sqlite_engine = sqlite_engine
        self._bootstrap_binding = (
            BootstrapDatabaseBinding(sqlite_engine)
            if sqlite_engine is not None
            else None
        )

    @classmethod
    def reset_process_cache_for_tests(cls) -> None:
        """清空进程级配置缓存，仅供测试隔离使用。"""

        with cls._cache_lock:
            cls._cache_revision = None
            cls._cache_items = {}
            cls._cache_config_key = None
        with cls._schema_lock:
            cls._schema_initialized_config_keys = set()

    @classmethod
    def start_background_revision_polling(
        cls,
        config_accessor: Callable[[], CloudUserConfigDatabaseConfig],
        sqlite_engine: SqliteEngineService | None = None,
        *,
        interval_seconds: int = CONFIG_CENTER_POLL_INTERVAL_SECONDS,
    ) -> asyncio.Task[None]:
        """启动 Runtime 后端配置缓存 revision 轮询任务。"""

        interval = max(int(interval_seconds), 1)
        store = cls(config_accessor, sqlite_engine=sqlite_engine)
        database = BootstrapDatabaseBinding(sqlite_engine) if sqlite_engine is not None else None
        return get_runtime_task_registry().create_task(
            store._poll_database_revision(interval, database),
            task_name="cloud-user-config-cache-revision-poller",
            owner_type="cloud_user_config",
            owner_id="postgres",
            task_class="revision_poller",
            diagnostic_context={"poll_interval_seconds": interval},
        )

    def list_payloads(self, namespace: str) -> list[dict[str, Any]]:
        items = self._snapshot_for_read().items
        rows = ((item_id, payload) for (ns, item_id), payload in items.items() if ns == namespace)
        return [deepcopy(payload) for _, payload in sorted(rows, key=lambda item: item[0])]

    def get_payload(self, namespace: str, item_id: str) -> dict[str, Any] | None:
        payload = self._snapshot_for_read().items.get((namespace, item_id))
        return deepcopy(payload) if payload is not None else None

    def save_payload(self, namespace: str, item_id: str, payload: dict[str, Any]) -> int:
        """按 write-through 语义保存共享配置。

        PostgreSQL 是唯一写权威；写入成功后重新拉取权威快照，更新进程热缓存和机器本地
        持久化快照，使设置页保存成功后本机立即生效。PG 不可用时不写本地快照，避免双权威。
        """

        try:
            self._commit_payload(namespace, item_id, payload)
            return self.reload_cache_from_database().revision
        except CloudUserConfigWriteUnavailableError:
            raise
        except Exception as exc:  # noqa: BLE001 - 写路径需要统一暴露临时不可用语义
            raise CloudUserConfigWriteUnavailableError(
                "云端共享配置 PostgreSQL 暂不可用，配置修改未保存；请稍后重试。"
            ) from exc

    def _commit_payload(self, namespace: str, item_id: str, payload: dict[str, Any]) -> None:
        self.ensure_schema()
        with self._connect() as conn:
            conn.execute(
                '''INSERT INTO cloud_user_config_items (namespace, item_id, payload) VALUES (%s, %s, %s)
                   ON CONFLICT(namespace, item_id) DO UPDATE SET payload = excluded.payload, updated_at = now()''',
                (namespace, item_id, Jsonb(payload)),
            )
            conn.commit()

    async def save_first_run_snapshot(self, database: BootstrapDatabaseBinding) -> None:
        """Explicit candidate pull, never publish into the active process cache."""
        config = self._config_accessor()
        snapshot = await _first_run_pg('first_run.pull_snapshot', self.read_authoritative_snapshot_without_process_side_effects)
        await database.save_first_snapshot(
            config.bootstrap_data_dir, snapshot.config_key or _config_key(config), snapshot.revision, snapshot.items,
        )

    async def save_first_run_payload(
        self, database: BootstrapDatabaseBinding, namespace: str, item_id: str, payload: dict[str, Any],
    ) -> None:
        """First-run POST only. A PG commit is not the local completion receipt."""
        await finish_bootstrap_write(_first_run_pg(
            'first_run.commit_payload', lambda: self._commit_payload(namespace, item_id, payload),
        ))
        if self._bootstrap_only:
            await self.save_first_run_snapshot(database)
            return

        # A foreground write on the active target publishes before SQLite (unlike a poll).
        update = await _first_run_pg('first_run.pull_active', lambda: self._read_poll_candidate(True))
        if update is not None:
            async def publish_and_refresh() -> None:
                published = await monitored_to_thread(
                    self._publish_if_current, update, caller='runtime_bootstrap',
                    operation='first_run.publish_active', pool=BlockingPool.CPU_RENDER,
                )
                if published:
                    params = await self._prepare_refresh(update)
                    await database.refresh_active_snapshot(update.directory, params)

            await finish_bootstrap_write(publish_and_refresh())

    def delete_payload(self, namespace: str, item_id: str) -> bool:
        try:
            self.ensure_schema()
            with self._connect() as conn:
                cursor = conn.execute(
                    """
                    DELETE FROM cloud_user_config_items
                    WHERE namespace = %s AND item_id = %s
                    """,
                    (namespace, item_id),
                )
                deleted = (cursor.rowcount or 0) > 0
                conn.commit()
            if deleted:
                self.reload_cache_from_database()
            return deleted
        except CloudUserConfigWriteUnavailableError:
            raise
        except Exception as exc:  # noqa: BLE001 - 写路径需要统一暴露临时不可用语义
            raise CloudUserConfigWriteUnavailableError(
                "云端共享配置 PostgreSQL 暂不可用，配置删除未保存；请稍后重试。"
            ) from exc

    def contains_payload(self, namespace: str, item_id: str) -> bool:
        return (namespace, item_id) in self._snapshot_for_read().items

    def ensure_cache_loaded(self) -> CloudUserConfigCacheSnapshot:
        """Return an independent snapshot when the caller actually requests the full table."""
        snapshot = self._snapshot_for_read()
        return CloudUserConfigCacheSnapshot(snapshot.revision, deepcopy(snapshot.items), snapshot.config_key)

    def _snapshot_for_read(self) -> CloudUserConfigCacheSnapshot:
        config_key = _config_key(self._config_accessor())
        if self._bootstrap_only:
            return self._load_cache_snapshot_from_local_state(config_key)
        with self._cache_lock:
            if self._cache_revision is not None and self._cache_config_key == config_key:
                # Published dictionaries are replaced, never mutated. Do not copy every namespace for one lookup.
                return CloudUserConfigCacheSnapshot(self._cache_revision, self._cache_items, config_key)
        snapshot = self._load_cache_snapshot_from_local_state(config_key)
        with self._cache_lock:
            # A concurrent write/poll may have published newer data during the cold read.
            if self._cache_revision is not None and self._cache_config_key == config_key:
                return CloudUserConfigCacheSnapshot(self._cache_revision, self._cache_items, config_key)
            self._apply_process_cache(snapshot)
        return snapshot

    def reload_cache_from_database(self) -> CloudUserConfigCacheSnapshot:
        """从 PostgreSQL 全量拉取配置表和 revision，并同步进程缓存与本机持久化快照。"""

        with self._cache_lock:
            before_key, before_revision = self._cache_config_key, self._cache_revision
        snapshot = self._read_cache_snapshot_from_database()
        key = snapshot.config_key or _config_key(self._config_accessor())
        if self._bootstrap_only:
            if self._bootstrap_binding is not None and self._bootstrap_binding.sync_ready():
                self._bootstrap_binding.save_snapshot_sync(
                    self._config_accessor().bootstrap_data_dir,
                    config_key=key,
                    revision=snapshot.revision,
                    items=snapshot.items,
                )
            else:
                self._local_state().save_snapshot(config_key=key, revision=snapshot.revision, items=snapshot.items)
            return snapshot

        previous = before_revision if before_key == key else None
        with self._cache_lock:
            newer = self._newer_publication(key, snapshot.revision, previous)
            if newer is None:
                self._apply_process_cache(snapshot)
        if newer is not None:
            return CloudUserConfigCacheSnapshot(newer.revision, deepcopy(newer.items), key)
        if self._bootstrap_binding is not None and self._bootstrap_binding.sync_ready():
            params = prepare_active_snapshot(key, snapshot.revision, snapshot.items, previous)
            self._bootstrap_binding.refresh_active_snapshot_sync(
                self._config_accessor().bootstrap_data_dir,
                params,
            )
        else:
            self._local_state().refresh_active_snapshot(
                config_key=key, revision=snapshot.revision, items=snapshot.items, previous_revision=previous,
            )
        self._notify_revision_published(snapshot.revision)
        return snapshot

    def read_authoritative_snapshot_without_process_side_effects(self) -> CloudUserConfigCacheSnapshot:
        """连接目标库并读取权威快照，但不改写进程缓存或本机 shared snapshot。

        Settings 重配置在当前进程仍绑定旧 PostgreSQL 目标时，需要先验证候选连接；
        不能调用 reload_cache_from_database，否则会污染运行中的进程 cache，并把唯一
        本机 snapshot 提前覆盖成新 key，导致“已保存待重启”窗口内 readiness 失配。
        durable snapshot 只能由 local_state.atomic_commit_database_reconfigure 原子写入。
        """

        return self._read_cache_snapshot_from_database()

    def refresh_cache_if_revision_changed(self) -> CloudUserConfigCacheSnapshot:
        """同步刷新并返回独立的全量快照，供需要该结果的调用方使用。"""

        config_key = _config_key(self._config_accessor())
        database_revision = self._read_database_revision()
        with self._cache_lock:
            local_revision = self._cache_revision
            cache_key = self._cache_config_key
        if local_revision != database_revision or cache_key != config_key:
            return self.reload_cache_from_database()
        return self.ensure_cache_loaded()

    def get_current_config_revision(self) -> int:
        """返回 PostgreSQL 数据库侧配置全局 revision。"""

        self.ensure_schema()
        with self._connect() as conn:
            return self._current_config_revision(conn)

    def ensure_schema(self) -> None:
        """确保共享配置 PostgreSQL schema 已初始化。

        Runtime 正常运行期会高频轮询 revision；该路径不能每轮重复执行 DDL。schema
        初始化按 PostgreSQL 连接配置 key 在进程内去重，并通过 PostgreSQL advisory
        transaction lock 在多台 release / 多进程同时启动时串行化，避免并发 CREATE OR
        REPLACE FUNCTION / CREATE TRIGGER 更新系统 catalog 导致 tuple concurrently updated。
        """

        config_key = _config_key(self._config_accessor())
        with self._schema_lock:
            if config_key in self._schema_initialized_config_keys:
                return
            with self._connect() as conn:
                self._lock_schema_initialization(conn)
                self._execute_schema_initialization(conn)
                conn.commit()
            self.__class__._schema_initialized_config_keys = {
                *self._schema_initialized_config_keys,
                config_key,
            }

    def _lock_schema_initialization(self, conn: psycopg.Connection[dict[str, Any]]) -> None:
        """获取数据库级 schema 初始化事务锁。"""

        conn.execute(
            "SELECT pg_advisory_xact_lock(%s)",
            (_SCHEMA_INITIALIZATION_ADVISORY_LOCK_ID,),
        )

    def _execute_schema_initialization(self, conn: psycopg.Connection[dict[str, Any]]) -> None:
        """执行 cloud_user_config 共享配置 schema DDL。"""

        conn.execute(_SCHEMA_TABLE_SQL)
        conn.execute(_SCHEMA_INDEX_SQL)
        conn.execute(_SCHEMA_REVISION_SEQUENCE_SQL)
        conn.execute(_SCHEMA_REVISION_STATE_TABLE_SQL)
        conn.execute(_SCHEMA_REVISION_STATE_INIT_SQL)
        conn.execute(_SCHEMA_TOUCH_TRIGGER_FUNCTION_SQL)
        conn.execute(_SCHEMA_ITEM_UPDATED_AT_FUNCTION_SQL)
        conn.execute(_SCHEMA_ITEM_UPDATED_AT_TRIGGER_SQL)
        conn.execute(_SCHEMA_TOUCH_TRIGGER_SQL)

    def _read_poll_candidate(self, force: bool) -> _PollRefresh | None:
        config = self._config_accessor()
        key = _config_key(config)
        observed = None if force else self._read_database_revision()
        with self._cache_lock:
            previous = self._cache_revision if self._cache_config_key == key else None
            if not force and previous == observed:
                return None

        def active_target() -> CloudUserConfigDatabaseConfig:
            current = self._config_accessor()
            if _config_key(current) != key or current.bootstrap_data_dir != config.bootstrap_data_dir:
                raise RuntimeError('配置刷新期间活动目标改变，将重新检查。')
            return current

        snapshot = type(self)(active_target)._read_cache_snapshot_from_database()
        with self._cache_lock:
            if self._newer_publication(key, snapshot.revision, previous) is not None:
                return None
        return _PollRefresh(config.bootstrap_data_dir, key, previous, snapshot)

    def _newer_publication(
        self, key: tuple[object, ...], revision: int, previous: int | None,
    ) -> CloudUserConfigCacheSnapshot | None:
        """Called with _cache_lock held. An unchanged baseline may legitimately reset to a lower revision."""
        current = self._cache_revision
        if self._cache_config_key == key and current is not None and current != previous and current > revision:
            return CloudUserConfigCacheSnapshot(current, self._cache_items, key)
        return None

    def _publish_if_current(self, update: _PollRefresh) -> bool:
        with self._cache_lock:
            if self._newer_publication(update.key, update.snapshot.revision, update.previous) is not None:
                return False
            # The PG result is private to this pass. Readers only receive defensive copies.
            cls = type(self)
            cls._cache_revision = update.snapshot.revision
            cls._cache_items = update.snapshot.items
            cls._cache_config_key = update.key
            return True

    async def _commit_poll(
        self, update: _PollRefresh, params: ActiveSnapshotParams, database: BootstrapDatabaseBinding | None,
    ) -> None:
        if database is None:
            local = CloudUserConfigLocalStateRepository(lambda: update.directory)
            await monitored_to_thread(
                local.refresh_prepared_active_snapshot, params, caller='cloud_user_config',
                operation='bootstrap.standalone_refresh', pool=BlockingPool.DB_CORE,
            )
        else:
            # A committed no-op is legitimate when Settings has staged a different next-start key.
            await database.refresh_active_snapshot(update.directory, params)
        published = await monitored_to_thread(
            self._publish_if_current, update, caller='cloud_user_config', operation='bootstrap.publish_revision',
            pool=BlockingPool.CPU_RENDER,
        )
        if published:
            self._notify_revision_published(update.snapshot.revision)

    async def _prepare_refresh(self, update: _PollRefresh) -> ActiveSnapshotParams:
        return await monitored_to_thread(
            prepare_active_snapshot, update.key, update.snapshot.revision, update.snapshot.items, update.previous,
            caller='cloud_user_config', operation='bootstrap.encode_refresh', pool=BlockingPool.CPU_RENDER,
        )

    async def _apply_poll(self, update: _PollRefresh, database: BootstrapDatabaseBinding | None) -> None:
        params = await self._prepare_refresh(update)
        await finish_bootstrap_write(self._commit_poll(update, params, database))

    async def _poll_database_revision(self, interval_seconds: int, database: BootstrapDatabaseBinding | None) -> None:
        force = True  # Immediate startup pull, also retry any failed local publication at the next tick.
        while True:
            try:
                update = await monitored_to_thread(
                    self._read_poll_candidate, force, caller='cloud_user_config',
                    operation='postgres.poll_revision', pool=BlockingPool.DB_CORE,
                )
                if update is not None:
                    force = True
                    await self._apply_poll(update, database)
                force = False
            except Exception:
                logger.exception('Runtime 后端配置缓存刷新失败，将在下一轮重试。')
            await asyncio.sleep(interval_seconds)

    def _read_cache_snapshot_from_database(self) -> CloudUserConfigCacheSnapshot:
        self.ensure_schema()
        with self._connect() as conn:
            return self._load_cache_snapshot(conn)

    def _load_cache_snapshot_from_local_state(
        self,
        config_key: tuple[object, ...],
    ) -> CloudUserConfigCacheSnapshot:
        if self._bootstrap_binding is not None and self._bootstrap_binding.sync_ready():
            local_snapshot = self._bootstrap_binding.read_snapshot_sync(
                self._config_accessor().bootstrap_data_dir,
                expected_config_key=config_key,
            )
        else:
            local_snapshot = self._local_state().get_snapshot(expected_config_key=config_key)
        if local_snapshot is None:
            raise RuntimeError(
                "本机共享配置快照不存在或与当前 PostgreSQL 配置不匹配；无法离线读取共享配置。"
            )
        return CloudUserConfigCacheSnapshot(
            revision=local_snapshot.revision,
            items={key: dict(value) for key, value in local_snapshot.items.items()},
            config_key=local_snapshot.config_key,
        )

    def _apply_process_cache(self, snapshot: CloudUserConfigCacheSnapshot) -> None:
        config_key = snapshot.config_key or _config_key(self._config_accessor())
        with self._cache_lock:
            self.__class__._cache_revision = snapshot.revision
            self.__class__._cache_items = deepcopy(snapshot.items)
            self.__class__._cache_config_key = config_key

    def _local_state(self) -> CloudUserConfigLocalStateRepository:
        if self._local_state_repository is not None:
            return self._local_state_repository
        self._local_state_repository = CloudUserConfigLocalStateRepository(
            lambda: self._config_accessor().bootstrap_data_dir,
        )
        return self._local_state_repository

    def _read_database_revision(self) -> int:
        self.ensure_schema()
        with self._connect() as conn:
            return self._current_config_revision(conn)

    def _load_cache_snapshot(
        self,
        conn: psycopg.Connection[dict[str, Any]],
    ) -> CloudUserConfigCacheSnapshot:
        revision = self._current_config_revision(conn)
        rows = conn.execute(
            """
            SELECT namespace, item_id, payload
            FROM cloud_user_config_items
            ORDER BY namespace ASC, item_id ASC
            """
        ).fetchall()
        items = {
            (str(row["namespace"]), str(row["item_id"])): dict(row["payload"])
            for row in rows
        }
        return CloudUserConfigCacheSnapshot(
            revision=revision,
            items=items,
            config_key=_config_key(self._config_accessor()),
        )

    def _current_config_revision(self, conn: psycopg.Connection[dict[str, Any]]) -> int:
        row = conn.execute(
            """
            SELECT revision
            FROM cloud_user_config_revision_state
            WHERE id = TRUE
            """
        ).fetchone()
        return int(row["revision"]) if row is not None else 0

    @contextmanager
    def _connect(self) -> Iterator[psycopg.Connection[dict[str, Any]]]:
        config = self._config_accessor()
        password = config.require_password()
        with observe_stage(ResourceStage.PG_CONNECT):
            conn = psycopg.connect(
                host=config.host,
                port=config.port,
                dbname=config.database,
                user=config.username,
                password=password,
                sslmode=config.sslmode,
                connect_timeout=config.pool.connect_timeout_seconds,
                row_factory=dict_row,
            )
        with observe_stage(ResourceStage.PG_SESSION):
            try:
                yield conn
            finally:
                conn.close()
