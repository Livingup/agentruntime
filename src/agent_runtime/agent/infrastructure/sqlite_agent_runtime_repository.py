# -*- coding: utf-8 -*-
"""Agent 任务与实例运行态 SQLite 仓储实现。"""
from __future__ import annotations

import asyncio
import json
import sqlite3
import uuid
from collections import defaultdict
from collections.abc import Callable, Sequence
from datetime import datetime, timezone
from pathlib import Path
from threading import RLock
from typing import Any, TypeVar

from agent_runtime.agent.agent_instance import (
    AGENT_INSTANCE_STATUS_READY,
    AGENT_INSTANCE_STATUS_RUNNING,
    AgentInstance,
    PendingAgentUserMessage,
    PendingUserMessageAttachment,
)
from agent_runtime.agent.agent_runtime_repository import AgentRuntimeTx
from agent_runtime.agent.agent_task import (
    AgentParentChildRelation,
    AgentTask,
)
from agent_runtime.infrastructure.sqlite_maintenance import configure_sqlite_connection
from agent_runtime.sqlite_engine import (
    CallContext,
    DatabaseHandle,
    DatabaseProfile,
    DatabaseTier,
    ReadLane,
    SqliteEngineService,
    WriteReceipt,
)

_T = TypeVar("_T")
_SQLITE_IN_CHUNK_SIZE = 500

_SCHEMA_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS agent_tasks (
        task_id                TEXT PRIMARY KEY,
        root_agent_instance_id TEXT NOT NULL,
        agent_instance_ids     TEXT NOT NULL,
        status                 TEXT NOT NULL,
        created_at             TEXT NOT NULL,
        updated_at             TEXT NOT NULL,
        started_at             TEXT,
        paused_at              TEXT,
        finished_at            TEXT,
        failed_at              TEXT,
        failure_message        TEXT,
        scene_id               TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_agent_tasks_status ON agent_tasks(status)",
    """
    CREATE TABLE IF NOT EXISTS agent_instances (
        instance_id                TEXT PRIMARY KEY,
        task_id                    TEXT NOT NULL,
        thread_id                  TEXT NOT NULL,
        current_working_directory  TEXT NOT NULL,
        agent_definition_id        TEXT NOT NULL,
        llm_provider_id            TEXT NOT NULL,
        llm_model_binding_id       TEXT NOT NULL,
        llm_policy_group_id        TEXT,
        conversation_id            TEXT,
        trace_id                   TEXT NOT NULL,
        status                     TEXT NOT NULL,
        execution_substate         TEXT,
        pending_user_messages_json TEXT NOT NULL DEFAULT '[]',
        created_at                 TEXT NOT NULL,
        updated_at                 TEXT NOT NULL,
        started_at                 TEXT,
        paused_at                  TEXT,
        finished_at                TEXT,
        failed_at                  TEXT,
        failure_message            TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_agent_instances_task   ON agent_instances(task_id)",
    "CREATE INDEX IF NOT EXISTS idx_agent_instances_thread ON agent_instances(thread_id)",
    "CREATE INDEX IF NOT EXISTS idx_agent_instances_status ON agent_instances(status)",
    """
    CREATE TABLE IF NOT EXISTS agent_parent_child_relations (
        relation_id             TEXT PRIMARY KEY,
        task_id                 TEXT NOT NULL,
        parent_instance_id      TEXT NOT NULL,
        child_instance_id       TEXT NOT NULL,
        created_at              TEXT NOT NULL,
        released_at             TEXT,
        release_reason          TEXT,
        released_by_instance_id TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_agent_relations_task   ON agent_parent_child_relations(task_id)",
    "CREATE INDEX IF NOT EXISTS idx_agent_relations_parent ON agent_parent_child_relations(parent_instance_id)",
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_agent_relations_child_once
        ON agent_parent_child_relations(task_id, child_instance_id)
    """,
)

_SCHEMA = ";\n".join(stmt.strip() for stmt in _SCHEMA_STATEMENTS) + ";"

_TASK_SELECT_SQL = """
SELECT task_id, root_agent_instance_id, agent_instance_ids, status,
       created_at, updated_at, started_at, paused_at, finished_at,
       failed_at, failure_message, scene_id
FROM agent_tasks
"""

_INSTANCE_SELECT_SQL = """
SELECT instance_id, task_id, thread_id, current_working_directory, agent_definition_id,
       llm_provider_id, llm_model_binding_id, llm_policy_group_id,
       conversation_id, trace_id,
       status, pending_user_messages_json, created_at, updated_at, started_at, paused_at,
       finished_at, failed_at, failure_message, execution_substate
FROM agent_instances
"""

_EMPTY_INBOX_SQL = _INSTANCE_SELECT_SQL + " WHERE instance_id = ? AND pending_user_messages_json = '[]'"

_SAVE_TASK_SQL = """
INSERT OR REPLACE INTO agent_tasks (
    task_id, root_agent_instance_id, agent_instance_ids, status,
    created_at, updated_at, started_at, paused_at, finished_at,
    failed_at, failure_message, scene_id
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""

_SAVE_RELATION_SQL = """
INSERT OR REPLACE INTO agent_parent_child_relations (
    relation_id, task_id, parent_instance_id, child_instance_id, created_at,
    released_at, release_reason, released_by_instance_id
) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
"""

_SAVE_INSTANCE_SQL = """
INSERT OR REPLACE INTO agent_instances (
    instance_id, task_id, thread_id, current_working_directory, agent_definition_id,
    llm_provider_id, llm_model_binding_id, llm_policy_group_id,
    conversation_id, trace_id,
    status, execution_substate, pending_user_messages_json, created_at, updated_at, started_at, paused_at,
    finished_at, failed_at, failure_message
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""


def _init_agent_runtime_schema(conn: sqlite3.Connection) -> None:
    """Create agent_runtime tables and run idempotent column/index migrations inside caller tx."""
    for stmt in _SCHEMA_STATEMENTS:
        conn.execute(stmt)

    instance_columns = {
        row[1]
        for row in conn.execute("PRAGMA table_info(agent_instances)").fetchall()
    }
    if "current_working_directory" not in instance_columns:
        conn.execute(
            "ALTER TABLE agent_instances "
            "ADD COLUMN current_working_directory TEXT NOT NULL "
            "DEFAULT '__legacy_missing_current_working_directory__'"
        )
    if "llm_policy_group_id" not in instance_columns:
        conn.execute(
            "ALTER TABLE agent_instances "
            "ADD COLUMN llm_policy_group_id TEXT"
        )
    if "pending_user_messages_json" not in instance_columns:
        conn.execute(
            "ALTER TABLE agent_instances "
            "ADD COLUMN pending_user_messages_json TEXT NOT NULL DEFAULT '[]'"
        )
    if "execution_substate" not in instance_columns:
        conn.execute(
            "ALTER TABLE agent_instances ADD COLUMN execution_substate TEXT"
        )

    # 读取 agent_tasks 表列集，补齐以往版本未包含的 scene_id 列（允许 NULL，表示旧任务未挂到场景）。
    task_columns = {
        row[1]
        for row in conn.execute("PRAGMA table_info(agent_tasks)").fetchall()
    }
    if "scene_id" not in task_columns:
        conn.execute("ALTER TABLE agent_tasks ADD COLUMN scene_id TEXT")
    # 列存在后再确保索引创建成功（IF NOT EXISTS 保证幂等）。
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_agent_tasks_scene ON agent_tasks(scene_id)"
    )

    relation_columns = {
        row[1]
        for row in conn.execute("PRAGMA table_info(agent_parent_child_relations)").fetchall()
    }
    if "released_at" not in relation_columns:
        conn.execute(
            "ALTER TABLE agent_parent_child_relations "
            "ADD COLUMN released_at TEXT"
        )
    if "release_reason" not in relation_columns:
        conn.execute(
            "ALTER TABLE agent_parent_child_relations "
            "ADD COLUMN release_reason TEXT"
        )
    if "released_by_instance_id" not in relation_columns:
        conn.execute(
            "ALTER TABLE agent_parent_child_relations "
            "ADD COLUMN released_by_instance_id TEXT"
        )


def _chunked(items: Sequence[str], size: int = _SQLITE_IN_CHUNK_SIZE) -> list[tuple[str, ...]]:
    return [tuple(items[i : i + size]) for i in range(0, len(items), size)]


def _task_save_params(task: AgentTask) -> tuple[Any, ...]:
    return (
        task.task_id,
        task.root_agent_instance_id,
        json.dumps(list(task.agent_instance_ids), ensure_ascii=False),
        task.status,
        _datetime_to_text(task.created_at),
        _datetime_to_text(task.updated_at),
        _optional_datetime_to_text(task.started_at),
        _optional_datetime_to_text(task.paused_at),
        _optional_datetime_to_text(task.finished_at),
        _optional_datetime_to_text(task.failed_at),
        task.failure_message,
        task.scene_id,
    )


def _relation_save_params(relation: AgentParentChildRelation) -> tuple[Any, ...]:
    return (
        relation.relation_id,
        relation.task_id,
        relation.parent_instance_id,
        relation.child_instance_id,
        _datetime_to_text(relation.created_at),
        _optional_datetime_to_text(relation.released_at),
        relation.release_reason,
        relation.released_by_instance_id,
    )


def _instance_save_params(instance: AgentInstance) -> tuple[Any, ...]:
    return (
        instance.instance_id,
        instance.task_id,
        instance.thread_id,
        instance.current_working_directory,
        instance.agent_definition_id,
        instance.llm_provider_id,
        instance.llm_model_binding_id,
        instance.llm_policy_group_id,
        instance.conversation_id,
        instance.trace_id,
        instance.status,
        instance.execution_substate,
        _pending_user_messages_to_json(instance.pending_user_messages),
        _datetime_to_text(instance.created_at),
        _datetime_to_text(instance.updated_at),
        _optional_datetime_to_text(instance.started_at),
        _optional_datetime_to_text(instance.paused_at),
        _optional_datetime_to_text(instance.finished_at),
        _optional_datetime_to_text(instance.failed_at),
        instance.failure_message,
    )


def _relation_from_row(row: sqlite3.Row | tuple[Any, ...]) -> AgentParentChildRelation:
    return AgentParentChildRelation(
        relation_id=row[0],
        task_id=row[1],
        parent_instance_id=row[2],
        child_instance_id=row[3],
        created_at=_text_to_datetime(row[4]),
        released_at=_optional_text_to_datetime(row[5]),
        release_reason=row[6],
        released_by_instance_id=row[7],
    )


def _merge_ordered_instance_ids(
    root_agent_instance_id: str,
    stored_instance_ids: tuple[str, ...],
    task_table_instance_ids: Sequence[str],
) -> tuple[str, ...]:
    ordered: list[str] = []
    seen: set[str] = set()

    def add(instance_id: str) -> None:
        if instance_id not in seen:
            seen.add(instance_id)
            ordered.append(instance_id)

    add(root_agent_instance_id)
    for instance_id in stored_instance_ids:
        add(instance_id)
    for instance_id in task_table_instance_ids:
        add(instance_id)
    return tuple(ordered)


def _filter_task_relations_for_live_instances(
    relations: tuple[AgentParentChildRelation, ...],
    instance_ids: tuple[str, ...],
) -> tuple[AgentParentChildRelation, ...]:
    """过滤 released 后 runtime instance 已删除的历史关系，保持 AgentTask 活跃关系树可重建。"""
    live_instance_ids = set(instance_ids)
    return tuple(
        relation
        for relation in relations
        if not relation.is_released
        or (
            relation.parent_instance_id in live_instance_ids
            and relation.child_instance_id in live_instance_ids
        )
    )


def _exec_reset_runtime_state(conn: sqlite3.Connection) -> int:
    rows = conn.execute(
        "SELECT DISTINCT task_id FROM agent_instances WHERE status = ?",
        (AGENT_INSTANCE_STATUS_RUNNING,),
    ).fetchall()
    affected_task_ids = [str(row[0]) for row in rows]
    if not affected_task_ids:
        return 0
    now = _datetime_to_text(datetime.now(timezone.utc))
    instance_message = "AgentRuntime restarted; running execution carrier state was recovered."
    total = 0
    for chunk in _chunked(affected_task_ids):
        placeholders = ",".join("?" for _ in chunk)
        instance_result = conn.execute(
            f"""
            UPDATE agent_instances
            SET status = ?,
                updated_at = ?,
                paused_at = ?,
                failed_at = ?,
                failure_message = ?
            WHERE task_id IN ({placeholders})
            """,
            (
                AGENT_INSTANCE_STATUS_READY,
                now,
                now,
                now,
                instance_message,
                *chunk,
            ),
        )
        task_result = conn.execute(
            f"""
            UPDATE agent_tasks
            SET updated_at = ?,
                paused_at = ?
            WHERE task_id IN ({placeholders})
            """,
            (
                now,
                now,
                *chunk,
            ),
        )
        total += int(instance_result.rowcount or 0) + int(task_result.rowcount or 0)
    return total


def _exec_save_task(conn: sqlite3.Connection, task: AgentTask) -> None:
    conn.execute(_SAVE_TASK_SQL, _task_save_params(task))
    if task.parent_child_relations:
        conn.executemany(
            _SAVE_RELATION_SQL,
            [_relation_save_params(relation) for relation in task.parent_child_relations],
        )


def _load_task_relations_conn(
    conn: sqlite3.Connection,
    task_id: str,
) -> tuple[AgentParentChildRelation, ...]:
    rows = conn.execute(
        """
        SELECT relation_id, task_id, parent_instance_id, child_instance_id, created_at,
               released_at, release_reason, released_by_instance_id
        FROM agent_parent_child_relations
        WHERE task_id = ?
        ORDER BY created_at ASC
        """,
        (task_id,),
    ).fetchall()
    return tuple(_relation_from_row(row) for row in rows)


def _load_task_instance_ids_conn(
    conn: sqlite3.Connection,
    *,
    task_id: str,
    root_agent_instance_id: str,
    stored_instance_ids: tuple[str, ...],
) -> tuple[str, ...]:
    rows = conn.execute(
        "SELECT instance_id FROM agent_instances WHERE task_id = ? ORDER BY created_at ASC",
        (task_id,),
    ).fetchall()
    ordered = _merge_ordered_instance_ids(
        root_agent_instance_id,
        stored_instance_ids,
        [row[0] for row in rows],
    )
    if not ordered:
        return ()
    existing_ids: set[str] = set()
    for chunk in _chunked(ordered):
        placeholders = ",".join("?" for _ in chunk)
        found = conn.execute(
            f"SELECT instance_id FROM agent_instances WHERE instance_id IN ({placeholders})",
            chunk,
        ).fetchall()
        existing_ids.update(row[0] for row in found)
    return tuple(instance_id for instance_id in ordered if instance_id in existing_ids)


def _hydrate_tasks_conn(
    conn: sqlite3.Connection,
    task_rows: Sequence[sqlite3.Row | tuple[Any, ...]],
) -> list[AgentTask]:
    if not task_rows:
        return []
    task_ids = [row[0] for row in task_rows]
    relations_by_task: dict[str, list[AgentParentChildRelation]] = defaultdict(list)
    task_instances_map: dict[str, list[str]] = defaultdict(list)
    known_existing_ids: set[str] = set()

    for chunk in _chunked(task_ids):
        placeholders = ",".join("?" for _ in chunk)
        rel_rows = conn.execute(
            f"""
            SELECT relation_id, task_id, parent_instance_id, child_instance_id, created_at,
                   released_at, release_reason, released_by_instance_id
            FROM agent_parent_child_relations
            WHERE task_id IN ({placeholders})
            ORDER BY created_at ASC
            """,
            chunk,
        ).fetchall()
        for rel_row in rel_rows:
            relations_by_task[rel_row[1]].append(_relation_from_row(rel_row))

        inst_rows = conn.execute(
            f"""
            SELECT task_id, instance_id
            FROM agent_instances
            WHERE task_id IN ({placeholders})
            ORDER BY created_at ASC
            """,
            chunk,
        ).fetchall()
        for t_id, inst_id in inst_rows:
            task_instances_map[t_id].append(inst_id)
            known_existing_ids.add(inst_id)

    per_task_ordered: list[tuple[sqlite3.Row | tuple[Any, ...], tuple[str, ...]]] = []
    extra_ids_to_check: list[str] = []
    extra_seen: set[str] = set()

    for row in task_rows:
        task_id = row[0]
        ordered = _merge_ordered_instance_ids(
            row[1],
            tuple(json.loads(row[2])),
            task_instances_map.get(task_id, ()),
        )
        per_task_ordered.append((row, ordered))
        for iid in ordered:
            if iid not in known_existing_ids and iid not in extra_seen:
                extra_seen.add(iid)
                extra_ids_to_check.append(iid)

    for chunk in _chunked(extra_ids_to_check):
        placeholders = ",".join("?" for _ in chunk)
        found = conn.execute(
            f"SELECT instance_id FROM agent_instances WHERE instance_id IN ({placeholders})",
            chunk,
        ).fetchall()
        known_existing_ids.update(row[0] for row in found)

    tasks: list[AgentTask] = []
    for row, ordered in per_task_ordered:
        task_id = row[0]
        relations = tuple(relations_by_task.get(task_id, ()))
        instance_ids = tuple(iid for iid in ordered if iid in known_existing_ids)
        live_relations = _filter_task_relations_for_live_instances(relations, instance_ids)
        tasks.append(_row_to_task(row, live_relations, instance_ids))
    return tasks


def _exec_get_task(conn: sqlite3.Connection, task_id: str) -> AgentTask | None:
    row = conn.execute(_TASK_SELECT_SQL + " WHERE task_id = ?", (task_id,)).fetchone()
    if row is None:
        return None
    relations = _load_task_relations_conn(conn, task_id)
    instance_ids = _load_task_instance_ids_conn(
        conn,
        task_id=task_id,
        root_agent_instance_id=row[1],
        stored_instance_ids=tuple(json.loads(row[2])),
    )
    live_relations = _filter_task_relations_for_live_instances(relations, instance_ids)
    return _row_to_task(row, live_relations, instance_ids)


def _exec_list_tasks(conn: sqlite3.Connection) -> list[AgentTask]:
    rows = conn.execute(_TASK_SELECT_SQL + " ORDER BY created_at ASC").fetchall()
    return _hydrate_tasks_conn(conn, rows)


def _exec_list_tasks_by_scene_id(conn: sqlite3.Connection, scene_id: str) -> list[AgentTask]:
    rows = conn.execute(
        _TASK_SELECT_SQL + " WHERE scene_id = ? ORDER BY created_at DESC",
        (scene_id,),
    ).fetchall()
    return _hydrate_tasks_conn(conn, rows)


def _exec_save_agent_instance(conn: sqlite3.Connection, instance: AgentInstance) -> None:
    conn.execute(_SAVE_INSTANCE_SQL, _instance_save_params(instance))


def _exec_get_agent_instance(conn: sqlite3.Connection, instance_id: str) -> AgentInstance | None:
    row = conn.execute(
        _INSTANCE_SELECT_SQL + " WHERE instance_id = ?",
        (instance_id,),
    ).fetchone()
    return _row_to_instance(row) if row else None


def _exec_delete_agent_instance(conn: sqlite3.Connection, instance_id: str) -> None:
    conn.execute(
        "DELETE FROM agent_instances WHERE instance_id = ?",
        (instance_id,),
    )


def _exec_list_agent_instances_by_task(
    conn: sqlite3.Connection,
    task_id: str,
) -> list[AgentInstance]:
    rows = conn.execute(
        _INSTANCE_SELECT_SQL + " WHERE task_id = ? ORDER BY created_at ASC",
        (task_id,),
    ).fetchall()
    return [_row_to_instance(row) for row in rows]


def _exec_list_agent_instances_by_thread(
    conn: sqlite3.Connection,
    thread_id: str,
) -> list[AgentInstance]:
    rows = conn.execute(
        _INSTANCE_SELECT_SQL + " WHERE thread_id = ? ORDER BY created_at ASC",
        (thread_id,),
    ).fetchall()
    return [_row_to_instance(row) for row in rows]


def _exec_contains_task(conn: sqlite3.Connection, task_id: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM agent_tasks WHERE task_id = ? LIMIT 1",
        (task_id,),
    ).fetchone()
    return row is not None


def _exec_contains_agent_instance(conn: sqlite3.Connection, instance_id: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM agent_instances WHERE instance_id = ? LIMIT 1",
        (instance_id,),
    ).fetchone()
    return row is not None


class _SqliteConnectionAgentRuntimeTx:
    """在单次 SQLite 写事务连接上暴露 AgentRuntimeTx 接口。"""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def get_task(self, task_id: str) -> AgentTask | None:
        return _exec_get_task(self._conn, task_id)

    def save_task(self, task: AgentTask) -> None:
        _exec_save_task(self._conn, task)

    def get_agent_instance(self, instance_id: str) -> AgentInstance | None:
        return _exec_get_agent_instance(self._conn, instance_id)

    def save_agent_instance(self, instance: AgentInstance) -> None:
        _exec_save_agent_instance(self._conn, instance)

    def delete_agent_instance(self, instance_id: str) -> None:
        _exec_delete_agent_instance(self._conn, instance_id)

    def contains_task(self, task_id: str) -> bool:
        return _exec_contains_task(self._conn, task_id)

    def contains_agent_instance(self, instance_id: str) -> bool:
        return _exec_contains_agent_instance(self._conn, instance_id)

    def list_tasks_by_scene_id(self, scene_id: str) -> list[AgentTask]:
        return _exec_list_tasks_by_scene_id(self._conn, scene_id)


class SqliteAgentRuntimeRepository:
    """Agent 运行态 SQLite 仓储。

    该仓储把 task、Agent 实例和 task 内父子关系树写入 `agent_runtime.db`。
    当组合根注入 `sqlite_engine` 时，作为 `DatabaseTier.HOT` 热库接入统一单写线程与双读池；
    未注入 `sqlite_engine` 时保留进程内连接与 `RLock` 兼容，异步接口通过 `asyncio.to_thread` 委派。
    """

    def __init__(
        self,
        data_dir: str | Path,
        *,
        sqlite_engine: SqliteEngineService | None = None,
        db_id: str = "agent_runtime",
    ) -> None:
        # Agent 运行态数据目录。这里保存 agent_runtime.db，不保存用户静态定义或 LLM 注册数据。
        self._data_dir = Path(data_dir).expanduser()
        self._data_dir.mkdir(parents=True, exist_ok=True)
        self._db_path = (self._data_dir / "agent_runtime.db").resolve()
        self._lock = RLock()
        self._sqlite_engine = sqlite_engine
        self._db: DatabaseHandle | None = None
        self._conn: sqlite3.Connection | None = None
        self._initialized = False
        self._last_write_epoch = 0

        if sqlite_engine is not None:
            if db_id in sqlite_engine.list_databases():
                if sqlite_engine.get_profile(db_id).resolved_path == self._db_path:
                    self._db = sqlite_engine.get_database(db_id)
                else:
                    unique_id = f"{db_id}:{uuid.uuid4().hex[:8]}"
                    self._db = sqlite_engine.register_database(
                        DatabaseProfile(
                            db_id=unique_id,
                            path=self._db_path,
                            tier=DatabaseTier.HOT,
                            foreign_keys=True,
                            schema_initializer=_init_agent_runtime_schema,
                        )
                    )
            else:
                self._db = sqlite_engine.register_database(
                    DatabaseProfile(
                        db_id=db_id,
                        path=self._db_path,
                        tier=DatabaseTier.HOT,
                        foreign_keys=True,
                        schema_initializer=_init_agent_runtime_schema,
                    )
                )
        else:
            # check_same_thread=False 允许同一进程内不同执行线程复用仓储连接；实际操作由 _lock 串行化。
            conn = sqlite3.connect(str(self._db_path), timeout=30, check_same_thread=False)
            configure_sqlite_connection(conn)
            conn.execute("PRAGMA foreign_keys=ON")
            _init_agent_runtime_schema(conn)
            conn.commit()
            self._conn = conn
            self._initialized = True

    @staticmethod
    def _ctx(operation: str) -> CallContext:
        return CallContext(caller_id="agent_runtime", operation_name=operation)

    def _record_write_receipt(self, receipt: WriteReceipt) -> None:
        with self._lock:
            self._initialized = True
            self._last_write_epoch = max(self._last_write_epoch, receipt.write_epoch)

    def _min_epoch(self) -> int | None:
        with self._lock:
            return self._last_write_epoch or None

    async def _ensure_initialized(self) -> None:
        if self._db is not None and not self._initialized:
            await self._db.ensure_initialized()
            self._initialized = True

    def _open_short_lived_writer_conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self._db_path), timeout=30)
        try:
            conn.execute("PRAGMA busy_timeout=30000")
            configure_sqlite_connection(conn, is_long_lived=False)
            conn.execute("PRAGMA foreign_keys=ON")
        except Exception:
            conn.close()
            raise
        return conn

    def _ensure_sync_schema_initialized(self) -> None:
        with self._lock:
            if self._initialized:
                return
            conn = self._open_short_lived_writer_conn()
            try:
                _init_agent_runtime_schema(conn)
                conn.commit()
                self._initialized = True
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def _run_sync_read(self, fn: Callable[[sqlite3.Connection], _T]) -> _T:
        if self._conn is not None:
            with self._lock:
                return fn(self._conn)
        self._ensure_sync_schema_initialized()
        conn = sqlite3.connect(str(self._db_path), timeout=30)
        try:
            conn.execute("PRAGMA query_only=ON")
            conn.execute("PRAGMA temp_store=MEMORY")
            conn.execute("PRAGMA busy_timeout=30000")
            conn.execute("PRAGMA foreign_keys=ON")
            return fn(conn)
        finally:
            conn.close()

    def _run_sync_write(self, fn: Callable[[sqlite3.Connection], _T]) -> _T:
        if self._conn is not None:
            with self._lock:
                try:
                    result = fn(self._conn)
                    self._conn.commit()
                    return result
                except Exception:
                    self._conn.rollback()
                    raise
        with self._lock:
            conn = self._open_short_lived_writer_conn()
            try:
                if not self._initialized:
                    _init_agent_runtime_schema(conn)
                result = fn(conn)
                conn.commit()
                self._initialized = True
                return result
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    async def _run_write_tx(
        self,
        operation: str,
        fn: Callable[[sqlite3.Connection], _T],
    ) -> _T:
        assert self._db is not None
        result, receipt = await self._db.write_transaction(fn, ctx=self._ctx(operation))
        self._record_write_receipt(receipt)
        return result

    async def _run_write_sql(
        self,
        operation: str,
        sql: str,
        params: tuple[Any, ...],
    ) -> None:
        assert self._db is not None
        receipt = await self._db.execute_write(sql, params, ctx=self._ctx(operation))
        self._record_write_receipt(receipt)

    # ── 同步仓储 API（独立单测 / 阻塞池工作线程 / 启动恢复兼容） ──────────────

    def close(self) -> None:
        """关闭底层 SQLite 连接。"""
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    def run_write_transaction(
        self,
        operation: str,
        fn: Callable[[AgentRuntimeTx], _T],
    ) -> _T:
        """在单次提交事务内同步执行复合读写逻辑。"""
        if self._db is not None:
            result, receipt = self._db.write_transaction_sync(
                lambda conn: fn(_SqliteConnectionAgentRuntimeTx(conn)), ctx=self._ctx(operation),
            )
            self._record_write_receipt(receipt)
            return result

        def write(conn: sqlite3.Connection) -> _T:
            conn.execute('BEGIN IMMEDIATE')
            try:
                return fn(_SqliteConnectionAgentRuntimeTx(conn))
            except BaseException:
                conn.rollback()
                raise

        return self._run_sync_write(write)

    def reset_runtime_state(self) -> int:
        return self._run_sync_write(_exec_reset_runtime_state)

    def save_task(self, task: AgentTask) -> None:
        """保存或覆盖任务运行态，并同步该任务的父子关系树。"""
        self._run_sync_write(lambda conn: _exec_save_task(conn, task))

    def get_task(self, task_id: str) -> AgentTask | None:
        """按 task_id 获取任务运行态。"""
        return self._run_sync_read(lambda conn: _exec_get_task(conn, task_id))

    def list_tasks(self) -> list[AgentTask]:
        """列出当前仓储中的全部任务。"""
        return self._run_sync_read(_exec_list_tasks)

    def save_agent_instance(self, instance: AgentInstance) -> None:
        """保存或覆盖 Agent 实例运行态。"""
        self._run_sync_write(lambda conn: _exec_save_agent_instance(conn, instance))

    def get_agent_instance(self, instance_id: str) -> AgentInstance | None:
        """按 instance_id 获取 Agent 实例运行态。"""
        return self._run_sync_read(lambda conn: _exec_get_agent_instance(conn, instance_id))

    def delete_agent_instance(self, instance_id: str) -> None:
        """从运行态仓储中删除一次性 Agent 实例。"""
        self._run_sync_write(lambda conn: _exec_delete_agent_instance(conn, instance_id))

    def list_agent_instances_by_task(self, task_id: str) -> list[AgentInstance]:
        """列出某个任务下的全部 Agent 实例。"""
        return self._run_sync_read(
            lambda conn: _exec_list_agent_instances_by_task(conn, task_id)
        )

    def list_agent_instances_by_thread(self, thread_id: str) -> list[AgentInstance]:
        """列出某个线程下的全部 Agent 实例。"""
        return self._run_sync_read(
            lambda conn: _exec_list_agent_instances_by_thread(conn, thread_id)
        )

    def list_tasks_by_scene_id(self, scene_id: str) -> list[AgentTask]:
        """列出指定 scene 下的全部任务，按 created_at 倒序（最近在前）。

        利用 idx_agent_tasks_scene 索引；若 scene 下无任务返回空列表。
        """
        return self._run_sync_read(lambda conn: _exec_list_tasks_by_scene_id(conn, scene_id))

    def contains_task(self, task_id: str) -> bool:
        """判断任务是否存在。"""
        return self._run_sync_read(lambda conn: _exec_contains_task(conn, task_id))

    def contains_agent_instance(self, instance_id: str) -> bool:
        """判断 Agent 实例是否存在。"""
        return self._run_sync_read(lambda conn: _exec_contains_agent_instance(conn, instance_id))

    def _migrate_schema(self) -> None:
        if self._conn is not None:
            _init_agent_runtime_schema(self._conn)

    def _load_task_relations(self, task_id: str) -> tuple[AgentParentChildRelation, ...]:
        """加载指定 task 的父子关系树边集合。"""
        return self._run_sync_read(lambda conn: _load_task_relations_conn(conn, task_id))

    def _load_task_instance_ids(
        self,
        *,
        task_id: str,
        root_agent_instance_id: str,
        stored_instance_ids: tuple[str, ...],
        relations: tuple[AgentParentChildRelation, ...],
    ) -> tuple[str, ...]:
        """从多个事实来源合并 task 内实例 ID。"""
        del relations
        return self._run_sync_read(
            lambda conn: _load_task_instance_ids_conn(
                conn,
                task_id=task_id,
                root_agent_instance_id=root_agent_instance_id,
                stored_instance_ids=stored_instance_ids,
            )
        )

    def _filter_task_relations_for_live_instances(
        self,
        relations: tuple[AgentParentChildRelation, ...],
        instance_ids: tuple[str, ...],
    ) -> tuple[AgentParentChildRelation, ...]:
        """过滤 released 后 runtime instance 已删除的历史关系，保持 AgentTask 活跃关系树可重建。"""
        return _filter_task_relations_for_live_instances(relations, instance_ids)

    # ── 异步 sqlite_engine HOT 热库 API（主事件循环非阻塞） ───────────────────

    async def aclose(self) -> None:
        if self._db is not None:
            return
        if self._conn is not None:
            await asyncio.to_thread(self.close)

    async def arun_write_transaction(
        self,
        operation: str,
        fn: Callable[[AgentRuntimeTx], _T],
    ) -> _T:
        if self._db is not None:
            return await self._run_write_tx(
                operation,
                lambda conn: fn(_SqliteConnectionAgentRuntimeTx(conn)),
            )
        return await asyncio.to_thread(self.run_write_transaction, operation, fn)

    async def areset_runtime_state(self) -> int:
        if self._db is not None:
            return await self._run_write_tx("reset_runtime_state", _exec_reset_runtime_state)
        return await asyncio.to_thread(self.reset_runtime_state)

    async def asave_task(self, task: AgentTask) -> None:
        if self._db is not None:
            await self._run_write_tx("save_task", lambda conn: _exec_save_task(conn, task))
            return
        await asyncio.to_thread(self.save_task, task)

    async def asave_agent_instance(self, instance: AgentInstance) -> None:
        if self._db is not None:
            await self._run_write_sql(
                "save_agent_instance",
                _SAVE_INSTANCE_SQL,
                _instance_save_params(instance),
            )
            return
        await asyncio.to_thread(self.save_agent_instance, instance)

    async def adelete_agent_instance(self, instance_id: str) -> None:
        if self._db is not None:
            await self._run_write_sql(
                "delete_agent_instance",
                "DELETE FROM agent_instances WHERE instance_id = ?",
                (instance_id,),
            )
            return
        await asyncio.to_thread(self.delete_agent_instance, instance_id)

    def get_empty_inbox_instance(self, instance_id: str) -> AgentInstance | None:
        if self._sqlite_engine is not None:
            if self._sqlite_engine.has_running_loop:
                try:
                    asyncio.get_running_loop()
                except RuntimeError:  # synchronous worker, not a loop thread
                    return self._sqlite_engine.run_on_loop_sync(lambda: self.aget_empty_inbox_instance(instance_id))
            return None

        def read(conn: sqlite3.Connection) -> AgentInstance | None:
            row = conn.execute(_EMPTY_INBOX_SQL, (instance_id,)).fetchone()
            return _row_to_instance(row) if row is not None else None
        return self._run_sync_read(read)

    async def aget_empty_inbox_instance(self, instance_id: str) -> AgentInstance | None:
        if self._db is None:
            return await asyncio.to_thread(self.get_empty_inbox_instance, instance_id)
        await self._ensure_initialized()
        result = await self._db.query_one(
            _EMPTY_INBOX_SQL, (instance_id,), lane=ReadLane.FAST,
            min_write_epoch=self._min_epoch(), ctx=self._ctx("drain_empty_inbox"),
        )
        return _row_to_instance(result.rows[0]) if result.rows else None

    async def aget_agent_instance(self, instance_id: str) -> AgentInstance | None:
        if self._db is not None:
            await self._ensure_initialized()
            result = await self._db.query_one(
                _INSTANCE_SELECT_SQL + " WHERE instance_id = ?",
                (instance_id,),
                lane=ReadLane.FAST,
                min_write_epoch=self._min_epoch(),
                ctx=self._ctx("get_agent_instance"),
            )
            if not result.rows:
                return None
            return _row_to_instance(result.rows[0])
        return await asyncio.to_thread(self.get_agent_instance, instance_id)

    async def alist_agent_instances_by_task(self, task_id: str) -> list[AgentInstance]:
        if self._db is not None:
            await self._ensure_initialized()
            result = await self._db.query_all(
                _INSTANCE_SELECT_SQL + " WHERE task_id = ? ORDER BY created_at ASC",
                (task_id,),
                lane=ReadLane.FAST,
                min_write_epoch=self._min_epoch(),
                ctx=self._ctx("list_agent_instances_by_task"),
            )
            return [_row_to_instance(row) for row in result.rows]
        return await asyncio.to_thread(self.list_agent_instances_by_task, task_id)

    async def alist_agent_instances_by_thread(self, thread_id: str) -> list[AgentInstance]:
        if self._db is not None:
            await self._ensure_initialized()
            result = await self._db.query_all(
                _INSTANCE_SELECT_SQL + " WHERE thread_id = ? ORDER BY created_at ASC",
                (thread_id,),
                lane=ReadLane.FAST,
                min_write_epoch=self._min_epoch(),
                ctx=self._ctx("list_agent_instances_by_thread"),
            )
            return [_row_to_instance(row) for row in result.rows]
        return await asyncio.to_thread(self.list_agent_instances_by_thread, thread_id)

    async def acontains_task(self, task_id: str) -> bool:
        if self._db is not None:
            await self._ensure_initialized()
            result = await self._db.query_one(
                "SELECT 1 FROM agent_tasks WHERE task_id = ? LIMIT 1",
                (task_id,),
                lane=ReadLane.FAST,
                min_write_epoch=self._min_epoch(),
                ctx=self._ctx("contains_task"),
            )
            return bool(result.rows)
        return await asyncio.to_thread(self.contains_task, task_id)

    async def acontains_agent_instance(self, instance_id: str) -> bool:
        if self._db is not None:
            await self._ensure_initialized()
            result = await self._db.query_one(
                "SELECT 1 FROM agent_instances WHERE instance_id = ? LIMIT 1",
                (instance_id,),
                lane=ReadLane.FAST,
                min_write_epoch=self._min_epoch(),
                ctx=self._ctx("contains_agent_instance"),
            )
            return bool(result.rows)
        return await asyncio.to_thread(self.contains_agent_instance, instance_id)

    async def _ahydrate_tasks(
        self,
        task_rows: Sequence[tuple[Any, ...]],
        operation: str,
    ) -> list[AgentTask]:
        assert self._db is not None
        if not task_rows:
            return []
        min_epoch = self._min_epoch()
        task_ids = [row[0] for row in task_rows]
        relations_by_task: dict[str, list[AgentParentChildRelation]] = defaultdict(list)
        task_instances_map: dict[str, list[str]] = defaultdict(list)
        known_existing_ids: set[str] = set()

        for chunk in _chunked(task_ids):
            placeholders = ",".join("?" for _ in chunk)
            rel_res = await self._db.query_all(
                f"""
                SELECT relation_id, task_id, parent_instance_id, child_instance_id, created_at,
                       released_at, release_reason, released_by_instance_id
                FROM agent_parent_child_relations
                WHERE task_id IN ({placeholders})
                ORDER BY created_at ASC
                """,
                chunk,
                lane=ReadLane.FAST,
                min_write_epoch=min_epoch,
                ctx=self._ctx(operation),
            )
            for rel_row in rel_res.rows:
                relations_by_task[rel_row[1]].append(_relation_from_row(rel_row))

            inst_res = await self._db.query_all(
                f"""
                SELECT task_id, instance_id
                FROM agent_instances
                WHERE task_id IN ({placeholders})
                ORDER BY created_at ASC
                """,
                chunk,
                lane=ReadLane.FAST,
                min_write_epoch=min_epoch,
                ctx=self._ctx(operation),
            )
            for t_id, inst_id in inst_res.rows:
                task_instances_map[t_id].append(inst_id)
                known_existing_ids.add(inst_id)

        per_task_ordered: list[tuple[tuple[Any, ...], tuple[str, ...]]] = []
        extra_ids_to_check: list[str] = []
        extra_seen: set[str] = set()

        for row in task_rows:
            task_id = row[0]
            ordered = _merge_ordered_instance_ids(
                row[1],
                tuple(json.loads(row[2])),
                task_instances_map.get(task_id, ()),
            )
            per_task_ordered.append((row, ordered))
            for iid in ordered:
                if iid not in known_existing_ids and iid not in extra_seen:
                    extra_seen.add(iid)
                    extra_ids_to_check.append(iid)

        for chunk in _chunked(extra_ids_to_check):
            placeholders = ",".join("?" for _ in chunk)
            found = await self._db.query_all(
                f"SELECT instance_id FROM agent_instances WHERE instance_id IN ({placeholders})",
                chunk,
                lane=ReadLane.FAST,
                min_write_epoch=min_epoch,
                ctx=self._ctx(operation),
            )
            known_existing_ids.update(found_row[0] for found_row in found.rows)

        tasks: list[AgentTask] = []
        for row, ordered in per_task_ordered:
            task_id = row[0]
            relations = tuple(relations_by_task.get(task_id, ()))
            instance_ids = tuple(iid for iid in ordered if iid in known_existing_ids)
            live_relations = _filter_task_relations_for_live_instances(relations, instance_ids)
            tasks.append(_row_to_task(row, live_relations, instance_ids))
        return tasks

    async def aget_task(self, task_id: str) -> AgentTask | None:
        if self._db is not None:
            await self._ensure_initialized()
            result = await self._db.query_one(
                _TASK_SELECT_SQL + " WHERE task_id = ?",
                (task_id,),
                lane=ReadLane.FAST,
                min_write_epoch=self._min_epoch(),
                ctx=self._ctx("get_task"),
            )
            if not result.rows:
                return None
            hydrated = await self._ahydrate_tasks(result.rows, "get_task")
            return hydrated[0] if hydrated else None
        return await asyncio.to_thread(self.get_task, task_id)

    async def alist_tasks(self) -> list[AgentTask]:
        if self._db is not None:
            await self._ensure_initialized()
            result = await self._db.query_all(
                _TASK_SELECT_SQL + " ORDER BY created_at ASC",
                lane=ReadLane.FAST,
                min_write_epoch=self._min_epoch(),
                ctx=self._ctx("list_tasks"),
            )
            return await self._ahydrate_tasks(result.rows, "list_tasks")
        return await asyncio.to_thread(self.list_tasks)

    async def alist_tasks_by_scene_id(self, scene_id: str) -> list[AgentTask]:
        if self._db is not None:
            await self._ensure_initialized()
            result = await self._db.query_all(
                _TASK_SELECT_SQL + " WHERE scene_id = ? ORDER BY created_at DESC",
                (scene_id,),
                lane=ReadLane.FAST,
                min_write_epoch=self._min_epoch(),
                ctx=self._ctx("list_tasks_by_scene_id"),
            )
            return await self._ahydrate_tasks(result.rows, "list_tasks_by_scene_id")
        return await asyncio.to_thread(self.list_tasks_by_scene_id, scene_id)


def _row_to_task(
    row: sqlite3.Row | tuple,
    relations: tuple[AgentParentChildRelation, ...],
    instance_ids: tuple[str, ...],
) -> AgentTask:
    """将 SQLite task 行还原为 AgentTask 聚合根。

    行列顺序（0-based）：
        0 task_id, 1 root_agent_instance_id, 2 agent_instance_ids, 3 status,
        4 created_at, 5 updated_at, 6 started_at, 7 paused_at,
        8 finished_at, 9 failed_at, 10 failure_message, 11 scene_id
    scene_id 列为以往版本补加，可能为 None。
    """
    scene_id = row[11] if len(row) > 11 else None
    return AgentTask(
        task_id=row[0],
        root_agent_instance_id=row[1],
        agent_instance_ids=instance_ids,
        status=row[3],
        created_at=_text_to_datetime(row[4]),
        updated_at=_text_to_datetime(row[5]),
        started_at=_optional_text_to_datetime(row[6]),
        paused_at=_optional_text_to_datetime(row[7]),
        finished_at=_optional_text_to_datetime(row[8]),
        failed_at=_optional_text_to_datetime(row[9]),
        failure_message=row[10],
        scene_id=scene_id,
        parent_child_relations=relations,
    )


def _row_to_instance(row: sqlite3.Row | tuple) -> AgentInstance:
    """将 SQLite instance 行还原为 AgentInstance 实体。"""
    execution_substate = row[19] if len(row) > 19 else None
    return AgentInstance(
        instance_id=row[0],
        task_id=row[1],
        thread_id=row[2],
        current_working_directory=row[3],
        agent_definition_id=row[4],
        llm_provider_id=row[5],
        llm_model_binding_id=row[6],
        llm_policy_group_id=row[7],
        conversation_id=row[8],
        trace_id=row[9],
        status=row[10],
        execution_substate=execution_substate,
        pending_user_messages=_pending_user_messages_from_json(row[11]),
        created_at=_text_to_datetime(row[12]),
        updated_at=_text_to_datetime(row[13]),
        started_at=_optional_text_to_datetime(row[14]),
        paused_at=_optional_text_to_datetime(row[15]),
        finished_at=_optional_text_to_datetime(row[16]),
        failed_at=_optional_text_to_datetime(row[17]),
        failure_message=row[18],
    )


def _pending_user_messages_to_json(messages: tuple[PendingAgentUserMessage, ...]) -> str:
    """序列化 AgentInstance 待处理用户消息队列。"""
    return json.dumps(
        [
            {
                "message_id": message.message_id,
                "user_text": message.user_text,
                "client_message_id": message.client_message_id,
                "attachments": [
                    _pending_user_message_attachment_to_dict(attachment)
                    for attachment in message.attachments
                ],
                "received_at": _datetime_to_text(message.received_at),
                "metadata": message.metadata,
            }
            for message in messages
        ],
        ensure_ascii=False,
    )


def _pending_user_messages_from_json(value: str | None) -> tuple[PendingAgentUserMessage, ...]:
    """反序列化 AgentInstance 待处理用户消息队列。"""
    if not value:
        return ()
    raw_items = json.loads(value)
    if not isinstance(raw_items, list):
        return ()
    messages: list[PendingAgentUserMessage] = []
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        user_text = str(item.get("user_text") or "")
        attachments = _pending_user_message_attachments_from_json(item.get("attachments"))
        if not user_text.strip() and not attachments:
            continue
        messages.append(
            PendingAgentUserMessage(
                message_id=str(item.get("message_id") or "legacy-pending-user-message"),
                user_text=user_text,
                attachments=attachments,
                client_message_id=item.get("client_message_id"),
                metadata=item.get("metadata") if isinstance(item.get("metadata"), dict) else {},
                received_at=_text_to_datetime(item["received_at"]) if item.get("received_at") else None,
            )
        )
    return tuple(messages)


def _pending_user_message_attachment_to_dict(
    attachment: PendingUserMessageAttachment,
) -> dict[str, object | None]:
    return {
        "kind": attachment.kind,
        "resource_id": attachment.resource_id,
        "name": attachment.name,
        "mime_type": attachment.mime_type,
        "size_in_bytes": attachment.size_in_bytes,
        "width": attachment.width,
        "height": attachment.height,
        "page_count": attachment.page_count,
    }


def _pending_user_message_attachments_from_json(
    value: object,
) -> tuple[PendingUserMessageAttachment, ...]:
    if not isinstance(value, list):
        return ()
    attachments: list[PendingUserMessageAttachment] = []
    for item in value:
        if not isinstance(item, dict):
            continue
        try:
            attachments.append(
                PendingUserMessageAttachment(
                    kind=str(item.get("kind") or ""),
                    resource_id=str(item.get("resource_id") or ""),
                    name=_optional_str(item.get("name")),
                    mime_type=_optional_str(item.get("mime_type")),
                    size_in_bytes=_optional_int(item.get("size_in_bytes")),
                    width=_optional_int(item.get("width")),
                    height=_optional_int(item.get("height")),
                    page_count=_optional_int(item.get("page_count")),
                )
            )
        except ValueError:
            continue
    return tuple(attachments)


def _optional_str(value: object) -> str | None:
    if value is None:
        return None
    text = str(value)
    return text if text else None


def _optional_int(value: object) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _datetime_to_text(value: datetime) -> str:
    """序列化必填 datetime。"""
    return value.isoformat()


def _optional_datetime_to_text(value: datetime | None) -> str | None:
    """序列化可选 datetime。"""
    return value.isoformat() if value is not None else None


def _text_to_datetime(value: str) -> datetime:
    """反序列化必填 datetime。"""
    return datetime.fromisoformat(value)


def _optional_text_to_datetime(value: str | None) -> datetime | None:
    """反序列化可选 datetime。"""
    return datetime.fromisoformat(value) if value else None
