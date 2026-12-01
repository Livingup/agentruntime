# -*- coding: utf-8 -*-
"""LASP 注册中心存储实现：COLD 状态库 + HOT 分片临时消息库（严格遵循 R-17）。"""
from __future__ import annotations

import json
import logging
import re
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Sequence
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from threading import RLock
from typing import Any

from agent_runtime.infrastructure.runtime_resource_stages import (
    ResourceStage,
    observe_stage,
)
from agent_runtime.infrastructure.sqlite_maintenance import (
    configure_sqlite_connection,
    get_sqlite_maintenance_coordinator,
    measure_sqlite_store,
    sqlite_operation_lease,
)
from agent_runtime.infrastructure.sqlite_repository_binding import ColdDatabaseSyncBridge
from agent_runtime.lasp_hub.config import LaspHubConfig
from agent_runtime.lasp_hub.lasp_hub_repository import (
    DISPATCH_CAPACITY_CODE, PENDING_STATES, DispatchBatchResult, DispatchCapacityError, DispatchQueueSnapshot,
)
from agent_runtime.lasp_hub.models import (
    HubAttachmentRecord,
    HubAttachmentRef,
    HubGroupMessage,
    HubMessagePageResult,
    HubPendingDispatch,
    LaspAgentDescriptor,
    ManagedLaspInstance,
    RegisteredLaspClient,
    VALID_INTERACTION_RESOLUTIONS,
)
from agent_runtime.sqlite_engine import (
    CallContext,
    DatabaseHandle,
    DatabaseNotRegisteredError,
    DatabaseProfile,
    DatabaseTier,
    ReadLane,
    SealedReaderHandle,
    SqliteEngineService,
    SqliteSealedFileError,
)

logger = logging.getLogger(__name__)

_SHARD_NAME = re.compile(r"lasp_hub_messages-([0-9]{20})-([0-9a-f]{8})\.db\Z")

_STATE_SCHEMA_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS lasp_clients (
        client_id TEXT PRIMARY KEY,
        client_type TEXT NOT NULL,
        capabilities_json TEXT NOT NULL,
        agents_json TEXT NOT NULL,
        online INTEGER NOT NULL DEFAULT 0,
        connected_at TEXT,
        updated_at TEXT,
        last_error TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS lasp_instances (
        instance_id TEXT PRIMARY KEY,
        client_id TEXT NOT NULL,
        client_type TEXT NOT NULL,
        agent_id TEXT NOT NULL,
        agent_name TEXT NOT NULL,
        workspace_path TEXT NOT NULL,
        nickname TEXT,
        task_summary TEXT,
        active_epoch INTEGER NOT NULL DEFAULT 1,
        acked_seq INTEGER NOT NULL DEFAULT 0,
        state TEXT NOT NULL,
        deleted INTEGER NOT NULL DEFAULT 0,
        resolved_interactions_json TEXT NOT NULL DEFAULT '[]',
        created_at TEXT,
        updated_at TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS lasp_attachments (
        attachment_id TEXT PRIMARY KEY,
        access_token TEXT NOT NULL,
        kind TEXT NOT NULL,
        name TEXT NOT NULL,
        mime_type TEXT NOT NULL,
        size_bytes INTEGER NOT NULL,
        rel_path TEXT NOT NULL,
        instance_id TEXT,
        epoch INTEGER,
        created_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS lasp_router_window (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        messages_json TEXT NOT NULL,
        updated_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS lasp_dispatch_cursor (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        last_seq_no INTEGER NOT NULL DEFAULT 0
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS lasp_pending_dispatches (
        dispatch_id TEXT PRIMARY KEY,
        seq_no INTEGER NOT NULL,
        sub_index INTEGER NOT NULL DEFAULT 0,
        mode TEXT NOT NULL,
        state TEXT NOT NULL,
        client_msg_id TEXT NOT NULL,
        raw_content TEXT NOT NULL,
        attachments_json TEXT NOT NULL DEFAULT '[]',
        router_instruction TEXT NOT NULL DEFAULT '',
        target_instance_id TEXT,
        target_client_id TEXT,
        target_client_type TEXT,
        target_workspace_path TEXT,
        target_agent_name TEXT,
        target_nickname TEXT,
        bind_type TEXT,
        resolved_content TEXT,
        pending_task_summary TEXT,
        pending_nickname TEXT,
        include_attachments INTEGER NOT NULL DEFAULT 1,
        clarification_request_json TEXT,
        clarification_response_json TEXT,
        router_session_state_json TEXT,
        error_code TEXT,
        error_message TEXT,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_lasp_dispatch_order ON lasp_pending_dispatches(seq_no, sub_index, dispatch_id)",
    """
    CREATE TABLE IF NOT EXISTS lasp_message_entry_index (
        entry_id TEXT PRIMARY KEY,
        shard_name TEXT NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_lasp_msg_entry_shard ON lasp_message_entry_index(shard_name)",
    """
    CREATE TABLE IF NOT EXISTS lasp_shard_message_counts (
        shard_name TEXT NOT NULL,
        instance_id TEXT NOT NULL,
        epoch INTEGER NOT NULL,
        msg_count INTEGER NOT NULL CHECK(msg_count >= 0),
        PRIMARY KEY (shard_name, instance_id, epoch)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_lasp_shard_counts_inst_ep ON lasp_shard_message_counts(instance_id, epoch)",
    """
    CREATE TABLE IF NOT EXISTS lasp_shard_index_meta (
        shard_name TEXT PRIMARY KEY,
        sealed INTEGER NOT NULL DEFAULT 0,
        last_order_ns INTEGER NOT NULL DEFAULT 0,
        row_count INTEGER NOT NULL DEFAULT 0,
        updated_at TEXT NOT NULL
    )
    """,
)

_MESSAGE_SCHEMA_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS lasp_group_messages (
        entry_id TEXT PRIMARY KEY,
        instance_id TEXT,
        epoch INTEGER,
        seq INTEGER,
        order_ns INTEGER NOT NULL,
        created_at TEXT NOT NULL,
        interaction_id TEXT,
        interaction_resolved INTEGER NOT NULL DEFAULT 0,
        payload_json TEXT NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_lasp_msg_order ON lasp_group_messages(order_ns, entry_id)",
    "CREATE INDEX IF NOT EXISTS idx_lasp_msg_inst_epoch_seq ON lasp_group_messages(instance_id, epoch, seq)",
    "CREATE INDEX IF NOT EXISTS idx_lasp_msg_inst_epoch_order ON lasp_group_messages(instance_id, epoch, order_ns, entry_id)",
)


def _init_state_schema(conn: sqlite3.Connection) -> None:
    for stmt in _STATE_SCHEMA_STATEMENTS:
        conn.execute(stmt.strip())
    existing_cols = {
        str(row[1]) for row in conn.execute("PRAGMA table_info(lasp_instances)").fetchall()
    }
    if "task_summary" not in existing_cols:
        conn.execute("ALTER TABLE lasp_instances ADD COLUMN task_summary TEXT")
    dispatch_cols = {
        str(row[1]) for row in conn.execute("PRAGMA table_info(lasp_pending_dispatches)").fetchall()
    }
    for col_name in (
        "clarification_request_json",
        "clarification_response_json",
        "router_session_state_json",
    ):
        if col_name not in dispatch_cols:
            conn.execute(f"ALTER TABLE lasp_pending_dispatches ADD COLUMN {col_name} TEXT")
    if "router_instruction" not in dispatch_cols:
        conn.execute("ALTER TABLE lasp_pending_dispatches ADD COLUMN router_instruction TEXT NOT NULL DEFAULT ''")
    if "route_claimed" not in dispatch_cols:
        conn.execute("ALTER TABLE lasp_pending_dispatches ADD COLUMN route_claimed INTEGER NOT NULL DEFAULT 0")
    if "split_plan_json" not in dispatch_cols:
        conn.execute("ALTER TABLE lasp_pending_dispatches ADD COLUMN split_plan_json TEXT")
    _init_dispatch_indexes_and_tallies(conn)


_K = "seq_no, sub_index, dispatch_id"
_SEND_STATES = "('queued_send','sending','send_failed')"
_RESUMABLE = "state='routing' AND clarification_response_json IS NOT NULL AND route_claimed=0"
_PENDING = "lasp_pending_dispatches"
_ROUTE_BLOCKED = f"SELECT 1 FROM {_PENDING} WHERE state IN ('routing_failed','waiting_clarification') LIMIT 1"
_ROUTE_ACTIVE = f"SELECT 1 FROM {_PENDING} WHERE route_claimed=1 LIMIT 1"
# Without this constraint SQLite can prefer state_k and examine every unclarified routing row.
_ROUTE_RESUME = (f"SELECT dispatch_id FROM {_PENDING} INDEXED BY idx_lasp_dispatch_resume_k WHERE {_RESUMABLE} "
                 f"AND (? IS NULL OR dispatch_id<>?) ORDER BY {_K} LIMIT 1")
_ROUTE_INFLIGHT = f"SELECT 1 FROM {_PENDING} WHERE state='routing' LIMIT 1"
_ROUTE_QUEUED = f"SELECT dispatch_id FROM {_PENDING} WHERE state='queued' ORDER BY {_K} LIMIT 1"
_TARGET_HEAD = (f"SELECT dispatch_id, state FROM {_PENDING} WHERE target_instance_id=? "
                f"AND state IN {_SEND_STATES} ORDER BY {_K} LIMIT 1")
_TALLY = "SELECT COALESCE(SUM(depth),0) FROM lasp_dispatch_tally"
_DISPATCH_STATS = (
    f"SELECT t.state,t.depth,t.revision,(SELECT p.created_at FROM {_PENDING} p WHERE p.state=t.state "
    f"ORDER BY {_K} LIMIT 1) FROM lasp_dispatch_tally t"
)


def _init_dispatch_indexes_and_tallies(conn: sqlite3.Connection) -> None:
    # Only cold schema migration examines the entire legacy queue. Each later write
    # maintains seven counters, even when a process opens a second writer connection.
    table = "lasp_pending_dispatches"
    conn.execute(f"CREATE INDEX IF NOT EXISTS idx_lasp_dispatch_state_k ON {table}(state,{_K},created_at)")
    conn.execute(f"CREATE INDEX IF NOT EXISTS idx_lasp_dispatch_resume_k ON {table}({_K}) WHERE {_RESUMABLE}")
    conn.execute(f"CREATE INDEX IF NOT EXISTS idx_lasp_dispatch_target_k ON {table}(target_instance_id,{_K}) "
                 f"WHERE state IN {_SEND_STATES}")
    conn.execute(f"CREATE UNIQUE INDEX IF NOT EXISTS idx_lasp_dispatch_claim ON {table}(route_claimed) "
                 "WHERE route_claimed=1")
    conn.execute("CREATE TABLE IF NOT EXISTS lasp_dispatch_tally (state TEXT PRIMARY KEY, "
                 "depth INTEGER NOT NULL CHECK(depth >= 0), revision INTEGER NOT NULL)")
    if conn.execute("SELECT 1 FROM lasp_dispatch_tally LIMIT 1").fetchone() is None:
        conn.executemany(f"INSERT INTO lasp_dispatch_tally SELECT ?, COUNT(*), 0 FROM {table} WHERE state=?",
                         [(state, state) for state in PENDING_STATES])
    for name, event, body in (
        ("insert", "INSERT", "UPDATE lasp_dispatch_tally SET depth=depth+1, revision=revision+1 WHERE state=NEW.state;"),
        ("delete", "DELETE", "UPDATE lasp_dispatch_tally SET depth=depth-1, revision=revision+1 WHERE state=OLD.state;"),
        ("move", "UPDATE OF state,seq_no,sub_index,created_at",
         "UPDATE lasp_dispatch_tally SET depth=depth-1, revision=revision+1 WHERE state=OLD.state; "
         "UPDATE lasp_dispatch_tally SET depth=depth+1, revision=revision+1 WHERE state=NEW.state;"),
    ):
        conn.execute(f"CREATE TRIGGER IF NOT EXISTS lasp_dispatch_tally_{name} AFTER {event} ON {table} "
                     f"BEGIN {body} END")


def _init_message_schema(conn: sqlite3.Connection) -> None:
    for stmt in _MESSAGE_SCHEMA_STATEMENTS:
        conn.execute(stmt.strip())


def _client_from_row(row: tuple[Any, ...]) -> RegisteredLaspClient:
    caps = json.loads(row[2]) if row[2] else {}
    agents_raw = json.loads(row[3]) if row[3] else []
    return RegisteredLaspClient(
        client_id=str(row[0]),
        client_type=str(row[1]),
        capabilities=caps if isinstance(caps, dict) else {},
        agents=tuple(LaspAgentDescriptor.from_dict(item) for item in agents_raw if isinstance(item, dict)),
        online=bool(row[4]),
        connected_at=str(row[5]) if row[5] else None,
        updated_at=str(row[6]) if row[6] else None,
        last_error=str(row[7]) if row[7] else None,
    )


def _instance_from_row(row: tuple[Any, ...]) -> ManagedLaspInstance:
    return ManagedLaspInstance(
        instance_id=str(row[0]),
        client_id=str(row[1]),
        client_type=str(row[2]),
        agent_id=str(row[3]),
        agent_name=str(row[4]),
        workspace_path=str(row[5]),
        nickname=str(row[6]) if row[6] else None,
        task_summary=str(row[7]) if row[7] else None,
        active_epoch=int(row[8]),
        acked_seq=int(row[9]),
        state=str(row[10]),  # type: ignore[arg-type]
        deleted=bool(row[11]),
        created_at=str(row[12]) if row[12] else None,
        updated_at=str(row[13]) if row[13] else None,
    )


def _attachment_from_row(row: tuple[Any, ...]) -> HubAttachmentRecord:
    return HubAttachmentRecord(
        attachment_id=str(row[0]),
        access_token=str(row[1]),
        kind=str(row[2]),  # type: ignore[arg-type]
        name=str(row[3]),
        mime_type=str(row[4]),
        size_bytes=int(row[5]),
        rel_path=str(row[6]),
        instance_id=str(row[7]) if row[7] else None,
        epoch=int(row[8]) if row[8] is not None else None,
        created_at=str(row[9]),
    )


_DISPATCH_COLUMNS = (
    "dispatch_id, seq_no, sub_index, mode, state, client_msg_id, raw_content, attachments_json, "
    "router_instruction, target_instance_id, target_client_id, target_client_type, target_workspace_path, "
    "target_agent_name, target_nickname, bind_type, resolved_content, "
    "pending_task_summary, pending_nickname, include_attachments, "
    "clarification_request_json, clarification_response_json, router_session_state_json, "
    "error_code, error_message, created_at, updated_at"
)


def _decode_json_object(raw: Any) -> dict[str, Any] | None:
    if not raw or not isinstance(raw, str):
        return None
    try:
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else None
    except ValueError:
        return None


def _dispatch_from_row(row: tuple[Any, ...]) -> HubPendingDispatch:
    try:
        raw_atts = json.loads(row[7] or "[]")
    except ValueError:
        raw_atts = []
    atts = tuple(
        HubAttachmentRef.from_dict(item)
        for item in raw_atts
        if isinstance(item, dict)
    )
    raw_instr = str(row[8] or "").strip() or None
    raw_bind = str(row[15]) if row[15] else None
    bind_type = raw_bind if raw_bind in ("verbatim", "adjusted") else None
    return HubPendingDispatch(
        dispatch_id=str(row[0]),
        seq_no=int(row[1]),
        sub_index=int(row[2]),
        mode=str(row[3]),  # type: ignore[arg-type]
        state=str(row[4]),  # type: ignore[arg-type]
        client_msg_id=str(row[5] or ""),
        raw_content=str(row[6] or ""),
        attachments=atts,
        router_instruction=raw_instr,
        target_instance_id=str(row[9]) if row[9] else None,
        target_client_id=str(row[10]) if row[10] else None,
        target_client_type=str(row[11]) if row[11] else None,
        target_workspace_path=str(row[12]) if row[12] else None,
        target_agent_name=str(row[13]) if row[13] else None,
        target_nickname=str(row[14]) if row[14] else None,
        bind_type=bind_type,  # type: ignore[arg-type]
        resolved_content=str(row[16]) if row[16] is not None else None,
        pending_task_summary=str(row[17]) if row[17] is not None else None,
        pending_nickname=str(row[18]) if row[18] is not None else None,
        include_attachments=bool(row[19]),
        clarification_request=_decode_json_object(row[20]),
        clarification_response=_decode_json_object(row[21]),
        router_session_state=_decode_json_object(row[22]),
        error_code=str(row[23]) if row[23] else None,
        error_message=str(row[24]) if row[24] else None,
        created_at=str(row[25] or ""),
        updated_at=str(row[26] or ""),
    )


def _upsert_dispatch_tx(conn: sqlite3.Connection, dispatch: HubPendingDispatch, *, insert_only: bool = False) -> None:
    if insert_only and conn.execute("SELECT 1 FROM lasp_pending_dispatches WHERE dispatch_id=?",
                                    (dispatch.dispatch_id,)).fetchone() is not None:
        raise ValueError(f"duplicate dispatch_id: {dispatch.dispatch_id}")
    conn.execute(
        f"""
        INSERT INTO lasp_pending_dispatches ({_DISPATCH_COLUMNS})
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(dispatch_id) DO UPDATE SET
            seq_no = excluded.seq_no,
            sub_index = excluded.sub_index,
            mode = excluded.mode,
            state = excluded.state,
            client_msg_id = excluded.client_msg_id,
            raw_content = excluded.raw_content,
            attachments_json = excluded.attachments_json,
            router_instruction = excluded.router_instruction,
            target_instance_id = excluded.target_instance_id,
            target_client_id = excluded.target_client_id,
            target_client_type = excluded.target_client_type,
            target_workspace_path = excluded.target_workspace_path,
            target_agent_name = excluded.target_agent_name,
            target_nickname = excluded.target_nickname,
            bind_type = excluded.bind_type,
            resolved_content = excluded.resolved_content,
            pending_task_summary = excluded.pending_task_summary,
            pending_nickname = excluded.pending_nickname,
            include_attachments = excluded.include_attachments,
            clarification_request_json = excluded.clarification_request_json,
            clarification_response_json = excluded.clarification_response_json,
            router_session_state_json = excluded.router_session_state_json,
            error_code = excluded.error_code,
            error_message = excluded.error_message,
            created_at = excluded.created_at,
            updated_at = excluded.updated_at,
            route_claimed = 0,
            split_plan_json = NULL
        """,
        (
            dispatch.dispatch_id,
            dispatch.seq_no,
            dispatch.sub_index,
            dispatch.mode,
            dispatch.state,
            dispatch.client_msg_id,
            dispatch.raw_content,
            json.dumps([a.to_dict() for a in dispatch.attachments], ensure_ascii=False),
            (dispatch.router_instruction or "").strip(),
            dispatch.target_instance_id,
            dispatch.target_client_id,
            dispatch.target_client_type,
            dispatch.target_workspace_path,
            dispatch.target_agent_name,
            dispatch.target_nickname,
            dispatch.bind_type,
            dispatch.resolved_content,
            dispatch.pending_task_summary,
            dispatch.pending_nickname,
            1 if dispatch.include_attachments else 0,
            json.dumps(dispatch.clarification_request, ensure_ascii=False)
            if dispatch.clarification_request is not None
            else None,
            json.dumps(dispatch.clarification_response, ensure_ascii=False)
            if dispatch.clarification_response is not None
            else None,
            json.dumps(dispatch.router_session_state, ensure_ascii=False)
            if dispatch.router_session_state is not None
            else None,
            dispatch.error_code,
            dispatch.error_message,
            dispatch.created_at,
            dispatch.updated_at,
        ),
    )


class SqliteLaspHubStoreRepository:
    """LASP 注册中心 SQLite 存储。

    - ``lasp_hub_state.db`` (COLD): 客户端/受管实例小表 UPSERT、附件索引、路由滑窗。
    - ``messages/lasp_hub_messages-*.db`` (HOT rolling shards): 临时聚合消息与交互，
      按 (instance_id, epoch) 逻辑隔离，严禁大表 DELETE / 在线 VACUUM；仅通过分片轮转 +
      unregister_database_sync + unlink 回收空间。
    """

    def __init__(
        self,
        data_dir_accessor: Callable[[], str],
        *,
        config_accessor: Callable[[], LaspHubConfig] | None = None,
        sqlite_engine: SqliteEngineService | None = None,
        db_id: str = "lasp_hub_messages",
    ) -> None:
        self._data_dir_accessor = data_dir_accessor
        self._config_accessor = config_accessor or LaspHubConfig
        self._sqlite_engine = sqlite_engine
        self._db_id = db_id
        self._lock = RLock()
        self._state_bridge = (
            ColdDatabaseSyncBridge(sqlite_engine, name="lasp_hub_state", schema=_init_state_schema)
            if sqlite_engine is not None
            else None
        )
        self._state_conn: sqlite3.Connection | None = None
        self._dispatch_snapshot = DispatchQueueSnapshot()
        self._snapshot_lock = threading.Lock()
        self._reconcile_lock = threading.Lock()
        self._active_handle: DatabaseHandle | None = None
        self._active_shard_path: Path | None = None
        self._active_conn: sqlite3.Connection | None = None
        self._active_write_epoch = 0
        self._cached_shards: list[Path] | None = None
        self._sealed_readers: dict[Path, SealedReaderHandle] = {}
        self._retiring_shards: set[Path] = set()
        self._shard_index_reconciled = False
        self._shard_rolls_total = 0
        self._shard_pruned_total = 0
        self._shard_prune_skipped_lease_total = 0
        self._shard_prune_skipped_release_total = 0
        self._shard_dedupe_hits_total = 0
        self._shard_dedupe_misses_total = 0
        self._last_order_ns = 0
        self._closed = False

    def _root_dir(self) -> Path:
        root = Path(self._data_dir_accessor()).expanduser().resolve()
        root.mkdir(parents=True, exist_ok=True)
        return root

    def _state_db_path(self) -> Path:
        return self._root_dir() / "lasp_hub_state.db"

    def _shards_dir(self) -> Path:
        shards_dir = self._root_dir() / "messages"
        shards_dir.mkdir(parents=True, exist_ok=True)
        return shards_dir

    def _scan_shards_disk(self) -> list[Path]:
        return sorted(
            p.resolve()
            for p in self._shards_dir().glob("lasp_hub_messages-*.db")
            if _SHARD_NAME.fullmatch(p.name) and not p.is_symlink() and p.is_file()
        )

    def _get_shards_cached_locked(self) -> list[Path]:
        if self._cached_shards is None:
            self._cached_shards = self._scan_shards_disk()
        return list(self._cached_shards)

    def _list_shards(self) -> list[Path]:
        with self._lock:
            return self._get_shards_cached_locked()

    def _register_shard_in_cache_locked(self, path: Path) -> None:
        resolved = path.resolve()
        if self._cached_shards is None:
            self._cached_shards = self._scan_shards_disk()
        if resolved not in self._cached_shards:
            self._cached_shards.append(resolved)
            self._cached_shards.sort()

    def _remove_shard_from_cache_locked(self, path: Path) -> None:
        resolved = path.resolve()
        if self._cached_shards is not None:
            self._cached_shards = [p for p in self._cached_shards if p.resolve() != resolved]

    def _successor_shard(self, previous: Path | None) -> Path:
        stamp = time.time_ns()
        if previous is not None:
            match = _SHARD_NAME.fullmatch(previous.name)
            if match is not None:
                stamp = max(stamp, int(match.group(1)) + 1)
        return self._shards_dir() / f"lasp_hub_messages-{stamp:020d}-{uuid.uuid4().hex[:8]}.db"

    def _write_state(
        self,
        fn: Callable[[sqlite3.Connection], Any],
        *,
        operation: str = "lasp_hub.state.write",
    ) -> Any:
        path = self._state_db_path()
        if self._state_bridge is not None and self._state_bridge.is_available():
            result, _ = self._state_bridge.write_transaction(path, fn, operation=operation)
            return result
        with self._lock:
            conn = self._state_connection_locked(path)
            conn.execute("BEGIN IMMEDIATE")
            try:
                res = fn(conn)
                conn.commit()
                return res
            except BaseException:
                conn.rollback()
                raise

    def _state_connection_locked(self, path: Path) -> sqlite3.Connection:
        if self._state_conn is None:
            conn = sqlite3.connect(str(path), timeout=30.0, check_same_thread=False)
            try:
                configure_sqlite_connection(conn)
                conn.execute("BEGIN IMMEDIATE")
                _init_state_schema(conn)
                conn.commit()
            except BaseException:
                conn.close()
                raise
            self._state_conn = conn
        return self._state_conn

    def _query_state_rows(
        self,
        sql: str,
        params: tuple[Any, ...] = (),
        *,
        operation: str,
    ) -> list[tuple[Any, ...]]:
        path = self._state_db_path()
        if self._state_bridge is not None and self._state_bridge.is_available():
            if not path.exists():
                return []
            return list(self._state_bridge.query_all(path, sql, params, operation=operation).rows)
        with self._lock:
            return self._state_connection_locked(path).execute(sql, params).fetchall()

    # ── Client / Instance / Attachment / Router Window (COLD) ──

    def upsert_client(self, client: RegisteredLaspClient) -> None:
        caps_json = json.dumps(client.capabilities, ensure_ascii=False)
        agents_json = json.dumps([item.to_dict() for item in client.agents], ensure_ascii=False)

        def _op(conn: sqlite3.Connection) -> None:
            conn.execute(
                """
                INSERT INTO lasp_clients (
                    client_id, client_type, capabilities_json, agents_json,
                    online, connected_at, updated_at, last_error
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(client_id) DO UPDATE SET
                    client_type = excluded.client_type,
                    capabilities_json = excluded.capabilities_json,
                    agents_json = excluded.agents_json,
                    online = excluded.online,
                    connected_at = excluded.connected_at,
                    updated_at = excluded.updated_at,
                    last_error = excluded.last_error
                """,
                (
                    client.client_id,
                    client.client_type,
                    caps_json,
                    agents_json,
                    1 if client.online else 0,
                    client.connected_at,
                    client.updated_at,
                    client.last_error,
                ),
            )

        self._write_state(_op, operation="lasp_hub.upsert_client")

    def mark_all_clients_offline_on_startup(self, updated_at: str) -> None:
        def _op(conn: sqlite3.Connection) -> None:
            conn.execute(
                "UPDATE lasp_clients SET online = 0, updated_at = ?",
                (updated_at,),
            )
            conn.execute(
                "UPDATE lasp_instances SET state = 'disconnected', updated_at = ? WHERE deleted = 0",
                (updated_at,),
            )

        self._write_state(_op, operation="lasp_hub.mark_clients_offline")

    def list_clients(self) -> list[RegisteredLaspClient]:
        rows = self._query_state_rows(
            "SELECT client_id, client_type, capabilities_json, agents_json, "
            "online, connected_at, updated_at, last_error "
            "FROM lasp_clients ORDER BY client_id",
            operation="lasp_hub.list_clients",
        )
        return [_client_from_row(r) for r in rows]

    def get_client(self, client_id: str) -> RegisteredLaspClient | None:
        rows = self._query_state_rows(
            "SELECT client_id, client_type, capabilities_json, agents_json, "
            "online, connected_at, updated_at, last_error "
            "FROM lasp_clients WHERE client_id = ?",
            (client_id,),
            operation="lasp_hub.get_client",
        )
        return _client_from_row(rows[0]) if rows else None

    def upsert_instance(self, instance: ManagedLaspInstance) -> None:
        def _op(conn: sqlite3.Connection) -> None:
            conn.execute(
                """
                INSERT INTO lasp_instances (
                    instance_id, client_id, client_type, agent_id, agent_name,
                    workspace_path, nickname, task_summary, active_epoch, acked_seq, state,
                    deleted, resolved_interactions_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '[]', ?, ?)
                ON CONFLICT(instance_id) DO UPDATE SET
                    client_id = excluded.client_id,
                    client_type = excluded.client_type,
                    agent_id = excluded.agent_id,
                    agent_name = excluded.agent_name,
                    workspace_path = excluded.workspace_path,
                    nickname = excluded.nickname,
                    task_summary = excluded.task_summary,
                    active_epoch = excluded.active_epoch,
                    acked_seq = excluded.acked_seq,
                    state = excluded.state,
                    deleted = excluded.deleted,
                    resolved_interactions_json = CASE
                        WHEN lasp_instances.active_epoch != excluded.active_epoch OR excluded.deleted = 1
                        THEN '[]'
                        ELSE lasp_instances.resolved_interactions_json
                    END,
                    created_at = COALESCE(lasp_instances.created_at, excluded.created_at),
                    updated_at = excluded.updated_at
                """,
                (
                    instance.instance_id,
                    instance.client_id,
                    instance.client_type,
                    instance.agent_id,
                    instance.agent_name,
                    instance.workspace_path,
                    instance.nickname,
                    instance.task_summary,
                    instance.active_epoch,
                    instance.acked_seq,
                    instance.state,
                    1 if instance.deleted else 0,
                    instance.created_at,
                    instance.updated_at,
                ),
            )

        self._write_state(_op, operation="lasp_hub.upsert_instance")

    def list_instances(self, *, include_deleted: bool = False) -> list[ManagedLaspInstance]:
        where = "" if include_deleted else "WHERE deleted = 0"
        rows = self._query_state_rows(
            "SELECT instance_id, client_id, client_type, agent_id, agent_name, "
            "workspace_path, nickname, task_summary, active_epoch, acked_seq, state, deleted, "
            f"created_at, updated_at FROM lasp_instances {where} "
            "ORDER BY client_id, workspace_path, instance_id",
            operation="lasp_hub.list_instances",
        )
        return [_instance_from_row(r) for r in rows]

    def get_instance(self, instance_id: str) -> ManagedLaspInstance | None:
        rows = self._query_state_rows(
            "SELECT instance_id, client_id, client_type, agent_id, agent_name, "
            "workspace_path, nickname, task_summary, active_epoch, acked_seq, state, deleted, "
            "created_at, updated_at FROM lasp_instances WHERE instance_id = ?",
            (instance_id,),
            operation="lasp_hub.get_instance",
        )
        return _instance_from_row(rows[0]) if rows else None

    def _active_instance_state_map(self) -> tuple[dict[str, int], dict[tuple[str, int], dict[str, dict[str, Any]]]]:
        rows = self._query_state_rows(
            "SELECT instance_id, active_epoch, resolved_interactions_json "
            "FROM lasp_instances WHERE deleted = 0",
            operation="lasp_hub.active_instance_state_map",
        )
        epochs: dict[str, int] = {}
        resolved: dict[tuple[str, int], dict[str, dict[str, Any]]] = {}
        for inst_id, active_epoch, resolved_json in rows:
            inst_key = str(inst_id)
            ep = int(active_epoch)
            epochs[inst_key] = ep
            parsed_map: dict[str, dict[str, Any]] = {}
            try:
                items = json.loads(resolved_json or "[]")
            except ValueError:
                items = []
            for item in items if isinstance(items, list) else ():
                if isinstance(item, str) and item.strip():
                    iid = item.strip()
                    parsed_map[iid] = {"interaction_id": iid}
                elif isinstance(item, dict):
                    iid = str(item.get("interaction_id") or "").strip()
                    if iid:
                        parsed_map[iid] = dict(item)
            resolved[(inst_key, ep)] = parsed_map
        return epochs, resolved

    def append_router_message(self, message_json: str, created_at: str) -> None:
        limit = max(2, int(self._config_accessor().router_context_window_messages))

        def _op(conn: sqlite3.Connection) -> None:
            row = conn.execute(
                "SELECT messages_json FROM lasp_router_window WHERE id = 1"
            ).fetchone()
            existing: list[dict[str, Any]] = []
            if row and row[0]:
                try:
                    parsed = json.loads(row[0])
                    if isinstance(parsed, list):
                        existing = [item for item in parsed if isinstance(item, dict)]
                except ValueError:
                    existing = []
            try:
                new_item = json.loads(message_json)
                if isinstance(new_item, dict):
                    existing.append(new_item)
            except ValueError:
                pass
            trimmed = existing[-limit:]
            conn.execute(
                """
                INSERT INTO lasp_router_window (id, messages_json, updated_at)
                VALUES (1, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    messages_json = excluded.messages_json,
                    updated_at = excluded.updated_at
                """,
                (json.dumps(trimmed, ensure_ascii=False), created_at),
            )

        self._write_state(_op, operation="lasp_hub.append_router_message")

    def list_recent_router_messages(self, *, limit: int = 24) -> list[dict]:
        rows = self._query_state_rows(
            "SELECT messages_json FROM lasp_router_window WHERE id = 1",
            operation="lasp_hub.list_recent_router_messages",
        )
        if not rows or not rows[0][0]:
            return []
        try:
            parsed = json.loads(rows[0][0])
            if not isinstance(parsed, list):
                return []
            items = [item for item in parsed if isinstance(item, dict)]
            return items[-limit:] if limit > 0 else items
        except ValueError:
            return []

    def save_attachment(self, record: HubAttachmentRecord) -> None:
        def _op(conn: sqlite3.Connection) -> None:
            conn.execute(
                """
                INSERT INTO lasp_attachments (
                    attachment_id, access_token, kind, name, mime_type,
                    size_bytes, rel_path, instance_id, epoch, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(attachment_id) DO UPDATE SET
                    access_token = excluded.access_token,
                    kind = excluded.kind,
                    name = excluded.name,
                    mime_type = excluded.mime_type,
                    size_bytes = excluded.size_bytes,
                    rel_path = excluded.rel_path,
                    instance_id = excluded.instance_id,
                    epoch = excluded.epoch,
                    created_at = excluded.created_at
                """,
                (
                    record.attachment_id,
                    record.access_token,
                    record.kind,
                    record.name,
                    record.mime_type,
                    record.size_bytes,
                    record.rel_path,
                    record.instance_id,
                    record.epoch,
                    record.created_at,
                ),
            )

        self._write_state(_op, operation="lasp_hub.save_attachment")

    def get_attachment(self, attachment_id: str) -> HubAttachmentRecord | None:
        rows = self._query_state_rows(
            "SELECT attachment_id, access_token, kind, name, mime_type, size_bytes, "
            "rel_path, instance_id, epoch, created_at "
            "FROM lasp_attachments WHERE attachment_id = ?",
            (attachment_id,),
            operation="lasp_hub.get_attachment",
        )
        return _attachment_from_row(rows[0]) if rows else None

    def list_attachments_for_instance_epoch(
        self, instance_id: str, epoch: int,
    ) -> list[HubAttachmentRecord]:
        rows = self._query_state_rows(
            "SELECT attachment_id, access_token, kind, name, mime_type, size_bytes, "
            "rel_path, instance_id, epoch, created_at "
            "FROM lasp_attachments WHERE instance_id = ? AND epoch = ?",
            (instance_id, epoch),
            operation="lasp_hub.list_attachments_for_instance_epoch",
        )
        return [_attachment_from_row(r) for r in rows]

    def bind_attachments_to_instance_epoch(
        self, attachment_ids: Sequence[str], instance_id: str, epoch: int,
    ) -> None:
        clean_ids = [str(aid).strip() for aid in attachment_ids if str(aid).strip()]
        if not clean_ids:
            return

        def _op(conn: sqlite3.Connection) -> None:
            for aid in clean_ids:
                conn.execute(
                    "UPDATE lasp_attachments SET instance_id = ?, epoch = ? "
                    "WHERE attachment_id = ? AND instance_id IS NULL",
                    (instance_id, epoch, aid),
                )

        self._write_state(_op, operation="lasp_hub.bind_attachments")

    def delete_orphaned_attachments(self, attachment_ids: Sequence[str]) -> list[str]:
        clean_ids = list(dict.fromkeys(str(aid).strip() for aid in attachment_ids if str(aid).strip()))
        if not clean_ids:
            return []

        def _op(conn: sqlite3.Connection) -> list[str]:
            still_referenced: set[str] = set()
            for (atts_json,) in conn.execute("SELECT attachments_json FROM lasp_pending_dispatches"):
                try:
                    items = json.loads(atts_json or "[]")
                except ValueError:
                    continue
                for item in items:
                    if isinstance(item, dict) and item.get("attachment_id"):
                        still_referenced.add(str(item["attachment_id"]))

            rel_paths: list[str] = []
            for aid in clean_ids:
                if aid in still_referenced:
                    continue
                row = conn.execute(
                    "SELECT rel_path, instance_id FROM lasp_attachments WHERE attachment_id = ?",
                    (aid,),
                ).fetchone()
                if row is None or row[1] is not None:
                    continue
                conn.execute("DELETE FROM lasp_attachments WHERE attachment_id = ?", (aid,))
                rel_paths.append(str(row[0]))
            return rel_paths

        return self._write_state(_op, operation="lasp_hub.delete_orphaned_attachments")

    @staticmethod
    def _dispatch_tx(conn: sqlite3.Connection, dispatch_id: str) -> HubPendingDispatch | None:
        row = conn.execute(f"SELECT {_DISPATCH_COLUMNS} FROM {_PENDING} WHERE dispatch_id=?",
                           (dispatch_id,)).fetchone()
        return _dispatch_from_row(row) if row else None

    @staticmethod
    def _has_space(conn: sqlite3.Connection, delta: int, capacity: int) -> bool:
        # A lowered limit does not truncate existing work or block a zero-net transition.
        return delta <= 0 or conn.execute(_TALLY).fetchone()[0] + delta <= capacity

    def _write_dispatch(self, fn: Callable[[sqlite3.Connection, int], Any], operation: str) -> Any:
        capacity = self._config_accessor().max_pending_dispatches

        def _tx(conn: sqlite3.Connection) -> tuple[Any, DispatchQueueSnapshot]:
            result = fn(conn, capacity)
            rows = conn.execute(_DISPATCH_STATS).fetchall()  # seven short index probes, never a queue scan
            by_state = {s: (n, ts) for s, n, _rev, ts in rows}
            snapshot = DispatchQueueSnapshot(
                revision=sum(rev for _s, _n, rev, _ts in rows), capacity=capacity,
                states=tuple((s, *by_state[s]) for s in PENDING_STATES),
            )
            return result, snapshot

        result, snapshot = self._write_state(_tx, operation=operation)
        # A worker thread returning an earlier commit must not rewind a newer sample.
        with self._snapshot_lock:
            if snapshot.revision >= self._dispatch_snapshot.revision:
                self._dispatch_snapshot = snapshot
        return result

    def dispatch_queue_snapshot(self) -> DispatchQueueSnapshot:
        with self._snapshot_lock:
            return self._dispatch_snapshot

    def enqueue_dispatch(self, dispatch: HubPendingDispatch) -> HubPendingDispatch:
        def _op(conn: sqlite3.Connection, capacity: int) -> HubPendingDispatch:
            if dispatch.state not in PENDING_STATES:
                raise ValueError(f"Invalid pending dispatch state: {dispatch.state}")
            if not self._has_space(conn, 1, capacity):
                raise DispatchCapacityError(f"待派发队列已满（上限 {capacity}），请在已有事项处理后重试。")
            row = conn.execute(
                "SELECT last_seq_no FROM lasp_dispatch_cursor WHERE id = 1"
            ).fetchone()
            max_existing_row = conn.execute(
                "SELECT COALESCE(MAX(seq_no), 0) FROM lasp_pending_dispatches"
            ).fetchone()
            last_cursor = int(row[0]) if row else 0
            max_existing = int(max_existing_row[0]) if max_existing_row else 0
            next_seq = max(last_cursor, max_existing) + 1
            conn.execute(
                """
                INSERT INTO lasp_dispatch_cursor (id, last_seq_no) VALUES (1, ?)
                ON CONFLICT(id) DO UPDATE SET last_seq_no = excluded.last_seq_no
                """,
                (next_seq,),
            )
            persisted = replace(dispatch, seq_no=next_seq)
            _upsert_dispatch_tx(conn, persisted, insert_only=True)
            return persisted

        return self._write_dispatch(_op, "lasp_hub.enqueue_dispatch")

    def save_dispatch(self, dispatch: HubPendingDispatch, *, expected_state: str | None = None) -> bool:
        def _op(conn: sqlite3.Connection, capacity: int) -> bool:
            row = conn.execute(f"SELECT state FROM {_PENDING} WHERE dispatch_id=?", (dispatch.dispatch_id,)).fetchone()
            if row is None or (expected_state is not None and row[0] != expected_state):
                return False  # a late worker cannot recreate a cancelled dispatch
            if dispatch.state not in PENDING_STATES:
                raise ValueError(f"Invalid pending dispatch state: {dispatch.state}")
            if not self._has_space(conn, int(row[0] not in PENDING_STATES), capacity):
                raise DispatchCapacityError(f"待派发队列已满（上限 {capacity}）。")
            _upsert_dispatch_tx(conn, dispatch)
            return True

        return self._write_dispatch(_op, "lasp_hub.save_dispatch")

    def claim_routing_dispatch(
        self, *, updated_at: str, active_dispatch_id: str | None = None,
    ) -> tuple[HubPendingDispatch | None, bool]:
        def _op(conn: sqlite3.Connection, _capacity: int) -> tuple[HubPendingDispatch | None, bool]:
            if conn.execute(_ROUTE_BLOCKED).fetchone() or conn.execute(_ROUTE_ACTIVE).fetchone():
                return None, False
            resume = conn.execute(_ROUTE_RESUME, (active_dispatch_id, active_dispatch_id)).fetchone()
            if resume:
                conn.execute(f"UPDATE {_PENDING} SET route_claimed=1 WHERE dispatch_id=?", resume)
                return self._dispatch_tx(conn, resume[0]), False  # already public as routing
            if conn.execute(_ROUTE_INFLIGHT).fetchone():
                return None, False
            queued = conn.execute(_ROUTE_QUEUED).fetchone()
            if not queued:
                return None, False
            conn.execute(f"UPDATE {_PENDING} SET state='routing', route_claimed=1, updated_at=?, "
                         "error_code=NULL, error_message=NULL WHERE dispatch_id=?", (updated_at, queued[0]))
            return self._dispatch_tx(conn, queued[0]), True

        return self._write_dispatch(_op, "lasp_hub.claim_routing_dispatch")

    def get_delivery_head(self, target_instance_id: str) -> HubPendingDispatch | None:
        # One read statement: the target head cannot change between the key and row reads.
        rows = self._query_state_rows(
            f"SELECT {_DISPATCH_COLUMNS} FROM {_PENDING} WHERE target_instance_id=? "
            f"AND state IN {_SEND_STATES} ORDER BY {_K} LIMIT 1", (target_instance_id,),
            operation="lasp_hub.get_delivery_head",
        )
        return _dispatch_from_row(rows[0]) if rows else None

    def claim_delivery_dispatch(self, target_instance_id: str, *, updated_at: str) -> HubPendingDispatch | None:
        def _op(conn: sqlite3.Connection, _capacity: int) -> HubPendingDispatch | None:
            head = conn.execute(_TARGET_HEAD, (target_instance_id,)).fetchone()
            if not head or head[1] != 'queued_send':
                return None
            conn.execute(f"UPDATE {_PENDING} SET state='sending', updated_at=?, error_code=NULL, error_message=NULL "
                         "WHERE dispatch_id=?", (updated_at, head[0]))
            return self._dispatch_tx(conn, head[0])

        return self._write_dispatch(_op, "lasp_hub.claim_delivery_dispatch")

    @staticmethod
    def _apply_batch(conn: sqlite3.Connection, parent: HubPendingDispatch,
                     children: tuple[HubPendingDispatch, ...]) -> DispatchBatchResult:
        if (not children or children[0].dispatch_id != parent.dispatch_id
                or any(d.state != 'queued_send' or d.seq_no != parent.seq_no or d.sub_index != i
                       for i, d in enumerate(children))):
            raise ValueError('Inconsistent dispatch split plan')
        for i, d in enumerate(children):
            _upsert_dispatch_tx(conn, d, insert_only=i > 0)
        return DispatchBatchResult(parent, children)

    def replace_dispatch_batch(
        self, primary: HubPendingDispatch, derived: Sequence[HubPendingDispatch],
    ) -> DispatchBatchResult | None:
        children = (primary, *derived)

        def _op(conn: sqlite3.Connection, capacity: int) -> DispatchBatchResult | None:
            parent = self._dispatch_tx(conn, primary.dispatch_id)
            if parent is None or parent.state != 'routing' or parent.seq_no != primary.seq_no:
                return None
            if self._has_space(conn, len(children)-1, capacity):
                return self._apply_batch(conn, parent, children)
            failed = replace(parent, state='routing_failed', updated_at=primary.updated_at,
                             error_code=DISPATCH_CAPACITY_CODE,
                             error_message=f'路由已完成，但队列上限 {capacity} 暂不能容纳全部 {len(children)} 条投递。'
                                           '请释放容量后重试；重试仅提交原有计划，不会重跑路由。')
            _upsert_dispatch_tx(conn, failed)
            conn.execute(f"UPDATE {_PENDING} SET split_plan_json=? WHERE dispatch_id=?",
                         (json.dumps([c.to_dict() for c in children], ensure_ascii=False), parent.dispatch_id))
            return DispatchBatchResult(failed, ())

        return self._write_dispatch(_op, "lasp_hub.replace_dispatch_batch")

    def retry_prepared_dispatch(self, dispatch_id: str, *, updated_at: str) -> DispatchBatchResult | None:
        def _op(conn: sqlite3.Connection, capacity: int) -> DispatchBatchResult | None:
            row = conn.execute(f"SELECT split_plan_json FROM {_PENDING} WHERE dispatch_id=? "
                               "AND state='routing_failed' AND error_code=? AND split_plan_json IS NOT NULL",
                               (dispatch_id, DISPATCH_CAPACITY_CODE)).fetchone()
            if not row:
                return None
            plan = json.loads(row[0])
            if not self._has_space(conn, len(plan)-1, capacity):
                raise DispatchCapacityError(f'队列暂不能容纳全部 {len(plan)} 条投递（上限 {capacity}），原计划已保留。')
            parent = self._dispatch_tx(conn, dispatch_id)
            assert parent is not None
            children = tuple(replace(HubPendingDispatch.from_dict(d), updated_at=updated_at) for d in plan)
            return self._apply_batch(conn, parent, children)

        return self._write_dispatch(_op, "lasp_hub.retry_prepared_dispatch")

    def list_pending_dispatches(self) -> list[HubPendingDispatch]:
        rows = self._query_state_rows(
            f"SELECT {_DISPATCH_COLUMNS} FROM lasp_pending_dispatches "
            "ORDER BY seq_no ASC, sub_index ASC, dispatch_id ASC",
            operation="lasp_hub.list_pending_dispatches",
        )
        return [_dispatch_from_row(r) for r in rows]

    def get_dispatch(self, dispatch_id: str) -> HubPendingDispatch | None:
        rows = self._query_state_rows(
            f"SELECT {_DISPATCH_COLUMNS} FROM lasp_pending_dispatches WHERE dispatch_id = ?",
            (dispatch_id,),
            operation="lasp_hub.get_dispatch",
        )
        return _dispatch_from_row(rows[0]) if rows else None

    def delete_dispatch(self, dispatch_id: str, *, expected_state: str | None = None) -> HubPendingDispatch | None:
        def _op(conn: sqlite3.Connection, _capacity: int) -> HubPendingDispatch | None:
            row = conn.execute(
                f"SELECT {_DISPATCH_COLUMNS} FROM lasp_pending_dispatches WHERE dispatch_id = ?",
                (dispatch_id,),
            ).fetchone()
            if row is None or (expected_state is not None and row[4] != expected_state):
                return None
            conn.execute(
                "DELETE FROM lasp_pending_dispatches WHERE dispatch_id = ?",
                (dispatch_id,),
            )
            return _dispatch_from_row(row)

        return self._write_dispatch(_op, "lasp_hub.delete_dispatch")

    def delete_bound_dispatches_for_instance(self, instance_id: str) -> list[HubPendingDispatch]:
        """Delete queued_send/send_failed dispatches bound to instance_id via partial target index."""
        clean_id = (instance_id or "").strip()
        if not clean_id:
            return []

        def _op(conn: sqlite3.Connection, _capacity: int) -> list[HubPendingDispatch]:
            rows = conn.execute(
                f"SELECT {_DISPATCH_COLUMNS} FROM {_PENDING} "
                f"WHERE target_instance_id = ? AND state IN {_SEND_STATES} "
                f"ORDER BY {_K}",
                (clean_id,),
            ).fetchall()
            deleted: list[HubPendingDispatch] = []
            for row in rows:
                state = str(row[4] or "")
                if state not in ("queued_send", "send_failed"):
                    continue
                cur = conn.execute(
                    f"DELETE FROM {_PENDING} WHERE dispatch_id = ? AND state = ?",
                    (str(row[0]), state),
                )
                if cur.rowcount > 0:
                    deleted.append(_dispatch_from_row(row))
            return deleted

        return self._write_dispatch(_op, "lasp_hub.delete_bound_dispatches")

    def recover_pending_dispatches_on_startup(self, updated_at: str) -> list[HubPendingDispatch]:
        def _op(conn: sqlite3.Connection, _capacity: int) -> list[HubPendingDispatch]:
            conn.execute(f"UPDATE {_PENDING} SET route_claimed=0 WHERE route_claimed=1")
            conn.execute(
                "UPDATE lasp_pending_dispatches "
                "SET state = 'queued', error_code = NULL, error_message = NULL, updated_at = ? "
                "WHERE state = 'routing' AND clarification_response_json IS NULL",
                (updated_at,),
            )
            conn.execute(
                "UPDATE lasp_pending_dispatches "
                "SET state = 'send_failed', error_code = 'DELIVERY_UNCERTAIN', "
                "error_message = ?, updated_at = ? "
                "WHERE state = 'sending'",
                (
                    "服务重启中断了正在发送中的投递，无法确认目标是否已收包；若目标未收到，请点击重试（复用同一幂等 ID）。",
                    updated_at,
                ),
            )
            rows = conn.execute(
                f"SELECT {_DISPATCH_COLUMNS} FROM lasp_pending_dispatches "
                "ORDER BY seq_no ASC, sub_index ASC, dispatch_id ASC"
            ).fetchall()
            return [_dispatch_from_row(r) for r in rows]

        return self._write_dispatch(_op, "lasp_hub.recover_pending_dispatches")

    # ── Rolling HOT Sharded Group Messages (Zero DELETE, R-17) ──

    def _inc_shard_metric(self, attr: str, delta: int = 1) -> None:
        with self._snapshot_lock:
            setattr(self, attr, getattr(self, attr) + delta)

    def shard_perf_snapshot(self) -> dict[str, int]:
        """O(1) pure-memory snapshot for Hub PerfProbe (never calls glob/stat/SQL)."""
        with self._lock:
            shard_count = len(self._cached_shards) if self._cached_shards is not None else 0
            sealed_active = len(self._sealed_readers)
        with self._snapshot_lock:
            return {
                "shard_count": shard_count,
                "sealed_readers_active": sealed_active,
                "shard_rolls_total": self._shard_rolls_total,
                "shard_pruned_total": self._shard_pruned_total,
                "shard_prune_skipped_lease_total": self._shard_prune_skipped_lease_total,
                "shard_prune_skipped_release_total": self._shard_prune_skipped_release_total,
                "shard_dedupe_hits_total": self._shard_dedupe_hits_total,
                "shard_dedupe_misses_total": self._shard_dedupe_misses_total,
            }

    def _can_use_engine_reads(self) -> bool:
        return (
            self._sqlite_engine is not None
            and not self._sqlite_engine.is_closed
            and self._sqlite_engine.has_running_loop
        )

    def _ensure_active_handle_locked(self, path: Path) -> DatabaseHandle:
        assert self._sqlite_engine is not None
        resolved = path.resolve()
        if self._active_handle is not None and self._active_handle.profile.resolved_path == resolved:
            return self._active_handle
        stale_sealed = self._sealed_readers.pop(resolved, None)
        if stale_sealed is not None:
            stale_sealed.close_sync()
        self._active_handle = self._sqlite_engine.register_database(
            DatabaseProfile(
                db_id=f"{self._db_id}:{resolved.stem}:{uuid.uuid4().hex[:8]}",
                path=resolved,
                tier=DatabaseTier.HOT,
                foreign_keys=False,
                schema_initializer=_init_message_schema,
            )
        )
        return self._active_handle

    def _seal_shard_file_if_needed(self, path: Path) -> None:
        """Truncate/delete any leftover WAL/SHM/journal sidecars on a retired shard before SealedReader registration."""
        resolved = path.resolve()
        sidecars = [Path(f"{resolved}{suffix}") for suffix in ("-wal", "-shm", "-journal")]
        if not any(sc.exists() for sc in sidecars) or not resolved.is_file():
            return
        with get_sqlite_maintenance_coordinator().maintenance_lease(resolved, timeout_seconds=5.0) as acquired:
            if not acquired or not resolved.is_file():
                return
            try:
                conn = sqlite3.connect(str(resolved), timeout=5.0, isolation_level=None)
                try:
                    conn.execute("PRAGMA busy_timeout=2000")
                    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                    conn.execute("PRAGMA journal_mode=DELETE")
                finally:
                    conn.close()
            except sqlite3.Error:
                logger.warning("Failed to seal LASP message shard cleanly: %s", resolved, exc_info=True)

    def _get_or_register_sealed_reader(self, path: Path) -> SealedReaderHandle | None:
        if self._sqlite_engine is None:
            return None
        resolved = path.resolve()
        with self._lock:
            if self._closed or resolved in self._retiring_shards:
                return None
            existing = self._sealed_readers.get(resolved)
            if existing is not None:
                return existing

        self._seal_shard_file_if_needed(resolved)
        db_id = f"{self._db_id}:sealed:{resolved.stem}:{uuid.uuid4().hex[:8]}"
        try:
            handle = self._sqlite_engine.register_sealed_reader_sync(db_id, resolved)
        except (FileNotFoundError, SqliteSealedFileError):
            logger.debug("Skipped registering sealed reader for LASP shard %s", resolved, exc_info=True)
            return None

        with self._lock:
            if self._closed or resolved in self._retiring_shards:
                pass
            elif resolved in self._sealed_readers:
                existing = self._sealed_readers[resolved]
                handle_to_close = handle
                handle = existing
                # Release duplicate outside lock below
                dup = handle_to_close
                return_existing = True
            else:
                self._sealed_readers[resolved] = handle
                return handle
            dup = handle
            return_existing = False

        try:
            dup.close_sync()
        except Exception:
            logger.debug("Failed closing superseded sealed reader handle", exc_info=True)
        return existing if return_existing else None

    def _query_shard_rows(
        self,
        path: Path,
        sql: str,
        params: tuple[Any, ...] = (),
        *,
        operation: str,
        lane: ReadLane = ReadLane.FAST,
    ) -> list[tuple[Any, ...]] | None:
        with observe_stage(ResourceStage.LASP_HUB_SHARD_READ):
            resolved = path.resolve()
            if not resolved.is_file() or resolved.is_symlink():
                return None
            if self._can_use_engine_reads():
                assert self._sqlite_engine is not None
                with self._lock:
                    if self._closed or resolved in self._retiring_shards:
                        return None
                    if self._active_shard_path is not None:
                        is_active = resolved == self._active_shard_path.resolve()
                    else:
                        shards = self._get_shards_cached_locked()
                        is_active = bool(shards and resolved == shards[-1].resolve())
                    active_handle: DatabaseHandle | None = None
                    min_epoch: int | None = None
                    if is_active:
                        if self._active_shard_path is None:
                            self._active_shard_path = resolved
                        active_handle = self._ensure_active_handle_locked(resolved)
                        min_epoch = self._active_write_epoch or None

                ctx = CallContext(caller_id="lasp_hub", operation_name=operation)
                if active_handle is not None:
                    try:
                        res = self._sqlite_engine.run_on_loop_sync(
                            lambda: active_handle.query_all(
                                sql, params, lane=lane, min_write_epoch=min_epoch, ctx=ctx,
                            )
                        )
                        return list(res.rows)
                    except sqlite3.OperationalError as exc:
                        if "no such table" in str(exc).lower():
                            return None
                        raise
                    except DatabaseNotRegisteredError:
                        return None

                sealed_handle = self._get_or_register_sealed_reader(resolved)
                if sealed_handle is None:
                    return None
                try:
                    res = self._sqlite_engine.run_on_loop_sync(
                        lambda: sealed_handle.query_all(sql, params, lane=lane, ctx=ctx)
                    )
                    return list(res.rows)
                except (DatabaseNotRegisteredError, SqliteSealedFileError, FileNotFoundError):
                    with self._lock:
                        if self._sealed_readers.get(resolved) is sealed_handle:
                            self._sealed_readers.pop(resolved, None)
                    return None
                except sqlite3.OperationalError as exc:
                    if "no such table" in str(exc).lower():
                        return None
                    raise

            return self._read_shard(resolved, lambda conn: conn.execute(sql, params).fetchall())

    def _ensure_shard_index_reconciled(self) -> None:
        if self._shard_index_reconciled:
            return
        with self._reconcile_lock:
            if self._shard_index_reconciled:
                return
            shards = self._list_shards()
            disk_names = {p.name for p in shards}
            try:
                meta_rows = self._query_state_rows(
                    "SELECT shard_name, sealed, last_order_ns FROM lasp_shard_index_meta",
                    operation="lasp_hub.load_shard_index_meta",
                )
            except sqlite3.OperationalError as exc:
                if "no such table" in str(exc).lower():
                    meta_rows = []
                else:
                    raise
            meta_by_name = {
                str(r[0]): (int(r[1]), int(r[2]))
                for r in meta_rows
            }
            stale_names = [name for name in meta_by_name if name not in disk_names]
            to_reconcile: list[tuple[Path, int]] = []
            for idx, shard in enumerate(shards):
                expected_sealed = 1 if idx < len(shards) - 1 else 0
                existing_meta = meta_by_name.get(shard.name)
                if existing_meta is None or existing_meta[0] == 0 or (expected_sealed == 1 and existing_meta[0] != 1):
                    to_reconcile.append((shard, expected_sealed))

            reconciled_data: list[
                tuple[str, int, int, int, list[tuple[str, str]], list[tuple[str, str, int, int]]]
            ] = []
            max_order_ns = max((v[1] for v in meta_by_name.values()), default=0)
            for shard, sealed_flag in to_reconcile:
                rows = (
                    self._query_shard_rows(
                        shard,
                        "SELECT entry_id, instance_id, epoch, order_ns FROM lasp_group_messages",
                        operation="lasp_hub.reconcile_shard",
                        lane=ReadLane.HEAVY,
                    )
                    or []
                )
                entries: list[tuple[str, str]] = []
                counts: dict[tuple[str, int], int] = {}
                shard_max_order = 0
                for entry_id, inst_id, ep, order_ns in rows:
                    entries.append((str(entry_id), shard.name))
                    if order_ns is not None:
                        shard_max_order = max(shard_max_order, int(order_ns))
                    if inst_id is not None and ep is not None:
                        key = (str(inst_id), int(ep))
                        counts[key] = counts.get(key, 0) + 1
                max_order_ns = max(max_order_ns, shard_max_order)
                count_rows = [
                    (shard.name, inst_id, ep, cnt)
                    for (inst_id, ep), cnt in counts.items()
                ]
                reconciled_data.append(
                    (shard.name, sealed_flag, shard_max_order, len(rows), entries, count_rows)
                )

            if stale_names or reconciled_data:
                now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

                def _apply(conn: sqlite3.Connection) -> None:
                    for stale in stale_names:
                        conn.execute("DELETE FROM lasp_message_entry_index WHERE shard_name = ?", (stale,))
                        conn.execute("DELETE FROM lasp_shard_message_counts WHERE shard_name = ?", (stale,))
                        conn.execute("DELETE FROM lasp_shard_index_meta WHERE shard_name = ?", (stale,))
                    for sname, sflag, s_order, s_rows, entries, count_rows in reconciled_data:
                        conn.execute("DELETE FROM lasp_message_entry_index WHERE shard_name = ?", (sname,))
                        conn.execute("DELETE FROM lasp_shard_message_counts WHERE shard_name = ?", (sname,))
                        if entries:
                            conn.executemany(
                                "INSERT OR IGNORE INTO lasp_message_entry_index (entry_id, shard_name) VALUES (?, ?)",
                                entries,
                            )
                        if count_rows:
                            conn.executemany(
                                "INSERT INTO lasp_shard_message_counts (shard_name, instance_id, epoch, msg_count) "
                                "VALUES (?, ?, ?, ?)",
                                count_rows,
                            )
                        conn.execute(
                            """
                            INSERT INTO lasp_shard_index_meta (shard_name, sealed, last_order_ns, row_count, updated_at)
                            VALUES (?, ?, ?, ?, ?)
                            ON CONFLICT(shard_name) DO UPDATE SET
                                sealed = excluded.sealed,
                                last_order_ns = excluded.last_order_ns,
                                row_count = excluded.row_count,
                                updated_at = excluded.updated_at
                            """,
                            (sname, sflag, s_order, s_rows, now),
                        )

                self._write_state(_apply, operation="lasp_hub.reconcile_shard_index")

            with self._lock:
                self._last_order_ns = max(self._last_order_ns, max_order_ns)
                self._shard_index_reconciled = True

    def _retire_active_shard_locked(self) -> None:
        if self._active_handle is not None and self._sqlite_engine is not None:
            if not self._sqlite_engine.unregister_database_sync(self._active_handle.db_id):
                raise RuntimeError("LASP Hub active message shard handle could not be released.")
            self._active_handle = None
        if self._active_conn is not None:
            self._active_conn.close()
            self._active_conn = None
        self._active_shard_path = None
        self._active_write_epoch = 0

    def _write_target_locked(self) -> tuple[Path, Path | None]:
        config = self._config_accessor()
        path = self._active_shard_path
        if path is None:
            existing = self._get_shards_cached_locked()
            path = existing[-1] if existing else self._successor_shard(None)
        retired: Path | None = None
        if path.exists():
            size = measure_sqlite_store(path).total_size_bytes
            if size >= config.shard_max_bytes:
                retired = path
                self._retire_active_shard_locked()
                path = self._successor_shard(path)
                self._inc_shard_metric("_shard_rolls_total", 1)
        self._active_shard_path = path
        self._register_shard_in_cache_locked(path)
        return path, retired

    def _next_order_ns_locked(self) -> int:
        now_ns = time.time_ns()
        self._last_order_ns = max(now_ns, self._last_order_ns + 1)
        return self._last_order_ns

    def append_group_message_with_order(self, entry: HubGroupMessage) -> tuple[bool, int | None]:
        self._ensure_shard_index_reconciled()
        with observe_stage(ResourceStage.LASP_HUB_SHARD_DEDUPE):
            dup_rows = self._query_state_rows(
                "SELECT 1 FROM lasp_message_entry_index WHERE entry_id = ? LIMIT 1",
                (entry.entry_id,),
                operation="lasp_hub.shard_dedupe",
            )
        if dup_rows:
            self._inc_shard_metric("_shard_dedupe_hits_total", 1)
            return False, None
        self._inc_shard_metric("_shard_dedupe_misses_total", 1)

        inserted = False
        order_ns: int | None = None
        path: Path
        retired: Path | None = None

        with self._lock:
            if self._closed:
                raise RuntimeError("LASP Hub store repository is closed.")
            path, retired = self._write_target_locked()
            order_ns = self._next_order_ns_locked()
            stored_entry = replace(entry, order_ns=order_ns)
            payload_json = json.dumps(stored_entry.to_dict(), ensure_ascii=False)
            params = (
                entry.entry_id,
                entry.instance_id,
                entry.epoch,
                entry.seq,
                order_ns,
                entry.created_at,
                entry.interaction_id,
                1 if entry.interaction_resolved else 0,
                payload_json,
            )

            def _write(conn: sqlite3.Connection) -> bool:
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO lasp_group_messages (
                        entry_id, instance_id, epoch, seq, order_ns, created_at,
                        interaction_id, interaction_resolved, payload_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    params,
                )
                return cur.rowcount > 0

            with observe_stage(ResourceStage.LASP_HUB_SHARD_WRITE):
                if self._sqlite_engine is not None:
                    handle = self._ensure_active_handle_locked(path)
                    inserted, receipt = handle.write_transaction_sync(
                        _write,
                        ctx=CallContext(
                            caller_id="lasp_hub",
                            operation_name="lasp_hub.append_group_message",
                        ),
                    )
                    self._active_write_epoch = receipt.write_epoch
                else:
                    with sqlite_operation_lease(path):
                        if self._active_conn is None:
                            conn = sqlite3.connect(str(path), timeout=30.0, check_same_thread=False)
                            configure_sqlite_connection(conn)
                            _init_message_schema(conn)
                            conn.commit()
                            self._active_conn = conn
                        inserted = _write(self._active_conn)
                        self._active_conn.commit()

        if inserted or retired is not None:
            now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

            def _update_index(conn: sqlite3.Connection) -> None:
                if retired is not None:
                    conn.execute(
                        "UPDATE lasp_shard_index_meta SET sealed = 1, updated_at = ? WHERE shard_name = ?",
                        (now, retired.name),
                    )
                if inserted:
                    conn.execute(
                        "INSERT OR IGNORE INTO lasp_message_entry_index (entry_id, shard_name) VALUES (?, ?)",
                        (entry.entry_id, path.name),
                    )
                    if entry.instance_id is not None and entry.epoch is not None:
                        conn.execute(
                            """
                            INSERT INTO lasp_shard_message_counts (shard_name, instance_id, epoch, msg_count)
                            VALUES (?, ?, ?, 1)
                            ON CONFLICT(shard_name, instance_id, epoch) DO UPDATE SET
                                msg_count = lasp_shard_message_counts.msg_count + 1
                            """,
                            (path.name, entry.instance_id, int(entry.epoch)),
                        )
                    conn.execute(
                        """
                        INSERT INTO lasp_shard_index_meta (shard_name, sealed, last_order_ns, row_count, updated_at)
                        VALUES (?, 0, ?, 1, ?)
                        ON CONFLICT(shard_name) DO UPDATE SET
                            sealed = 0,
                            last_order_ns = MAX(lasp_shard_index_meta.last_order_ns, excluded.last_order_ns),
                            row_count = lasp_shard_index_meta.row_count + 1,
                            updated_at = excluded.updated_at
                        """,
                        (path.name, order_ns or 0, now),
                    )

            self._write_state(_update_index, operation="lasp_hub.update_shard_index")

        if retired is not None:
            if self._sqlite_engine is not None:
                self._seal_shard_file_if_needed(retired)
            self.prune_if_needed()

        return bool(inserted), (order_ns if inserted else None)

    def append_group_message(self, entry: HubGroupMessage) -> bool:
        inserted, _ = self.append_group_message_with_order(entry)
        return inserted

    def _read_shard(self, path: Path, fn: Callable[[sqlite3.Connection], Any]) -> Any:
        if not path.is_file() or path.is_symlink():
            return None
        resolved = path.resolve()
        is_active = self._active_shard_path is not None and resolved == self._active_shard_path.resolve()
        if is_active and self._active_handle is not None and not self._sqlite_engine.is_closed:
            try:
                self._active_handle.flush_sync()
            except Exception:
                logger.debug("Flush active LASP shard skipped before read: %s", path, exc_info=True)
        uri = resolved.as_uri() + "?mode=ro"
        if not is_active and not Path(str(resolved) + "-wal").exists():
            uri += "&immutable=1"
        with sqlite_operation_lease(resolved):
            try:
                with closing(sqlite3.connect(uri, uri=True, timeout=5.0)) as conn:
                    try:
                        return fn(conn)
                    except sqlite3.OperationalError as exc:
                        if "no such table" in str(exc).lower():
                            return None
                        raise
            except sqlite3.Error:
                return None

    def _merge_interaction_resolved(
        self,
        entry: HubGroupMessage,
        resolved_map: dict[tuple[str, int], dict[str, dict[str, Any]]],
    ) -> HubGroupMessage:
        if entry.interaction_id and entry.instance_id is not None and entry.epoch is not None:
            resolved_meta = resolved_map.get((entry.instance_id, entry.epoch), {}).get(entry.interaction_id)
            if resolved_meta is not None:
                data = entry.to_dict()
                data["interaction_resolved"] = True
                if not data.get("interaction_resolution") and resolved_meta.get("resolution"):
                    data["interaction_resolution"] = resolved_meta["resolution"]
                if not data.get("interaction_resolved_summary") and resolved_meta.get("resolved_summary"):
                    data["interaction_resolved_summary"] = resolved_meta["resolved_summary"]
                if not data.get("interaction_answers") and resolved_meta.get("answers"):
                    data["interaction_answers"] = resolved_meta["answers"]
                return HubGroupMessage.from_dict(data)
        return entry

    def find_interaction_message(
        self,
        instance_id: str,
        epoch: int,
        interaction_id: str,
    ) -> HubGroupMessage | None:
        if not instance_id or not interaction_id:
            return None
        _, resolved_map = self._active_instance_state_map()
        for shard in reversed(self._list_shards()):
            rows = self._query_shard_rows(
                shard,
                "SELECT order_ns, payload_json FROM lasp_group_messages "
                "WHERE instance_id = ? AND epoch = ? AND interaction_id = ? "
                "ORDER BY order_ns DESC, entry_id DESC LIMIT 1",
                (instance_id, epoch, interaction_id),
                operation="lasp_hub.find_interaction_message",
            )
            if rows and rows[0][1]:
                try:
                    entry = HubGroupMessage.from_dict(json.loads(str(rows[0][1])))
                    if entry.order_ns is None and rows[0][0] is not None:
                        entry = replace(entry, order_ns=int(rows[0][0]))
                except (ValueError, KeyError, TypeError):
                    continue
                return self._merge_interaction_resolved(entry, resolved_map)
        return None

    @staticmethod
    def _build_before_cursor_clause(
        before_order_ns: int | None,
        before_entry_id: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        if before_order_ns is not None and before_entry_id is not None:
            return (
                "AND (order_ns < ? OR (order_ns = ? AND entry_id < ?)) ",
                (before_order_ns, before_order_ns, before_entry_id),
            )
        if before_order_ns is not None:
            return "AND order_ns < ? ", (before_order_ns,)
        return "", ()

    def list_active_group_messages(
        self,
        *,
        instance_id: str | None = None,
        limit: int = 200,
    ) -> list[HubGroupMessage]:
        return self.list_active_group_messages_page(
            instance_id=instance_id,
            limit=limit,
        ).messages

    def list_active_group_messages_page(
        self,
        *,
        instance_id: str | None = None,
        limit: int = 50,
        before_order_ns: int | None = None,
        before_entry_id: str | None = None,
    ) -> HubMessagePageResult:
        """按 (order_ns, entry_id) 倒序游标分页查询活跃受管会话的群聊消息，严格排除已删除实例、旧 epoch 及无归属孤儿记录。"""
        active_epochs, resolved_map = self._active_instance_state_map()
        if instance_id is not None:
            if instance_id not in active_epochs:
                return HubMessagePageResult(messages=[], has_more=False)
        elif not active_epochs:
            return HubMessagePageResult(messages=[], has_more=False)

        page_limit = max(1, min(int(limit), 500))
        fetch_cap = page_limit + 1
        batch_size = max(fetch_cap * 2, 128)
        shards = self._list_shards()
        collected: list[tuple[int, HubGroupMessage]] = []

        for shard in reversed(shards):
            cursor_order_ns = before_order_ns
            cursor_entry_id = before_entry_id
            while len(collected) < fetch_cap:
                cursor_sql, cursor_params = self._build_before_cursor_clause(
                    cursor_order_ns,
                    cursor_entry_id,
                )
                if instance_id is not None:
                    target_ep = active_epochs[instance_id]
                    sql = (
                        "SELECT order_ns, entry_id, instance_id, epoch, payload_json "
                        "FROM lasp_group_messages "
                        "WHERE instance_id = ? AND epoch = ? "
                        f"{cursor_sql}"
                        "ORDER BY order_ns DESC, entry_id DESC LIMIT ?"
                    )
                    params: tuple[Any, ...] = (instance_id, target_ep, *cursor_params, batch_size)
                else:
                    sql = (
                        "SELECT order_ns, entry_id, instance_id, epoch, payload_json "
                        "FROM lasp_group_messages "
                        "WHERE instance_id IS NOT NULL AND epoch IS NOT NULL "
                        f"{cursor_sql}"
                        "ORDER BY order_ns DESC, entry_id DESC LIMIT ?"
                    )
                    params = (*cursor_params, batch_size)

                rows = self._query_shard_rows(
                    shard, sql, params, operation="lasp_hub.list_active_group_messages_page",
                ) or []
                if not rows:
                    break
                cursor_order_ns = int(rows[-1][0])
                cursor_entry_id = str(rows[-1][1])
                for row_order_ns, _, row_inst_id, row_epoch, payload_json in rows:
                    inst_key = str(row_inst_id) if row_inst_id is not None else ""
                    active_ep = active_epochs.get(inst_key)
                    if active_ep is None or row_epoch is None or int(row_epoch) != active_ep:
                        continue
                    try:
                        entry = HubGroupMessage.from_dict(json.loads(str(payload_json)))
                    except (ValueError, KeyError, TypeError):
                        continue
                    if entry.role in ("router", "system") or entry.instance_id is None:
                        continue
                    entry_active_ep = active_epochs.get(entry.instance_id)
                    if entry_active_ep is None or entry.epoch != entry_active_ep:
                        continue
                    order_val = int(row_order_ns)
                    if entry.order_ns is None:
                        entry = replace(entry, order_ns=order_val)
                    collected.append(
                        (order_val, self._merge_interaction_resolved(entry, resolved_map))
                    )
                    if len(collected) >= fetch_cap:
                        break
                if len(rows) < batch_size:
                    break
            if len(collected) >= fetch_cap:
                break

        collected.sort(key=lambda item: (item[0], item[1].entry_id), reverse=True)
        has_more = len(collected) > page_limit
        selected_desc = collected[:page_limit]
        selected_asc = list(reversed(selected_desc))
        next_order_ns = selected_asc[0][0] if (has_more and selected_asc) else None
        next_entry_id = selected_asc[0][1].entry_id if (has_more and selected_asc) else None
        return HubMessagePageResult(
            messages=[entry for _, entry in selected_asc],
            has_more=has_more,
            next_before_order_ns=next_order_ns,
            next_before_entry_id=next_entry_id,
        )

    def list_instance_epoch_messages(
        self,
        instance_id: str,
        epoch: int,
        *,
        limit: int = 50,
        before_seq: int | None = None,
    ) -> list[HubGroupMessage]:
        _, resolved_map = self._active_instance_state_map()
        shards = self._list_shards()
        collected: list[tuple[int, HubGroupMessage]] = []
        for shard in reversed(shards):
            if before_seq is not None:
                sql = (
                    "SELECT order_ns, payload_json FROM lasp_group_messages "
                    "WHERE instance_id = ? AND epoch = ? AND (seq IS NULL OR seq < ?) "
                    "ORDER BY order_ns DESC, entry_id DESC LIMIT ?"
                )
                params: tuple[Any, ...] = (instance_id, epoch, before_seq, limit)
            else:
                sql = (
                    "SELECT order_ns, payload_json FROM lasp_group_messages "
                    "WHERE instance_id = ? AND epoch = ? "
                    "ORDER BY order_ns DESC, entry_id DESC LIMIT ?"
                )
                params = (instance_id, epoch, limit)

            rows = self._query_shard_rows(
                shard, sql, params, operation="lasp_hub.list_instance_epoch_messages",
            ) or []
            for order_ns, payload_json in rows:
                try:
                    entry = HubGroupMessage.from_dict(json.loads(str(payload_json)))
                except (ValueError, KeyError, TypeError):
                    continue
                order_val = int(order_ns)
                if entry.order_ns is None:
                    entry = replace(entry, order_ns=order_val)
                collected.append((order_val, self._merge_interaction_resolved(entry, resolved_map)))
            if len(collected) >= limit:
                break
        collected.sort(key=lambda item: (item[0], item[1].entry_id))
        if len(collected) > limit:
            collected = collected[-limit:]
        return [entry for _, entry in collected]

    def list_instance_epoch_messages_page(
        self,
        instance_id: str,
        epoch: int,
        *,
        limit: int = 20,
        before_order_ns: int | None = None,
        before_entry_id: str | None = None,
    ) -> HubMessagePageResult:
        """基于确定性单调 (order_ns, entry_id) 复合游标的向前分页查询（包含 seq=None 人类消息）。"""
        page_limit = max(1, min(int(limit), 50))
        fetch_cap = page_limit + 1
        _, resolved_map = self._active_instance_state_map()
        shards = self._list_shards()
        collected: list[tuple[int, HubGroupMessage]] = []
        for shard in reversed(shards):
            cursor_sql, cursor_params = self._build_before_cursor_clause(
                before_order_ns,
                before_entry_id,
            )
            sql = (
                "SELECT order_ns, payload_json FROM lasp_group_messages "
                "WHERE instance_id = ? AND epoch = ? "
                f"{cursor_sql}"
                "ORDER BY order_ns DESC, entry_id DESC LIMIT ?"
            )
            params: tuple[Any, ...] = (instance_id, epoch, *cursor_params, fetch_cap)
            rows = self._query_shard_rows(
                shard, sql, params, operation="lasp_hub.list_instance_epoch_messages_page",
            ) or []
            for order_ns, payload_json in rows:
                try:
                    entry = HubGroupMessage.from_dict(json.loads(str(payload_json)))
                except (ValueError, KeyError, TypeError):
                    continue
                order_val = int(order_ns)
                if entry.order_ns is None:
                    entry = replace(entry, order_ns=order_val)
                collected.append((order_val, self._merge_interaction_resolved(entry, resolved_map)))
            if len(collected) >= fetch_cap:
                break

        collected.sort(key=lambda item: (item[0], item[1].entry_id), reverse=True)
        has_more = len(collected) > page_limit
        selected_desc = collected[:page_limit]
        selected_asc = list(reversed(selected_desc))
        next_order_ns = selected_asc[0][0] if (has_more and selected_asc) else None
        next_entry_id = selected_asc[0][1].entry_id if (has_more and selected_asc) else None
        return HubMessagePageResult(
            messages=[entry for _, entry in selected_asc],
            has_more=has_more,
            next_before_order_ns=next_order_ns,
            next_before_entry_id=next_entry_id,
        )

    def list_recent_active_instance_messages(
        self,
        instances: Sequence[ManagedLaspInstance],
        *,
        top_instances: int = 5,
        per_instance_limit: int = 6,
    ) -> list[tuple[ManagedLaspInstance, list[HubGroupMessage]]]:
        """单轮跨分片批量读取最近活跃的 Top-K 非空实例及其近期 M 条消息。"""
        top_k = max(0, int(top_instances))
        msg_k = max(0, int(per_instance_limit))
        if top_k == 0 or msg_k == 0:
            return []
        active = [item for item in instances if not item.deleted]
        if not active:
            return []
        active.sort(
            key=lambda item: (item.updated_at or item.created_at or "", item.instance_id),
            reverse=True,
        )
        candidate_cap = min(len(active), max(top_k * 2, top_k + 4))
        candidates = active[:candidate_cap]
        counts = self.count_active_instance_messages(candidates)
        target_limits = {
            item.instance_id: min(msg_k, counts.get(item.instance_id, 0))
            for item in candidates
        }
        non_empty_candidates = [item for item in candidates if target_limits.get(item.instance_id, 0) > 0]
        if not non_empty_candidates:
            return []
        _, resolved_map = self._active_instance_state_map()
        buckets: dict[str, list[tuple[int, HubGroupMessage]]] = {
            item.instance_id: [] for item in non_empty_candidates
        }

        shards = self._list_shards()
        for shard in reversed(shards):
            pending = [
                item for item in non_empty_candidates
                if len(buckets[item.instance_id]) < target_limits[item.instance_id]
            ]
            if not pending:
                break

            for inst in pending:
                need = target_limits[inst.instance_id] - len(buckets[inst.instance_id])
                if need <= 0:
                    continue
                rows = self._query_shard_rows(
                    shard,
                    "SELECT order_ns, payload_json FROM lasp_group_messages "
                    "WHERE instance_id = ? AND epoch = ? "
                    "ORDER BY order_ns DESC, entry_id DESC LIMIT ?",
                    (inst.instance_id, inst.active_epoch, need),
                    operation="lasp_hub.list_recent_active_instance_messages",
                ) or []
                bucket = buckets[inst.instance_id]
                for order_ns, payload_json in rows:
                    try:
                        entry = HubGroupMessage.from_dict(json.loads(str(payload_json)))
                    except (ValueError, KeyError, TypeError):
                        continue
                    order_val = int(order_ns)
                    if entry.order_ns is None:
                        entry = replace(entry, order_ns=order_val)
                    bucket.append((order_val, self._merge_interaction_resolved(entry, resolved_map)))

        result: list[tuple[ManagedLaspInstance, list[HubGroupMessage]]] = []
        for inst in non_empty_candidates:
            items = buckets.get(inst.instance_id) or []
            if not items:
                continue
            items.sort(key=lambda item: (item[0], item[1].entry_id))
            if len(items) > msg_k:
                items = items[-msg_k:]
            result.append((inst, [entry for _, entry in items]))
            if len(result) >= top_k:
                break
        return result

    def count_active_instance_messages(
        self,
        instances: Sequence[ManagedLaspInstance],
    ) -> dict[str, int]:
        """统计各未删除受管会话在当前活跃 epoch 下的沟通消息总数（直接读取 state 索引聚合，零分片全扫）。"""
        with observe_stage(ResourceStage.LASP_HUB_SHARD_CONTEXT_AGGREGATE):
            active_epochs = {
                inst.instance_id: int(inst.active_epoch)
                for inst in instances
                if not inst.deleted
            }
            counts: dict[str, int] = {iid: 0 for iid in active_epochs}
            if not active_epochs:
                return counts
            self._ensure_shard_index_reconciled()
            rows = self._query_state_rows(
                "SELECT instance_id, epoch, COALESCE(SUM(msg_count), 0) "
                "FROM lasp_shard_message_counts "
                "GROUP BY instance_id, epoch",
                operation="lasp_hub.count_active_instance_messages",
            )
            for inst_id, ep, cnt in rows:
                target_ep = active_epochs.get(str(inst_id))
                if target_ep is not None and int(ep) == target_ep:
                    counts[str(inst_id)] = int(cnt)
            return counts

    def mark_interaction_resolved(
        self,
        instance_id: str,
        epoch: int,
        interaction_id: str,
        *,
        resolution: str | None = None,
        resolved_summary: str | None = None,
        answers: Sequence[dict[str, Any]] = (),
    ) -> dict[str, Any] | None:
        if not interaction_id:
            return None

        clean_resolution = resolution if resolution in VALID_INTERACTION_RESOLUTIONS else None
        clean_summary = resolved_summary.strip() if isinstance(resolved_summary, str) and resolved_summary.strip() else None
        clean_answers = [dict(a) for a in answers if isinstance(a, dict)]

        def _op(conn: sqlite3.Connection) -> dict[str, Any] | None:
            row = conn.execute(
                "SELECT active_epoch, resolved_interactions_json "
                "FROM lasp_instances WHERE instance_id = ?",
                (instance_id,),
            ).fetchone()
            if row is None or int(row[0]) != int(epoch):
                return None
            try:
                raw_items = json.loads(row[1] or "[]")
            except ValueError:
                raw_items = []

            records: list[dict[str, Any]] = []
            by_id: dict[str, dict[str, Any]] = {}
            for item in raw_items if isinstance(raw_items, list) else ():
                if isinstance(item, str) and item.strip():
                    rec: dict[str, Any] = {"interaction_id": item.strip()}
                elif isinstance(item, dict) and str(item.get("interaction_id") or "").strip():
                    rec = dict(item)
                    rec["interaction_id"] = str(rec["interaction_id"]).strip()
                else:
                    continue
                iid = rec["interaction_id"]
                if iid not in by_id:
                    by_id[iid] = rec
                    records.append(rec)

            existing = by_id.get(interaction_id)
            if existing is None:
                merged: dict[str, Any] = {"interaction_id": interaction_id}
                if clean_resolution is not None:
                    merged["resolution"] = clean_resolution
                if clean_summary is not None:
                    merged["resolved_summary"] = clean_summary
                if clean_answers:
                    merged["answers"] = clean_answers
                records.append(merged)
                conn.execute(
                    "UPDATE lasp_instances SET resolved_interactions_json = ? WHERE instance_id = ?",
                    (json.dumps(records, ensure_ascii=False), instance_id),
                )
                return dict(merged)

            changed = False
            if clean_resolution is not None and not existing.get("resolution"):
                existing["resolution"] = clean_resolution
                changed = True
            if clean_summary is not None and not existing.get("resolved_summary"):
                existing["resolved_summary"] = clean_summary
                changed = True
            if clean_answers and not existing.get("answers"):
                existing["answers"] = clean_answers
                changed = True
            if changed:
                conn.execute(
                    "UPDATE lasp_instances SET resolved_interactions_json = ? WHERE instance_id = ?",
                    (json.dumps(records, ensure_ascii=False), instance_id),
                )
            return dict(existing)

        return self._write_state(_op, operation="lasp_hub.mark_interaction_resolved")

    @staticmethod
    def _remove_shard_sidecars(path: Path) -> None:
        for suffix in ("-wal", "-shm", "-journal", ".spread-ai-maintenance.lock"):
            try:
                Path(str(path) + suffix).unlink(missing_ok=True)
            except OSError:
                logger.warning("Failed to remove LASP Hub shard sidecar: %s%s", path, suffix, exc_info=True)

    def prune_if_needed(self) -> int:
        with observe_stage(ResourceStage.LASP_HUB_SHARD_PRUNE):
            self._ensure_shard_index_reconciled()
            config = self._config_accessor()
            active_epochs, _ = self._active_instance_state_map()
            shards = self._list_shards()
            if len(shards) <= 1:
                return 0
            count_rows = self._query_state_rows(
                "SELECT shard_name, instance_id, epoch FROM lasp_shard_message_counts WHERE msg_count > 0",
                operation="lasp_hub.prune_active_shard_map",
            )
            active_shard_names: set[str] = set()
            for sname, inst_id, ep in count_rows:
                target_ep = active_epochs.get(str(inst_id))
                if target_ep is not None and int(ep) == target_ep:
                    active_shard_names.add(str(sname))

            deleted_count = 0
            deleted_shard_names: list[str] = []
            excess = max(0, len(shards) - max(1, config.retention_max_shards))
            for idx, shard in enumerate(shards[:-1]):
                should_delete = idx < excess or (shard.name not in active_shard_names)
                if not should_delete:
                    continue
                resolved = shard.resolve()
                sealed_handle: SealedReaderHandle | None = None
                with self._lock:
                    if self._closed or resolved in self._retiring_shards:
                        continue
                    if (
                        self._active_shard_path is not None
                        and resolved == self._active_shard_path.resolve()
                    ):
                        continue
                    self._retiring_shards.add(resolved)
                    sealed_handle = self._sealed_readers.pop(resolved, None)

                try:
                    if sealed_handle is not None:
                        try:
                            if not sealed_handle.close_sync():
                                self._inc_shard_metric("_shard_prune_skipped_release_total", 1)
                                logger.warning(
                                    "LASP Hub shard prune skipped (sealed reader release returned False): %s",
                                    resolved.name,
                                )
                                continue
                        except Exception:
                            self._inc_shard_metric("_shard_prune_skipped_release_total", 1)
                            logger.warning(
                                "LASP Hub shard prune skipped (failed to release sealed reader): %s",
                                resolved.name,
                                exc_info=True,
                            )
                            continue

                    with get_sqlite_maintenance_coordinator().maintenance_lease(
                        resolved,
                        timeout_seconds=0.25,
                    ) as acquired:
                        if not acquired:
                            self._inc_shard_metric("_shard_prune_skipped_lease_total", 1)
                            logger.warning(
                                "LASP Hub shard prune skipped (maintenance lease busy): %s",
                                resolved.name,
                            )
                            continue
                        if resolved.is_symlink() or not resolved.is_file():
                            continue
                        try:
                            resolved.unlink()
                        except OSError:
                            logger.warning("Could not unlink retired LASP shard: %s", resolved, exc_info=True)
                            continue
                        self._remove_shard_sidecars(resolved)

                    with self._lock:
                        self._remove_shard_from_cache_locked(resolved)
                    deleted_shard_names.append(resolved.name)
                    self._inc_shard_metric("_shard_pruned_total", 1)
                    deleted_count += 1
                finally:
                    with self._lock:
                        self._retiring_shards.discard(resolved)

            if deleted_shard_names:
                def _cleanup_index(conn: sqlite3.Connection) -> None:
                    for sname in deleted_shard_names:
                        conn.execute("DELETE FROM lasp_message_entry_index WHERE shard_name = ?", (sname,))
                        conn.execute("DELETE FROM lasp_shard_message_counts WHERE shard_name = ?", (sname,))
                        conn.execute("DELETE FROM lasp_shard_index_meta WHERE shard_name = ?", (sname,))

                self._write_state(_cleanup_index, operation="lasp_hub.prune_cleanup_index")
            return deleted_count

    def close(self) -> None:
        sealed_to_close: list[SealedReaderHandle] = []
        with self._lock:
            self._closed = True
            sealed_to_close = list(self._sealed_readers.values())
            self._sealed_readers.clear()
            if self._active_handle is not None and self._sqlite_engine is not None:
                try:
                    if not self._sqlite_engine.is_closed:
                        self._sqlite_engine.unregister_database_sync(self._active_handle.db_id)
                except Exception:
                    logger.warning("Failed to unregister active LASP message shard", exc_info=True)
                self._active_handle = None
            if self._active_conn is not None:
                self._active_conn.close()
                self._active_conn = None
            self._state_bridge = None
            if self._state_conn is not None:
                self._state_conn.close()
                self._state_conn = None
            self._active_shard_path = None
        for handle in sealed_to_close:
            try:
                handle.close_sync()
            except Exception:
                logger.warning("Failed to close sealed LASP message shard reader", exc_info=True)
