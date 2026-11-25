"""Single-process durable job ledger; no connection to Task Note storage."""
from __future__ import annotations

import asyncio
import json
import sqlite3
import uuid
from collections.abc import Callable, Sequence
from dataclasses import asdict
from pathlib import Path
from threading import RLock
from typing import Any, TypeVar

from agent_runtime.conversation_message.message.message_codec import message_to_dict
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

from ..models import FocusJob, Patch, Snapshot

_T = TypeVar("_T")

_VALID_JOB_STATUSES = frozenset({'queued', 'running', 'ready', 'applied', 'failed', 'aborted'})

_SCHEMA_STATEMENTS: tuple[str, ...] = (
    '''
    CREATE TABLE IF NOT EXISTS focus_jobs (
        created_order INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL UNIQUE,
        conversation_id TEXT NOT NULL, problem_id TEXT NOT NULL, segment_id TEXT NOT NULL DEFAULT '',
        task_id TEXT NOT NULL, agent_instance_id TEXT NOT NULL, scene_id TEXT,
        status TEXT NOT NULL DEFAULT 'queued', attempt INTEGER NOT NULL DEFAULT 0, error TEXT,
        UNIQUE(conversation_id, problem_id, segment_id)
    )
    ''',
    "CREATE INDEX IF NOT EXISTS idx_focus_jobs_queued ON focus_jobs(created_order) WHERE status = 'queued'",
    '''
    CREATE TABLE IF NOT EXISTS focus_snapshots (
        job_id TEXT PRIMARY KEY REFERENCES focus_jobs(job_id), payload TEXT NOT NULL
    )
    ''',
    '''
    CREATE TABLE IF NOT EXISTS focus_edit_log (
        seq INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL REFERENCES focus_jobs(job_id),
        attempt INTEGER NOT NULL, request_round INTEGER NOT NULL, tool_name TEXT NOT NULL,
        arguments TEXT NOT NULL, result TEXT NOT NULL
    )
    ''',
    '''
    CREATE TABLE IF NOT EXISTS focus_patches (
        patch_id TEXT PRIMARY KEY, job_id TEXT NOT NULL UNIQUE REFERENCES focus_jobs(job_id),
        status TEXT NOT NULL DEFAULT 'ready', payload TEXT NOT NULL, result_hashes TEXT NOT NULL
    )
    ''',
    '''
    CREATE TABLE IF NOT EXISTS focus_t2_edit_log (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        t2_id TEXT NOT NULL,
        conversation_id TEXT NOT NULL,
        request_round INTEGER NOT NULL,
        tool_name TEXT NOT NULL,
        arguments TEXT NOT NULL,
        result TEXT NOT NULL
    )
    ''',
)

SCHEMA = ';\n'.join(stmt.strip() for stmt in _SCHEMA_STATEMENTS) + ';'


def _init_focus_schema(conn: sqlite3.Connection) -> None:
    """Create focus_context tables and run idempotent column migrations inside caller transaction."""
    for stmt in _SCHEMA_STATEMENTS:
        conn.execute(stmt)
    cols = {row[1] for row in conn.execute("PRAGMA table_info(focus_jobs)").fetchall()}
    if 'segment_id' not in cols:
        conn.execute("ALTER TABLE focus_jobs ADD COLUMN segment_id TEXT NOT NULL DEFAULT ''")


def _row_dict(columns: Sequence[str], row: tuple[Any, ...] | sqlite3.Row) -> dict[str, Any]:
    if isinstance(row, sqlite3.Row):
        return dict(row)
    return {col: row[idx] for idx, col in enumerate(columns)}


def _cursor_row_dict(cursor: sqlite3.Cursor, row: tuple[Any, ...] | sqlite3.Row) -> dict[str, Any]:
    if isinstance(row, sqlite3.Row):
        return dict(row)
    columns = [desc[0] for desc in (cursor.description or ())]
    return {col: row[idx] for idx, col in enumerate(columns)}


def _job_from_dict(data: dict[str, Any]) -> FocusJob:
    filtered = {k: v for k, v in data.items() if k in FocusJob.__dataclass_fields__}
    return FocusJob(**filtered)


def _serialize_snapshot_payload(snapshot: Snapshot, model_version: str) -> str:
    payload = {
        'problem': asdict(snapshot.problem),
        'prompt_version': snapshot.prompt_version,
        'model_version': model_version,
        'prefix': [message_to_dict(m) for m in snapshot.prefix],
        'units': [
            {
                'unit_id': u.unit_id,
                'kind': u.kind,
                'problem_id': u.problem_id,
                'segment_id': u.segment_id,
                'blocks': [asdict(b) for b in u.blocks],
                'messages': [message_to_dict(m) for m in u.messages],
            }
            for u in snapshot.units
        ],
        'unit_hashes': snapshot.unit_hashes,
        'anchored_unit_ids': snapshot.anchored_unit_ids,
        'segment_id': snapshot.segment_id,
        'focus_call_id': snapshot.focus_call_id,
        'resolve_call_id': snapshot.resolve_call_id,
        'conclusion': snapshot.conclusion,
        'file_net_diff_section': snapshot.file_net_diff_section,
        'replaced_read_tool_use_ids': list(snapshot.replaced_read_tool_use_ids),
        'replaced_hosted_call_ids': list(snapshot.replaced_hosted_call_ids),
        'replaced_write_tool_use_ids': list(snapshot.replaced_write_tool_use_ids),
        'retained_write_resource_ids': list(snapshot.retained_write_resource_ids),
    }
    return json.dumps(payload, ensure_ascii=False)


def _deserialize_snapshot_payload(raw: str) -> Snapshot:
    from ..models import Block, Problem, Unit
    from agent_runtime.conversation_message.message.message_codec import message_from_dict

    data = json.loads(raw)
    return Snapshot(
        Problem.from_dict(data['problem']),
        tuple(
            Unit(
                u['unit_id'],
                tuple(message_from_dict(m) for m in u['messages']),
                u['problem_id'],
                u['kind'],
                tuple(Block(**b) for b in u['blocks']),
                u.get('segment_id'),
            )
            for u in data['units']
        ),
        tuple(message_from_dict(m) for m in data['prefix']),
        data['unit_hashes'],
        tuple(data['anchored_unit_ids']),
        data['prompt_version'],
        segment_id=data.get('segment_id', ''),
        focus_call_id=data.get('focus_call_id', ''),
        resolve_call_id=data.get('resolve_call_id', ''),
        conclusion=data.get('conclusion'),
        file_net_diff_section=data.get('file_net_diff_section', ''),
        replaced_read_tool_use_ids=tuple(data.get('replaced_read_tool_use_ids', ())),
        replaced_hosted_call_ids=tuple(data.get('replaced_hosted_call_ids', ())),
        replaced_write_tool_use_ids=tuple(data.get('replaced_write_tool_use_ids', ())),
        retained_write_resource_ids=tuple(data.get('retained_write_resource_ids', ())),
    )


def _exec_create_job(
    conn: sqlite3.Connection,
    *,
    job_id: str,
    conversation_id: str,
    problem_id: str,
    segment_id: str,
    task_id: str,
    agent_instance_id: str,
    scene_id: str | None,
) -> FocusJob:
    conn.execute(
        'INSERT OR IGNORE INTO focus_jobs(job_id,conversation_id,problem_id,segment_id,task_id,agent_instance_id,scene_id) VALUES(?,?,?,?,?,?,?)',
        (job_id, conversation_id, problem_id, segment_id, task_id, agent_instance_id, scene_id),
    )
    cur = conn.execute(
        'SELECT * FROM focus_jobs WHERE conversation_id=? AND problem_id=? AND segment_id=?',
        (conversation_id, problem_id, segment_id),
    )
    row = cur.fetchone()
    if row is None:
        # Fallback if legacy unique constraint on (conversation_id, problem_id) matched
        cur = conn.execute(
            'SELECT * FROM focus_jobs WHERE conversation_id=? AND problem_id=?',
            (conversation_id, problem_id),
        )
        row = cur.fetchone()
    assert row is not None
    return _job_from_dict(_cursor_row_dict(cur, row))


def _exec_update_job(conn: sqlite3.Connection, job_id: str, status: str, error: str | None) -> None:
    conn.execute('UPDATE focus_jobs SET status=?, error=? WHERE job_id=?', (status, error, job_id))
    if status in {'failed', 'aborted'}:
        conn.execute('UPDATE focus_patches SET status=? WHERE job_id=?', (status, job_id))


def _exec_save_snapshot(conn: sqlite3.Connection, job_id: str, payload_json: str) -> None:
    conn.execute('INSERT OR IGNORE INTO focus_snapshots(job_id,payload) VALUES(?,?)', (job_id, payload_json))
    conn.execute("UPDATE focus_jobs SET status='running', error=NULL WHERE job_id=?", (job_id,))


def _exec_save_patch(
    conn: sqlite3.Connection,
    patch_id: str,
    job_id: str,
    payload_json: str,
    hashes_json: str,
) -> None:
    conn.execute(
        'INSERT INTO focus_patches(patch_id,job_id,payload,result_hashes) VALUES(?,?,?,?)',
        (patch_id, job_id, payload_json, hashes_json),
    )
    conn.execute("UPDATE focus_jobs SET status='ready' WHERE job_id=?", (job_id,))


def _exec_mark_applied(conn: sqlite3.Connection, patch_job_pairs: tuple[tuple[str, str], ...]) -> None:
    for patch_id, job_id in patch_job_pairs:
        conn.execute("UPDATE focus_patches SET status='applied' WHERE patch_id=?", (patch_id,))
        conn.execute("UPDATE focus_jobs SET status='applied', error=NULL WHERE job_id=?", (job_id,))


def _exec_requeue_running(conn: sqlite3.Connection) -> None:
    conn.execute("UPDATE focus_jobs SET attempt=attempt+1 WHERE status='running'")
    conn.execute(
        "UPDATE focus_jobs SET status=CASE WHEN attempt>2 THEN 'failed' ELSE 'queued' END, "
        "error=CASE WHEN attempt>2 THEN 'Restart retry limit exceeded' ELSE NULL END WHERE status='running'"
    )


def _build_list_jobs_query(conversation_id: str | None) -> tuple[str, tuple[Any, ...]]:
    query = 'SELECT * FROM focus_jobs'
    params: tuple[Any, ...] = ()
    if conversation_id is not None:
        query += ' WHERE conversation_id=?'
        params = (conversation_id,)
    return query + ' ORDER BY created_order', params


def _build_list_t2_edit_log_query(t2_id: str | None, conversation_id: str | None) -> tuple[str, tuple[Any, ...]]:
    query = 'SELECT * FROM focus_t2_edit_log'
    conditions: list[str] = []
    params: list[Any] = []
    if t2_id is not None:
        conditions.append('t2_id=?')
        params.append(t2_id)
    if conversation_id is not None:
        conditions.append('conversation_id=?')
        params.append(conversation_id)
    if conditions:
        query += ' WHERE ' + ' AND '.join(conditions)
    return query + ' ORDER BY seq', tuple(params)


class SqliteFocusContextRepository:
    def __init__(
        self,
        data_dir: str | Path,
        *,
        sqlite_engine: SqliteEngineService | None = None,
        db_id: str = 'focus_context',
    ) -> None:
        directory = Path(data_dir)
        directory.mkdir(parents=True, exist_ok=True)
        self._db_path = (directory / 'focus_context.db').expanduser().resolve()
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
                    unique_id = f'{db_id}:{uuid.uuid4().hex[:8]}'
                    self._db = sqlite_engine.register_database(
                        DatabaseProfile(
                            db_id=unique_id,
                            path=self._db_path,
                            tier=DatabaseTier.HOT,
                            foreign_keys=True,
                            schema_initializer=_init_focus_schema,
                        )
                    )
            else:
                self._db = sqlite_engine.register_database(
                    DatabaseProfile(
                        db_id=db_id,
                        path=self._db_path,
                        tier=DatabaseTier.HOT,
                        foreign_keys=True,
                        schema_initializer=_init_focus_schema,
                    )
                )
        else:
            conn = sqlite3.connect(str(self._db_path), timeout=30, check_same_thread=False)
            conn.row_factory = sqlite3.Row
            configure_sqlite_connection(conn)
            conn.execute('PRAGMA foreign_keys=ON')
            _init_focus_schema(conn)
            conn.commit()
            self._conn = conn
            self._initialized = True

    def _require_sync_conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError('SqliteFocusContextRepository uses sqlite_engine; call async a* methods.')
        return self._conn

    @staticmethod
    def _ctx(operation: str) -> CallContext:
        return CallContext(caller_id='focus_context', operation_name=operation)

    def _record_write_receipt(self, receipt: WriteReceipt) -> None:
        self._initialized = True
        if receipt.write_epoch > self._last_write_epoch:
            self._last_write_epoch = receipt.write_epoch

    async def _ensure_initialized(self) -> None:
        if self._db is not None and not self._initialized:
            await self._db.ensure_initialized()
            self._initialized = True

    async def _run_write_tx(self, operation: str, fn: Callable[[sqlite3.Connection], _T]) -> _T:
        assert self._db is not None
        result, receipt = await self._db.write_transaction(fn, ctx=self._ctx(operation))
        self._record_write_receipt(receipt)
        return result

    async def _run_write_sql(self, operation: str, sql: str, params: tuple[Any, ...]) -> None:
        assert self._db is not None
        receipt = await self._db.execute_write(sql, params, ctx=self._ctx(operation))
        self._record_write_receipt(receipt)

    def _min_epoch(self) -> int | None:
        return self._last_write_epoch or None

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    async def aclose(self) -> None:
        if self._db is not None:
            return
        if self._conn is not None:
            await asyncio.to_thread(self.close)

    # ------------------------------------------------------------------
    # Synchronous API (standalone legacy callers / unit tests)
    # ------------------------------------------------------------------

    def create_job(
        self,
        *,
        conversation_id: str,
        problem_id: str,
        task_id: str,
        agent_instance_id: str,
        scene_id: str | None = None,
        segment_id: str = '',
    ) -> FocusJob:
        conn = self._require_sync_conn()
        job_id = 'focus_job_' + uuid.uuid4().hex
        norm_seg = segment_id or ''
        with self._lock, conn:
            return _exec_create_job(
                conn,
                job_id=job_id,
                conversation_id=conversation_id,
                problem_id=problem_id,
                segment_id=norm_seg,
                task_id=task_id,
                agent_instance_id=agent_instance_id,
                scene_id=scene_id,
            )

    def get_job(self, job_id: str) -> FocusJob:
        conn = self._require_sync_conn()
        with self._lock:
            row = conn.execute('SELECT * FROM focus_jobs WHERE job_id=?', (job_id,)).fetchone()
            if row is None:
                raise KeyError(job_id)
            return _job_from_dict(dict(row))

    def list_jobs(self, conversation_id: str | None = None) -> list[FocusJob]:
        conn = self._require_sync_conn()
        sql, params = _build_list_jobs_query(conversation_id)
        with self._lock:
            return [_job_from_dict(dict(row)) for row in conn.execute(sql, params)]

    def get_runnable_jobs(self) -> list[FocusJob]:
        conn = self._require_sync_conn()
        with self._lock:
            return [
                _job_from_dict(dict(row))
                for row in conn.execute("SELECT * FROM focus_jobs WHERE status='queued' ORDER BY created_order")
            ]

    def update_job(self, job_id: str, status: str, error: str | None = None) -> None:
        if status not in _VALID_JOB_STATUSES:
            raise ValueError('Invalid focus job status')
        conn = self._require_sync_conn()
        with self._lock, conn:
            _exec_update_job(conn, job_id, status, error)

    def save_snapshot(self, job_id: str, snapshot: Snapshot, model_version: str = '') -> None:
        conn = self._require_sync_conn()
        payload_json = _serialize_snapshot_payload(snapshot, model_version)
        with self._lock, conn:
            _exec_save_snapshot(conn, job_id, payload_json)

    def load_snapshot(self, job_id: str) -> Snapshot | None:
        conn = self._require_sync_conn()
        with self._lock:
            row = conn.execute('SELECT payload FROM focus_snapshots WHERE job_id=?', (job_id,)).fetchone()
            if row is None:
                return None
            return _deserialize_snapshot_payload(row[0])

    def append_edit_log(self, job: FocusJob, request_round: int, tool_name: str, arguments: Any, result: Any) -> None:
        conn = self._require_sync_conn()
        args_json = json.dumps(arguments, ensure_ascii=False, default=str)
        res_json = json.dumps(result, ensure_ascii=False, default=str)
        with self._lock, conn:
            conn.execute(
                'INSERT INTO focus_edit_log(job_id,attempt,request_round,tool_name,arguments,result) VALUES(?,?,?,?,?,?)',
                (job.job_id, job.attempt, request_round, tool_name, args_json, res_json),
            )

    def append_t2_edit_log(
        self,
        *,
        t2_id: str,
        conversation_id: str,
        request_round: int,
        tool_name: str,
        tool_arguments: Any,
        result: Any,
    ) -> None:
        """T2 context_compactor 逐轮编辑审计（设计：编辑请求与来源映射留 Trace）。"""
        conn = self._require_sync_conn()
        args_json = json.dumps(tool_arguments, ensure_ascii=False, default=str)
        res_json = json.dumps(result, ensure_ascii=False, default=str)
        with self._lock, conn:
            conn.execute(
                'INSERT INTO focus_t2_edit_log(t2_id,conversation_id,request_round,tool_name,arguments,result) VALUES(?,?,?,?,?,?)',
                (t2_id, conversation_id, request_round, tool_name, args_json, res_json),
            )

    def list_t2_edit_log(self, t2_id: str | None = None, conversation_id: str | None = None) -> list[dict]:
        conn = self._require_sync_conn()
        sql, params = _build_list_t2_edit_log_query(t2_id, conversation_id)
        with self._lock:
            return [dict(row) for row in conn.execute(sql, params)]

    def save_patch(self, patch: Patch) -> None:
        conn = self._require_sync_conn()
        payload_json = json.dumps(patch.to_dict(), ensure_ascii=False)
        hashes_json = json.dumps(patch.result_hashes, ensure_ascii=False)
        with self._lock, conn:
            _exec_save_patch(conn, patch.patch_id, patch.job_id, payload_json, hashes_json)

    def list_ready_patches(self, conversation_id: str) -> list[Patch]:
        conn = self._require_sync_conn()
        with self._lock:
            rows = conn.execute(
                "SELECT p.payload FROM focus_patches p JOIN focus_jobs j ON p.job_id=j.job_id "
                "WHERE j.conversation_id=? AND p.status='ready' ORDER BY j.created_order",
                (conversation_id,),
            )
            return [Patch.from_dict(json.loads(row[0])) for row in rows]

    def mark_applied(self, patches: list[Patch]) -> None:
        if not patches:
            return
        conn = self._require_sync_conn()
        pairs = tuple((patch.patch_id, patch.job_id) for patch in patches)
        with self._lock, conn:
            _exec_mark_applied(conn, pairs)

    def requeue_running_on_startup(self) -> None:
        conn = self._require_sync_conn()
        with self._lock, conn:
            _exec_requeue_running(conn)

    # ------------------------------------------------------------------
    # Asynchronous API (sqlite_engine HOT tier or thread-offloaded fallback)
    # ------------------------------------------------------------------

    async def acreate_job(
        self,
        *,
        conversation_id: str,
        problem_id: str,
        task_id: str,
        agent_instance_id: str,
        scene_id: str | None = None,
        segment_id: str = '',
    ) -> FocusJob:
        if self._db is None:
            return await asyncio.to_thread(
                self.create_job,
                conversation_id=conversation_id,
                problem_id=problem_id,
                task_id=task_id,
                agent_instance_id=agent_instance_id,
                scene_id=scene_id,
                segment_id=segment_id,
            )
        job_id = 'focus_job_' + uuid.uuid4().hex
        norm_seg = segment_id or ''
        return await self._run_write_tx(
            'focus.create_job',
            lambda conn: _exec_create_job(
                conn,
                job_id=job_id,
                conversation_id=conversation_id,
                problem_id=problem_id,
                segment_id=norm_seg,
                task_id=task_id,
                agent_instance_id=agent_instance_id,
                scene_id=scene_id,
            ),
        )

    async def aget_job(self, job_id: str) -> FocusJob:
        if self._db is None:
            return await asyncio.to_thread(self.get_job, job_id)
        await self._ensure_initialized()
        res = await self._db.query_one(
            'SELECT * FROM focus_jobs WHERE job_id=?',
            (job_id,),
            lane=ReadLane.FAST,
            min_write_epoch=self._min_epoch(),
            ctx=self._ctx('focus.get_job'),
        )
        if not res.rows:
            raise KeyError(job_id)
        return _job_from_dict(_row_dict(res.columns, res.rows[0]))

    async def alist_jobs(self, conversation_id: str | None = None) -> list[FocusJob]:
        if self._db is None:
            return await asyncio.to_thread(self.list_jobs, conversation_id)
        await self._ensure_initialized()
        sql, params = _build_list_jobs_query(conversation_id)
        res = await self._db.query_all(
            sql,
            params,
            lane=ReadLane.FAST,
            min_write_epoch=self._min_epoch(),
            ctx=self._ctx('focus.list_jobs'),
        )
        return [_job_from_dict(_row_dict(res.columns, row)) for row in res.rows]

    async def aget_runnable_jobs(self) -> list[FocusJob]:
        if self._db is None:
            return await asyncio.to_thread(self.get_runnable_jobs)
        await self._ensure_initialized()
        res = await self._db.query_all(
            "SELECT * FROM focus_jobs WHERE status='queued' ORDER BY created_order",
            (),
            lane=ReadLane.FAST,
            min_write_epoch=self._min_epoch(),
            ctx=self._ctx('focus.get_runnable_jobs'),
        )
        return [_job_from_dict(_row_dict(res.columns, row)) for row in res.rows]

    async def aupdate_job(self, job_id: str, status: str, error: str | None = None) -> None:
        if status not in _VALID_JOB_STATUSES:
            raise ValueError('Invalid focus job status')
        if self._db is None:
            await asyncio.to_thread(self.update_job, job_id, status, error)
            return
        await self._run_write_tx(
            'focus.update_job',
            lambda conn: _exec_update_job(conn, job_id, status, error),
        )

    async def asave_snapshot(self, job_id: str, snapshot: Snapshot, model_version: str = '') -> None:
        if self._db is None:
            await asyncio.to_thread(self.save_snapshot, job_id, snapshot, model_version)
            return
        payload_json = _serialize_snapshot_payload(snapshot, model_version)
        await self._run_write_tx(
            'focus.save_snapshot',
            lambda conn: _exec_save_snapshot(conn, job_id, payload_json),
        )

    async def aload_snapshot(self, job_id: str) -> Snapshot | None:
        if self._db is None:
            return await asyncio.to_thread(self.load_snapshot, job_id)
        await self._ensure_initialized()
        res = await self._db.query_one(
            'SELECT payload FROM focus_snapshots WHERE job_id=?',
            (job_id,),
            lane=ReadLane.FAST,
            min_write_epoch=self._min_epoch(),
            ctx=self._ctx('focus.load_snapshot'),
        )
        if not res.rows:
            return None
        return _deserialize_snapshot_payload(res.rows[0][0])

    async def aappend_edit_log(
        self,
        job: FocusJob,
        request_round: int,
        tool_name: str,
        arguments: Any,
        result: Any,
    ) -> None:
        if self._db is None:
            await asyncio.to_thread(self.append_edit_log, job, request_round, tool_name, arguments, result)
            return
        args_json = json.dumps(arguments, ensure_ascii=False, default=str)
        res_json = json.dumps(result, ensure_ascii=False, default=str)
        await self._run_write_sql(
            'focus.append_edit_log',
            'INSERT INTO focus_edit_log(job_id,attempt,request_round,tool_name,arguments,result) VALUES(?,?,?,?,?,?)',
            (job.job_id, job.attempt, request_round, tool_name, args_json, res_json),
        )

    async def aappend_t2_edit_log(
        self,
        *,
        t2_id: str,
        conversation_id: str,
        request_round: int,
        tool_name: str,
        tool_arguments: Any,
        result: Any,
    ) -> None:
        if self._db is None:
            await asyncio.to_thread(
                self.append_t2_edit_log,
                t2_id=t2_id,
                conversation_id=conversation_id,
                request_round=request_round,
                tool_name=tool_name,
                tool_arguments=tool_arguments,
                result=result,
            )
            return
        args_json = json.dumps(tool_arguments, ensure_ascii=False, default=str)
        res_json = json.dumps(result, ensure_ascii=False, default=str)
        await self._run_write_sql(
            'focus.append_t2_edit_log',
            'INSERT INTO focus_t2_edit_log(t2_id,conversation_id,request_round,tool_name,arguments,result) VALUES(?,?,?,?,?,?)',
            (t2_id, conversation_id, request_round, tool_name, args_json, res_json),
        )

    async def alist_t2_edit_log(self, t2_id: str | None = None, conversation_id: str | None = None) -> list[dict]:
        if self._db is None:
            return await asyncio.to_thread(self.list_t2_edit_log, t2_id, conversation_id)
        await self._ensure_initialized()
        sql, params = _build_list_t2_edit_log_query(t2_id, conversation_id)
        res = await self._db.query_all(
            sql,
            params,
            lane=ReadLane.FAST,
            min_write_epoch=self._min_epoch(),
            ctx=self._ctx('focus.list_t2_edit_log'),
        )
        return [_row_dict(res.columns, row) for row in res.rows]

    async def asave_patch(self, patch: Patch) -> None:
        if self._db is None:
            await asyncio.to_thread(self.save_patch, patch)
            return
        payload_json = json.dumps(patch.to_dict(), ensure_ascii=False)
        hashes_json = json.dumps(patch.result_hashes, ensure_ascii=False)
        await self._run_write_tx(
            'focus.save_patch',
            lambda conn: _exec_save_patch(conn, patch.patch_id, patch.job_id, payload_json, hashes_json),
        )

    async def alist_ready_patches(self, conversation_id: str) -> list[Patch]:
        if self._db is None:
            return await asyncio.to_thread(self.list_ready_patches, conversation_id)
        await self._ensure_initialized()
        res = await self._db.query_all(
            "SELECT p.payload FROM focus_patches p JOIN focus_jobs j ON p.job_id=j.job_id "
            "WHERE j.conversation_id=? AND p.status='ready' ORDER BY j.created_order",
            (conversation_id,),
            lane=ReadLane.FAST,
            min_write_epoch=self._min_epoch(),
            ctx=self._ctx('focus.list_ready_patches'),
        )
        return [Patch.from_dict(json.loads(row[0])) for row in res.rows]

    async def amark_applied(self, patches: list[Patch]) -> None:
        if not patches:
            return
        if self._db is None:
            await asyncio.to_thread(self.mark_applied, patches)
            return
        pairs = tuple((patch.patch_id, patch.job_id) for patch in patches)
        await self._run_write_tx(
            'focus.mark_applied',
            lambda conn: _exec_mark_applied(conn, pairs),
        )

    async def arequeue_running_on_startup(self) -> None:
        if self._db is None:
            await asyncio.to_thread(self.requeue_running_on_startup)
            return
        await self._run_write_tx('focus.requeue_running_on_startup', _exec_requeue_running)
