"""Single-process durable job ledger; no connection to Task Note storage."""
from __future__ import annotations
import json
import sqlite3
import uuid
from pathlib import Path
from threading import RLock
from dataclasses import asdict
from typing import Any
from ..models import FocusJob, Patch, Snapshot
from agent_runtime.conversation_message.message.message_codec import message_to_dict
from agent_runtime.infrastructure.sqlite_maintenance import configure_sqlite_connection

SCHEMA = '''
CREATE TABLE IF NOT EXISTS focus_jobs (
    created_order INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL UNIQUE,
    conversation_id TEXT NOT NULL, problem_id TEXT NOT NULL, segment_id TEXT NOT NULL DEFAULT '',
    task_id TEXT NOT NULL, agent_instance_id TEXT NOT NULL, scene_id TEXT,
    status TEXT NOT NULL DEFAULT 'queued', attempt INTEGER NOT NULL DEFAULT 0, error TEXT,
    UNIQUE(conversation_id, problem_id, segment_id)
);
CREATE TABLE IF NOT EXISTS focus_snapshots (
    job_id TEXT PRIMARY KEY REFERENCES focus_jobs(job_id), payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS focus_edit_log (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL REFERENCES focus_jobs(job_id),
    attempt INTEGER NOT NULL, request_round INTEGER NOT NULL, tool_name TEXT NOT NULL,
    arguments TEXT NOT NULL, result TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS focus_patches (
    patch_id TEXT PRIMARY KEY, job_id TEXT NOT NULL UNIQUE REFERENCES focus_jobs(job_id),
    status TEXT NOT NULL DEFAULT 'ready', payload TEXT NOT NULL, result_hashes TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS focus_t2_edit_log (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    t2_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    request_round INTEGER NOT NULL,
    tool_name TEXT NOT NULL,
    arguments TEXT NOT NULL,
    result TEXT NOT NULL
);
'''


class SqliteFocusContextRepository:
    def __init__(self, data_dir: str | Path) -> None:
        directory = Path(data_dir)
        directory.mkdir(parents=True, exist_ok=True)
        self._lock = RLock()
        self._conn = sqlite3.connect(str(directory / 'focus_context.db'), timeout=30, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        configure_sqlite_connection(self._conn)
        self._conn.execute('PRAGMA foreign_keys=ON')
        self._conn.executescript(SCHEMA)
        self._ensure_segment_id_column()
        self._conn.commit()

    def _ensure_segment_id_column(self) -> None:
        cols = {row[1] for row in self._conn.execute("PRAGMA table_info(focus_jobs)").fetchall()}
        if 'segment_id' not in cols:
            self._conn.execute("ALTER TABLE focus_jobs ADD COLUMN segment_id TEXT NOT NULL DEFAULT ''")

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _job(self, row: sqlite3.Row) -> FocusJob:
        data = {k: v for k, v in dict(row).items() if k in FocusJob.__dataclass_fields__}
        return FocusJob(**data)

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
        with self._lock, self._conn:
            self._conn.execute(
                'INSERT OR IGNORE INTO focus_jobs(job_id,conversation_id,problem_id,segment_id,task_id,agent_instance_id,scene_id) VALUES(?,?,?,?,?,?,?)',
                ('focus_job_' + uuid.uuid4().hex, conversation_id, problem_id, segment_id or '', task_id, agent_instance_id, scene_id),
            )
            row = self._conn.execute(
                'SELECT * FROM focus_jobs WHERE conversation_id=? AND problem_id=? AND segment_id=?',
                (conversation_id, problem_id, segment_id or ''),
            ).fetchone()
            if row is None:
                # Fallback if legacy unique constraint on (conversation_id, problem_id) matched
                row = self._conn.execute(
                    'SELECT * FROM focus_jobs WHERE conversation_id=? AND problem_id=?',
                    (conversation_id, problem_id),
                ).fetchone()
            return self._job(row)

    def get_job(self, job_id: str) -> FocusJob:
        with self._lock:
            row = self._conn.execute('SELECT * FROM focus_jobs WHERE job_id=?', (job_id,)).fetchone()
            if row is None:
                raise KeyError(job_id)
            return self._job(row)

    def list_jobs(self, conversation_id: str | None = None) -> list[FocusJob]:
        with self._lock:
            query = 'SELECT * FROM focus_jobs'
            params: tuple[Any, ...] = ()
            if conversation_id is not None:
                query += ' WHERE conversation_id=?'
                params = (conversation_id,)
            return [self._job(row) for row in self._conn.execute(query + ' ORDER BY created_order', params)]

    def get_runnable_jobs(self) -> list[FocusJob]:
        with self._lock:
            return [self._job(row) for row in self._conn.execute("SELECT * FROM focus_jobs WHERE status='queued' ORDER BY created_order")]

    def update_job(self, job_id: str, status: str, error: str | None = None) -> None:
        if status not in {'queued', 'running', 'ready', 'applied', 'failed', 'aborted'}:
            raise ValueError('Invalid focus job status')
        with self._lock, self._conn:
            self._conn.execute('UPDATE focus_jobs SET status=?, error=? WHERE job_id=?', (status, error, job_id))
            if status in {'failed', 'aborted'}:
                self._conn.execute('UPDATE focus_patches SET status=? WHERE job_id=?', (status, job_id))

    def save_snapshot(self, job_id: str, snapshot: Snapshot, model_version: str = '') -> None:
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
        with self._lock, self._conn:
            self._conn.execute('INSERT OR IGNORE INTO focus_snapshots(job_id,payload) VALUES(?,?)', (job_id, json.dumps(payload, ensure_ascii=False)))
            self._conn.execute("UPDATE focus_jobs SET status='running', error=NULL WHERE job_id=?", (job_id,))

    def load_snapshot(self, job_id: str) -> Snapshot | None:
        from ..models import Problem, Unit, Block
        from agent_runtime.conversation_message.message.message_codec import message_from_dict
        with self._lock:
            row = self._conn.execute('SELECT payload FROM focus_snapshots WHERE job_id=?', (job_id,)).fetchone()
            if row is None:
                return None
            data = json.loads(row[0])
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

    def append_edit_log(self, job: FocusJob, request_round: int, tool_name: str, arguments: Any, result: Any) -> None:
        with self._lock, self._conn:
            self._conn.execute('INSERT INTO focus_edit_log(job_id,attempt,request_round,tool_name,arguments,result) VALUES(?,?,?,?,?,?)',
                (job.job_id, job.attempt, request_round, tool_name, json.dumps(arguments, ensure_ascii=False, default=str), json.dumps(result, ensure_ascii=False, default=str)))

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
        with self._lock, self._conn:
            self._conn.execute(
                'INSERT INTO focus_t2_edit_log(t2_id,conversation_id,request_round,tool_name,arguments,result) VALUES(?,?,?,?,?,?)',
                (t2_id, conversation_id, request_round, tool_name,
                 json.dumps(tool_arguments, ensure_ascii=False, default=str),
                 json.dumps(result, ensure_ascii=False, default=str)),
            )

    def list_t2_edit_log(self, t2_id: str | None = None, conversation_id: str | None = None) -> list[dict]:
        with self._lock:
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
            query += ' ORDER BY seq'
            return [dict(row) for row in self._conn.execute(query, tuple(params))]

    def save_patch(self, patch: Patch) -> None:
        with self._lock, self._conn:
            self._conn.execute('INSERT INTO focus_patches(patch_id,job_id,payload,result_hashes) VALUES(?,?,?,?)',
                (patch.patch_id, patch.job_id, json.dumps(patch.to_dict(), ensure_ascii=False), json.dumps(patch.result_hashes, ensure_ascii=False)))
            self._conn.execute("UPDATE focus_jobs SET status='ready' WHERE job_id=?", (patch.job_id,))

    def list_ready_patches(self, conversation_id: str) -> list[Patch]:
        with self._lock:
            rows = self._conn.execute("SELECT p.payload FROM focus_patches p JOIN focus_jobs j ON p.job_id=j.job_id WHERE j.conversation_id=? AND p.status='ready' ORDER BY j.created_order", (conversation_id,))
            return [Patch.from_dict(json.loads(row[0])) for row in rows]

    def mark_applied(self, patches: list[Patch]) -> None:
        with self._lock, self._conn:
            for patch in patches:
                self._conn.execute("UPDATE focus_patches SET status='applied' WHERE patch_id=?", (patch.patch_id,))
                self._conn.execute("UPDATE focus_jobs SET status='applied', error=NULL WHERE job_id=?", (patch.job_id,))

    def requeue_running_on_startup(self) -> None:
        with self._lock, self._conn:
            self._conn.execute("UPDATE focus_jobs SET attempt=attempt+1 WHERE status='running'")
            self._conn.execute("UPDATE focus_jobs SET status=CASE WHEN attempt>2 THEN 'failed' ELSE 'queued' END, error=CASE WHEN attempt>2 THEN 'Restart retry limit exceeded' ELSE NULL END WHERE status='running'")
