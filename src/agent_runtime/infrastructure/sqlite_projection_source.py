"""SQLite outbox operations. The caller owns the business writer and transaction."""
from __future__ import annotations

import json
from dataclasses import fields
from sqlite3 import Connection
from threading import Lock

from agent_runtime.infrastructure.projection_fact import ProjectionFact


_order_lock = Lock()
_last_position = 0
SCENE_PAGE = ('SELECT DISTINCT scene_id FROM pending_projections '
              'WHERE scene_id>? ORDER BY scene_id LIMIT ?')


def _allocate_position() -> int:
    global _last_position
    with _order_lock:
        _last_position += 1
        return _last_position


def init_projection_schema(conn: Connection) -> None:
    global _last_position
    conn.execute('''CREATE TABLE IF NOT EXISTS pending_projections (
        position INTEGER PRIMARY KEY, fact_key TEXT NOT NULL UNIQUE,
        scene_id TEXT NOT NULL, body TEXT NOT NULL
    )''')
    conn.execute('CREATE INDEX IF NOT EXISTS idx_pending_projection_scene '
                 'ON pending_projections(scene_id, position)')
    floor = conn.execute('SELECT COALESCE(MAX(position), 0) FROM pending_projections').fetchone()[0]
    with _order_lock:
        _last_position = max(_last_position, floor)


def append_fact(conn: Connection, fact: ProjectionFact) -> None:
    body = json.dumps({f.name: getattr(fact, f.name) for f in fields(fact) if f.name != 'ordinal'},
                      ensure_ascii=False, separators=(',', ':'), allow_nan=False)
    inserted = conn.execute('INSERT INTO pending_projections(position,fact_key,scene_id,body) VALUES(?,?,?,?) '
                            'ON CONFLICT(fact_key) DO NOTHING', (_allocate_position(), fact.key, fact.scene_id, body))
    if not inserted.rowcount:
        row = conn.execute('SELECT body FROM pending_projections WHERE fact_key=?', (fact.key,)).fetchone()
        if not row or json.loads(row[0]) != json.loads(body):
            raise ValueError('Conflicting pending projection')


def head_query(scene_id: str | None) -> tuple[str, tuple]:
    scope = ' WHERE scene_id=?' if scene_id is not None else ''
    return ('SELECT body,position FROM pending_projections' + scope + ' ORDER BY position LIMIT 1',
            (scene_id,) if scene_id is not None else ())


def decode_head(rows) -> ProjectionFact | None:
    if not rows:
        return None
    body, position = rows[0]
    return ProjectionFact(**{**json.loads(body), 'ordinal': position})


def confirm_fact(conn: Connection, fact: ProjectionFact) -> None:
    conn.execute('DELETE FROM pending_projections WHERE scene_id=? AND fact_key=? AND position=?',
                 (fact.scene_id, fact.key, fact.ordinal))
