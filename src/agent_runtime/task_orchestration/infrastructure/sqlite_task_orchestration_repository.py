"""HOT transaction adapter and task-isolated read models for orchestration."""
from __future__ import annotations

from collections.abc import Callable
from contextlib import closing
from dataclasses import asdict, fields
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import sqlite3
from typing import Literal, get_args, get_origin, get_type_hints

from pydantic import TypeAdapter

from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.infrastructure.sqlite_maintenance import configure_sqlite_connection
from agent_runtime.infrastructure.sqlite_repository_binding import LazyDatabaseBinding
from agent_runtime.sqlite_engine import CallContext, DatabaseTier, ReadLane, SqliteEngineService

from .. import models as m
from ..graph_engine import Graph


def dumps(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'))


class EntityTable:
    """Static whitelist for SQL generation. Identifiers never come from requests."""
    def __init__(self, name, model, pk, json_fields='', extra_constraints=()):
        self.name, self.model, self.pk = name, model, pk
        self.attrs = tuple(f.name for f in fields(model))
        self.json = frozenset(json_fields.split())
        self.cols = tuple(a + '_json' if a in self.json else a for a in self.attrs)
        self.select = ','.join(self.cols)
        self.adapter = TypeAdapter(model)
        columns = [] if pk == 'task_id' else ['task_id TEXT NOT NULL REFERENCES task_charters(task_id)']
        types = get_type_hints(model)
        for a, col in zip(self.attrs, self.cols):
            t = types[a]
            affinity = 'INTEGER' if t in (int, bool) else 'TEXT'
            nullable = type(None) in get_args(t)
            decl = f'{col} {affinity}' + ('' if nullable else ' NOT NULL')
            if get_origin(t) is Literal:
                decl += ' CHECK(' + col + ' IN (' + ','.join(repr(v) for v in get_args(t)) + '))'
            columns.append(decl)
        key = pk if pk == 'task_id' else 'task_id,' + pk
        columns += [f'PRIMARY KEY({key})', *extra_constraints]
        self.ddl = f'CREATE TABLE IF NOT EXISTS {name}(' + ','.join(columns) + ')'
        names = self.cols if pk == 'task_id' else ('task_id', *self.cols)
        self.upsert = (f'INSERT INTO {name}(' + ','.join(names) + ') VALUES (' + ','.join('?' for _ in names) + ')'
                       + f' ON CONFLICT({key}) DO UPDATE SET ' + ','.join(f'{c}=excluded.{c}' for c in self.cols if c != pk))

    def load(self, row):
        return self.adapter.validate_python({a: json.loads(v) if a in self.json else v for a, v in zip(self.attrs, row)})

    def save(self, conn, task, entity):
        data = asdict(entity)
        values = [dumps(data[a]) if a in self.json else data[a] for a in self.attrs]
        conn.execute(self.upsert, values if self.pk == 'task_id' else [task, *values])

    def json_object(self):
        return 'json_object(' + ','.join(f"'{a}'," + (f'json(t.{c})' if a in self.json else f't.{c}')
                                          for a, c in zip(self.attrs, self.cols)) + ')'


CHARTER = EntityTable('task_charters', m.TaskCharter, 'task_id', 'in_scope out_of_scope invariants acceptance_criteria guardrails global_invariants')
TABLES = {
    'tracks': EntityTable('task_tracks', m.TaskTrack, 'track_id', 'in_scope out_of_scope invariants acceptance_criteria'),
    'nodes': EntityTable('problem_nodes', m.Node, 'node_id', 'ancestor_path scope_tags owned_paths assumed_claim_ids output_claim_ids output_artifact_ids',
                         ('CHECK(priority BETWEEN 1 AND 100)',)),
    'approaches': EntityTable('problem_approaches', m.Approach, 'approach_id'),
    'edges': EntityTable('dependency_edges', m.Edge, 'edge_id', extra_constraints=('UNIQUE(task_id,from_node_id,to_node_id,relation)',)),
    'claims': EntityTable('knowledge_claims', m.Claim, 'claim_id', 'scope_tags evidence_artifact_ids'),
    'artifacts': EntityTable('knowledge_artifacts', m.Artifact, 'artifact_id'),
    'assignments': EntityTable('problem_assignments', m.Assignment, 'assignment_id', 'watch_scope_tags injected_claim_ids injected_artifact_ids owned_paths'),
    'profiles': EntityTable('worker_instance_profiles', m.WorkerProfile, 'child_agent_instance_id', 'recent_node_ids recent_scope_tags'),
}
DIGEST = TypeAdapter(m.TurnDigest)
NODES = TABLES['nodes']
INDEXES = {
    'task_tracks': ('status',),
    'problem_nodes': ('status,priority DESC', 'parent_node_id', 'depth', 'track_id,status'),
    'problem_approaches': ('node_id,status',),
    'dependency_edges': ('from_node_id,status', 'to_node_id,status'),
    'knowledge_claims': ('status,claim_type',),
    'problem_assignments': ('status', 'child_agent_instance_id', 'node_id'),
    'orchestration_events': ('seq DESC',),
}


_NODE_COLUMNS = {
    'amended_event_seq': 'INTEGER NOT NULL DEFAULT 0',
    'revision': 'INTEGER NOT NULL DEFAULT 1',
    'needs_recheck': 'INTEGER NOT NULL DEFAULT 0',
    'awaiting_verification': 'INTEGER NOT NULL DEFAULT 0',
    'assignee_instance_id': 'TEXT',
    'assignee_definition_id': 'TEXT',
    'track_id': "TEXT NOT NULL DEFAULT 'T1'",
}
_OLD_STATUS = {
    'PENDING': 'TODO', 'READY': 'TODO', 'NEEDS_RECHECK': 'TODO',
    'IN_PROGRESS': 'DOING', 'VERIFYING': 'DOING', 'READY_TO_CLOSE': 'DOING',
    'SOLVED': 'DONE', 'ABANDONED': 'CANCELLED', 'MERGED': 'CANCELLED',
}


_LEGACY_CHECK = re.compile(r'''['"](?:''' + '|'.join(_OLD_STATUS) + r''')['"]''', re.I)
_V2_CHECK = re.compile(r'''['"]TODO['"]''', re.I)


def _rebuild_table(conn, table, expressions):
    # These task-local entity tables reference only task_charters (never each other).
    # Create/copy/drop/rename under the caller's savepoint; indexes follow the copy.
    name = table.name
    tmp = f'{name}_v2_migration'
    conn.execute(table.ddl.replace(f'IF NOT EXISTS {name}(', f'{tmp}(', 1))
    select = ','.join(expressions.get(col, col) for col in table.cols)
    conn.execute(f'INSERT INTO {tmp}(task_id,{table.select}) SELECT task_id,{select} FROM {name}')
    conn.execute(f'DROP TABLE {name}')
    conn.execute(f'ALTER TABLE {tmp} RENAME TO {name}')


def _migrate_v2(conn):
    ddl = dict(conn.execute("SELECT name, sql FROM sqlite_master WHERE name IN "
                            "('problem_nodes','problem_assignments','worker_instance_profiles')"))
    columns = {r[1] for r in conn.execute('PRAGMA table_info(problem_nodes)')}
    missing = _NODE_COLUMNS.keys() - columns
    legacy = bool(_LEGACY_CHECK.search(ddl[NODES.name])) or not _V2_CHECK.search(ddl[NODES.name])
    mapped_status = 'CASE status ' + ' '.join(f"WHEN '{k}' THEN '{v}'" for k, v in _OLD_STATUS.items()) + ' ELSE status END'
    if legacy:
        expr = {
            c: ("'T1'" if c == 'track_id' else 'NULL' if c.startswith('assignee_') else '1' if c == 'revision' else '0')
            for c in missing
        }
        expr['status'] = mapped_status
        for flag, old in (('needs_recheck', 'NEEDS_RECHECK'), ('awaiting_verification', 'VERIFYING')):
            expr[flag] = f"CASE WHEN status='{old}' THEN 1 ELSE {expr.get(flag, flag)} END"
        _rebuild_table(conn, NODES, expr)
    else:
        for name in sorted(missing):
            conn.execute(f'ALTER TABLE problem_nodes ADD COLUMN {name} {_NODE_COLUMNS[name]}')
    # The old Definition Literal also generated a CHECK on assignments and profiles.
    for key in ('assignments', 'profiles'):
        table = TABLES[key]
        if 'problem-worker' in ddl[table.name]:
            _rebuild_table(conn, table, {})
    if not legacy and not missing:
        return
    conn.execute('''WITH live AS (
        SELECT a.*, row_number() OVER (PARTITION BY task_id,node_id ORDER BY started_at DESC,length(assignment_id) DESC,assignment_id DESC) AS rn
        FROM problem_assignments a WHERE status='RUNNING'
    ) UPDATE problem_nodes AS n SET assignee_instance_id=coalesce(n.assignee_instance_id,a.child_agent_instance_id),
        assignee_definition_id=coalesce(n.assignee_definition_id,a.agent_definition_id)
        FROM live a WHERE a.rn=1 AND a.task_id=n.task_id AND a.node_id=n.node_id
        AND (n.assignee_instance_id IS NULL OR n.assignee_definition_id IS NULL)''')
    conn.execute(f'''UPDATE orchestration_search_docs AS d SET status=coalesce((
        SELECT n.status FROM problem_nodes n WHERE n.task_id=d.task_id AND n.node_id=d.entity_id
    ), {mapped_status}) WHERE d.entity_kind='NODE' ''')
    for task, in conn.execute('SELECT task_id FROM orchestration_digests').fetchall():
        graph = _load_graph(conn, task, '', '', 0)
        if graph.charter is not None:
            conn.execute('UPDATE orchestration_digests SET payload=? WHERE task_id=?', (DIGEST.dump_json(graph.digest()).decode(), task))
        else:
            conn.execute('DELETE FROM orchestration_digests WHERE task_id=?', (task,))


def _migrate_v3_charter_and_tracks(conn) -> bool:
    changed = False
    charter_cols = {r[1] for r in conn.execute('PRAGMA table_info(task_charters)')}
    if 'global_invariants_json' not in charter_cols:
        conn.execute("ALTER TABLE task_charters ADD COLUMN global_invariants_json TEXT NOT NULL DEFAULT '[]'")
        changed = True
    missing_tracks = conn.execute(
        '''SELECT c.task_id,c.title,c.objective,c.in_scope_json,c.out_of_scope_json,
                  c.invariants_json,c.acceptance_criteria_json,c.version,c.created_at,c.updated_at
           FROM task_charters c
           WHERE NOT EXISTS (SELECT 1 FROM task_tracks t WHERE t.task_id=c.task_id)'''
    ).fetchall()
    for row in missing_tracks:
        tid = row[0]
        conn.execute(
            '''INSERT INTO task_tracks(task_id,track_id,title,objective,in_scope_json,out_of_scope_json,
                                       invariants_json,acceptance_criteria_json,status,status_reason,version,created_at,updated_at)
               VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)''',
            (tid, 'T1', row[1], row[2], row[3], row[4], row[5], row[6], 'ACTIVE', '', row[7], row[8], row[9]),
        )
        conn.execute(
            "INSERT INTO orchestration_id_counters(task_id,entity_prefix,next_val) VALUES(?,'T',2) ON CONFLICT(task_id,entity_prefix) DO NOTHING",
            (tid,),
        )
        changed = True
    return changed


def _init_task_orchestration_schema(conn: sqlite3.Connection):
    # Works both inside the shared engine schema transaction and on a standalone
    # sqlite3 connection (legacy sqlite3 transaction control does not wrap DDL).
    conn.execute('SAVEPOINT orchestration_schema')
    try:
        _ensure_schema(conn)
    except BaseException:
        conn.execute('ROLLBACK TO orchestration_schema')
        conn.execute('RELEASE orchestration_schema')
        raise
    conn.execute('RELEASE orchestration_schema')


def _ensure_schema(conn):
    for table in (CHARTER, *TABLES.values()):
        conn.execute(table.ddl)
    conn.execute('CREATE TABLE IF NOT EXISTS orchestration_id_counters(task_id TEXT,entity_prefix TEXT,next_val INTEGER NOT NULL,PRIMARY KEY(task_id,entity_prefix))')
    conn.execute('CREATE TABLE IF NOT EXISTS orchestration_events(seq INTEGER PRIMARY KEY AUTOINCREMENT,task_id TEXT NOT NULL,timestamp TEXT NOT NULL,actor TEXT NOT NULL,event_type TEXT NOT NULL,entity_id TEXT NOT NULL,delta_json TEXT NOT NULL,rationale TEXT NOT NULL)')
    conn.execute('CREATE TABLE IF NOT EXISTS orchestration_digests(task_id TEXT PRIMARY KEY,payload TEXT NOT NULL)')
    conn.execute('CREATE TABLE IF NOT EXISTS orchestration_search_docs(task_id TEXT NOT NULL,entity_kind TEXT,entity_id TEXT,scope_tags TEXT,body_text TEXT,status TEXT,summary TEXT,UNIQUE(task_id,entity_kind,entity_id))')
    if 'status_event_seq' not in {r[1] for r in conn.execute('PRAGMA table_info(knowledge_claims)')}:
        conn.execute('ALTER TABLE knowledge_claims ADD COLUMN status_event_seq INTEGER NOT NULL DEFAULT 0')
        conn.execute('''UPDATE knowledge_claims SET status_event_seq=coalesce((
            SELECT max(e.seq) FROM orchestration_events e WHERE e.task_id=knowledge_claims.task_id
            AND e.entity_id=knowledge_claims.claim_id AND e.event_type='CLAIM_'||knowledge_claims.status),verified_seq)''')
    v3_changed = _migrate_v3_charter_and_tracks(conn)
    _migrate_v2(conn)
    if v3_changed:
        for task, in conn.execute('SELECT task_id FROM orchestration_digests').fetchall():
            graph = _load_graph(conn, task, '', '', 0)
            if graph.charter is not None:
                conn.execute('UPDATE orchestration_digests SET payload=? WHERE task_id=?', (DIGEST.dump_json(graph.digest()).decode(), task))
            else:
                conn.execute('DELETE FROM orchestration_digests WHERE task_id=?', (task,))
    for name, indexes in INDEXES.items():
        for i, cols in enumerate(indexes):
            conn.execute(f'CREATE INDEX IF NOT EXISTS ix_{name}_{i} ON {name}(task_id,{cols})')
    try:
        conn.execute("CREATE VIRTUAL TABLE IF NOT EXISTS orchestration_fts USING fts5(task_id UNINDEXED,entity_kind UNINDEXED,entity_id UNINDEXED,scope_tags,body_text,tokenize='unicode61')")
    except sqlite3.OperationalError as exc:
        if 'no such module: fts5' not in str(exc).lower():
            raise


def _save_document(conn, g, entity, fts):
    if isinstance(entity, m.Node):
        kind, key, tags, status = 'NODE', entity.node_id, entity.scope_tags, entity.status
        summary = entity.statement
        body = ' '.join((summary, entity.why_it_matters, entity.done_definition))
    elif isinstance(entity, m.Claim):
        kind, key, tags, status = 'CLAIM', entity.claim_id, entity.scope_tags, entity.status
        summary = entity.statement
        body = summary + ' ' + entity.rationale
    elif isinstance(entity, m.Artifact):
        kind, key, status = 'ARTIFACT', entity.artifact_id, ''
        tags = g.node(entity.produced_by_node_id).scope_tags
        summary, body = entity.summary, entity.summary + ' ' + entity.uri
    else:
        return
    args = (g.task_id, kind, key, dumps(tags), body, status, summary)
    conn.execute('INSERT INTO orchestration_search_docs VALUES(?,?,?,?,?,?,?) ON CONFLICT(task_id,entity_kind,entity_id) DO UPDATE SET scope_tags=excluded.scope_tags,body_text=excluded.body_text,status=excluded.status,summary=excluded.summary', args)
    if fts:
        rowid = conn.execute('SELECT rowid FROM orchestration_search_docs WHERE task_id=? AND entity_kind=? AND entity_id=?', args[:3]).fetchone()[0]
        conn.execute('DELETE FROM orchestration_fts WHERE rowid=?', (rowid,))
        conn.execute('INSERT INTO orchestration_fts(rowid,task_id,entity_kind,entity_id,scope_tags,body_text) VALUES(?,?,?,?,?,?)',
                     (rowid, *args[:3], ' '.join(tags), body))


_FTS_EXISTS = "SELECT 1 FROM sqlite_master WHERE type='table' AND name='orchestration_fts'"


def _load_graph(conn, task, actor, now, seq):
    g = Graph(task, actor, now, seq)
    g.watermark, = conn.execute('SELECT coalesce(max(seq),0) FROM orchestration_events WHERE task_id=?', (task,)).fetchone()
    row = conn.execute(f'SELECT {CHARTER.select} FROM task_charters WHERE task_id=?', (task,)).fetchone()
    g.charter = CHARTER.load(row) if row else None
    for attr, table in TABLES.items():
        entries = getattr(g, attr)
        for row in conn.execute(f'SELECT {table.select} FROM {table.name} WHERE task_id=?', (task,)):
            item = table.load(row)
            entries[getattr(item, table.pk)] = item
    if g.charter is not None and not g.tracks:
        g.tracks['T1'] = m.TaskTrack('T1', g.charter.title, g.charter.objective, g.charter.in_scope, g.charter.out_of_scope,
                                     g.charter.invariants, g.charter.acceptance_criteria, 'ACTIVE', '', g.charter.version,
                                     g.charter.created_at, g.charter.updated_at)
    return g


def _apply(conn, task, actor, command):
    # Writer transaction serializes short IDs, global event seqs and entity CAS.
    seq, = conn.execute('SELECT coalesce(max(seq),0) FROM orchestration_events').fetchone()
    g = _load_graph(conn, task, actor, datetime.now(timezone.utc).isoformat(), seq)
    g.counters.update(conn.execute('SELECT entity_prefix,next_val FROM orchestration_id_counters WHERE task_id=?', (task,)))
    counters, old_charter = g.counters.copy(), g.charter
    before = {attr: getattr(g, attr).copy() for attr in TABLES}
    result = g.apply(command)
    if g.charter != old_charter:
        CHARTER.save(conn, task, g.charter)
    fts = bool(conn.execute(_FTS_EXISTS).fetchone())
    retag = set()
    for attr, table in TABLES.items():
        for key, entity in getattr(g, attr).items():
            old = before[attr].get(key)
            if old is entity or old == entity:
                if attr == 'artifacts' and entity.produced_by_node_id in retag:
                    _save_document(conn, g, entity, fts)
                continue
            if attr == 'nodes' and old and old.scope_tags != entity.scope_tags:
                retag.add(key)
            table.save(conn, task, entity)
            _save_document(conn, g, entity, fts)
    conn.executemany('INSERT INTO orchestration_id_counters VALUES(?,?,?) ON CONFLICT(task_id,entity_prefix) DO UPDATE SET next_val=excluded.next_val',
                     ((task, prefix, val) for prefix, val in g.counters.items() if counters.get(prefix) != val))
    conn.executemany('INSERT INTO orchestration_events(seq,task_id,timestamp,actor,event_type,entity_id,delta_json,rationale) VALUES(?,?,?,?,?,?,?,?)',
                     ((e.seq, task, e.timestamp, e.actor, e.event_type, e.entity_id, dumps(e.delta), e.rationale) for e in g.events))
    conn.execute('INSERT INTO orchestration_digests VALUES(?,?) ON CONFLICT(task_id) DO UPDATE SET payload=excluded.payload',
                 (task, DIGEST.dump_json(g.digest()).decode()))
    return result


class SqliteTaskOrchestrationRepository:
    def __init__(self, data_dir_accessor: Callable[[], str | Path], *, sqlite_engine: SqliteEngineService | None = None):
        self._path = lambda: Path(data_dir_accessor()).expanduser() / 'task_orchestration.db'
        self._binding = (LazyDatabaseBinding(sqlite_engine, name='task_orchestration', path=self._path, tier=DatabaseTier.HOT,
                                             schema=_init_task_orchestration_schema, foreign_keys=True) if sqlite_engine is not None else None)

    def _standalone(self, fn, write):
        path = self._path()
        path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(path, timeout=10)) as conn, conn:
            configure_sqlite_connection(conn, is_long_lived=False)
            conn.execute('PRAGMA foreign_keys=ON')
            _init_task_orchestration_schema(conn)
            conn.commit()
            if write:
                conn.execute('BEGIN IMMEDIATE')
            return fn(conn)

    async def apply(self, task_id, actor, command):
        def tx(conn):
            return _apply(conn, task_id, actor, command)
        ctx = CallContext('task_orchestration', type(command).__name__)
        if self._binding is None:
            return await monitored_to_thread(self._standalone, tx, True, pool=BlockingPool.DB_CORE, caller=ctx.caller_id, operation=ctx.operation_name)
        handle = await self._binding.get()
        value, _ = await handle.write_transaction(tx, ctx=ctx)
        return value

    async def _rows(self, operation, sql, params, *, lane=ReadLane.FAST):
        if self._binding is None:
            return await monitored_to_thread(self._standalone, lambda conn: conn.execute(sql, params).fetchall(), False,
                                             pool=BlockingPool.DB_CORE, caller='task_orchestration', operation=operation)
        handle = await self._binding.get()
        return (await handle.query_all(sql, tuple(params), ctx=CallContext('task_orchestration', operation), lane=lane)).rows

    async def digest(self, task_id):
        rows = await self._rows('digest', 'SELECT payload FROM orchestration_digests WHERE task_id=?', (task_id,))
        if not rows:
            raise KeyError(task_id)
        return DIGEST.validate_json(rows[0][0])

    async def events(self, task_id, after_seq, limit):
        sql = '''SELECT e.seq,e.timestamp,e.actor,e.event_type,e.entity_id,e.delta_json,e.rationale
                 FROM task_charters c LEFT JOIN orchestration_events e ON e.task_id=c.task_id AND e.seq>?
                 WHERE c.task_id=? ORDER BY e.seq LIMIT ?'''
        rows = await self._rows('events', sql, (after_seq, task_id, limit))
        if not rows:
            raise KeyError(task_id)
        return tuple(m.Event(*r[:5], tuple(json.loads(r[5])), r[6]) for r in rows if r[0] is not None)

    async def list_nodes(self, task_id, parent_node_id, statuses, scope_tag, limit, track_id=None):
        terms, args = ['task_id=?'], [task_id]
        if parent_node_id is not None:
            terms.append('parent_node_id=?')
            args.append(parent_node_id)
        if track_id is not None:
            terms.append('track_id=?')
            args.append(track_id)
        if statuses:
            terms.append('status IN (SELECT value FROM json_each(?))')
            args.append(dumps(statuses))
        if scope_tag:
            terms.append('EXISTS (SELECT 1 FROM json_each(scope_tags_json) WHERE value=?)')
            args.append(scope_tag)
        sql = f'SELECT {NODES.select} FROM problem_nodes WHERE ' + ' AND '.join(terms) + ' ORDER BY priority DESC, length(node_id),node_id LIMIT ?'
        rows = await self._rows('list_nodes', sql, (*args, limit))
        return tuple(NODES.load(r) for r in rows)

    async def inspect(self, task_id, node_id, depth):
        # Use one reader snapshot even if a plan is concurrently replaced.
        prefix = '''WITH RECURSIVE arg(task,nid,depth) AS (VALUES(?,?,?)),
            root AS (SELECT n.* FROM problem_nodes n,arg WHERE n.task_id=arg.task AND n.node_id=arg.nid),
            tree(id,hop) AS (SELECT node_id,0 FROM root UNION ALL SELECT n.node_id,tree.hop+1
                             FROM problem_nodes n JOIN tree ON n.parent_node_id=tree.id,arg
                             WHERE n.task_id=arg.task AND tree.hop<arg.depth) '''
        parts = (('node', 'nodes', 'node_id=arg.nid'),
                 ('ancestors', 'nodes', 'node_id IN (SELECT j.value FROM root,json_each(root.ancestor_path_json) j)'),
                 ('approaches', 'approaches', 'node_id=arg.nid'), ('children', 'nodes', 'node_id IN (SELECT id FROM tree WHERE hop>0)'),
                 ('incoming_edges', 'edges', 'to_node_id=arg.nid'), ('outgoing_edges', 'edges', 'from_node_id=arg.nid'),
                 ('assumed_claims', 'claims', 'claim_id IN (SELECT j.value FROM root,json_each(root.assumed_claim_ids_json) j)'),
                 ('output_claims', 'claims', 'claim_id IN (SELECT j.value FROM root,json_each(root.output_claim_ids_json) j)'),
                 ('output_artifacts', 'artifacts', 'produced_by_node_id=arg.nid'),
                 ('assignments', 'assignments', 'node_id=arg.nid'))
        sql = prefix + ' UNION ALL '.join(f"SELECT '{label}', {TABLES[key].json_object()} FROM {TABLES[key].name} t,arg WHERE t.task_id=arg.task AND {condition}"
                                          for label, key, condition in parts)
        rows = await self._rows('inspect_node', sql, (task_id, node_id, depth))
        if not rows or rows[0][0] != 'node':
            raise KeyError(node_id)
        adapters = {label: TABLES[key].adapter for label, key, _ in parts}
        def decode():
            groups = {label: [] for label in adapters}
            for label, payload in rows:
                groups[label].append(adapters[label].validate_json(payload))
            groups['ancestors'].sort(key=lambda n: n.depth)
            groups['children'].sort(key=lambda n: (n.depth, int(n.node_id[1:])))
            groups['assignments'].sort(key=lambda a: int(a.assignment_id[1:]))
            return m.NodeInspection(groups.pop('node')[0], **{k: tuple(v) for k, v in groups.items()})
        if len(rows) > 100:
            return await monitored_to_thread(decode, pool=BlockingPool.DB_CORE, caller='task_orchestration', operation='decode_inspection')
        return decode()

    async def search(self, task_id, query, scopes, statuses, scope_tag, limit):
        fts = await self._rows('search_capability', _FTS_EXISTS, (), lane=ReadLane.HEAVY)
        tokens = re.findall(r'[^\W_]+', query, flags=re.UNICODE)[:32]
        terms, args = ['d.task_id=?', 'd.entity_kind IN (SELECT value FROM json_each(?))'], [task_id, dumps(scopes)]
        if statuses:
            terms.append('d.status IN (SELECT value FROM json_each(?))')
            args.append(dumps(statuses))
        if scope_tag:
            terms.append('EXISTS(SELECT 1 FROM json_each(d.scope_tags) WHERE value=?)')
            args.append(scope_tag)
        exact_id = 'd.entity_id=? COLLATE NOCASE'
        exact_tag = 'EXISTS(SELECT 1 FROM json_each(d.scope_tags) WHERE value=? COLLATE NOCASE)'
        matches = [exact_id, exact_tag]
        args.extend((query, query))
        prefix, join, rank = '', '', ''
        rank_args = []
        if tokens and fts:
            prefix = ('WITH matched AS MATERIALIZED (SELECT rowid AS doc_id,rank AS score FROM orchestration_fts '
                      'WHERE task_id=? AND orchestration_fts MATCH ?) ')
            args[:0] = [task_id, ' AND '.join(f'"{t}"*' for t in tokens)]
            join = ' LEFT JOIN matched ON matched.doc_id=d.rowid'
            matches.append('matched.doc_id IS NOT NULL')
            rank = 'coalesce(matched.score,0),'  # FTS5 rank is BM25, smaller is better.
        elif tokens:
            matches.append('(' + ' AND '.join("instr(lower(d.body_text||' '||d.scope_tags),lower(?))>0" for _ in tokens) + ')')
            args.extend(tokens)
            rank = '(' + '+'.join('(instr(lower(d.summary),lower(?))>0)' for _ in tokens) + ') DESC,'
            rank_args = tokens
        terms.append('(' + ' OR '.join(matches) + ')')
        sql = (prefix + 'SELECT d.entity_kind,d.entity_id,d.scope_tags,d.status,substr(d.summary,1,500) '
               'FROM orchestration_search_docs d' + join + ' WHERE ' + ' AND '.join(terms)
               + f' ORDER BY ({exact_id}) DESC, {exact_tag} DESC, ' + rank + 'd.rowid LIMIT ?')
        rows = await self._rows('search', sql, (*args, query, query, *rank_args, limit), lane=ReadLane.HEAVY)
        return tuple(m.SearchHit(kind, eid, tuple(json.loads(tags)), status, summary) for kind, eid, tags, status, summary in rows)
