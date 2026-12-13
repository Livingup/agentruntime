"""Protocol, storage, liveness and HTTP boundaries of the task orchestration host."""
import asyncio
from dataclasses import asdict, replace
import json
import sqlite3
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from agent_runtime.focus_context.retention_policy import CALL_ID_REQUIRED_TOOLS, FIXED_READ_TOOLS, FIXED_WRITE_TOOLS, FREE, LOCKED
from agent_runtime.sqlite_engine import DatabaseTier, SqliteEngineFactory
from agent_runtime.task_orchestration import models as m
from agent_runtime.task_orchestration.infrastructure import sqlite_task_orchestration_repository as storage
from agent_runtime.task_orchestration.north_gateway.task_orchestration_gateway_impl import TaskOrchestrationGatewayImpl
from agent_runtime.task_orchestration.north_gateway.task_orchestration_rest_adapter import create_task_orchestration_router
from agent_runtime.task_orchestration.task_orchestration_factory import TaskOrchestrationFactory
from agent_runtime.tool.local_tool_factory import LocalToolFactory
from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest
from agent_runtime.tool.north_gateway.local_tool_rest_adapter import create_local_tool_router


def charter():
    return m.CharterCommand(action='INIT', title='Ship', objective='Coordinate', in_scope=('API',), out_of_scope=(), invariants=(),
        acceptance_criteria=(m.AcceptanceCriterion('AC', 'Tested', 'pytest'),), guardrails=m.Guardrails(), rationale='start')


class Runtime:
    def __init__(self):
        self.children = {}

    async def alist_unreleased_child_agent_instances(self, parent):
        return tuple(self.children.get(parent, ()))

    def add(self, parent, name, *, task='T', status='running', definition='problem-worker'):
        child = SimpleNamespace(task_id=task, instance_id=name, status=status, agent_definition_id=definition)
        self.children.setdefault(parent, []).append(child)
        return child


@pytest.mark.asyncio
async def test_real_hot_atomic_writes_concurrent_reads_and_task_isolation(tmp_path):
    async with SqliteEngineFactory.create() as engine:
        service = TaskOrchestrationFactory.create(sqlite_engine=engine, data_dir_accessor=lambda: tmp_path)
        assert 'task_orchestration' not in engine.list_databases()
        await asyncio.gather(*(service.apply(task, 'owner', charter()) for task in ('T', 'other')))
        assert engine.get_profile('task_orchestration').tier == DatabaseTier.HOT
        def plan(i):
            return m.PlanCommand(ops=(m.PlanOp(op_type='CREATE', parent_node_id='P1', statement=f'Parallel write {i}', scope_tags=('api',)),), rationale='expand')
        outputs = await asyncio.gather(*(service.apply('T', 'owner', plan(i)) for i in range(12)),
                                       *(service.digest('T') for _ in range(8)))
        assert len({out.node_ids[0] for out in outputs[:12]}) == 12
        assert not await service.list_nodes('other', 'P1')
        assert len(await service.list_nodes('T', 'P1', ('TODO',), 'api')) == 12
        assert (await service.search('T', 'P12', ('NODE',)))[0].entity_id == 'P12'
        assert (await service.search('T', 'parallel', ('NODE',), ('TODO',), 'api', 5))[0].summary.startswith('Parallel')
        assert not await service.search('other', 'parallel', ('NODE',))
        events = await service.events('T', 0, 500)
        assert len({e.seq for e in events}) == len(events) == 13
        assert len((await service.inspect('T', 'P1', 1)).children) == 12
        with pytest.raises((ValueError, RuntimeError), match='[Cc]ycle'):
            await service.apply('T', 'owner', m.PlanCommand(rationale='bad', ops=(plan(100).ops[0],
                m.PlanOp(op_type='LINK', from_node_id='P1', to_node_id='P2', relation='BLOCKS'))))
        assert len(await service.list_nodes('T', 'P1')) == 12


@pytest.mark.asyncio
async def test_worker_ownership_impact_sync_release_and_independent_review(tmp_path):
    runtime = Runtime()
    worker = runtime.add('parent', 'w', definition='quality-reviewer')
    runtime.add('parent', 'wrong-role', definition='writer')
    runtime.add('parent', 'other-task', task='other')
    runtime.add('stranger', 'not-direct')
    service = TaskOrchestrationFactory.create(data_dir_accessor=lambda: tmp_path, runtime_gateway=runtime)
    async def write(c):
        return await service.apply('T', 'parent', c)
    await write(charter())
    plan = m.PlanCommand(ops=(m.PlanOp(op_type='CREATE', parent_node_id='P1', statement='Review', scope_tags=('api',)),), rationale='expand')
    await write(plan)
    bind = m.BindCommand(action='BIND', node_id='P2', role='EXECUTE', agent_definition_id='quality-reviewer')
    for child in ('not-direct', 'other-task', 'missing'):
        with pytest.raises(ValueError, match='direct child'):
            await write(replace(bind, child_agent_instance_id=child))
    run = (await write(bind)).assignment
    assert 'P2' in run.work_order_markdown and run.child_agent_instance_id is None
    with pytest.raises(ValueError, match='definition mismatch'):
        await write(replace(bind, child_agent_instance_id='wrong-role'))
    attach = m.BindCommand(action='ATTACH_INSTANCE', assignment_id='R1', child_agent_instance_id='wrong-role')
    with pytest.raises(ValueError, match='definition mismatch'):
        await write(attach)
    assert (await service.inspect('T', 'P2')).assignments[0].child_agent_instance_id is None
    await write(replace(attach, child_agent_instance_id='w'))
    owner = (await service.inspect('T', 'P2')).node
    assert (owner.assignee_instance_id, owner.assignee_definition_id) == ('w', 'quality-reviewer')
    amend = replace(plan, ops=(m.PlanOp(op_type='AMEND', node_id='P2', statement='review v2'),))
    steered = await write(amend)
    assert steered.running_assignments_requiring_steer[0].child_agent_instance_id == 'w'
    create = m.AdjudicateCommand(action='MANAGE_CLAIM', claim_op='CREATE', claim=m.ClaimDraft(claim_type='FACT', statement='New fact', scope_tags=('api',)))
    assert not (await write(create)).impacted_running_assignments
    verify = m.AdjudicateCommand(action='MANAGE_CLAIM', claim_op='VERIFY', claim_id='C1')
    assert (await write(verify)).impacted_running_assignments[0].new_verified_claim_ids == ('C1',)
    await write(m.BindCommand(action='MARK_SYNCED', assignment_id='R1', claim_ids=('C1',)))
    assert not (await service.digest('T')).inbox_alerts.impacted_running_assignments
    worker.status = 'ready'
    assert (await service.digest('T')).inbox_alerts.awaiting_adjudication_or_released[0].assignment_id == 'R1'
    runtime.children['parent'].remove(worker)
    assert (await service.digest('T')).inbox_alerts.awaiting_adjudication_or_released[0].assignment_id == 'R1'
    await write(replace(create, claim=replace(create.claim, statement='Replacement', status='VERIFIED')))
    stale = await write(replace(verify, claim_op='SUPERSEDE', superseded_by_claim_id='C2'))
    assert stale.impacted_running_assignments[0].invalid_claim_ids == ('C1',)
    synced = await write(m.BindCommand(action='MARK_SYNCED', assignment_id='R1', claim_ids=('C2',)))
    assert synced.assignment.injected_claim_ids == ('C1', 'C2')
    assert not (await service.digest('T')).inbox_alerts.impacted_running_assignments
    runtime.children['parent'].append(worker)
    await write(m.AdjudicateCommand(action='SETTLE_ASSIGNMENT', assignment_id='R1', verdict='VERIFYING', resolution_summary='needs independent check'))
    verifying = (await service.inspect('T', 'P2')).node
    assert verifying.status == 'DOING' and verifying.awaiting_verification
    first = await write(replace(bind, role='VERIFY', child_agent_instance_id='w'))
    assert any('independent' in w for w in first.warnings)
    auditor = await write(replace(bind, role='VERIFY'))
    attached = await write(m.BindCommand(action='ATTACH_INSTANCE', assignment_id=auditor.assignment.assignment_id, child_agent_instance_id='w'))
    assert any('independent' in w for w in attached.warnings) and any('already owns' in w for w in attached.warnings)


@pytest.mark.asyncio
async def test_path_conflict_mutex_capacity_and_circuit_breaker(tmp_path):
    service = TaskOrchestrationFactory.create(data_dir_accessor=lambda: tmp_path)
    async def write(c):
        return await service.apply('T', 'parent', c)
    await write(replace(charter(), guardrails=m.Guardrails(max_parallel_runs=2, max_attempts_before_circuit_break=1)))
    paths = [('src/core',), ('SRC\\Core\\x.py',), ('src/core2',), ('docs',)]
    await write(m.PlanCommand(ops=(*(m.PlanOp(op_type='CREATE', parent_node_id='P1', statement='work', owned_paths=p) for p in paths),
           m.PlanOp(op_type='LINK', from_node_id='P5', to_node_id='P2', relation='CONFLICTS_WITH')), rationale='test'))
    bind = m.BindCommand(action='BIND', node_id='P2', role='EXECUTE', child_agent_instance_id='one', agent_definition_id='problem-worker')
    await write(bind)
    assert [n.node_id for n in (await service.digest('T')).ready_candidates] == ['P4']
    independent = await write(replace(bind, node_id='P4', child_agent_instance_id='two'))
    assert not independent.warnings
    for nid in ('P3', 'P5'):
        concurrent = await write(replace(bind, node_id=nid, child_agent_instance_id='three'))
        assert any('Conflict' in w for w in concurrent.warnings) and any('max_parallel' in w for w in concurrent.warnings)
    settle = await write(m.AdjudicateCommand(action='SETTLE_ASSIGNMENT', assignment_id='R1', verdict='REJECT_RETRY', reject_reason='incorrect'))
    assert settle.circuit_breaker_tripped
    d = await service.digest('T')
    assert d.inbox_alerts.circuit_breaker_nodes == ('P2',) and d.worker_profiles[0].consecutive_failures == 1
    await write(m.BindCommand(action='CANCEL', assignment_id='R2', reason='manual hold', node_next_status='BLOCKED'))
    assert (await service.inspect('T', 'P4')).node.status == 'BLOCKED'


@pytest.mark.asyncio
async def test_tool_execution_schema_and_explicit_permissions(tmp_path):
    service = TaskOrchestrationFactory.create(data_dir_accessor=lambda: tmp_path)
    gateway = LocalToolFactory.create(task_orchestration_service=service)
    tools = [t for t in gateway.list_tools() if t.group == 'task_orchestration']
    assert len(tools) == 6 and (len(FIXED_READ_TOOLS), len(FIXED_WRITE_TOOLS), len(CALL_ID_REQUIRED_TOOLS)) == (20, 11, 40)
    for t in tools:
        assert not t.always_enabled and t.category == 'business' and tuple(t.allowed_loop_decisions) == ('continue',)
        schemas = gateway.get_tool(t.tool_name).schemas
        assert len(schemas) == 5
        for schema in schemas.values():
            text = json.dumps(schema)
            assert '"task_id"' not in text and '"agent_instance_id"' not in text and '"problem_id"' in text
        assert t.tool_name in (FREE if t.tool_name in FIXED_READ_TOOLS else LOCKED)
    async def execute(name, task='T', **params):
        return await gateway.execute_tool(ToolExecuteRequest(tool_name='orchestration_' + name, task_id=task, agent_instance_id='parent',
                                                            params={'problem_id': 'micro-focus', **params}))
    init = asdict(charter())
    init['acceptance_criteria'] = [{'id': 'AC', 'description': 'Tested', 'verification_method': 'pytest'}]
    assert not (await execute('manage_charter', task=None, **init)).success
    assert not (await execute('manage_charter', **{**init, 'guardrails': {'task_id': 'spoof'}})).success
    del init['out_of_scope'], init['invariants']
    uninitialized_digest = await execute('get_digest')
    assert uninitialized_digest.success and uninitialized_digest.output['charter_initialized'] is False
    assert uninitialized_digest.output['charter_version'] == 0
    assert 'charter_initialized=false' in uninitialized_digest.output['digest_markdown']
    uninitialized_inspect = await execute('get_digest', mode='inspect_node', node_id='P1')
    assert not uninitialized_inspect.success and 'Unknown node: P1' in (uninitialized_inspect.error_message or '')
    made = await execute('manage_charter', **init)
    assert made.success, made.error_message
    initialized_digest = (await execute('get_digest')).output
    assert initialized_digest['charter_initialized'] is True and initialized_digest['charter_version'] == 1
    assert not (await execute('get_digest', mode='inspect_node')).success
    assert (await execute('mutate_plan', rationale='do', ops=[{'op_type': 'CREATE', 'parent_node_id': 'P1', 'statement': 'Integration'}])).success
    run = await execute('bind_assignment', action='BIND', node_id='P2', role='EXECUTE', child_agent_instance_id='worker', agent_definition_id='Scout')
    assert run.success and run.output['assignment_id'] == run.output['assignment']['assignment_id'] == 'R1'
    order = run.output['work_order_markdown']
    assert all(text in order for text in ('R1', 'P2', 'P1: Coordinate', 'HARD', 'owned_paths', '交卷模板', '改动范围与交付状态'))
    assert '工程记忆与知识同步' not in order and 'codebase-rag' not in order
    solved = await execute('adjudicate', action='SETTLE_ASSIGNMENT', assignment_id='R1', verdict='SOLVED', resolution_summary='Tested',
                           claims_to_record=[{'claim_type': 'FACT', 'statement': 'Passed', 'status': 'VERIFIED'}])
    assert solved.success, solved.error_message
    assert (await execute('adjudicate', action='CLOSE_PARENT', node_id='P1', resolution_summary='Done',
                          promoted_claim_ids=['C1'], mark_acceptance_criteria_ids=['AC'])).success
    assert (await execute('get_digest', mode='inspect_node', node_id='P1')).output['output_claims'][0]['source_node_id'] == 'P2'
    assert (await execute('get_digest')).output['acceptance_met'] == 1
    assert (await execute('search', query='Integration', scopes=['NODE'])).output['matches'][0]['entity_id'] == 'P2'
    assert 'ready_to_close' not in (await execute('get_digest')).output
    async def patch(**fields):
        return await execute('mutate_plan', rationale='adjust original', ops=[dict(op_type='AMEND', node_id='P2', **fields)])
    assert (await patch(assignee_instance_id='editor', assignee_definition_id='specialist')).success
    assert (await patch(reason='retain both')).success
    assert (await service.inspect('T', 'P2')).node.assignee_instance_id == 'editor'
    assert (await patch(assignee_instance_id=None)).success
    node = (await service.inspect('T', 'P2')).node
    assert node.assignee_instance_id is None and node.assignee_definition_id == 'specialist'
    malformed = await execute('adjudicate', action='REQUEST_CHANGES', assignment_id='R1', reject_reason=' ')
    assert not malformed.success
    returned = await execute('adjudicate', action='REQUEST_CHANGES', assignment_id='R1', reject_reason='feedback', expected_revision=node.revision)
    assert returned.success and tuple(returned.output['invalidated_claim_ids']) == ('C1',)
    assert (await execute('get_digest')).output['acceptance_met'] == 0


def test_role_editor_http_catalog_and_all_six_wire_contracts():
    names = {f'orchestration_{n}' for n in ('get_digest', 'search', 'manage_charter', 'mutate_plan', 'bind_assignment', 'adjudicate')}
    app = FastAPI()
    app.include_router(create_local_tool_router(LocalToolFactory.create()), prefix='/api/tools')
    prefix = ['call_id', 'problem_id', 'type']
    required_fields = {'get_digest': [], 'search': ['query', 'scopes'],
                       'manage_charter': ['action', 'rationale'],
                       'mutate_plan': ['ops', 'rationale'], 'bind_assignment': ['action'], 'adjudicate': ['action']}
    with TestClient(app) as client:
        catalog = client.get('/api/tools/')
        assert catalog.status_code == 200
        group = [t for t in catalog.json() if t['group'] == 'task_orchestration']
        assert {t['tool_name'] for t in group} == names and len(group) == 6
        assert client.get('/api/tools/?group=task_orchestration').json() == group
        assert all(t['category'] == 'business' and not t['always_enabled'] and t['allowed_loop_decisions'] == ['continue'] for t in group)
        for name in sorted(names):
            detail = client.get('/api/tools/' + name).json()
            assert detail['public'] and len(detail['schemas']) == 5
            for wire in detail['schemas'].values():
                fn = wire.get('function', wire)
                params = next(fn[k] for k in ('parameters', 'parametersJsonSchema', 'input_schema') if k in fn)
                suffix = name.removeprefix('orchestration_')
                assert params['required'][:3] == prefix
                assert set(params['required']) == set(prefix + required_fields[suffix])
                assert not {'task_id', 'agent_instance_id'}.intersection(params['properties'])
                if suffix == 'adjudicate':
                    props = params['properties']
                    assert {'claim_op', 'promoted_claim_ids', 'resolution_summary'} <= props.keys()
                    assert not {'claim_action', 'evidence_claim_ids', 'result_summary'}.intersection(props)
                if suffix == 'manage_charter':
                    props = params['properties']
                    title_schema = props['title']
                    title_variants = title_schema.get('anyOf') or [title_schema]
                    assert any(v.get('maxLength') == 200 for v in title_variants if isinstance(v, dict))
                    gs = props['guardrails']
                    if 'anyOf' in gs:
                        gs = next(v for v in gs['anyOf'] if isinstance(v, dict) and (v.get('type') == 'object' or '$ref' in v))
                    if '$ref' in gs:
                        gs = params['$defs'][gs['$ref'].split('/')[-1]]
                    assert [gs['properties'][k]['maximum'] for k in ('max_parallel_runs', 'max_problem_depth', 'max_attempts_before_circuit_break')] == [32, 12, 10]
                    assert not gs.get('required')


@pytest.mark.asyncio
async def test_rejects_invalid_action_inputs_and_charter_bounds_before_writing(tmp_path):
    service = TaskOrchestrationFactory.create(data_dir_accessor=lambda: tmp_path)
    gateway = LocalToolFactory.create(task_orchestration_service=service)
    async def call(name, **kwargs):
        return await gateway.execute_tool(ToolExecuteRequest(tool_name='orchestration_' + name, task_id='T', agent_instance_id='owner',
                                          params={'problem_id': 'focus', **kwargs}))
    init = dict(action='INIT', title='T' * 200, objective='goal', in_scope=['API'],
                acceptance_criteria=[{'id': 'AC', 'description': 'Done', 'verification_method': 'inspect'}], guardrails={}, rationale='start')
    for invalid in ({'title': 'T' * 201}, {'in_scope': []}, {'acceptance_criteria': []}, {'guardrails': {'max_parallel_runs': 33}},
                    {'guardrails': {'max_problem_depth': 13}}, {'guardrails': {'max_attempts_before_circuit_break': 11}}):
        assert not (await call('manage_charter', **(init | invalid))).success
    assert (await call('manage_charter', **(init | {'guardrails': {'max_parallel_runs': 32, 'max_problem_depth': 12, 'max_attempts_before_circuit_break': 10}}))).success
    for op in ({'op_type': 'CREATE'}, {'op_type': 'SPLIT', 'node_id': 'P1', 'children': [{}]}, {'op_type': 'AMEND', 'node_id': 'P1'},
               {'op_type': 'LINK', 'from_node_id': 'P1'}, {'op_type': 'PIVOT_APPROACH', 'node_id': 'P1'}):
        assert not (await call('mutate_plan', ops=[op], rationale='bad')).success
    assert not (await call('bind_assignment', action='BIND', node_id='P1')).success
    assert not (await call('adjudicate', action='MANAGE_CLAIM', claim_action='VERIFY', claim_id='C1')).success
    assert not (await call('adjudicate', action='CLOSE_PARENT', node_id='P1', promoted_claim_ids=[])).success
    assert [e.event_type for e in await service.events('T')] == ['CHARTER_INIT']


def test_read_only_diagnostic_routes_and_not_found(tmp_path):
    service = TaskOrchestrationFactory.create(data_dir_accessor=lambda: tmp_path)
    asyncio.run(service.apply('T', 'owner', charter()))
    app = FastAPI()
    app.include_router(create_task_orchestration_router(TaskOrchestrationGatewayImpl(service)), prefix='/api/task-orchestration')
    with TestClient(app) as client:
        base = '/api/task-orchestration/tasks/T'
        assert client.get(base + '/digest').json()['charter_version'] == 1
        assert client.get(base + '/nodes/P1').json()['node']['kind'] == 'GOAL'
        assert client.get(base + '/events').json()['events'][0]['event_type'] == 'CHARTER_INIT'
        assert client.get(base + '/events?limit=0').status_code == 400
        assert client.get(base + '/events?after_seq=999').json()['events'] == []
        assert client.get(base.replace('/T', '/missing') + '/events').status_code == 404
        assert client.get(base + '/nodes/P1?children_depth=4').status_code == 400
        assert client.get(base + '/nodes/P12').status_code == 404
        assert client.get(base.replace('/T', '/missing') + '/digest').status_code == 404
        assert client.post(base + '/digest').status_code == 405


@pytest.mark.asyncio
async def test_without_fts5_uses_task_scoped_keyword_fallback(tmp_path, monkeypatch):
    original = sqlite3.connect
    class NoFTS(sqlite3.Connection):
        def execute(self, sql, parameters=()):
            if 'CREATE VIRTUAL TABLE' in sql:
                raise sqlite3.OperationalError('no such module: fts5')
            return super().execute(sql, parameters)
    monkeypatch.setattr(storage.sqlite3, 'connect', lambda *a, **kw: original(*a, factory=NoFTS, **kw))
    service = TaskOrchestrationFactory.create(data_dir_accessor=lambda: tmp_path)
    await service.apply('T', 'owner', charter())
    assert (await service.search('T', 'Coord', ('NODE',)))[0].entity_id == 'P1'
    assert not await service.search('other', 'Coord', ('NODE',))
    assert not await service.search('T', '" OR 1=1 --', ('NODE',))


@pytest.mark.asyncio
@pytest.mark.parametrize('fts', [True, False])
async def test_search_scores_exact_id_then_exact_tag_then_full_text(tmp_path, monkeypatch, fts):
    if not fts:
        monkeypatch.setattr(storage, '_FTS_EXISTS', 'SELECT 1 WHERE 0')
    service = TaskOrchestrationFactory.create(data_dir_accessor=lambda: tmp_path)
    await service.apply('T', 'owner', charter())
    def node(statement, *tags):
        return m.PlanOp(op_type='CREATE', parent_node_id='P1', statement=statement, scope_tags=tags)
    await service.apply('T', 'owner', m.PlanCommand(rationale='rank', ops=(
        node('P4 mentioned in an old title'), node('tag only', 'P4'), node('target itself'))))
    hits = await service.search('T', 'p4', ('NODE',), limit=3)
    assert [h.entity_id for h in hits] == ['P4', 'P3', 'P2']
    assert [h.entity_id for h in await service.search('T', 'p4', ('NODE',), limit=1)] == ['P4']


@pytest.mark.asyncio
async def test_pre_cursor_database_upgrade_preserves_old_alert_and_acknowledges_it(tmp_path):
    service = TaskOrchestrationFactory.create(data_dir_accessor=lambda: tmp_path)
    async def write(cmd):
        return await service.apply('T', 'owner', cmd)
    await write(charter())
    await write(m.AdjudicateCommand(action='MANAGE_CLAIM', claim_op='CREATE', claim=m.ClaimDraft(claim_type='FACT', statement='old basis')))
    await write(m.BindCommand(action='BIND', node_id='P1', role='EXECUTE', agent_definition_id='Scout', claim_ids=('C1',)))
    await write(m.AdjudicateCommand(action='MANAGE_CLAIM', claim_op='INVALIDATE', claim_id='C1'))
    # Simulate the earlier on-disk table while retaining the real task, immutable event, and bind watermark.
    with sqlite3.connect(tmp_path / 'task_orchestration.db') as conn:
        conn.execute('ALTER TABLE knowledge_claims DROP COLUMN status_event_seq')
    result = await write(m.AdjudicateCommand(action='MANAGE_CLAIM', claim_op='CREATE', claim=m.ClaimDraft(claim_type='FACT', statement='unrelated')))
    assert result.impacted_running_assignments[0].invalid_claim_ids == ('C1',)
    await write(m.BindCommand(action='MARK_SYNCED', assignment_id='R1'))
    assert not (await service.digest('T')).inbox_alerts.impacted_running_assignments


@pytest.mark.asyncio
async def test_ten_state_sqlite_migration_is_atomic_repeatable_and_preserves_history(tmp_path):
    # Build a populated task with real events, per-task IDs, reservations, documents,
    # and materialized views. Replace only the physical schemas/payloads with v1.
    service = TaskOrchestrationFactory.create(data_dir_accessor=lambda: tmp_path)
    old_states = ('PENDING', 'READY', 'IN_PROGRESS', 'BLOCKED', 'VERIFYING', 'READY_TO_CLOSE',
                  'NEEDS_RECHECK', 'SOLVED', 'ABANDONED', 'MERGED')
    expected = ('TODO', 'TODO', 'DOING', 'BLOCKED', 'DOING', 'DOING', 'TODO', 'DONE', 'CANCELLED', 'CANCELLED')
    for task_id in ('T', 'Other'):
        await service.apply(task_id, 'owner', charter())
        await service.apply(task_id, 'owner', m.PlanCommand(rationale='seed', ops=tuple(
            m.PlanOp(op_type='CREATE', parent_node_id='P1', statement=f'{task_id} step {i}') for i in range(9))))
        bind = m.BindCommand(action='BIND', role='EXECUTE', agent_definition_id='Scout', node_id='P5', child_agent_instance_id='first')
        await service.apply(task_id, 'owner', bind)
        await service.apply(task_id, 'owner', replace(bind, agent_definition_id='problem-worker', child_agent_instance_id=f'newest-{task_id}'))
        await service.apply(task_id, 'owner', replace(bind, node_id='P8', child_agent_instance_id='finished'))
        await service.apply(task_id, 'owner', m.AdjudicateCommand(action='SETTLE_ASSIGNMENT', assignment_id='R3', verdict='SOLVED',
            claims_to_record=(m.ClaimDraft(claim_type='FACT', statement='historical'),),
            artifacts_to_record=(m.ArtifactDraft(kind='REPORT', uri='report:1', summary='kept'),)))

    path = tmp_path / 'task_orchestration.db'
    with sqlite3.connect(path) as conn:
        conn.execute('PRAGMA foreign_keys=ON')
        conn.execute('ALTER TABLE problem_nodes RENAME TO v2_nodes')
        conn.execute('''CREATE TABLE problem_nodes(
            task_id TEXT NOT NULL REFERENCES task_charters(task_id), node_id TEXT NOT NULL, parent_node_id TEXT,
            approach_id TEXT, depth INTEGER NOT NULL, ancestor_path_json TEXT NOT NULL, kind TEXT NOT NULL,
            statement TEXT NOT NULL, why_it_matters TEXT NOT NULL, done_definition TEXT NOT NULL, scope_tags_json TEXT NOT NULL,
            owned_paths_json TEXT NOT NULL, priority INTEGER NOT NULL CHECK(priority BETWEEN 1 AND 100),
            status TEXT NOT NULL CHECK(status IN ('PENDING','READY','IN_PROGRESS','BLOCKED','VERIFYING','READY_TO_CLOSE',
                'NEEDS_RECHECK','SOLVED','ABANDONED','MERGED')), created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
            merged_into_node_id TEXT, assumed_claim_ids_json TEXT NOT NULL, resolution_summary TEXT NOT NULL,
            output_claim_ids_json TEXT NOT NULL, output_artifact_ids_json TEXT NOT NULL, attempt_count INTEGER NOT NULL,
            manual_block INTEGER NOT NULL, PRIMARY KEY(task_id,node_id))''')
        cols = [c[1] for c in conn.execute('PRAGMA table_info(problem_nodes)')]
        mapped = 'CASE node_id ' + ' '.join(f"WHEN 'P{i}' THEN '{s}'" for i, s in enumerate(old_states, 1)) + ' END'
        conn.execute('INSERT INTO problem_nodes SELECT ' + ','.join(mapped if c == 'status' else c for c in cols) + ' FROM v2_nodes')
        conn.execute('DROP TABLE v2_nodes')
        conn.execute("UPDATE problem_nodes SET merged_into_node_id='P9' WHERE status='MERGED'")
        conn.execute('''UPDATE orchestration_search_docs AS d SET status=n.status FROM problem_nodes AS n
                        WHERE d.entity_kind='NODE' AND n.task_id=d.task_id AND n.node_id=d.entity_id''')
        old_digest = json.dumps({'tree': [{'node_id': f'P{i}', 'status': s} for i, s in enumerate(old_states, 1)]})
        conn.execute('UPDATE orchestration_digests SET payload=?', (old_digest,))
        conn.execute('INSERT INTO orchestration_digests VALUES(?,?)', ('orphan', old_digest))
        conn.execute("INSERT INTO orchestration_search_docs VALUES('orphan','NODE','P1','[]','old','READY','old')")
        for table in ('problem_assignments', 'worker_instance_profiles'):
            ddl, = conn.execute('SELECT sql FROM sqlite_master WHERE name=?', (table,)).fetchone()
            conn.execute(f'ALTER TABLE {table} RENAME TO before_check')
            conn.execute(ddl.replace('agent_definition_id TEXT NOT NULL', "agent_definition_id TEXT NOT NULL CHECK(agent_definition_id IN ('Scout','problem-worker'))"))
            conn.execute(f'INSERT INTO {table} SELECT * FROM before_check')
            conn.execute('DROP TABLE before_check')
        conn.commit()
        history = ('problem_assignments', 'worker_instance_profiles', 'orchestration_events', 'orchestration_id_counters',
                   'knowledge_claims', 'knowledge_artifacts', 'task_charters')
        def snapshot():
            return {table: list(conn.execute(f'SELECT * FROM {table} ORDER BY rowid')) for table in history}
        before = snapshot()
        # Failure in the final cache refresh rolls back all DDL, copied rows and index changes.
        conn.set_authorizer(lambda op, table, *_: sqlite3.SQLITE_DENY if (op, table) == (sqlite3.SQLITE_UPDATE, 'orchestration_digests') else sqlite3.SQLITE_OK)
        with pytest.raises(sqlite3.DatabaseError):
            storage._init_task_orchestration_schema(conn)
        conn.set_authorizer(None)
        assert before == snapshot() and list(conn.execute('PRAGMA foreign_key_check')) == []
        assert 'VERIFYING' in conn.execute("SELECT sql FROM sqlite_master WHERE name='problem_nodes'").fetchone()[0]
        assert not list(conn.execute("SELECT name FROM sqlite_master WHERE name LIKE '%v2_migration'"))
        assert conn.execute('SELECT DISTINCT payload FROM orchestration_digests').fetchall() == [(old_digest,)]
        for _ in range(2):
            storage._init_task_orchestration_schema(conn)
            assert before == snapshot() and list(conn.execute('PRAGMA foreign_key_check')) == []
        assert list(conn.execute('PRAGMA integrity_check')) == [('ok',)]
        assert conn.execute("SELECT count(*) FROM orchestration_digests WHERE task_id='orphan'").fetchone() == (0,)
        legacy_only = set(old_states) - {'BLOCKED'}
        for table, condition in [('problem_nodes', ''), ('orchestration_search_docs', "WHERE entity_kind='NODE'")]:
            assert legacy_only.isdisjoint(s for s, in conn.execute(f'SELECT DISTINCT status FROM {table} {condition}'))
        for payload, in conn.execute('SELECT payload FROM orchestration_digests'):
            assert not any(f'"{s}"' in payload for s in legacy_only)
            projection = storage.DIGEST.validate_json(payload)
            assert all(n.status in set(expected) for n in (*projection.tree, *projection.ready_candidates))
        for task_id in ('T', 'Other'):
            rows = list(conn.execute('''SELECT status,revision,needs_recheck,awaiting_verification,assignee_instance_id,assignee_definition_id
                       FROM problem_nodes WHERE task_id=? ORDER BY length(node_id),node_id''', (task_id,)))
            assert tuple(row[0] for row in rows) == expected and all(row[1] == 1 for row in rows)
            assert [idx for idx, row in enumerate(rows, 1) if row[2]] == [7]
            assert [idx for idx, row in enumerate(rows, 1) if row[3]] == [5]
            assert rows[4][4:] == (f'newest-{task_id}', 'problem-worker') and rows[7][4:] == (None, None)
            statuses = conn.execute("SELECT status FROM orchestration_search_docs WHERE task_id=? AND entity_kind='NODE' ORDER BY length(entity_id),entity_id", (task_id,))
            assert tuple(s for s, in statuses) == expected
    for task_id in ('T', 'Other'):
        digest = await service.digest(task_id)
        assert digest.needs_recheck == ('P7',) and f'@newest-{task_id}' in digest.digest_markdown
        assert (await service.inspect(task_id, 'P10')).node.merged_into_node_id == 'P9'
        assert [n.node_id for n in await service.list_nodes(task_id, 'P1', ('DONE',))] == ['P8']
        assert (await service.search(task_id, 'P8', ('NODE',), ('DONE',)))[0].status == 'DONE'
        before = await service.inspect(task_id, 'P8')
        await service.apply(task_id, 'owner', m.PlanCommand(rationale='keep history', ops=(
            m.PlanOp(op_type='REVISE', node_id='P8', expected_revision=1, status='TODO'),)))
        after = await service.inspect(task_id, 'P8')
        assert after.node.status == 'TODO' and after.node.revision == 2 and after.assignments == before.assignments
        assert after.output_claims == before.output_claims and after.output_artifacts == before.output_artifacts
        custom = await service.apply(task_id, 'owner', replace(bind, node_id='P2', agent_definition_id='custom-reviewer', child_agent_instance_id='auditor'))
        assert custom.assignment_id == 'R4'
        await service.apply(task_id, 'owner', m.AdjudicateCommand(action='SETTLE_ASSIGNMENT', assignment_id='R4', verdict='SOLVED'))
        assert any(p.agent_definition_id == 'custom-reviewer' for p in (await service.digest(task_id)).worker_profiles)


@pytest.mark.asyncio
async def test_five_state_partial_schema_only_adds_missing_columns(tmp_path):
    service = TaskOrchestrationFactory.create(data_dir_accessor=lambda: tmp_path)
    await service.apply('T', 'owner', charter())
    with sqlite3.connect(tmp_path / 'task_orchestration.db') as conn:
        conn.execute('ALTER TABLE problem_nodes DROP COLUMN needs_recheck')
        page = conn.execute("SELECT rootpage FROM sqlite_master WHERE name='problem_nodes'").fetchone()
        storage._init_task_orchestration_schema(conn)
        storage._init_task_orchestration_schema(conn)
        assert page == conn.execute("SELECT rootpage FROM sqlite_master WHERE name='problem_nodes'").fetchone()
        assert conn.execute('SELECT revision,needs_recheck,status FROM problem_nodes').fetchone() == (1, 0, 'TODO')


@pytest.mark.asyncio
async def test_v2_to_v3_sqlite_migration_atomic_idempotent_and_restart_reload(tmp_path):
    service = TaskOrchestrationFactory.create(data_dir_accessor=lambda: tmp_path)
    await service.apply('T', 'owner', replace(
        charter(),
        invariants=(m.CharterInvariant('I1', 'T1 only rule', 'HARD'),),
        acceptance_criteria=(m.AcceptanceCriterion('AC1', 'T1 done', 'pytest'),),
    ))
    await service.apply('T', 'owner', m.PlanCommand(ops=(m.PlanOp(op_type='CREATE', parent_node_id='P1', statement='Old v2 child'),), rationale='seed'))
    path = tmp_path / 'task_orchestration.db'
    # Downgrade DB back to a genuine v2 schema (without task_tracks, global_invariants_json, problem_nodes.track_id, or 'T' counter).
    with sqlite3.connect(path) as conn:
        conn.execute('PRAGMA foreign_keys=ON')
        conn.execute('DROP INDEX IF EXISTS ix_problem_nodes_3')
        conn.execute('DROP INDEX IF EXISTS ix_task_tracks_0')
        conn.execute('DROP TABLE task_tracks')
        conn.execute('ALTER TABLE task_charters DROP COLUMN global_invariants_json')
        conn.execute('ALTER TABLE problem_nodes DROP COLUMN track_id')
        conn.execute("DELETE FROM orchestration_id_counters WHERE entity_prefix='T'")
        conn.commit()
        # Rollback check on authorizer failure
        conn.set_authorizer(lambda op, table, *_: sqlite3.SQLITE_DENY if (op, table) == (sqlite3.SQLITE_UPDATE, 'orchestration_digests') else sqlite3.SQLITE_OK)
        with pytest.raises(sqlite3.DatabaseError):
            storage._init_task_orchestration_schema(conn)
        conn.set_authorizer(None)
        assert not conn.execute("SELECT 1 FROM sqlite_master WHERE name='task_tracks'").fetchone()
        # Idempotent migration
        for _ in range(2):
            storage._init_task_orchestration_schema(conn)
        assert list(conn.execute('PRAGMA foreign_key_check')) == []
        assert conn.execute("SELECT track_id,status FROM task_tracks WHERE task_id='T'").fetchall() == [('T1', 'ACTIVE')]
        assert conn.execute("SELECT DISTINCT track_id FROM problem_nodes WHERE task_id='T'").fetchall() == [('T1',)]
        assert conn.execute("SELECT next_val FROM orchestration_id_counters WHERE task_id='T' AND entity_prefix='T'").fetchone() == (2,)
    # Simulate process restart with fresh service instance
    restarted = TaskOrchestrationFactory.create(data_dir_accessor=lambda: tmp_path)
    d1 = await restarted.digest('T')
    assert len(d1.tracks) == 1 and d1.tracks[0].track_id == 'T1' and d1.tracks[0].root_node_ids == ('P1',)
    t2 = await restarted.apply('T', 'owner', m.CharterCommand(
        action='ADD_TRACK', title='Second track', objective='Independent T2',
        in_scope=('t2',), acceptance_criteria=(m.AcceptanceCriterion('AC2', 'T2 done', 'test'),), rationale='after restart',
    ))
    assert t2.track_id == 'T2'
    wo_t2 = (await restarted.apply('T', 'owner', m.BindCommand(action='BIND', node_id=t2.node_ids[0], role='EXECUTE', agent_definition_id='problem-worker'))).work_order_markdown
    assert 'Independent T2' in wo_t2 and 'T1 only rule' not in wo_t2 and 'AC1' not in wo_t2
    assert {n.node_id for n in await restarted.list_nodes('T', track_id='T2')} == {t2.node_ids[0]}
