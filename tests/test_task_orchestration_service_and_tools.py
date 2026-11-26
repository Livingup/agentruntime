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
        assert len(await service.list_nodes('T', 'P1', ('READY',), 'api')) == 12
        assert (await service.search('T', 'P12', ('NODE',)))[0].entity_id == 'P12'
        assert (await service.search('T', 'parallel', ('NODE',), ('READY',), 'api', 5))[0].summary.startswith('Parallel')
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
    worker = runtime.add('parent', 'w')
    runtime.add('parent', 'other-task', task='other')
    runtime.add('stranger', 'not-direct')
    service = TaskOrchestrationFactory.create(data_dir_accessor=lambda: tmp_path, runtime_gateway=runtime)
    async def write(c):
        return await service.apply('T', 'parent', c)
    await write(charter())
    plan = m.PlanCommand(ops=(m.PlanOp(op_type='CREATE', parent_node_id='P1', statement='Review', scope_tags=('api',)),), rationale='expand')
    await write(plan)
    bind = m.BindCommand(action='BIND', node_id='P2', role='EXECUTE', agent_definition_id='problem-worker')
    for child in ('not-direct', 'other-task', 'missing'):
        with pytest.raises(ValueError, match='direct child'):
            await write(replace(bind, child_agent_instance_id=child))
    run = (await write(bind)).assignment
    assert 'P2' in run.work_order_markdown and run.child_agent_instance_id is None
    await write(m.BindCommand(action='ATTACH_INSTANCE', assignment_id='R1', child_agent_instance_id='w'))
    amend = replace(plan, ops=(m.PlanOp(op_type='AMEND', node_id='P2', statement='review v2'),))
    with pytest.raises(ValueError, match='allow_amend'):
        await write(amend)
    steered = await write(replace(amend, ops=(replace(amend.ops[0], allow_amend_while_running=True),)))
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
    with pytest.raises(ValueError, match='independent'):
        await write(replace(bind, role='VERIFY', child_agent_instance_id='w'))
    auditor = await write(replace(bind, role='VERIFY'))
    with pytest.raises(ValueError, match='independent'):
        await write(m.BindCommand(action='ATTACH_INSTANCE', assignment_id=auditor.assignment.assignment_id, child_agent_instance_id='w'))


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
    for nid in ('P3', 'P5'):
        with pytest.raises(ValueError, match='Conflict'):
            await write(replace(bind, node_id=nid, child_agent_instance_id='two'))
    assert [n.node_id for n in (await service.digest('T')).ready_candidates] == ['P4']
    await write(replace(bind, node_id='P4', child_agent_instance_id='two'))
    with pytest.raises(ValueError, match='max_parallel'):
        await write(replace(bind, node_id='P5', child_agent_instance_id='three'))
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
        assert len(schemas) == 6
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
    assert all(text in order for text in ('R1', 'P2', 'P1: Coordinate', 'HARD', 'owned_paths', 'codebase-rag', '交卷模板'))
    solved = await execute('adjudicate', action='SETTLE_ASSIGNMENT', assignment_id='R1', verdict='SOLVED', resolution_summary='Tested',
                           claims_to_record=[{'claim_type': 'FACT', 'statement': 'Passed', 'status': 'VERIFIED'}])
    assert solved.success, solved.error_message
    assert (await execute('adjudicate', action='CLOSE_PARENT', node_id='P1', resolution_summary='Done',
                          promoted_claim_ids=['C1'], mark_acceptance_criteria_ids=['AC'])).success
    assert (await execute('get_digest', mode='inspect_node', node_id='P1')).output['output_claims'][0]['source_node_id'] == 'P2'
    assert (await execute('get_digest')).output['acceptance_met'] == 1
    assert (await execute('search', query='Integration', scopes=['NODE'])).output['matches'][0]['entity_id'] == 'P2'


def test_role_editor_http_catalog_and_all_six_wire_contracts():
    names = {f'orchestration_{n}' for n in ('get_digest', 'search', 'manage_charter', 'mutate_plan', 'bind_assignment', 'adjudicate')}
    app = FastAPI()
    app.include_router(create_local_tool_router(LocalToolFactory.create()), prefix='/api/tools')
    prefix = ['call_id', 'problem_id', 'type']
    required_fields = {'get_digest': [], 'search': ['query', 'scopes'],
                       'manage_charter': ['action', 'title', 'objective', 'in_scope', 'acceptance_criteria', 'guardrails', 'rationale'],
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
            assert detail['public'] and len(detail['schemas']) == 6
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
                    assert props['title']['maxLength'] == 200
                    gs = props['guardrails']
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
