"""Atomic graph evolution with the real short-connection repository (no in-memory DB mock)."""
from dataclasses import replace

import pytest

from agent_runtime.task_orchestration import models as m
from agent_runtime.task_orchestration.task_orchestration_factory import TaskOrchestrationFactory

pytestmark = pytest.mark.asyncio


def charter(**changes):
    return replace(m.CharterCommand(action='INIT', title='Delivery', objective='Ship', in_scope=('tests',), out_of_scope=(),
        invariants=(), acceptance_criteria=(m.AcceptanceCriterion('AC1', 'Verified', 'test'),),
        guardrails=m.Guardrails(), rationale='start'), **changes)


class Task:
    def __init__(self, service, task='task'):
        self.service, self.task = service, task

    async def write(self, command):
        return await self.service.apply(self.task, 'parent', command)

    async def plan(self, *ops):
        return await self.write(m.PlanCommand(ops=tuple(ops), rationale='plan change'))

    async def inspect(self, nid):
        return await self.service.inspect(self.task, nid, 3)

    async def state(self, nid):
        return (await self.inspect(nid)).node.status

    async def run(self, nid, verdict='SOLVED', **kwargs):
        bound = await self.write(m.BindCommand(action='BIND', node_id=nid, role='EXECUTE', agent_definition_id='problem-worker', child_agent_instance_id='worker'))
        return await self.write(m.AdjudicateCommand(action='SETTLE_ASSIGNMENT', assignment_id=bound.assignment.assignment_id,
                                                    verdict=verdict, resolution_summary=verdict, **kwargs))


def create(parent='P1', name='step', **kwargs):
    return m.PlanOp(op_type='CREATE', parent_node_id=parent, statement=name, **kwargs)


def link(source, dest, relation='BLOCKS'):
    return m.PlanOp(op_type='LINK', from_node_id=source, to_node_id=dest, relation=relation)


@pytest.fixture
def task(tmp_path):
    return Task(TaskOrchestrationFactory.create(data_dir_accessor=lambda: tmp_path))


async def test_large_graph_digest_projections_and_rollback(task):
    await task.write(charter())
    with pytest.raises(ValueError, match='AMEND'):
        await task.write(charter())
    assert (await task.inspect('P1')).approaches[0].approach_id == 'A1'
    result = await task.plan(create(temp_ref='$left'), create(temp_ref='$right'), create('$right', temp_ref='$leaf'), link('$left', '$right'))
    assert result.ref_map == {'$left': 'P2', '$right': 'P3', '$leaf': 'P4'}
    assert result.newly_ready_node_ids == ('P2',) and result.newly_ready_to_close_node_ids == ()
    assert {(c.node_id, c.previous_status, c.status) for c in result.status_changes} == {
        ('P1', 'READY', 'IN_PROGRESS'), ('P2', None, 'READY'), ('P3', None, 'BLOCKED'), ('P4', None, 'BLOCKED')}
    assert await task.state('P4') == 'BLOCKED'  # inherit the ancestor's live dependency
    seq = (await task.service.events(task.task))[-1].seq
    for back in (link('P3', 'P2'), link('P4', 'P2'), link('P3', 'P4'), link('P4', 'P3'), link('P2', 'P2')):
        with pytest.raises(ValueError):
            await task.plan(create(name='rolled-back'), back)
        assert (await task.service.events(task.task))[-1].seq == seq
    assert not await task.service.search(task.task, 'rolled-back', ('NODE',))
    nodes = (await task.plan(*(create(name='x' * 2000, priority=i + 1) for i in range(50)))).node_ids
    assert nodes[0] == 'P5' and len(nodes) == 50
    digest = await task.service.digest(task.task)
    assert len(digest.tree) <= 24 and len(digest.ready_candidates) == 15
    assert len(digest.digest_markdown.encode()) <= 6000
    assert 'P3' not in {n.node_id for n in digest.ready_candidates}
    with pytest.raises(ValueError, match='strand'):
        await task.plan(m.PlanOp(op_type='ABANDON', node_id='P2'))
    await task.plan(m.PlanOp(op_type='ABANDON', node_id='P2'), m.PlanOp(op_type='UNLINK', edge_id='E1'))
    assert await task.state('P4') == 'READY'
    assert await task.state('P2') == 'ABANDONED'
    other = Task(task.service, 'other')
    assert (await other.write(charter())).node_ids == ('P1',)
    assert not await other.service.search('other', nodes[0], ('NODE',))


async def test_evidence_lineage_amend_and_dirty_ancestor(task):
    await task.write(charter())
    await task.plan(create(temp_ref='$first'), create(temp_ref='$second'), link('$first', '$second'))
    settled = await task.run('P2', artifacts_to_record=(m.ArtifactDraft(kind='TEST_LOG', uri='log:1', summary='passing'),),
        claims_to_record=(m.ClaimDraft(claim_type='FACT', status='VERIFIED', statement='passing', evidence_artifact_ids=('F1',)),))
    assert settled.claim_ids == ('C1',) and settled.artifact_ids == ('F1',)
    snapshot = await task.inspect('P2')
    assert snapshot.output_claims[0].source_assignment_id == snapshot.output_artifacts[0].produced_by_assignment_id == 'R1'
    assert snapshot.outgoing_edges[0].status == 'SATISFIED' and await task.state('P3') == 'READY'
    await task.plan(m.PlanOp(op_type='AMEND', node_id='P3', assumed_claim_ids=('C1',)))
    await task.run('P3')
    assert await task.state('P1') == 'READY_TO_CLOSE'
    close = m.AdjudicateCommand(action='CLOSE_PARENT', node_id='P1', resolution_summary='delivered', mark_acceptance_criteria_ids=('AC1',))
    with pytest.raises(ValueError, match='VERIFIED'):
        await task.write(close)
    assert await task.state('P1') == 'READY_TO_CLOSE'
    await task.write(replace(close, promoted_claim_ids=('C1',)))
    root = await task.inspect('P1')
    assert root.node.output_claim_ids == ('C1',) and root.output_claims[0].source_node_id == 'P2'
    assert root.output_claims[0].source_assignment_id == 'R1'
    folded = await task.service.digest(task.task)
    assert folded.acceptance_met == 1 and [(n.node_id, n.statement) for n in folded.tree] == [('P1', 'delivered')]
    await task.write(charter(action='AMEND', title='new title', acceptance_criteria=(m.AcceptanceCriterion('AC1', 'Verified', 'manual review'),)))
    assert (await task.service.events(task.task))[-1].event_type == 'CHARTER_AMENDED'
    assert (await task.service.digest(task.task)).acceptance_met == 1
    await task.write(charter(action='AMEND', acceptance_criteria=(m.AcceptanceCriterion('AC1', 'different', 'test'),)))
    assert (await task.service.digest(task.task)).acceptance_met == 0
    await task.write(m.AdjudicateCommand(action='MANAGE_CLAIM', claim_op='INVALIDATE', claim_id='C1'))
    assert await task.state('P3') == await task.state('P1') == 'NEEDS_RECHECK'
    with pytest.raises(ValueError):
        await task.plan(create(assumed_claim_ids=('C1',)))


async def test_reopen_satisfied_edge_dirties_solved_dependent(task):
    await task.write(charter())
    await task.plan(create(), create(), link('P2', 'P3'))
    await task.run('P2')
    await task.run('P3')
    await task.write(m.AdjudicateCommand(action='CLOSE_PARENT', node_id='P1', resolution_summary='done'))
    await task.plan(m.PlanOp(op_type='REOPEN', node_id='P2'))
    assert await task.state('P1') == 'IN_PROGRESS'
    assert await task.state('P3') == 'NEEDS_RECHECK'
    assert (await task.inspect('P3')).incoming_edges[0].status == 'ACTIVE'


async def test_pivot_depth_and_merge(task):
    await task.write(charter(guardrails=m.Guardrails(max_problem_depth=2)))
    await task.plan(create(), create('P2'))
    with pytest.raises(ValueError, match='depth'):
        await task.plan(create('P3'))
    pivot = await task.plan(m.PlanOp(op_type='PIVOT_APPROACH', node_id='P1', abandon_reason='invalid design', strategy_summary='new approach',
                                     children=(m.NodeDraft(statement='one'), m.NodeDraft(statement='duplicate'), m.NodeDraft(statement='dependent'))))
    assert pivot.claim_ids == ('C1',) and await task.state('P3') == 'ABANDONED'
    root = await task.inspect('P1')
    assert root.output_claims[0].claim_type == 'PITFALL' and root.output_claims[0].status == 'VERIFIED'
    assert [a.status for a in root.approaches] == ['ABANDONED', 'ACTIVE']
    await task.plan(link('P5', 'P6'), link('P5', 'P4'), m.PlanOp(op_type='MERGE', node_id='P5', target_node_id='P4'))
    assert (await task.inspect('P5')).node.merged_into_node_id == 'P4'
    assert [(e.from_node_id, e.to_node_id) for e in (await task.inspect('P6')).incoming_edges if e.status == 'ACTIVE'] == [('P4', 'P6')]


async def test_any_child_archives_alternatives_but_not_live_or_stranded_work(task):
    await task.write(charter())
    await task.plan(m.PlanOp(op_type='SPLIT', node_id='P1', completion_rule='ANY_CHILD', children=(m.NodeDraft(statement='probe'), m.NodeDraft(statement='spare'))))
    await task.run('P2')
    assert await task.state('P1') == 'READY_TO_CLOSE'
    bound = await task.write(m.BindCommand(action='BIND', node_id='P3', role='EXECUTE', agent_definition_id='Scout'))
    assert await task.state('P1') == 'IN_PROGRESS'
    await task.write(m.BindCommand(action='CANCEL', assignment_id=bound.assignment.assignment_id, reason='unused'))
    await task.write(m.AdjudicateCommand(action='CLOSE_PARENT', node_id='P1', resolution_summary='probe succeeded'))
    assert (await task.inspect('P3')).node.resolution_summary == 'sibling_satisfied_any_child'
    assert await task.state('P3') == 'ABANDONED'


async def test_any_child_closure_refuses_to_strand_external_work(task):
    await task.write(charter())
    await task.plan(create(), create(), m.PlanOp(op_type='SPLIT', node_id='P2', completion_rule='ANY_CHILD',
                    children=(m.NodeDraft(statement='winner'), m.NodeDraft(statement='alternative'))), link('P5', 'P3'))
    await task.run('P4')
    close = m.AdjudicateCommand(action='CLOSE_PARENT', node_id='P2', resolution_summary='one solution')
    before = (await task.service.events(task.task))[-1].seq
    with pytest.raises(ValueError, match='strand'):
        await task.write(close)
    assert not await task.service.events(task.task, before)
    assert await task.state('P5') == 'READY' and await task.state('P2') == 'READY_TO_CLOSE'
    await task.plan(m.PlanOp(op_type='UNLINK', edge_id='E1'))
    await task.write(close)
    assert await task.state('P5') == 'ABANDONED'


async def test_pivot_cannot_close_using_a_historical_solution_and_merge_preserves_subtree(task):
    await task.write(charter())
    await task.plan(create(), create(), create('P2'), create('P4'))
    await task.plan(m.PlanOp(op_type='MERGE', node_id='P2', target_node_id='P3'))
    assert (await task.inspect('P5')).node.ancestor_path == ('P1', 'P3', 'P4')
    await task.run('P5')
    await task.plan(m.PlanOp(op_type='PIVOT_APPROACH', node_id='P4', abandon_reason='different criterion'))
    with pytest.raises(ValueError, match='not ready'):
        await task.write(m.AdjudicateCommand(action='CLOSE_PARENT', node_id='P4', resolution_summary='old result'))
    assert 'P4' in {n.node_id for n in (await task.service.digest(task.task)).ready_candidates}
    await task.run('P4')


async def test_settle_honors_new_block_on_ancestor(task):
    await task.write(charter())
    await task.plan(create(), create(), create('P2'))
    await task.write(m.BindCommand(action='BIND', node_id='P4', role='EXECUTE', agent_definition_id='problem-worker', child_agent_instance_id='w'))
    await task.plan(link('P3', 'P2'))
    with pytest.raises(ValueError, match='blocked'):
        await task.write(m.AdjudicateCommand(action='SETTLE_ASSIGNMENT', assignment_id='R1', verdict='SOLVED', resolution_summary='done'))
    assert (await task.inspect('P4')).assignments[0].status == 'RUNNING'


async def test_reopen_abandoned_is_visible_on_current_route_and_all_children_really_means_all(task):
    await task.write(charter())
    await task.plan(create(), create())
    await task.run('P2')
    await task.plan(m.PlanOp(op_type='ABANDON', node_id='P3'))
    assert await task.state('P1') == 'IN_PROGRESS'
    with pytest.raises(ValueError, match='not ready'):
        await task.write(m.AdjudicateCommand(action='CLOSE_PARENT', node_id='P1', resolution_summary='premature'))
    reopened = await task.plan(m.PlanOp(op_type='REOPEN', node_id='P3'))
    assert reopened.newly_ready_node_ids == ('P3',)
    await task.plan(m.PlanOp(op_type='PIVOT_APPROACH', node_id='P1', abandon_reason='new plan',
                             children=(m.NodeDraft(statement='alternative'),)))
    await task.plan(m.PlanOp(op_type='REOPEN', node_id='P3'))
    root = await task.inspect('P1')
    assert (await task.inspect('P3')).node.approach_id == next(a.approach_id for a in root.approaches if a.status == 'ACTIVE')
    assert any(n.node_id == 'P3' for n in (await task.service.digest(task.task)).ready_candidates)


async def test_unlock_and_close_details_are_net_of_the_whole_batch(task):
    await task.write(charter())
    await task.plan(create(), create(), create(), link('P2', 'P3'))
    await task.run('P4')
    unlocked = await task.plan(m.PlanOp(op_type='UNLINK', edge_id='E1'))
    assert unlocked.newly_ready_node_ids == ('P3',)
    closed = await task.plan(m.PlanOp(op_type='MERGE', node_id='P2', target_node_id='P4'),
                             m.PlanOp(op_type='MERGE', node_id='P3', target_node_id='P4'))
    assert closed.newly_ready_to_close_node_ids == ('P1',)
    assert not closed.newly_ready_node_ids


async def test_no_tentative_or_invalid_evidence_can_mark_criterion_met(task):
    await task.write(charter())
    await task.plan(create())
    await task.run('P2', claims_to_record=(m.ClaimDraft(claim_type='FACT', statement='Tentative'),))
    close = m.AdjudicateCommand(action='CLOSE_PARENT', node_id='P1', resolution_summary='try',
                                promoted_claim_ids=('C1',), mark_acceptance_criteria_ids=('AC1',))
    with pytest.raises(ValueError, match='VERIFIED'):
        await task.write(close)
    assert (await task.inspect('P1')).node.output_claim_ids == ()
    await task.write(m.AdjudicateCommand(action='MANAGE_CLAIM', claim_op='INVALIDATE', claim_id='C1'))
    with pytest.raises(ValueError, match='no longer'):
        await task.write(replace(close, mark_acceptance_criteria_ids=()))


async def test_turn_digest_whiteboard_claims_invariants_and_legacy_payload_compat(task):
    from agent_runtime.task_orchestration.infrastructure.sqlite_task_orchestration_repository import DIGEST
    await task.write(charter(
        invariants=(m.CharterInvariant('I1', 'Never break API contract', 'HARD'), m.CharterInvariant('I2', 'Prefer concise logs', 'SOFT')),
        acceptance_criteria=(m.AcceptanceCriterion('AC1', 'Auth passes', 'pytest'), m.AcceptanceCriterion('AC2', 'Docs synced', 'verify')),
    ))
    await task.plan(create(name='Auth module', owned_paths=('src/auth',)), create(name='API docs', owned_paths=('docs/api',)))
    await task.run('P2', claims_to_record=(
        m.ClaimDraft(claim_type='DECISION', status='VERIFIED', statement='Use JWT RS256', scope_tags=('auth',)),
        m.ClaimDraft(claim_type='PITFALL', status='VERIFIED', statement='Avoid blocking key load on event loop', scope_tags=('auth',)),
        m.ClaimDraft(claim_type='HYPOTHESIS', status='VERIFIED', statement='Maybe cache keys', scope_tags=('auth',)),
        m.ClaimDraft(claim_type='FACT', status='TENTATIVE', statement='Unverified note', scope_tags=('auth',)),
    ))
    d = await task.service.digest(task.task)
    assert [c.id for c in d.unmet_acceptance] == ['AC1', 'AC2']
    assert d.hard_invariants == ('I1: Never break API contract',)
    assert [(c.claim_id, c.claim_type) for c in d.active_claims] == [('C2', 'PITFALL'), ('C1', 'DECISION')]
    assert d.ready_candidates[0].owned_paths == ('docs/api',)
    assert '## HARD Invariants' in d.digest_markdown and '## Unmet Acceptance' in d.digest_markdown
    assert '## Active Verified Claims' in d.digest_markdown and '## Tree (depth ≤ 2)' in d.digest_markdown
    assert 'P3(API docs)[docs/api]' in d.digest_markdown and len(d.digest_markdown.encode('utf-8')) <= 6000
    # Legacy payload without newly added optional fields must still deserialize cleanly.
    legacy = '{"title":"T","objective":"O","charter_version":1,"acceptance_met":0,"acceptance_total":1,"inbox_alerts":{"awaiting_adjudication_or_released":[],"impacted_running_assignments":[],"circuit_breaker_nodes":[]},"needs_recheck":[],"blocked":[],"ready_to_close":[],"tree":[{"node_id":"P1","parent_node_id":null,"depth":0,"status":"READY","priority":100,"statement":"root"}],"ready_candidates":[],"running":[],"max_parallel_runs":4,"worker_profiles":[]}'
    parsed = DIGEST.validate_json(legacy)
    assert parsed.active_claims == () and parsed.unmet_acceptance == () and parsed.inbox_alerts.pending_steer_assignments == ()


async def test_amend_live_node_syncs_owned_paths_lock_and_pending_steer_alert(task):
    await task.write(charter())
    await task.plan(create(name='Backend', owned_paths=('src/a',)), create(name='Frontend', owned_paths=('src/b',)), create(name='Extra', owned_paths=('src/c',)))
    r1 = (await task.write(m.BindCommand(action='BIND', node_id='P2', role='EXECUTE', agent_definition_id='problem-worker', child_agent_instance_id='w1'))).assignment
    await task.write(m.BindCommand(action='BIND', node_id='P3', role='EXECUTE', agent_definition_id='problem-worker', child_agent_instance_id='w2'))
    # Expanding P2 owned_paths into P3's live path must be rejected.
    with pytest.raises(ValueError, match='Conflict'):
        await task.plan(m.PlanOp(op_type='AMEND', node_id='P2', owned_paths=('src/b/sub',), allow_amend_while_running=True))
    # Expanding P2 owned_paths into non-overlapping src/c updates the live assignment lock and raises pending steer alert.
    await task.plan(m.PlanOp(op_type='AMEND', node_id='P2', statement='Backend v2', owned_paths=('src/c',), allow_amend_while_running=True))
    d = await task.service.digest(task.task)
    assert [r.assignment_id for r in d.inbox_alerts.pending_steer_assignments] == [r1.assignment_id]
    assert f'Steer: {r1.assignment_id}' in d.digest_markdown
    assert 'P4' not in {n.node_id for n in d.ready_candidates}
    with pytest.raises(ValueError, match='Conflict'):
        await task.write(m.BindCommand(action='BIND', node_id='P4', role='EXECUTE', agent_definition_id='problem-worker', child_agent_instance_id='w3'))
    # MARK_SYNCED clears pending steer alert.
    await task.write(m.BindCommand(action='MARK_SYNCED', assignment_id=r1.assignment_id))
    assert not (await task.service.digest(task.task)).inbox_alerts.pending_steer_assignments


async def test_close_parent_diagnostics_and_direct_evidence_recording(task):
    await task.write(charter())
    with pytest.raises(ValueError, match=r'Parent is not ready to close.*no child nodes'):
        await task.write(m.AdjudicateCommand(action='CLOSE_PARENT', node_id='P1', resolution_summary='premature'))
    await task.plan(create(name='Single step'))
    await task.run('P2')
    closed = await task.write(m.AdjudicateCommand(
        action='CLOSE_PARENT',
        node_id='P1',
        resolution_summary='Integrated check done',
        artifacts_to_record=(m.ArtifactDraft(kind='REPORT', uri='report:1', summary='Integration summary'),),
        claims_to_record=(m.ClaimDraft(claim_type='FACT', status='VERIFIED', statement='Integrated check passed', evidence_artifact_ids=('F1',)),),
        mark_acceptance_criteria_ids=('AC1',),
    ))
    assert closed.artifact_ids == ('F1',) and closed.claim_ids == ('C1',)
    root = await task.inspect('P1')
    assert root.node.status == 'SOLVED'
    assert root.output_artifacts[0].artifact_id == 'F1' and root.output_claims[0].claim_id == 'C1'
    assert (await task.service.digest(task.task)).acceptance_met == 1
