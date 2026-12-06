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
    repeated = await task.write(charter(title='must not overwrite'))
    assert repeated.version == 1 and any('AMEND' in w for w in repeated.warnings)
    assert len(await task.service.events(task.task)) == 1 and (await task.service.digest(task.task)).title == 'Delivery'
    assert (await task.inspect('P1')).approaches[0].approach_id == 'A1'
    result = await task.plan(create(temp_ref='$left'), create(temp_ref='$right'), create('$right', temp_ref='$leaf'), link('$left', '$right'))
    assert result.ref_map == {'$left': 'P2', '$right': 'P3', '$leaf': 'P4'}
    assert result.newly_ready_node_ids == ('P2',) and result.newly_ready_to_close_node_ids == ()
    assert {(c.node_id, c.previous_status, c.status) for c in result.status_changes} == {
        ('P1', 'TODO', 'DOING'), ('P2', None, 'TODO'), ('P3', None, 'DOING'), ('P4', None, 'BLOCKED')}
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
    retired = await task.plan(m.PlanOp(op_type='ABANDON', node_id='P2'))
    assert any('Waived BLOCKS E1' in w for w in retired.warnings)
    assert (await task.inspect('P2')).outgoing_edges[0].status == 'WAIVED'
    assert await task.state('P4') == 'TODO'
    assert await task.state('P2') == 'CANCELLED'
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
    assert snapshot.outgoing_edges[0].status == 'SATISFIED' and await task.state('P3') == 'TODO'
    await task.plan(m.PlanOp(op_type='AMEND', node_id='P3', assumed_claim_ids=('C1',)))
    await task.run('P3')
    assert await task.state('P1') == 'DOING' and '[可收口]' in (await task.service.digest(task.task)).digest_markdown
    close = m.AdjudicateCommand(action='CLOSE_PARENT', node_id='P1', resolution_summary='delivered', mark_acceptance_criteria_ids=('AC1',))
    closed = await task.write(close)
    assert (await task.service.digest(task.task)).acceptance_met == 0 and await task.state('P1') == 'DONE'
    assert any('未点亮：缺少 VERIFIED 证据' in w for w in closed.warnings)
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
    for nid in ('P3', 'P1'):
        item = (await task.inspect(nid)).node
        assert item.status == 'DONE' and item.needs_recheck
    assert any('no longer a usable claim' in w for w in (await task.plan(create(assumed_claim_ids=('C1',)))).warnings)


async def test_reopen_satisfied_edge_dirties_solved_dependent(task):
    await task.write(charter())
    await task.plan(create(), create(), link('P2', 'P3'))
    await task.run('P2')
    await task.run('P3')
    await task.write(m.AdjudicateCommand(action='CLOSE_PARENT', node_id='P1', resolution_summary='done'))
    await task.plan(m.PlanOp(op_type='REOPEN', node_id='P2'))
    assert await task.state('P1') == 'DOING'
    dependent = (await task.inspect('P3')).node
    assert dependent.status == 'DONE' and dependent.needs_recheck
    assert (await task.inspect('P3')).incoming_edges[0].status == 'ACTIVE'


async def test_pivot_depth_and_merge(task):
    await task.write(charter(guardrails=m.Guardrails(max_problem_depth=2)))
    await task.plan(create(), create('P2'))
    assert any('max_problem_depth' in w for w in (await task.plan(create('P3'))).warnings)
    pivot = await task.plan(m.PlanOp(op_type='PIVOT_APPROACH', node_id='P1', abandon_reason='invalid design', strategy_summary='new approach',
                                     children=(m.NodeDraft(statement='one'), m.NodeDraft(statement='duplicate'), m.NodeDraft(statement='dependent'))))
    assert pivot.claim_ids == ('C1',) and await task.state('P3') == 'CANCELLED'
    root = await task.inspect('P1')
    assert root.output_claims[0].claim_type == 'PITFALL' and root.output_claims[0].status == 'VERIFIED'
    assert [a.status for a in root.approaches] == ['ABANDONED', 'ACTIVE']
    target, source, dependent = pivot.node_ids
    await task.plan(link(source, dependent), link(source, target), m.PlanOp(op_type='MERGE', node_id=source, target_node_id=target))
    assert (await task.inspect(source)).node.merged_into_node_id == target
    assert [(e.from_node_id, e.to_node_id) for e in (await task.inspect(dependent)).incoming_edges if e.status == 'ACTIVE'] == [(target, dependent)]


@pytest.mark.parametrize('source,dest', [('P2', 'P3'), ('P3', 'P2')])
async def test_merge_warns_once_for_collapsed_block_but_not_transferred_edges(task, source, dest):
    await task.write(charter())
    await task.plan(create(), create(), create(), create(), link(source, dest),
                    link('P2', 'P4'), link('P5', 'P2'), link(source, dest, 'SOFT_REQUIRES'))
    result = await task.plan(m.PlanOp(op_type='MERGE', node_id='P2', target_node_id='P3'))
    assert result.warnings == (f'Waived BLOCKS E1: {source} -> {dest}',)
    old = await task.inspect('P2')
    assert {e.edge_id: e.status for e in (*old.incoming_edges, *old.outgoing_edges)} == dict.fromkeys(
        ('E1', 'E2', 'E3', 'E4'), 'WAIVED')
    target = await task.inspect('P3')
    assert {(e.from_node_id, e.to_node_id) for e in (*target.incoming_edges, *target.outgoing_edges)
            if e.status == 'ACTIVE'} == {('P3', 'P4'), ('P5', 'P3')}


async def test_any_child_archives_alternatives_but_not_live_or_stranded_work(task):
    await task.write(charter())
    await task.plan(m.PlanOp(op_type='SPLIT', node_id='P1', completion_rule='ANY_CHILD', children=(m.NodeDraft(statement='probe'), m.NodeDraft(statement='spare'))))
    await task.run('P2')
    assert await task.state('P1') == 'DOING'
    bound = await task.write(m.BindCommand(action='BIND', node_id='P3', role='EXECUTE', agent_definition_id='Scout'))
    assert await task.state('P1') == 'DOING'
    await task.write(m.BindCommand(action='CANCEL', assignment_id=bound.assignment.assignment_id, reason='unused'))
    await task.write(m.AdjudicateCommand(action='CLOSE_PARENT', node_id='P1', resolution_summary='probe succeeded'))
    assert (await task.inspect('P3')).node.resolution_summary == 'sibling_satisfied_any_child'
    assert await task.state('P3') == 'CANCELLED'


async def test_any_child_closure_waives_stranded_external_dependency(task):
    await task.write(charter())
    await task.plan(create(), create(), m.PlanOp(op_type='SPLIT', node_id='P2', completion_rule='ANY_CHILD',
                    children=(m.NodeDraft(statement='winner'), m.NodeDraft(statement='alternative'))), link('P5', 'P3'))
    await task.run('P4')
    close = m.AdjudicateCommand(action='CLOSE_PARENT', node_id='P2', resolution_summary='one solution')
    result = await task.write(close)
    assert any('P5' in w for w in result.warnings) and any('E1' in w for w in result.warnings)
    assert await task.state('P2') == 'DONE' and await task.state('P5') == 'CANCELLED'
    assert await task.state('P3') == 'TODO'


async def test_pivot_cannot_close_using_a_historical_solution_and_merge_preserves_subtree(task):
    await task.write(charter())
    await task.plan(create(), create(), create('P2'), create('P4'))
    await task.plan(m.PlanOp(op_type='MERGE', node_id='P2', target_node_id='P3'))
    assert (await task.inspect('P5')).node.ancestor_path == ('P1', 'P3', 'P4')
    await task.run('P5')
    await task.plan(m.PlanOp(op_type='PIVOT_APPROACH', node_id='P4', abandon_reason='different criterion'))
    closed = await task.write(m.AdjudicateCommand(action='CLOSE_PARENT', node_id='P4', resolution_summary='explicit'))
    assert any('no child nodes' in w for w in closed.warnings) and await task.state('P4') == 'DONE'
    await task.run('P4')


async def test_settle_honors_new_block_on_ancestor(task):
    await task.write(charter())
    await task.plan(create(), create(), create('P2'))
    await task.write(m.BindCommand(action='BIND', node_id='P4', role='EXECUTE', agent_definition_id='problem-worker', child_agent_instance_id='w'))
    await task.plan(link('P3', 'P2'))
    result = await task.write(m.AdjudicateCommand(action='SETTLE_ASSIGNMENT', assignment_id='R1', verdict='SOLVED', resolution_summary='done'))
    assert any('blocked' in warning for warning in result.warnings)
    assert (await task.inspect('P4')).assignments[0].status == 'ADJUDICATED' and await task.state('P4') == 'DONE'


async def test_reopen_abandoned_is_visible_on_current_route_and_all_children_really_means_all(task):
    await task.write(charter())
    await task.plan(create(), create())
    await task.run('P2')
    await task.plan(m.PlanOp(op_type='ABANDON', node_id='P3'))
    assert await task.state('P1') == 'DOING'
    await task.write(m.AdjudicateCommand(action='CLOSE_PARENT', node_id='P1', resolution_summary='explicit'))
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
    assert closed.newly_ready_to_close_node_ids == () and any('reopened target P4' in w for w in closed.warnings)
    assert await task.state('P4') == 'DOING'
    assert not closed.newly_ready_node_ids


async def test_no_tentative_or_invalid_evidence_can_mark_criterion_met(task):
    await task.write(charter())
    await task.plan(create())
    await task.run('P2', claims_to_record=(m.ClaimDraft(claim_type='FACT', statement='Tentative'),))
    close = m.AdjudicateCommand(action='CLOSE_PARENT', node_id='P1', resolution_summary='try',
                                promoted_claim_ids=('C1',), mark_acceptance_criteria_ids=('AC1',))
    partial = await task.write(replace(close, artifacts_to_record=(m.ArtifactDraft(kind='REPORT', uri='draft:1', summary='work recorded'),)))
    assert any('AC1 未点亮：缺少 VERIFIED 证据' in w for w in partial.warnings)
    root = await task.inspect('P1')
    assert root.node.output_claim_ids == ('C1',) and root.node.status == 'DONE' and root.output_artifacts[0].uri == 'draft:1'
    assert (await task.service.digest(task.task)).acceptance_met == 0
    await task.write(m.AdjudicateCommand(action='MANAGE_CLAIM', claim_op='INVALIDATE', claim_id='C1'))
    ignored = await task.write(replace(close, mark_acceptance_criteria_ids=()))
    assert any('no longer' in w for w in ignored.warnings) and (await task.service.digest(task.task)).acceptance_met == 0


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
    overlap = await task.plan(m.PlanOp(op_type='AMEND', node_id='P2', owned_paths=('src/b/sub',)))
    assert any('Conflict' in w for w in overlap.warnings) and overlap.running_assignments_requiring_steer[0].assignment_id == 'R1'
    # Expanding P2 owned_paths into non-overlapping src/c updates the live assignment lock and raises pending steer alert.
    await task.plan(m.PlanOp(op_type='AMEND', node_id='P2', statement='Backend v2', owned_paths=('src/c',), allow_amend_while_running=True))
    d = await task.service.digest(task.task)
    assert [r.assignment_id for r in d.inbox_alerts.pending_steer_assignments] == [r1.assignment_id]
    assert f'Steer: {r1.assignment_id}' in d.digest_markdown
    assert 'P4' not in {n.node_id for n in d.ready_candidates}
    conflict = await task.write(m.BindCommand(action='BIND', node_id='P4', role='EXECUTE', agent_definition_id='problem-worker', child_agent_instance_id='w3'))
    assert conflict.assignment.status == 'RUNNING' and any('Conflict' in w for w in conflict.warnings)
    # MARK_SYNCED clears pending steer alert.
    await task.write(m.BindCommand(action='MARK_SYNCED', assignment_id=r1.assignment_id))
    assert not (await task.service.digest(task.task)).inbox_alerts.pending_steer_assignments


async def test_close_parent_diagnostics_and_direct_evidence_recording(task):
    await task.write(charter())
    import re
    early = await task.write(m.AdjudicateCommand(action='CLOSE_PARENT', node_id='P1', resolution_summary='explicit'))
    assert any(re.search(r'Parent is not ready to close.*no child nodes', w) for w in early.warnings)
    assert await task.state('P1') == 'DONE'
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
    assert root.node.status == 'DONE'
    assert root.output_artifacts[0].artifact_id == 'F1' and root.output_claims[0].claim_id == 'C1'
    assert (await task.service.digest(task.task)).acceptance_met == 1


STATES = ('TODO', 'DOING', 'BLOCKED', 'DONE', 'CANCELLED')


@pytest.mark.parametrize('source', STATES)
@pytest.mark.parametrize('destination', STATES)
async def test_every_explicit_transition_on_the_original_node(task, source, destination):
    from typing import get_args
    assert set(get_args(m.NodeStatus)) == set(STATES)
    await task.write(charter())
    await task.plan(create(status=source))
    first = (await task.inspect('P2')).node
    assert first.status == source and first.revision == 1
    for kind, before, after in [('REVISE', source, destination), ('AMEND', destination, source)]:
        await task.plan(m.PlanOp(op_type=kind, node_id='P2', status=after, assignee_instance_id='w',
            assignee_definition_id='reviewer', reason=f'{before} to {after}', expected_revision=first.revision))
        current = (await task.inspect('P2')).node
        assert (current.status, current.revision, current.assignee_instance_id, current.assignee_definition_id) == (after, first.revision + 1, 'w', 'reviewer')
        if after == 'DONE':
            assert not current.manual_block and not current.needs_recheck and not current.awaiting_verification
        first = current


async def test_cas_cycle_unknown_entity_and_root_protection_rollback_entire_batch(task):
    with pytest.raises(ValueError, match='charter'):
        await task.plan(create())
    await task.write(charter())
    await task.plan(create(), create(), link('P2', 'P3'))
    await task.run('P2', claims_to_record=(m.ClaimDraft(claim_type='FACT', statement='basis', status='VERIFIED'),))
    reservation = (await task.write(m.BindCommand(action='BIND', node_id='P2', role='EXECUTE', agent_definition_id='writer'))).assignment
    node_before = (await task.inspect('P2')).node
    digest_before = await task.service.digest(task.task)
    watermark = (await task.service.events(task.task))[-1].seq
    revise = m.PlanOp(op_type='REVISE', node_id='P2', execution_mode='restart', invalidate_verification=True)
    # The first operation allocates/cancels/invalidates before the second operation fails.
    for bad, error in [
        (replace(revise, expected_revision=node_before.revision), f'current revision={node_before.revision + 1}'),
        (replace(revise, invalidate_claim_ids=('C404',)), 'Unknown claim'),
        (m.PlanOp(op_type='AMEND', node_id='P404', reason='missing'), 'Unknown node'),
        (link('P3', 'P2'), '[Cc]ycle'),
        (m.PlanOp(op_type='ABANDON', node_id='P1'), 'root'),
        (m.PlanOp(op_type='MERGE', node_id='P1', target_node_id='P2'), 'root'),
    ]:
        with pytest.raises(ValueError, match=error):
            await task.plan(create(name='ghost'), revise, bad)
        assert (await task.inspect('P2')).node == node_before
        assert (await task.inspect('P2')).assignments[-1] == reservation
        assert (await task.inspect('P2')).output_claims[0].status == 'VERIFIED'
        assert await task.service.digest(task.task) == digest_before
        assert not await task.service.events(task.task, watermark)
        assert not await task.service.search(task.task, 'ghost', ('NODE',))
    assert (await task.plan(create())).node_ids == ('P4',)
    root_run = (await task.write(m.BindCommand(action='BIND', node_id='P1', role='EXECUTE', agent_definition_id='root-worker'))).assignment
    with pytest.raises(ValueError, match='root'):
        await task.write(m.BindCommand(action='CANCEL', assignment_id=root_run.assignment_id, reason='stop'))
    assert (await task.inspect('P1')).assignments[-1] == root_run


async def test_steer_restart_and_reopen_retains_running_then_drops_it(task):
    await task.write(charter())
    await task.plan(create(owned_paths=('old',)), create(), link('P2', 'P3'))
    bind = m.BindCommand(action='BIND', node_id='P2', role='EXECUTE', agent_definition_id='designer', child_agent_instance_id='i')
    r1 = (await task.write(bind)).assignment
    revised = await task.plan(m.PlanOp(op_type='REVISE', node_id='P2', scope_tags=('changed',), owned_paths=('new',)))
    assert revised.running_assignments_requiring_steer[0].assignment_id == r1.assignment_id
    current = await task.inspect('P2')
    assert 'new' in current.assignments[0].owned_paths and current.assignments[0].watch_scope_tags == ('changed',)
    assert current.node.status == 'DOING' and current.node.amended_event_seq > r1.last_synced_event_seq
    reopened = await task.plan(m.PlanOp(op_type='REOPEN', node_id='P2'))
    assert any('R1' in w for w in reopened.warnings) and await task.state('P2') == 'TODO'
    assert (await task.inspect('P2')).assignments[0].status == 'RUNNING'
    restarted = await task.plan(m.PlanOp(op_type='AMEND', node_id='P2', execution_mode='restart', status='BLOCKED'))
    assert restarted.cancelled_assignment_ids == ('R1',) and not restarted.running_assignments_requiring_steer
    item = await task.inspect('P2')
    assert item.node.manual_block and item.node.status == 'BLOCKED' and item.assignments[0].status == 'CANCELLED'
    assert (await task.write(bind)).warnings
    assert (await task.plan(m.PlanOp(op_type='REVISE', node_id='P2', execution_mode='restart'))).cancelled_assignment_ids == ('R2',)
    item = await task.inspect('P2')
    assert item.node.status == 'TODO' and not item.node.manual_block and not item.node.awaiting_verification


@pytest.mark.parametrize('historical_verdict,expected', [('REJECT_RETRY', 'TODO'), ('PARTIAL', 'TODO'), ('BLOCKED', 'BLOCKED')])
async def test_feedback_on_adjudicated_assignment_changes_node_not_history(task, historical_verdict, expected):
    await task.write(charter())
    await task.plan(create())
    await task.run('P2', verdict='VERIFYING')
    snapshot = await task.inspect('P2')
    digest = (await task.service.digest(task.task)).digest_markdown
    assert f'P2 [DOING r{snapshot.node.revision} 待验收 @worker]' in digest
    settled = await task.write(m.AdjudicateCommand(action='SETTLE_ASSIGNMENT', assignment_id='R1', verdict=historical_verdict,
        reject_reason='new requirement', claims_to_record=(m.ClaimDraft(claim_type='FACT', statement='feedback'),)))
    after = await task.inspect('P2')
    assert after.assignments == snapshot.assignments and settled.assignment == snapshot.assignments[0]
    assert after.node.revision == snapshot.node.revision + 1 and after.node.status == expected and not after.node.awaiting_verification
    assert after.output_claims[0].source_assignment_id == 'R1' and any('已终结' in w for w in settled.warnings)
    new = await task.write(m.BindCommand(action='BIND', node_id='P2', role='EXECUTE', agent_definition_id='writer'))
    assert new.assignment_id == 'R2'


async def test_request_changes_excludes_new_evidence_unfreezes_blocks_and_met(task):
    await task.write(charter())
    await task.plan(create(), create(), link('P2', 'P3'))
    verified = m.ClaimDraft(claim_type='FACT', statement='first test passed', status='VERIFIED')
    await task.run('P2', claims_to_record=(verified,), mark_acceptance_criteria_ids=('AC1',))
    before = await task.inspect('P2')
    cmd = m.AdjudicateCommand(action='REQUEST_CHANGES', assignment_id='R1', rationale='requirements changed',
        claims_to_record=(replace(verified, statement='new report', evidence_artifact_ids=('F1',)),),
        artifacts_to_record=(m.ArtifactDraft(kind='REPORT', uri='report:2', summary='new feedback'),))
    with pytest.raises(ValueError, match=f'current revision={before.node.revision}'):
        await task.write(replace(cmd, expected_revision=1))
    result = await task.write(replace(cmd, expected_revision=before.node.revision))
    assert result.invalidated_claim_ids == ('C1',) and result.claim_ids == ('C2',) and result.artifact_ids == ('F1',)
    after = await task.inspect('P2')
    assert after.assignments == before.assignments and after.node.revision == before.node.revision + 1
    assert after.node.status == 'TODO' and not after.node.manual_block and not after.node.awaiting_verification
    assert [c.status for c in after.output_claims] == ['INVALIDATED', 'VERIFIED']
    assert after.output_claims[1].evidence_artifact_ids == ('F1',) and after.outgoing_edges[0].status == 'ACTIVE'
    assert (await task.inspect('P3')).node.needs_recheck and (await task.service.digest(task.task)).acceptance_met == 0
    bind = m.BindCommand(action='BIND', node_id='P2', role='EXECUTE', agent_definition_id='worker')
    await task.write(bind)
    await task.write(replace(bind, child_agent_instance_id='attached'))
    change = await task.write(m.AdjudicateCommand(action='REQUEST_CHANGES', node_id='P2', reject_reason='narrow scope', invalidate_verification=False))
    assert change.cancelled_assignment_ids == ('R2',) and not change.invalidated_claim_ids
    r1, r2, r3 = (await task.inspect('P2')).assignments
    assert r1 == before.assignments[0] and r2.status == 'CANCELLED' and r3.status == 'ADJUDICATED' and r3.outcome == 'REJECT_RETRY'
    feedback = await task.write(m.AdjudicateCommand(action='REQUEST_CHANGES', assignment_id='R2', reject_reason='still needs changes'))
    assert feedback.assignment == r2 and feedback.invalidated_claim_ids == ('C2',)


async def test_early_parent_close_and_abandon_all_unfinished_work_remain_atomic(task):
    await task.write(charter())
    await task.plan(create(), create(), create('P2'), link('P2', 'P3'))
    active = m.BindCommand(action='BIND', node_id='P2', role='EXECUTE', agent_definition_id='writer', child_agent_instance_id='a')
    assert any('non-leaf' in w for w in (await task.write(active)).warnings)
    child = await task.plan(create('P2'))
    assert any('Parent node P2 still has running assignment(s): R1' in w for w in child.warnings)
    await task.write(replace(active, node_id='P4'))
    early = await task.write(m.AdjudicateCommand(action='CLOSE_PARENT', node_id='P2', resolution_summary='ship early'))
    for key in ('P4', 'P5', 'R1', 'R2'):
        assert any(key in w for w in early.warnings)
    assert await task.state('P2') == 'DONE' and await task.state('P4') == 'DOING'
    await task.plan(m.PlanOp(op_type='REOPEN', node_id='P2'))
    retired = await task.plan(m.PlanOp(op_type='ABANDON', node_id='P2'))
    assert retired.cancelled_assignment_ids == ('R1', 'R2') and any('E1' in w for w in retired.warnings)
    assert await task.state('P2') == await task.state('P4') == await task.state('P5') == 'CANCELLED'
    assert await task.state('P3') == 'TODO'


async def test_digest_exposes_blockers_and_unbound_doing_leaf_conflict_filtering(task):
    await task.write(charter())
    await task.plan(
        create(name='Upstream A', owned_paths=('src/a',)),
        create(name='Upstream B', owned_paths=('src/b',)),
        create(name='Downstream', owned_paths=('src/c',)),
        create(name='Overlap A', owned_paths=('src/a/sub',)),
        create(name='Conflict A', owned_paths=('src/d',)),
        link('P2', 'P4'),
        link('P3', 'P4'),
        link('P2', 'P6', relation='CONFLICTS_WITH'),
    )
    d1 = await task.service.digest(task.task)
    p4_brief = next(n for n in d1.tree if n.node_id == 'P4')
    assert p4_brief.blocked_by == ('P2', 'P3')
    assert '挡:P2,P3' in d1.digest_markdown
    # Mark P2 DOING without BIND (lightweight mode): both overlapping owned_paths (P5) and CONFLICTS_WITH (P6) must be filtered out.
    await task.plan(m.PlanOp(op_type='AMEND', node_id='P2', status='DOING', assignee_instance_id='w-light'))
    d2 = await task.service.digest(task.task)
    ready_ids = {n.node_id for n in d2.ready_candidates}
    assert 'P3' in ready_ids and 'P5' not in ready_ids and 'P6' not in ready_ids and 'P4' not in ready_ids
    # Binding P5 warns of conflict with unbound DOING leaf P2, while binding P2 itself does not self-conflict.
    self_bind = await task.write(m.BindCommand(action='BIND', node_id='P2', role='EXECUTE', agent_definition_id='worker', child_agent_instance_id='w-light'))
    assert not any('Conflict' in w for w in self_bind.warnings)
    await task.write(m.BindCommand(action='CANCEL', assignment_id=self_bind.assignment.assignment_id, reason='back to light', node_next_status='DOING'))
    overlap_bind = await task.write(m.BindCommand(action='BIND', node_id='P5', role='EXECUTE', agent_definition_id='worker', child_agent_instance_id='w-other'))
    assert any('Conflict' in w for w in overlap_bind.warnings)
    # Completing both upstream blockers clears blocked_by and unlocks P4.
    await task.plan(
        m.PlanOp(op_type='AMEND', node_id='P2', status='DONE', resolution_summary='a done'),
        m.PlanOp(op_type='AMEND', node_id='P3', status='DONE', resolution_summary='b done'),
    )
    d3 = await task.service.digest(task.task)
    p4_unlocked = next(n for n in d3.tree if n.node_id == 'P4')
    assert p4_unlocked.blocked_by == () and 'P4' in {n.node_id for n in d3.ready_candidates}
    assert '挡:' not in d3.digest_markdown
