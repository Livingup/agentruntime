"""Immutable task-local facts and query projections. IDs are meaningful only within a task."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

NodeKind = Literal['GOAL', 'INVESTIGATION', 'DESIGN', 'IMPLEMENTATION', 'DIAGNOSIS', 'VERIFICATION', 'MEMORY_SYNC', 'DECISION']
NodeStatus = Literal['TODO', 'DOING', 'BLOCKED', 'DONE', 'CANCELLED']
TrackStatus = Literal['ACTIVE', 'ACCEPTED', 'ABANDONED']
Relation = Literal['BLOCKS', 'SOFT_REQUIRES', 'CONFLICTS_WITH']
CompletionRule = Literal['ALL_CHILDREN', 'ANY_CHILD']
ClaimKind = Literal['FACT', 'DECISION', 'HYPOTHESIS', 'PITFALL']
ClaimStatus = Literal['TENTATIVE', 'VERIFIED', 'SUPERSEDED', 'INVALIDATED']
ArtifactKind = Literal['CODE_DIFF', 'REPORT', 'SPEC', 'DATA', 'TEST_LOG', 'IMAGE', 'MEMORY_DOC']
Role = Literal['EXECUTE', 'VERIFY']
Definition = str
Verdict = Literal['SOLVED', 'VERIFYING', 'BLOCKED', 'PARTIAL', 'REJECT_RETRY']
Ids = tuple[str, ...]
RETIRED = frozenset({'CANCELLED'})
TERMINAL = frozenset({'DONE', 'CANCELLED'})
INVALID = frozenset({'SUPERSEDED', 'INVALIDATED'})
MAX_CHARTER_TITLE = 200
MAX_PARALLEL_RUNS = 32
MAX_PROBLEM_DEPTH = 12
MAX_ATTEMPTS = 10


@dataclass(frozen=True, slots=True)
class CharterInvariant:
    id: str
    rule: str
    severity: Literal['HARD', 'SOFT']


@dataclass(frozen=True, slots=True)
class AcceptanceCriterion:
    id: str
    description: str
    verification_method: str
    status: Literal['UNMET', 'MET'] = 'UNMET'
    evidence_claim_ids: Ids = ()
    track_id: str = 'T1'
    owner_node_id: str | None = None


@dataclass(frozen=True, slots=True)
class Guardrails:
    max_parallel_runs: int = 4
    max_problem_depth: int = 6
    max_attempts_before_circuit_break: int = 3
    escalation_triggers: Ids = ()


@dataclass(frozen=True, slots=True)
class TaskTrack:
    track_id: str
    title: str
    objective: str
    in_scope: Ids
    out_of_scope: Ids = ()
    invariants: tuple[CharterInvariant, ...] = ()
    acceptance_criteria: tuple[AcceptanceCriterion, ...] = ()
    status: TrackStatus = 'ACTIVE'
    status_reason: str = ''
    version: int = 1
    created_at: str = ''
    updated_at: str = ''


@dataclass(frozen=True, slots=True)
class TaskCharter:
    task_id: str
    version: int
    title: str
    objective: str
    in_scope: Ids
    out_of_scope: Ids
    invariants: tuple[CharterInvariant, ...]
    acceptance_criteria: tuple[AcceptanceCriterion, ...]
    guardrails: Guardrails
    created_at: str
    updated_at: str
    global_invariants: tuple[CharterInvariant, ...] = ()


@dataclass(frozen=True, slots=True)
class Node:
    node_id: str
    parent_node_id: str | None
    approach_id: str | None
    depth: int
    ancestor_path: Ids
    kind: NodeKind
    statement: str
    why_it_matters: str
    done_definition: str
    scope_tags: Ids
    owned_paths: Ids
    priority: int
    status: NodeStatus
    created_at: str
    updated_at: str
    merged_into_node_id: str | None = None
    assumed_claim_ids: Ids = ()
    resolution_summary: str = ''
    output_claim_ids: Ids = ()
    output_artifact_ids: Ids = ()
    attempt_count: int = 0
    # A verdict/manual hold must not disappear when an unrelated edge is recomputed.
    manual_block: bool = False
    amended_event_seq: int = 0
    revision: int = 1
    needs_recheck: bool = False
    awaiting_verification: bool = False
    assignee_instance_id: str | None = None
    assignee_definition_id: str | None = None
    track_id: str = 'T1'


@dataclass(frozen=True, slots=True)
class Approach:
    approach_id: str
    node_id: str
    strategy_summary: str
    status: Literal['ACTIVE', 'SUCCEEDED', 'ABANDONED']
    abandon_reason: str | None
    completion_rule: CompletionRule
    created_at: str
    updated_at: str


@dataclass(frozen=True, slots=True)
class Edge:
    edge_id: str
    from_node_id: str
    to_node_id: str
    relation: Relation
    reason: str
    status: Literal['ACTIVE', 'SATISFIED', 'WAIVED']
    created_at: str
    updated_at: str


@dataclass(frozen=True, slots=True)
class Claim:
    claim_id: str
    claim_type: ClaimKind
    scope_tags: Ids
    statement: str
    rationale: str
    evidence_artifact_ids: Ids
    status: ClaimStatus
    superseded_by_claim_id: str | None
    source_node_id: str | None
    source_assignment_id: str | None
    created_at: str
    updated_at: str
    verified_seq: int = 0
    status_event_seq: int = 0


@dataclass(frozen=True, slots=True)
class Artifact:
    artifact_id: str
    kind: ArtifactKind
    uri: str
    summary: str
    checksum: str | None
    produced_by_node_id: str
    produced_by_assignment_id: str
    created_at: str


@dataclass(frozen=True, slots=True)
class Assignment:
    assignment_id: str
    node_id: str
    child_agent_instance_id: str | None
    agent_definition_id: Definition
    role: Role
    status: Literal['RUNNING', 'ADJUDICATED', 'CANCELLED']
    watch_scope_tags: Ids
    injected_claim_ids: Ids
    injected_artifact_ids: Ids
    owned_paths: Ids
    work_order_markdown: str
    last_synced_event_seq: int
    outcome: str | None
    result_summary: str
    reject_reason: str
    started_at: str
    finished_at: str | None
    updated_at: str
    owner_instance_id: str

    def __post_init__(self):
        _validate_definition(self.agent_definition_id)


def _validate_definition(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError('agent_definition_id must be a non-empty string')


@dataclass(frozen=True, slots=True)
class WorkerProfile:
    child_agent_instance_id: str
    agent_definition_id: Definition
    recent_node_ids: Ids = ()
    recent_scope_tags: Ids = ()
    completed_runs: int = 0
    rejected_runs: int = 0
    consecutive_failures: int = 0
    updated_at: str = ''


@dataclass(frozen=True, slots=True)
class Event:
    seq: int
    timestamp: str
    actor: str
    event_type: str
    entity_id: str
    delta: tuple[str, ...]
    rationale: str


@dataclass(frozen=True, slots=True)
class RunRef:
    assignment_id: str
    node_id: str
    child_agent_instance_id: str | None
    owner_instance_id: str


@dataclass(frozen=True, slots=True)
class Impact:
    assignment_id: str
    child_agent_instance_id: str | None
    invalid_claim_ids: Ids
    new_verified_claim_ids: Ids


@dataclass(frozen=True, slots=True)
class ClaimBrief:
    claim_id: str
    claim_type: ClaimKind
    statement: str
    scope_tags: Ids = ()


@dataclass(frozen=True, slots=True)
class CriterionBrief:
    id: str
    description: str
    track_id: str = 'T1'
    owner_node_id: str | None = None


@dataclass(frozen=True, slots=True)
class NodeBrief:
    node_id: str
    parent_node_id: str | None
    depth: int
    status: str
    priority: int
    statement: str
    owned_paths: Ids = ()
    revision: int = 1
    needs_recheck: bool = False
    awaiting_verification: bool = False
    assignee_instance_id: str | None = None
    assignee_definition_id: str | None = None
    can_close: bool = False
    blocked_by: Ids = ()
    track_id: str = 'T1'
    folded_done_children: int = 0
    folded_cancelled_children: int = 0
    empty_children: bool = False


@dataclass(frozen=True, slots=True)
class TrackBrief:
    track_id: str
    title: str
    objective: str
    status: TrackStatus
    version: int
    acceptance_met: int
    acceptance_total: int
    root_node_ids: Ids = ()
    active_node_count: int = 0
    hidden_node_count: int = 0


@dataclass(frozen=True, slots=True)
class Inbox:
    awaiting_adjudication_or_released: tuple[RunRef, ...]
    impacted_running_assignments: tuple[Impact, ...]
    circuit_breaker_nodes: Ids
    pending_steer_assignments: tuple[RunRef, ...] = ()


@dataclass(frozen=True, slots=True)
class TurnDigest:
    title: str
    objective: str
    charter_version: int
    acceptance_met: int
    acceptance_total: int
    inbox_alerts: Inbox
    needs_recheck: Ids
    blocked: Ids
    ready_to_close: Ids = ()  # Legacy field, not a state/queue.
    tree: tuple[NodeBrief, ...] = ()
    ready_candidates: tuple[NodeBrief, ...] = ()
    running: tuple[RunRef, ...] = ()
    max_parallel_runs: int = 4
    worker_profiles: tuple[WorkerProfile, ...] = ()
    digest_markdown: str = ''
    unmet_acceptance: tuple[CriterionBrief, ...] = ()
    hard_invariants: tuple[str, ...] = ()
    active_claims: tuple[ClaimBrief, ...] = ()
    running_total: int | None = None
    tracks: tuple[TrackBrief, ...] = ()
    frontier: tuple[NodeBrief, ...] = ()
    truncated_node_count: int = 0
    folded_done_count: int = 0
    folded_cancelled_count: int = 0


@dataclass(frozen=True, slots=True)
class NodeInspection:
    node: Node
    ancestors: tuple[Node, ...]
    approaches: tuple[Approach, ...]
    children: tuple[Node, ...]
    incoming_edges: tuple[Edge, ...]
    outgoing_edges: tuple[Edge, ...]
    assumed_claims: tuple[Claim, ...]
    output_claims: tuple[Claim, ...]
    output_artifacts: tuple[Artifact, ...]
    assignments: tuple[Assignment, ...]


@dataclass(frozen=True, slots=True)
class SearchHit:
    entity_kind: str
    entity_id: str
    scope_tags: Ids
    status: str
    summary: str


@dataclass(frozen=True, slots=True)
class NodeStatusChange:
    node_id: str
    previous_status: NodeStatus | None
    status: NodeStatus


@dataclass(frozen=True, slots=True)
class WriteResult:
    version: int | None = None
    status_changes: tuple[NodeStatusChange, ...] = ()
    newly_ready_node_ids: Ids = ()
    newly_ready_to_close_node_ids: Ids = ()
    assignment_id: str | None = None
    node_ids: Ids = ()
    approach_ids: Ids = ()
    claim_ids: Ids = ()
    artifact_ids: Ids = ()
    ref_map: dict[str, str] | None = None
    assignment: Assignment | None = None
    work_order_markdown: str | None = None
    running_assignments_requiring_steer: tuple[RunRef, ...] = ()
    impacted_running_assignments: tuple[Impact, ...] = ()
    circuit_breaker_tripped: bool = False
    warnings: tuple[str, ...] = ()
    cancelled_assignment_ids: Ids = ()
    invalidated_claim_ids: Ids = ()
    track_id: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class CharterCommand:
    action: Literal['INIT', 'AMEND', 'ADD_TRACK', 'SET_TRACK_STATUS']
    rationale: str
    title: str | None = None
    objective: str | None = None
    in_scope: Ids | None = None
    out_of_scope: Ids | None = None
    invariants: tuple[CharterInvariant, ...] | None = None
    acceptance_criteria: tuple[AcceptanceCriterion, ...] | None = None
    guardrails: Guardrails | None = None
    track_id: str | None = None
    track_status: TrackStatus | None = None
    global_invariants: tuple[CharterInvariant, ...] | None = None
    create_initial_root: bool = True


@dataclass(frozen=True, slots=True, kw_only=True)
class NodeDraft:
    statement: str | None = None
    kind: NodeKind | None = None
    why_it_matters: str | None = None
    done_definition: str | None = None
    scope_tags: Ids | None = None
    owned_paths: Ids | None = None
    priority: int | None = None
    assumed_claim_ids: Ids | None = None
    temp_ref: str | None = None
    status: NodeStatus | None = None
    resolution_summary: str | None = None
    needs_recheck: bool | None = None
    awaiting_verification: bool | None = None
    assignee_instance_id: str | None = None
    assignee_definition_id: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class PlanOp(NodeDraft):
    op_type: Literal['CREATE', 'SPLIT', 'AMEND', 'LINK', 'UNLINK', 'PIVOT_APPROACH', 'ABANDON', 'MERGE', 'REOPEN', 'REVISE']
    node_id: str | None = None
    parent_node_id: str | None = None
    target_node_id: str | None = None
    from_node_id: str | None = None
    to_node_id: str | None = None
    edge_id: str | None = None
    relation: Relation | None = None
    reason: str | None = None
    abandon_reason: str | None = None
    strategy_summary: str | None = None
    completion_rule: CompletionRule | None = None
    children: tuple[NodeDraft, ...] = ()
    allow_amend_while_running: bool = False  # Accepted for compatibility; no gate.
    expected_revision: int | None = None
    execution_mode: Literal['steer', 'restart'] = 'steer'
    invalidate_verification: bool = False
    invalidate_claim_ids: Ids = ()
    # The wire adapter distinguishes explicit null from an omitted assignee.
    clear_assignee_fields: tuple[Literal['assignee_instance_id', 'assignee_definition_id'], ...] = ()
    track_id: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class PlanCommand:
    ops: tuple[PlanOp, ...]
    rationale: str


@dataclass(frozen=True, slots=True, kw_only=True)
class BindCommand:
    action: Literal['BIND', 'ATTACH_INSTANCE', 'MARK_SYNCED', 'CANCEL']
    node_id: str | None = None
    assignment_id: str | None = None
    child_agent_instance_id: str | None = None
    agent_definition_id: Definition | None = None
    role: Role | None = None
    claim_ids: Ids = ()
    artifact_ids: Ids = ()
    watch_scope_tags: Ids = ()
    owned_paths: Ids | None = None
    extra_instructions: str = ''
    reason: str = ''
    node_next_status: Literal['TODO', 'BLOCKED', 'CANCELLED', 'READY', 'ABANDONED'] = 'TODO'

    def __post_init__(self):
        if self.agent_definition_id is not None:
            _validate_definition(self.agent_definition_id)


@dataclass(frozen=True, slots=True, kw_only=True)
class ClaimDraft:
    claim_type: ClaimKind
    statement: str
    scope_tags: Ids = ()
    rationale: str = ''
    evidence_artifact_ids: Ids = ()
    status: Literal['VERIFIED', 'TENTATIVE'] = 'TENTATIVE'


@dataclass(frozen=True, slots=True, kw_only=True)
class ArtifactDraft:
    kind: ArtifactKind
    uri: str
    summary: str
    checksum: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class AdjudicateCommand:
    action: Literal['SETTLE_ASSIGNMENT', 'MANAGE_CLAIM', 'CLOSE_PARENT', 'REQUEST_CHANGES']
    assignment_id: str | None = None
    node_id: str | None = None
    verdict: Verdict | None = None
    resolution_summary: str = ''
    reject_reason: str = ''
    rationale: str = ''
    claims_to_record: tuple[ClaimDraft, ...] = ()
    artifacts_to_record: tuple[ArtifactDraft, ...] = ()
    claim_op: Literal['CREATE', 'VERIFY', 'SUPERSEDE', 'INVALIDATE'] | None = None
    claim_id: str | None = None
    claim: ClaimDraft | None = None
    superseded_by_claim_id: str | None = None
    promoted_claim_ids: Ids = ()
    mark_acceptance_criteria_ids: Ids = ()
    invalidate_verification: bool = True
    invalidate_claim_ids: Ids = ()
    expected_revision: int | None = None


Command = CharterCommand | PlanCommand | BindCommand | AdjudicateCommand
