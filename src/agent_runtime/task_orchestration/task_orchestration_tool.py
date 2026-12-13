"""Six async local tools. Only the host supplies task and caller identity."""
from __future__ import annotations

from dataclasses import asdict
from typing import Annotated, ClassVar, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, TypeAdapter, model_validator

from agent_runtime.tool import tool
from agent_runtime.tool.tool_execution_models import (BaseToolResult, ReadProblemScopedToolRequest, ToolRuntimeContext,
                                                     WriteProblemScopedToolRequest)

from . import models as m
from .graph_engine import required
from .task_orchestration_service import TaskOrchestrationService

Key = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=256)]
NonBlank = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
Text = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=8192)]


class _OrchestrationSchema:
    # In a flat action model, fields for other actions must be omittable on the wire.
    preserve_optional_tool_fields: ClassVar[bool] = True


class _ReadRequest(_OrchestrationSchema, ReadProblemScopedToolRequest):
    pass


class _WriteRequest(_OrchestrationSchema, WriteProblemScopedToolRequest):
    pass


class Input(BaseModel):
    model_config = ConfigDict(extra='forbid')


class CharterInvariantInput(Input):
    id: Key
    rule: Text
    severity: Literal['HARD', 'SOFT']


class AcceptanceCriterionInput(Input):
    id: Key
    description: Text
    verification_method: Text
    owner_node_id: Key | None = None


class CharterGuardrailsInput(Input):
    max_parallel_runs: int = Field(default=4, ge=1, le=m.MAX_PARALLEL_RUNS)
    max_problem_depth: int = Field(default=6, ge=1, le=m.MAX_PROBLEM_DEPTH)
    max_attempts_before_circuit_break: int = Field(default=3, ge=1, le=m.MAX_ATTEMPTS)
    escalation_triggers: list[Text] = Field(default_factory=list)


class OrchestrationManageCharterRequest(_WriteRequest):
    action: Literal['INIT', 'AMEND', 'ADD_TRACK', 'SET_TRACK_STATUS'] = Field(
        description='INIT: initialize T1 charter & P1; ADD_TRACK: add independent business task T2..; '
                    'AMEND: update target track (default T1) or global guardrails/invariants; '
                    'SET_TRACK_STATUS: mark track ACCEPTED / ABANDONED / ACTIVE.'
    )
    title: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=m.MAX_CHARTER_TITLE)] | None = None
    objective: NonBlank | None = None
    in_scope: list[NonBlank] | None = Field(default=None, min_length=1)
    out_of_scope: list[NonBlank] | None = None
    invariants: list[CharterInvariantInput] | None = None
    global_invariants: list[CharterInvariantInput] | None = None
    acceptance_criteria: list[AcceptanceCriterionInput] | None = Field(default=None, min_length=1)
    guardrails: CharterGuardrailsInput | None = None
    track_id: Key | None = None
    track_status: m.TrackStatus | None = None
    create_initial_root: bool = True
    rationale: NonBlank

    @model_validator(mode='after')
    def check_action(self):
        if self.action in {'INIT', 'ADD_TRACK'}:
            required(self.title, 'title')
            required(self.objective, 'objective')
            if not self.in_scope:
                raise ValueError('in_scope is required')
            if not self.acceptance_criteria:
                raise ValueError('acceptance_criteria is required')
        elif self.action == 'SET_TRACK_STATUS':
            required(self.track_id, 'track_id')
            required(self.track_status, 'track_status')
        elif not any(v is not None for v in (
            self.title, self.objective, self.in_scope, self.out_of_scope,
            self.invariants, self.global_invariants, self.acceptance_criteria, self.guardrails,
        )):
            raise ValueError('AMEND requires at least one updated charter/track field')
        return self


class NodeInput(Input):
    status: m.NodeStatus | None = None
    resolution_summary: str | None = Field(default=None, max_length=8192)
    needs_recheck: bool | None = None
    awaiting_verification: bool | None = None
    assignee_instance_id: Key | None = None
    assignee_definition_id: Key | None = None
    statement: Text | None = None
    kind: m.NodeKind | None = None
    why_it_matters: Text | None = None
    done_definition: Text | None = None
    scope_tags: list[Key] | None = None
    owned_paths: list[Key] | None = None
    priority: int | None = Field(default=None, ge=1, le=100)
    assumed_claim_ids: list[Key] | None = None
    temp_ref: str | None = Field(default=None, min_length=2, max_length=100, pattern=r'^\$\S+$')


class ChildNodeSpecInput(NodeInput):
    statement: Text


class PlanMutationOpInput(NodeInput):
    expected_revision: int | None = Field(default=None, ge=1)
    execution_mode: Literal['steer', 'restart'] = 'steer'
    invalidate_verification: bool = False
    invalidate_claim_ids: list[Key] = Field(default_factory=list)
    op_type: Literal['CREATE', 'SPLIT', 'AMEND', 'LINK', 'UNLINK', 'PIVOT_APPROACH', 'ABANDON', 'MERGE', 'REOPEN', 'REVISE'] = Field(
        description='CREATE: (parent_node_id for child OR track_id for parallel root) + statement; '
                    'SPLIT: node_id + children; AMEND/REVISE: node_id + patch or reason; '
                    'LINK/UNLINK: from_node_id, to_node_id, relation (UNLINK also accepts edge_id); '
                    'PIVOT_APPROACH: node_id + abandon_reason; MERGE: node_id + target_node_id (same track); '
                    'ABANDON: cascade-retire node/subtree; REOPEN: reopen node to TODO.')
    node_id: Key | None = None
    parent_node_id: Key | None = None
    track_id: Key | None = None
    target_node_id: Key | None = None
    from_node_id: Key | None = None
    to_node_id: Key | None = None
    edge_id: Key | None = None
    relation: m.Relation | None = None
    reason: Text | None = None
    abandon_reason: Text | None = None
    strategy_summary: Text | None = None
    completion_rule: m.CompletionRule | None = None
    children: list[ChildNodeSpecInput] = Field(default_factory=list)
    allow_amend_while_running: bool = False

    @model_validator(mode='after')
    def check_operation(self):
        if self.op_type == 'CREATE':
            if not (self.parent_node_id or self.track_id):
                raise ValueError('CREATE requires parent_node_id (child) or track_id (parallel root)')
            required(self.statement, 'statement')
        elif self.op_type in {'LINK', 'UNLINK'}:
            if self.op_type == 'LINK' or not self.edge_id:
                for key in ('from_node_id', 'to_node_id', 'relation'):
                    required(getattr(self, key), key)
        else:
            required(self.node_id, 'node_id')
            if self.op_type == 'SPLIT' and not self.children:
                raise ValueError('SPLIT requires children')
            if self.op_type == 'PIVOT_APPROACH':
                required(self.abandon_reason, 'abandon_reason')
            if self.op_type == 'MERGE':
                required(self.target_node_id, 'target_node_id')
            if (self.op_type == 'AMEND' and not self.model_fields_set.intersection(NodeInput.model_fields.keys() - {'temp_ref'})
                    and not (self.reason or self.invalidate_verification or self.invalidate_claim_ids or self.execution_mode == 'restart')):
                raise ValueError('AMEND requires a node patch, restart, invalidation or reason')
        return self


class OrchestrationMutatePlanRequest(_WriteRequest):
    ops: list[PlanMutationOpInput] = Field(min_length=1, max_length=50, description='按序执行并且整批提交的操作；可引用本批前面声明的 $temp_ref。')
    rationale: NonBlank = Field(description='本次图结构调整的规划依据。')


class OrchestrationBindAssignmentRequest(_WriteRequest):
    action: Literal['BIND', 'ATTACH_INSTANCE', 'MARK_SYNCED', 'CANCEL'] = Field(
        description='BIND: node_id, role, agent_definition_id; omit child_agent_instance_id to reserve first. '
                    'ATTACH_INSTANCE: assignment_id + child_agent_instance_id. MARK_SYNCED: assignment_id after sending updates. '
                    'CANCEL: assignment_id + reason; optional node_next_status defaults to TODO.')
    node_id: Key | None = None
    assignment_id: Key | None = None
    child_agent_instance_id: Key | None = None
    agent_definition_id: Key | None = None
    role: m.Role | None = None
    claim_ids: list[Key] = Field(default_factory=list)
    artifact_ids: list[Key] = Field(default_factory=list)
    watch_scope_tags: list[Key] = Field(default_factory=list)
    owned_paths: list[Key] | None = None
    extra_instructions: str = Field(default='', max_length=8192)
    reason: str = Field(default='', max_length=8192)
    node_next_status: Literal['TODO', 'BLOCKED', 'CANCELLED', 'READY', 'ABANDONED'] = 'TODO'

    @model_validator(mode='after')
    def check_action(self):
        if self.action == 'BIND':
            for key in ('node_id', 'agent_definition_id', 'role'):
                required(getattr(self, key), key)
        else:
            required(self.assignment_id, 'assignment_id')
            if self.action == 'ATTACH_INSTANCE':
                required(self.child_agent_instance_id, 'child_agent_instance_id')
            if self.action == 'CANCEL':
                required(self.reason, 'reason')
        return self


class ClaimCreateInput(Input):
    claim_type: m.ClaimKind
    statement: Text
    scope_tags: list[Key] = Field(default_factory=list)
    rationale: str = Field(default='', max_length=8192)
    evidence_artifact_ids: list[Key] = Field(default_factory=list)
    status: Literal['TENTATIVE', 'VERIFIED'] = 'TENTATIVE'


class ArtifactCreateInput(Input):
    kind: m.ArtifactKind
    uri: Text
    summary: Text
    checksum: Key | None = None


class OrchestrationAdjudicateRequest(_WriteRequest):
    expected_revision: int | None = Field(default=None, ge=1)
    invalidate_verification: bool = True
    invalidate_claim_ids: list[Key] = Field(default_factory=list)
    action: Literal['SETTLE_ASSIGNMENT', 'MANAGE_CLAIM', 'CLOSE_PARENT', 'REQUEST_CHANGES'] = Field(
        description='SETTLE_ASSIGNMENT: assignment_id + verdict; resolution_summary is optional; REJECT_RETRY requires reject_reason. '
                    'MANAGE_CLAIM: claim_op plus claim or claims_to_record for CREATE, claim_id otherwise; SUPERSEDE also needs superseded_by_claim_id. '
                    'CLOSE_PARENT: node_id, resolution_summary, optional promoted_claim_ids and mark_acceptance_criteria_ids; '
                    'REQUEST_CHANGES: node_id or assignment_id + reject_reason (or rationale).')
    assignment_id: Key | None = None
    node_id: Key | None = None
    verdict: m.Verdict | None = None
    resolution_summary: str = Field(default='', max_length=8192)
    reject_reason: str = Field(default='', max_length=8192)
    rationale: str = Field(default='', max_length=8192)
    claims_to_record: list[ClaimCreateInput] = Field(default_factory=list, max_length=100)
    artifacts_to_record: list[ArtifactCreateInput] = Field(default_factory=list, max_length=100)
    claim_op: Literal['CREATE', 'VERIFY', 'SUPERSEDE', 'INVALIDATE'] | None = None
    claim_id: Key | None = None
    claim: ClaimCreateInput | None = None
    superseded_by_claim_id: Key | None = None
    promoted_claim_ids: list[Key] = Field(default_factory=list, description='CLOSE_PARENT: 把这些已有结论列为父节点输出，不改变来源或验证状态。')
    mark_acceptance_criteria_ids: list[Key] = Field(default_factory=list, description='点亮验收项必须有 VERIFIED 结论作为证据。')

    @model_validator(mode='after')
    def check_action(self):
        if self.action == 'REQUEST_CHANGES':
            required(self.node_id or self.assignment_id, 'node_id or assignment_id')
            required(self.reject_reason.strip() or self.rationale.strip(), 'reject_reason or rationale')
        elif self.action == 'CLOSE_PARENT':
            required(self.node_id, 'node_id')
            required(self.resolution_summary, 'resolution_summary')
        elif self.action == 'SETTLE_ASSIGNMENT':
            required(self.assignment_id, 'assignment_id')
            required(self.verdict, 'verdict')
            if self.verdict == 'REJECT_RETRY':
                required(self.reject_reason, 'reject_reason')
        else:
            required(self.claim_op, 'claim_op')
            if self.claim_op == 'CREATE':
                if not self.claim and not self.claims_to_record:
                    raise ValueError('CREATE requires claim or claims_to_record')
            else:
                required(self.claim_id, 'claim_id')
                if self.claim_op == 'SUPERSEDE':
                    required(self.superseded_by_claim_id, 'superseded_by_claim_id')
        return self


class OrchestrationGetDigestRequest(_ReadRequest):
    mode: Literal['turn_digest', 'inspect_node', 'list_nodes'] = 'turn_digest'
    node_id: Key | None = Field(default=None, description='inspect_node 必填；list_nodes 中可用于按父节点过滤。')
    track_id: Key | None = Field(default=None, description='list_nodes 中可用于按所属业务任务 track_id（如 T1/T2）过滤。')
    children_depth: int = Field(default=1, ge=0, le=3, description='inspect_node 展开子节点的深度。')
    statuses: list[Key] = Field(default_factory=list, description='list_nodes 按节点状态过滤。')
    scope_tag: Key | None = Field(default=None, description='list_nodes 精确匹配领域标签。')
    limit: int = Field(default=20, ge=1, le=100, description='列表条数上限。')

    @model_validator(mode='after')
    def check_mode(self):
        if self.mode == 'inspect_node':
            required(self.node_id, 'node_id')
        return self


class OrchestrationSearchRequest(_ReadRequest):
    query: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=500)] = Field(description='搜索短号、精确标签、关键词或短语。')
    scopes: list[Literal['NODE', 'CLAIM', 'ARTIFACT']] = Field(min_length=1, description='要搜索的实体种类。')
    statuses: list[Key] = Field(default_factory=list, description='可选状态过滤。')
    scope_tag: Key | None = Field(default=None, description='可选精确领域标签过滤。')
    limit: int = Field(default=10, ge=1, le=50)


COMMANDS = {req: TypeAdapter(command) for req, command in (
    (OrchestrationManageCharterRequest, m.CharterCommand), (OrchestrationMutatePlanRequest, m.PlanCommand),
    (OrchestrationBindAssignmentRequest, m.BindCommand), (OrchestrationAdjudicateRequest, m.AdjudicateCommand))}
TOOL = dict(group='task_orchestration', category='business', allowed_loop_decisions=('continue',))


class TaskOrchestrationTools:
    def __init__(self, service: TaskOrchestrationService | None):
        self._service = service

    @property
    def service(self):
        if self._service is None:
            raise ValueError('Task orchestration service is not configured')
        return self._service

    async def _write(self, request, ctx):
        payload = request.model_dump(exclude={'problem_id', 'type', 'call_id'})
        if isinstance(request, OrchestrationMutatePlanRequest):
            for op, data in zip(request.ops, payload['ops']):
                data['clear_assignee_fields'] = [k for k in ('assignee_instance_id', 'assignee_definition_id')
                                                if k in op.model_fields_set and data[k] is None]
        command = COMMANDS[type(request)].validate_python(payload)
        value = await self.service.apply(required(ctx.task_id, 'task_id'), required(ctx.agent_instance_id, 'agent_instance_id'), command)
        return BaseToolResult(output=asdict(value))

    @tool(name='orchestration_manage_charter', description='Initialize/amend task charter, add independent business tracks (ADD_TRACK), or update track status (SET_TRACK_STATUS).', **TOOL)
    async def manage_charter(self, request: OrchestrationManageCharterRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
        return await self._write(request, ctx)

    @tool(name='orchestration_mutate_plan', description='Atomically edit task nodes, approaches and dependency edges. Use $refs within this batch.', **TOOL)
    async def mutate_plan(self, request: OrchestrationMutatePlanRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
        return await self._write(request, ctx)

    @tool(name='orchestration_bind_assignment', description='Reserve work, attach an unreleased direct child, mark synchronized inputs or cancel. Does not spawn a worker.', **TOOL)
    async def bind_assignment(self, request: OrchestrationBindAssignmentRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
        return await self._write(request, ctx)

    @tool(name='orchestration_adjudicate', description='Settle an assignment, request rework (REQUEST_CHANGES), record/invalidate claims, or close a ready parent with verified evidence.', **TOOL)
    async def adjudicate(self, request: OrchestrationAdjudicateRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
        return await self._write(request, ctx)

    @tool(name='orchestration_get_digest', description='Get a bounded turn digest with live alerts and auto-folding, inspect one macro node, or list/filter nodes by track, parent, status or scope.', **TOOL)
    async def get_digest(self, request: OrchestrationGetDigestRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
        task = required(ctx.task_id, 'task_id')
        if request.mode == 'list_nodes':
            nodes = await self.service.list_nodes(task, request.node_id, tuple(request.statuses), request.scope_tag, request.limit, request.track_id)
            return BaseToolResult(output={'nodes': [asdict(n) for n in nodes]})
        if request.mode == 'inspect_node':
            try:
                inspection = await self.service.inspect(task, required(request.node_id, 'node_id'), request.children_depth)
            except KeyError as exc:
                raise ValueError(
                    f'Unknown node: {request.node_id} (ensure the task charter is initialized and node_id exists)'
                ) from exc
            return BaseToolResult(output=asdict(inspection))
        try:
            digest = await self.service.digest(task)
        except KeyError:
            return BaseToolResult(output={
                'charter_initialized': False,
                'charter_version': 0,
                'digest_markdown': (
                    '# 作战白板尚未初始化 (charter_initialized=false)\n'
                    '当前任务尚未创建《任务宪章》。\n'
                    '- 若当前处于寒暄、自我介绍、简单问答或需求目标/边界尚需澄清阶段：保持在当前 focus 专注段内直接通过 message_user 与用户自然沟通，严禁机械初始化宪章或建图；\n'
                    '- 若复杂需求已明确、进入正式多步骤或子 Agent 协同编排阶段：请调用 orchestration_manage_charter(action="INIT", ...) 初始化任务宪章与根节点 P1。'
                ),
            })
        projection = asdict(digest)
        projection.pop('ready_to_close', None)
        return BaseToolResult(output={'charter_initialized': True, **projection})

    @tool(name='orchestration_search', description='Search task-local node, claim and artifact text, exact IDs or tags.', **TOOL)
    async def search(self, request: OrchestrationSearchRequest, ctx: ToolRuntimeContext) -> BaseToolResult:
        hits = await self.service.search(required(ctx.task_id, 'task_id'), request.query, tuple(request.scopes), tuple(request.statuses), request.scope_tag, request.limit)
        return BaseToolResult(output={'matches': [asdict(h) for h in hits]})

    def handlers(self):
        return {f'orchestration_{name}': getattr(self, name) for name in
                ('manage_charter', 'mutate_plan', 'bind_assignment', 'adjudicate', 'get_digest', 'search')}
