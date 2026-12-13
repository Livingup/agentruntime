"""Task-scoped orchestration facade. Runtime reconciliation happens outside graph transactions."""
from __future__ import annotations

from dataclasses import replace
from typing import get_args

from agent_runtime.agent.north_gateway.agent_runtime_contracts import AgentRuntimeGateway, call_runtime_gateway_async

from . import models as m
from .graph_engine import render_digest, required
from .task_orchestration_repository import TaskOrchestrationRepository


class TaskOrchestrationService:
    def __init__(self, repository: TaskOrchestrationRepository, runtime_gateway: AgentRuntimeGateway | None = None):
        self._repository = repository
        self._runtime = runtime_gateway

    async def _children(self, task_id, parent):
        children = await call_runtime_gateway_async(self._runtime, 'alist_unreleased_child_agent_instances',
                                                    'list_unreleased_child_agent_instances', parent)
        return {child.instance_id: child for child in children if child.task_id == task_id}

    async def apply(self, task_id: str, actor: str, command: m.Command) -> m.WriteResult:
        required(task_id, 'task_id')
        required(actor, 'agent_instance_id')
        if (isinstance(command, m.BindCommand) and self._runtime is not None and command.child_agent_instance_id
                and command.action in {'BIND', 'ATTACH_INSTANCE'}):
            child = (await self._children(task_id, actor)).get(command.child_agent_instance_id)
            if child is None:
                raise ValueError('Expected an unreleased direct child in the same task')
            definition = child.agent_definition_id
            if not isinstance(definition, str) or not definition.strip() or (
                command.agent_definition_id is not None and definition != command.agent_definition_id
            ):
                raise ValueError('Worker definition mismatch')
            # ATTACH additionally compares this trusted definition to the reserved run in the writer transaction.
            command = replace(command, agent_definition_id=definition)
        return await self._repository.apply(task_id, actor, command)

    async def digest(self, task_id: str) -> m.TurnDigest:
        digest = await self._repository.digest(required(task_id, 'task_id'))
        awaiting = []
        if self._runtime is not None:
            # Only owners of the bounded RUNNING projection; never list task history.
            by_owner = {}
            for run in digest.running:
                if not run.child_agent_instance_id:
                    awaiting.append(run)
                    continue
                if run.owner_instance_id not in by_owner:
                    by_owner[run.owner_instance_id] = await self._children(task_id, run.owner_instance_id)
                child = by_owner[run.owner_instance_id].get(run.child_agent_instance_id)
                if child is None or child.status != 'running':
                    awaiting.append(run)
        return render_digest(digest, tuple(awaiting))

    async def inspect(self, task_id: str, node_id: str, children_depth: int = 1) -> m.NodeInspection:
        if not 0 <= children_depth <= 3:
            raise ValueError('children_depth must be in [0,3]')
        return await self._repository.inspect(required(task_id, 'task_id'), required(node_id, 'node_id'), children_depth)

    async def list_nodes(self, task_id, parent_node_id=None, statuses=(), scope_tag=None, limit=20, track_id=None) -> tuple[m.Node, ...]:
        if not 1 <= limit <= 100 or set(statuses) - set(get_args(m.NodeStatus)):
            raise ValueError('Invalid node filters or limit')
        return await self._repository.list_nodes(required(task_id, 'task_id'), parent_node_id, statuses, scope_tag, limit, track_id)

    async def search(self, task_id, query, scopes, statuses=(), scope_tag=None, limit=10) -> tuple[m.SearchHit, ...]:
        if not 1 <= limit <= 50 or not scopes or set(scopes) - {'NODE', 'CLAIM', 'ARTIFACT'} or len(query) > 500:
            raise ValueError('Invalid search scope, query or limit')
        return await self._repository.search(required(task_id, 'task_id'), required(query, 'query'), scopes, statuses, scope_tag, limit)

    async def events(self, task_id: str, after_seq: int = 0, limit: int = 100) -> tuple[m.Event, ...]:
        if after_seq < 0 or not 1 <= limit <= 500:
            raise ValueError('after_seq must be nonnegative and limit in [1,500]')
        return await self._repository.events(required(task_id, 'task_id'), after_seq, limit)
