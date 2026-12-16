# -*- coding: utf-8 -*-
"""Agent 运行时任务与实例仓储接口。"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from agent_runtime.infrastructure.projection_fact import ProjectionFact, ProjectionSource


@dataclass(frozen=True, slots=True)
class SubmissionReceipt:
    instance_id: str
    command_id: str
    digest: str
    task_id: str
    conversation_id: str | None
    pending_id: str
    queued: bool
    resolution: dict | None

    def verify(self, digest: str) -> SubmissionReceipt:
        if self.digest != digest:
            raise ValueError('同一消息标识不能提交不同内容。')
        return self

from agent_runtime.agent.agent_instance import AgentInstance
from agent_runtime.agent.agent_task import AgentParentChildRelation, AgentTask


@dataclass(frozen=True, slots=True)
class SceneInventory:
    scene_id: str
    task: AgentTask | None = None
    agent_instances: tuple[AgentInstance, ...] = ()
    parent_child_relations: tuple[AgentParentChildRelation, ...] = ()

    @property
    def root(self) -> AgentInstance | None:
        return self.agent_instances[0] if self.agent_instances else None

    @property
    def inventory_version(self) -> int:
        return self.root.inventory_version if self.root else 0

    @classmethod
    def snapshot(
        cls, scene_id: str, task: AgentTask, instances: tuple[AgentInstance, ...],
    ) -> SceneInventory:
        by_id = {i.instance_id: i for i in instances if i.task_id == task.task_id}
        root = by_id.get(task.root_agent_instance_id)
        if root is None or task.scene_id != scene_id:
            raise ValueError("场景绑定已变化。")
        children: dict[str, list[AgentParentChildRelation]] = {}
        for edge in task.parent_child_relations:
            if not task.is_terminal and not edge.is_released and edge.child_instance_id in by_id:
                children.setdefault(edge.parent_instance_id, []).append(edge)
        live = [root]
        edges = []
        seen = {root.instance_id}
        for parent in live:
            for edge in children.get(parent.instance_id, ()):
                if edge.child_instance_id not in seen:
                    edges.append(edge)
                    seen.add(edge.child_instance_id)
                    live.append(by_id[edge.child_instance_id])
        if any(not 0 < item.status_version <= root.inventory_version for item in live):
            raise ValueError('场景状态水位尚未初始化。')
        return cls(scene_id, task, tuple(live), tuple(edges))


class AgentRuntimeTx(Protocol):
    """Agent 运行时单次写事务同步操作句柄。"""

    def append_fact(self, fact: ProjectionFact) -> None: ...

    def find_receipt(self, instance_id: str, command_id: str) -> SubmissionReceipt | None: ...

    def save_receipt(self, receipt: SubmissionReceipt) -> None: ...

    def get_task(self, task_id: str) -> AgentTask | None:
        """在当前事务内按 task_id 获取任务运行态。"""

    def save_task(self, task: AgentTask) -> None:
        """在当前事务内保存或覆盖任务运行态。"""

    def get_agent_instance(self, instance_id: str) -> AgentInstance | None:
        """在当前事务内按 instance_id 获取 Agent 实例运行态。"""

    def save_agent_instance(self, instance: AgentInstance) -> None:
        """更新事务中新读的实例；不存在则拒绝。"""

    def insert_agent_instance(self, instance: AgentInstance) -> None:
        """仅供创建路径。"""

    def set_inventory_version(self, root_id: str, version: int) -> None:
        """只写 root 水位，不改 root 状态。"""

    def delete_agent_instance(self, instance_id: str) -> None:
        """在当前事务内删除一次性 Agent 实例。"""

    def contains_task(self, task_id: str) -> bool:
        """在当前事务内判断任务是否存在。"""

    def contains_agent_instance(self, instance_id: str) -> bool:
        """在当前事务内判断 Agent 实例是否存在。"""

    def has_bound_scene_root(self, scene_id: str) -> bool:
        """在首次创建的写事务中检查是否已有绑定的根实例。"""

    def list_tasks_by_scene_id(self, scene_id: str) -> list[AgentTask]:
        """在当前事务内列出指定 scene 下的全部任务，按 created_at 倒序。"""


class AgentRuntimeRepository(ProjectionSource, Protocol):
    """Agent 运行时仓储接口。

    该仓储以集合语义管理任务和任务内 Agent 实例运行态。
    具体实现可以是进程内内存、SQLite 或其他共享存储；领域服务只依赖该接口。
    """

    def save_task(self, task: AgentTask) -> None:
        """保存或覆盖任务运行态。"""

    def get_task(self, task_id: str) -> AgentTask | None:
        """按 task_id 获取任务运行态。"""

    def list_tasks(self) -> list[AgentTask]:
        """列出当前仓储中的全部任务。"""

    def save_agent_instance(self, instance: AgentInstance) -> None:
        """只更新已有的实例；创建须使用事务的 insert_agent_instance。"""

    def get_agent_instance(self, instance_id: str) -> AgentInstance | None:
        """按 instance_id 获取 Agent 实例运行态。"""

    def delete_agent_instance(self, instance_id: str) -> None:
        """从运行态仓储中删除一次性 Agent 实例。"""

    def list_agent_instances_by_task(self, task_id: str) -> list[AgentInstance]:
        """列出某个任务下的全部 Agent 实例。"""

    def list_agent_instances_by_thread(self, thread_id: str) -> list[AgentInstance]:
        """列出某个线程下的全部 Agent 实例。"""

    def list_tasks_by_scene_id(self, scene_id: str) -> list[AgentTask]:
        """列出指定 scene 下的全部任务，按 created_at 倒序（最近在前）。

        供 attach 编排层查找 scene 下「最近一条 root agent instance」以查询活跃运行与 LLM 继承。
        仓储应依赖 agent_tasks.scene_id 列上的索引（SQLite 已创建 idx_agent_tasks_scene）。
        没有任何任务时返回空列表，不抛错。
        """

    async def afind_receipt(self, instance_id: str, command_id: str) -> SubmissionReceipt | None: ...

    async def aget_scene_inventory(self, scene_id: str) -> SceneInventory: ...

    async def aget_scene_inventory_version(self, scene_id: str) -> int: ...

    async def areset_runtime_state(self, lookup=None) -> int: ...

    def reset_runtime_state(self) -> int: ...

    def contains_task(self, task_id: str) -> bool:
        """判断任务是否存在。"""

    def contains_agent_instance(self, instance_id: str) -> bool:
        """判断 Agent 实例是否存在。"""
