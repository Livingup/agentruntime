# -*- coding: utf-8 -*-
"""Agent 运行时任务与实例仓储接口。"""
from __future__ import annotations

from typing import Protocol

from agent_runtime.agent.agent_instance import AgentInstance
from agent_runtime.agent.agent_task import AgentTask


class AgentRuntimeTx(Protocol):
    """Agent 运行时单次写事务同步操作句柄。"""

    def get_task(self, task_id: str) -> AgentTask | None:
        """在当前事务内按 task_id 获取任务运行态。"""

    def save_task(self, task: AgentTask) -> None:
        """在当前事务内保存或覆盖任务运行态。"""

    def get_agent_instance(self, instance_id: str) -> AgentInstance | None:
        """在当前事务内按 instance_id 获取 Agent 实例运行态。"""

    def save_agent_instance(self, instance: AgentInstance) -> None:
        """在当前事务内保存或覆盖 Agent 实例运行态。"""

    def delete_agent_instance(self, instance_id: str) -> None:
        """在当前事务内删除一次性 Agent 实例。"""

    def contains_task(self, task_id: str) -> bool:
        """在当前事务内判断任务是否存在。"""

    def contains_agent_instance(self, instance_id: str) -> bool:
        """在当前事务内判断 Agent 实例是否存在。"""

    def list_tasks_by_scene_id(self, scene_id: str) -> list[AgentTask]:
        """在当前事务内列出指定 scene 下的全部任务，按 created_at 倒序。"""


class AgentRuntimeRepository(Protocol):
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
        """保存或覆盖 Agent 实例运行态。"""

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

    def reset_runtime_state(self) -> int:
        ...

    def contains_task(self, task_id: str) -> bool:
        """判断任务是否存在。"""

    def contains_agent_instance(self, instance_id: str) -> bool:
        """判断 Agent 实例是否存在。"""
