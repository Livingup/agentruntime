# -*- coding: utf-8 -*-
"""线程安全的 Agent 运行时内存仓储。"""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace
from threading import RLock
from typing import TypeVar

from agent_runtime.agent.agent_instance import AgentInstance
from agent_runtime.agent.agent_runtime_repository import (
    AgentRuntimeRepository,
    AgentRuntimeTx,
    SceneInventory,
    SubmissionReceipt,
)
from agent_runtime.infrastructure.projection_fact import ProjectionFact
from agent_runtime.agent.agent_task import AgentTask

_T = TypeVar("_T")


class InMemoryAgentRuntimeRepository(AgentRuntimeRepository):
    """进程内 Agent 任务与实例运行态仓储。

    该实现用于单 Python 进程内的任务/实例动态管理。它使用 RLock 保护所有读写操作，
    支持同一进程内多个 task 并发、同一 task 内多个 agent instance 并发的运行态登记。
    多进程或多机器共享运行态需要后续替换为 SQLite/PostgreSQL 等共享仓储实现。
    """

    def __init__(self) -> None:
        # 运行态仓储锁。task、instance 和索引需要在同一临界区内保持一致。
        self._lock = RLock()

        # task_id -> AgentTask。保存任务状态、唯一根实例和父子关系树。
        self._tasks: dict[str, AgentTask] = {}

        # instance_id -> AgentInstance。保存每个 Agent 实例独立状态和 LLM 选择信息。
        self._instances: dict[str, AgentInstance] = {}

        # thread_id -> instance_id 集合。用于按线程查询 Agent 实例。
        self._instances_by_thread: dict[str, set[str]] = {}
        self._facts: dict[str, ProjectionFact] = {}
        self._receipts: dict[tuple[str, str], SubmissionReceipt] = {}

    def append_fact(self, fact: ProjectionFact) -> None:
        if self._facts.setdefault(fact.key, fact) != fact:
            raise ValueError('Conflicting pending projection')

    async def pending_scenes(self, after: str, limit: int) -> list[str]:
        with self._lock:
            return sorted({f.scene_id for f in self._facts.values() if f.scene_id > after})[:limit]

    async def next_fact(self, scene_id: str | None = None) -> ProjectionFact | None:
        with self._lock:
            return next((f for f in self._facts.values() if scene_id is None or f.scene_id == scene_id), None)

    async def confirm_fact(self, fact: ProjectionFact) -> None:
        with self._lock:
            if self._facts.get(fact.key) == fact:
                del self._facts[fact.key]

    def find_receipt(self, instance_id: str, command_id: str) -> SubmissionReceipt | None:
        with self._lock:
            return self._receipts.get((instance_id, command_id))

    async def afind_receipt(self, instance_id: str, command_id: str) -> SubmissionReceipt | None:
        return self.find_receipt(instance_id, command_id)

    def save_receipt(self, receipt: SubmissionReceipt) -> None:
        key = receipt.instance_id, receipt.command_id
        if key in self._receipts:
            raise ValueError('Duplicate command')
        self._receipts[key] = receipt

    def save_task(self, task: AgentTask) -> None:
        """保存或覆盖任务运行态。"""
        with self._lock:
            self._tasks[task.task_id] = task

    def get_task(self, task_id: str) -> AgentTask | None:
        """按 task_id 获取任务运行态。"""
        with self._lock:
            return self._tasks.get(task_id)

    def list_tasks(self) -> list[AgentTask]:
        """列出当前仓储中的全部任务。"""
        with self._lock:
            return sorted(self._tasks.values(), key=lambda item: item.created_at)

    def insert_agent_instance(self, instance: AgentInstance) -> None:
        with self._lock:
            if instance.instance_id in self._instances:
                raise ValueError('实例已存在。')
            self._instances[instance.instance_id] = instance
            self._instances_by_thread.setdefault(instance.thread_id, set()).add(instance.instance_id)

    def set_inventory_version(self, root_id: str, version: int) -> None:
        with self._lock:
            root = self._instances[root_id]
            if version <= root.inventory_version:
                raise ValueError('清单水位过期。')
            self._instances[root_id] = replace(root, inventory_version=version)

    def save_agent_instance(self, instance: AgentInstance) -> None:
        with self._lock:
            old = self._instances.get(instance.instance_id)
            if old is None or old.status_version > instance.status_version:
                raise ValueError('实例已释放或快照过期。')
            instance = replace(instance, inventory_version=old.inventory_version)
            if old is not None and old.thread_id != instance.thread_id:
                old_bucket = self._instances_by_thread.get(old.thread_id)
                if old_bucket is not None:
                    old_bucket.discard(instance.instance_id)
                    if not old_bucket:
                        self._instances_by_thread.pop(old.thread_id, None)
            self._instances[instance.instance_id] = instance
            self._instances_by_thread.setdefault(instance.thread_id, set()).add(
                instance.instance_id
            )

    def get_agent_instance(self, instance_id: str) -> AgentInstance | None:
        """按 instance_id 获取 Agent 实例运行态。"""
        with self._lock:
            return self._instances.get(instance_id)

    def delete_agent_instance(self, instance_id: str) -> None:
        """从运行态仓储中删除一次性 Agent 实例，并维护线程索引。"""
        with self._lock:
            old = self._instances.pop(instance_id, None)
            if old is None:
                return
            bucket = self._instances_by_thread.get(old.thread_id)
            if bucket is not None:
                bucket.discard(instance_id)
                if not bucket:
                    self._instances_by_thread.pop(old.thread_id, None)

    def list_agent_instances_by_task(self, task_id: str) -> list[AgentInstance]:
        """按任务内实例顺序列出某个任务下的全部 Agent 实例。"""
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None:
                return []
            instances: list[AgentInstance] = []
            for instance_id in task.agent_instance_ids:
                instance = self._instances.get(instance_id)
                if instance is not None and instance.task_id == task_id:
                    instances.append(instance)
            return instances

    def list_agent_instances_by_thread(self, thread_id: str) -> list[AgentInstance]:
        """列出某个线程下的全部 Agent 实例。"""
        with self._lock:
            instance_ids = self._instances_by_thread.get(thread_id, set())
            instances = [
                self._instances[instance_id]
                for instance_id in instance_ids
                if instance_id in self._instances
            ]
            return sorted(instances, key=lambda item: item.created_at)

    def list_tasks_by_scene_id(self, scene_id: str) -> list[AgentTask]:
        """列出指定 scene 下的全部任务，按 created_at 倒序（最近在前）。"""
        with self._lock:
            tasks = [task for task in self._tasks.values() if task.scene_id == scene_id]
            return sorted(tasks, key=lambda item: item.created_at, reverse=True)

    def has_bound_scene_root(self, scene_id: str) -> bool:
        with self._lock:
            return any(
                task.scene_id == scene_id and (root := self._instances.get(task.root_agent_instance_id))
                and root.task_id == task.task_id for task in self._tasks.values()
            )

    def reset_runtime_state(self) -> int:
        # 内存仓没有跨进程遗留行；同一仓在宿主生命周期之间复用时也只结算失效的执行。
        with self._lock:
            clocks: dict[str, int] = {}
            count = 0
            for item in tuple(self._instances.values()):
                if item.status != 'running' and item.waiting_reason != 'external_event':
                    continue
                task = self._tasks[item.task_id]
                root_id = task.root_agent_instance_id
                if root_id not in clocks:
                    clocks[root_id] = self._instances[root_id].inventory_version + 1
                    self.set_inventory_version(root_id, clocks[root_id])
                reason = 'AgentRuntime restarted.' if item.status == 'running' else None
                idle = item.transition_to('idle', failure_message=reason)
                self.save_agent_instance(replace(idle, status_version=clocks[root_id]))
                count += 1
            return count

    def contains_task(self, task_id: str) -> bool:
        """判断任务是否存在。"""
        with self._lock:
            return task_id in self._tasks

    def contains_agent_instance(self, instance_id: str) -> bool:
        """判断 Agent 实例是否存在。"""
        with self._lock:
            return instance_id in self._instances

    def close(self) -> None:
        """内存仓储关闭空操作。"""

    def run_write_transaction(
        self,
        operation: str,
        fn: Callable[[AgentRuntimeTx], _T],
    ) -> _T:
        """在服务级仓储锁内执行一次原子读写操作。"""
        del operation
        with self._lock:
            tasks, instances = self._tasks.copy(), self._instances.copy()
            facts, receipts = len(self._facts), len(self._receipts)
            try:
                return fn(self)
            except BaseException:
                while len(self._facts) > facts:
                    self._facts.popitem()
                while len(self._receipts) > receipts:
                    self._receipts.popitem()
                self._tasks, self._instances = tasks, instances
                self._instances_by_thread.clear()
                for item in instances.values():
                    self._instances_by_thread.setdefault(item.thread_id, set()).add(item.instance_id)
                raise

    async def arun_write_transaction(
        self,
        operation: str,
        fn: Callable[[AgentRuntimeTx], _T],
    ) -> _T:
        """异步入口直接在锁内完成内存事务。"""
        return self.run_write_transaction(operation, fn)

    async def asave_task(self, task: AgentTask) -> None:
        self.save_task(task)

    async def aget_task(self, task_id: str) -> AgentTask | None:
        return self.get_task(task_id)

    async def alist_tasks(self) -> list[AgentTask]:
        return self.list_tasks()

    async def asave_agent_instance(self, instance: AgentInstance) -> None:
        self.save_agent_instance(instance)

    async def aget_agent_instance(self, instance_id: str) -> AgentInstance | None:
        return self.get_agent_instance(instance_id)

    async def adelete_agent_instance(self, instance_id: str) -> None:
        self.delete_agent_instance(instance_id)

    async def alist_agent_instances_by_task(self, task_id: str) -> list[AgentInstance]:
        return self.list_agent_instances_by_task(task_id)

    async def alist_agent_instances_by_thread(self, thread_id: str) -> list[AgentInstance]:
        return self.list_agent_instances_by_thread(thread_id)

    async def alist_tasks_by_scene_id(self, scene_id: str) -> list[AgentTask]:
        return self.list_tasks_by_scene_id(scene_id)

    async def aget_scene_inventory(self, scene_id: str) -> SceneInventory:
        with self._lock:
            tasks = self.list_tasks_by_scene_id(scene_id)
            for task in sorted(tasks, key=lambda t: t.is_terminal):
                root = self._instances.get(task.root_agent_instance_id)
                if root and root.task_id == task.task_id:
                    instances = tuple(self.list_agent_instances_by_task(task.task_id))
                    return SceneInventory.snapshot(scene_id, task, instances)
            return SceneInventory(scene_id)

    async def aget_scene_inventory_version(self, scene_id: str) -> int:
        return (await self.aget_scene_inventory(scene_id)).inventory_version

    async def areset_runtime_state(self, lookup=None) -> int:
        return self.reset_runtime_state()

    async def acontains_task(self, task_id: str) -> bool:
        return self.contains_task(task_id)

    async def acontains_agent_instance(self, instance_id: str) -> bool:
        return self.contains_agent_instance(instance_id)

    async def aclose(self) -> None:
        self.close()
