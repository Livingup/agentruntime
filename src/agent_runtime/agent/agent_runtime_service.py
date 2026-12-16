# -*- coding: utf-8 -*-
"""Agent 运行时任务与实例管理领域服务。"""
from __future__ import annotations

import asyncio
import inspect
from dataclasses import dataclass, replace
import logging
from collections.abc import Sequence
from threading import RLock
from typing import Any, Callable, Protocol, TypeVar, runtime_checkable
from uuid import uuid4

from agent_runtime.communication.runtime_event_publisher import (
    RuntimeCommunicationContext, RuntimeEventNotAccepted, RuntimeEventPublisher,
)
from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry
from agent_runtime.agent.agent_instance import (
    AGENT_INSTANCE_STATUS_READY,
    AGENT_INSTANCE_STATUS_RUNNING,
    EXECUTION_SUBSTATE_NOTE_UPDATE,
    AgentInstance,
    AgentInstanceStatus,
    PendingAgentUserMessage,
    PendingUserMessageAttachment,
)
from agent_runtime.agent.agent_runtime_repository import (
    AgentRuntimeRepository,
    AgentRuntimeTx,
    SceneInventory,
    SubmissionReceipt,
)
from agent_runtime.infrastructure.projection_fact import ProjectionFact, ProjectionRelay
from agent_runtime.agent.agent_task import (
    AGENT_TASK_STATUS_COMPLETED,
    AGENT_TASK_STATUS_FAILED,
    AGENT_TASK_STATUS_UNFINISHED,
    _TERMINAL_AGENT_TASK_STATUSES,
    AgentParentChildRelation,
    AgentTask,
    AgentTaskStatus,
)

logger = logging.getLogger(__name__)
_T = TypeVar("_T")


def _new_id(prefix: str) -> str:
    """生成带业务前缀的运行态 ID，方便日志和排障识别对象类型。"""
    return f"{prefix}-{uuid4().hex}"


def _require_non_blank(value: str, field_name: str) -> None:
    """校验运行态创建请求中的字符串字段不能为空。"""
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_name} 不能为空。")
    if value != value.strip():
        raise ValueError(f"{field_name} 不能包含首尾空白字符。")


@runtime_checkable
class AgentInstanceLifecycleObserver(Protocol):
    """Agent 实例创建、Scene 激活与释放事件的同步观察者协议。

    创建/释放方法会在变更提交后在调用方线程/事件循环上被调用，激活方法在 Scene attach
    调用链中触发；所有实现都必须非阻塞，只能记录意图或投递异步任务。
    """

    def on_agent_instance_created(self, instance_id: str, agent_definition_id: str) -> None:
        """Agent 实例首次落库后触发；agent_definition_id 用于外部按定义决定后续动作。"""
        ...

    def on_agent_instance_activated(self, instance_id: str, agent_definition_id: str) -> None:
        """用户打开 Scene、从仓储恢复既有实例后触发；启动扫描不得触发该事件。"""
        ...

    def on_agent_instance_released(self, instance_ids: Sequence[str]) -> None:
        """Agent 实例被释放并从仓储删除后触发。"""
        ...


class SceneRootAlreadyBound(ValueError):
    """并发创建已经为场景绑定 root，attach 应重读胜出的绑定。"""


@dataclass(frozen=True, slots=True)
class _StatusChange:
    scene_id: str
    root_id: str
    instance: AgentInstance
    version: int
    removed: bool = False


class _StateTx:
    """事务内变更集。只在 writer 中使用；不向外发送事件。"""

    def __init__(self, tx: AgentRuntimeTx) -> None:
        self.tx = tx
        self.changes: list[_StatusChange] = []
        self.clock: dict[str, int] = {}
        self.pending_scenes: set[str] = set()

    def record(self, task: AgentTask, instance: AgentInstance, event: str, key: str, payload: dict) -> None:
        if not task.scene_id:
            return
        self.tx.append_fact(ProjectionFact(
            key=f'{event}:{task.task_id}:{instance.instance_id}:{key}', scene_id=task.scene_id,
            owner=instance.instance_id, root_id=task.root_agent_instance_id, task_id=task.task_id,
            conversation_id=instance.conversation_id, event=event, payload=payload,
            created_at=(task.updated_at if task.is_terminal else instance.updated_at).isoformat(),
        ))
        self.pending_scenes.add(task.scene_id)

    def settle(self, task: AgentTask, before: AgentInstance, after: AgentInstance) -> None:
        if not before.active_interaction or before.active_interaction_json == after.active_interaction_json:
            return
        resolution = after.last_interaction_resolution
        if not resolution or resolution['bubble_id'] != before.active_interaction['bubble_id']:
            raise ValueError('Missing interaction settlement')
        original_task = task if before.task_id == task.task_id else self.tx.get_task(before.task_id)
        if not original_task or original_task.scene_id != task.scene_id:
            raise ValueError('Invalid interaction task binding')
        self.record(original_task, replace(before, updated_at=after.updated_at),
                    'agent.instance.status_changed', resolution['bubble_id'], {
            'interaction_resolution': {k: v for k, v in resolution.items() if k != 'request_digest'},
            'request': {**before.active_interaction, 'status_version': str(before.status_version)},
        })

    def __getattr__(self, name: str) -> Any:
        return getattr(self.tx, name)

    def version(self, task: AgentTask) -> int:
        root_id = task.root_agent_instance_id
        if root_id not in self.clock:
            root = self.tx.get_agent_instance(root_id)
            if not root or root.inventory_version < root.status_version or not root.status_version:
                raise ValueError('root 实例已失效或尚未完成升级。')
            if root.task_id != task.task_id:
                old = self.tx.get_task(root.task_id)
                if not old or not old.is_terminal or not old.scene_id or old.scene_id != task.scene_id:
                    raise ValueError('root 所属任务已变化。')
            version = root.inventory_version + 1
            self.clock[root_id] = version
            self.tx.set_inventory_version(root_id, version)
        return self.clock[root_id]

    def commit(self, task: AgentTask, instance: AgentInstance, *, create: bool = False) -> AgentInstance:
        root_id = task.root_agent_instance_id
        before = None if create else self.tx.get_agent_instance(instance.instance_id)
        if not create and (not before or before.status_version != instance.status_version):
            raise ValueError("实例已失效或状态版本过期。")
        if task.task_id != instance.task_id:
            raise ValueError("任务与实例不匹配。")
        if before and (before.task_id, before.status, before.waiting_reason, before.active_interaction_json) == (
            instance.task_id, instance.status, instance.waiting_reason, instance.active_interaction_json,
        ):
            if root_id in self.clock and instance.instance_id == root_id:
                instance = replace(instance, inventory_version=self.clock[root_id])
            if instance != before:
                self.tx.save_agent_instance(instance)
            return instance
        is_root = instance.instance_id == root_id
        version = 1 if create and is_root else self.version(task)
        updated = replace(instance, status_version=version, inventory_version=version if is_root else 0)
        if create:
            self.tx.insert_agent_instance(updated)
        else:
            self.tx.save_agent_instance(updated)
        if task.scene_id:
            self.changes.append(_StatusChange(task.scene_id, root_id, updated, version))
            if before:
                self.settle(task, before, updated)
            if active := updated.active_interaction:
                self.record(task, updated, 'agent.interaction.requested', active['bubble_id'],
                            {**active, 'status_version': str(version)})
        return updated

    def record_undelivered(self, task: AgentTask, instance: AgentInstance) -> None:
        for message in instance.pending_user_messages:
            self.record(task, instance, 'user.message.undelivered', message.message_id, {
                'pending_message_id': message.message_id, 'client_message_id': message.client_message_id,
                'text': message.user_text, 'metadata': dict(message.metadata),
                'attachments': [{'kind': a.kind, 'resource_id': a.resource_id, 'name': a.name}
                                for a in message.attachments],
            })

    def remove(self, task: AgentTask, instance: AgentInstance) -> None:
        if task.task_id != instance.task_id or task.root_agent_instance_id == instance.instance_id:
            raise ValueError("无效的子实例归属。")
        version = self.version(task)
        if instance.active_interaction:
            self.settle(task, instance, instance.transition_to('idle'))
        self.record_undelivered(task, instance)
        self.tx.delete_agent_instance(instance.instance_id)
        if task.scene_id:
            self.changes.append(_StatusChange(task.scene_id, task.root_agent_instance_id, instance, version, True))


class AgentRuntimeService:
    """Agent 任务与实例运行态领域服务。

    该服务只负责程序内部动态运行态管理，不执行 LLM 请求循环。
    它保证一个任务只有一个根 Agent 实例入口，任务内部可以维护任意数量的
    Agent 实例以及一棵父子关系树。Scene 绑定的 root agent instance 是长期复用的
    主 Agent 运行主体：同一 Scene 下可以依次创建多个 task，并把同一个 root instance
    切换到最新 task 上执行，从而隔离 task/conversation 数据但复用 Agent 身份与策略。
    """

    def __init__(
        self,
        repository: AgentRuntimeRepository,
        lifecycle_observer: AgentInstanceLifecycleObserver | None = None,
    ) -> None:
        # Agent 运行态仓储。该仓储保存任务、实例和任务内父子关系树的当前事实。
        self._repository = repository
        self._relay: ProjectionRelay | None = None
        self._status_publisher: RuntimeEventPublisher | None = None
        self._event_loop: asyncio.AbstractEventLoop | None = None
        self._notifications: set[asyncio.Task] = set()
        self._ensure_scene_stream: Callable | None = None

        # 同步路径/内存退路服务级操作锁；禁止跨越 await 持有。
        self._lock = RLock()

        # Agent 实例生命周期观察者。仅以非阻塞方式在提交后被调用，默认无观察者。
        self._lifecycle_observer: AgentInstanceLifecycleObserver | None = lifecycle_observer
        self._extra_lifecycle_observers: list[AgentInstanceLifecycleObserver] = []
        self._task_terminal_listeners: list[Callable[[str, str], None]] = []

    def set_lifecycle_observer(self, observer: AgentInstanceLifecycleObserver | None) -> None:
        """设置或替换 Agent 实例生命周期观察者（组合根在装配外部联动时调用）。"""
        self._lifecycle_observer = observer

    def add_lifecycle_observer(self, observer: AgentInstanceLifecycleObserver) -> Callable[[], None]:
        """追加额外的 Agent 实例生命周期观察者（与主观察者并行独立接收事件），返回移除回调。"""
        with self._lock:
            if observer not in self._extra_lifecycle_observers:
                self._extra_lifecycle_observers.append(observer)

        def _remove() -> None:
            with self._lock:
                if observer in self._extra_lifecycle_observers:
                    self._extra_lifecycle_observers.remove(observer)

        return _remove

    def _iter_lifecycle_observers(self) -> tuple[AgentInstanceLifecycleObserver, ...]:
        observers: list[AgentInstanceLifecycleObserver] = []
        primary = self._lifecycle_observer
        if primary is not None:
            observers.append(primary)
        with self._lock:
            for extra in self._extra_lifecycle_observers:
                if extra is not primary and extra not in observers:
                    observers.append(extra)
        return tuple(observers)

    def _notify_instance_created(self, instance_id: str, agent_definition_id: str) -> None:
        for observer in self._iter_lifecycle_observers():
            try:
                observer.on_agent_instance_created(instance_id, agent_definition_id)
            except Exception:
                logger.exception(
                    "Agent 实例创建观察者处理失败: instance_id=%s agent_definition_id=%s",
                    instance_id,
                    agent_definition_id,
                )

    def _notify_instances_released(self, instance_ids: Sequence[str]) -> None:
        if not instance_ids:
            return
        for observer in self._iter_lifecycle_observers():
            try:
                observer.on_agent_instance_released(instance_ids)
            except Exception:
                logger.exception("Agent 实例释放观察者处理失败: instance_ids=%s", list(instance_ids))

    def add_task_terminal_listener(
        self,
        listener: Callable[[str, str], None],
    ) -> Callable[[], None]:
        """追加任务进入终态后的非阻塞通知监听器，返回取消注册函数。"""
        with self._lock:
            if listener not in self._task_terminal_listeners:
                self._task_terminal_listeners.append(listener)

        def _remove() -> None:
            with self._lock:
                if listener in self._task_terminal_listeners:
                    self._task_terminal_listeners.remove(listener)

        return _remove

    def _notify_task_terminal(self, task_id: str, status: str) -> None:
        if status not in _TERMINAL_AGENT_TASK_STATUSES:
            return
        with self._lock:
            listeners = tuple(self._task_terminal_listeners)
        for listener in listeners:
            try:
                listener(task_id, status)
            except Exception:
                logger.exception(
                    "Agent 任务终态监听器处理失败: task_id=%s status=%s",
                    task_id,
                    status,
                )

    # ── 仓储调度原语（同步 tx + 异步 HotDatabaseWriter tx） ────────────────

    def set_status_publisher(self, publisher: RuntimeEventPublisher, ensure_scene_stream: Callable) -> None:
        self._status_publisher = publisher
        self._ensure_scene_stream = ensure_scene_stream

    def bind_projection(self, relay: ProjectionRelay) -> None:
        self._relay = relay

    async def pending_scenes(self, after: str, limit: int) -> list[str]:
        return await self._repository.pending_scenes(after, limit)

    async def next_fact(self, scene_id: str | None = None) -> ProjectionFact | None:
        return await self._repository.next_fact(scene_id)

    async def confirm_fact(self, fact: ProjectionFact) -> None:
        await self._repository.confirm_fact(fact)

    async def _after_commit(self, changes: tuple[_StatusChange, ...], scenes: tuple[str, ...]) -> None:
        if self._relay:
            for scene_id in scenes:
                await self._relay.committed(scene_id)
        if changes:
            await self._publish_changes(changes)

    def _schedule_notifications(self, changes: tuple[_StatusChange, ...], scenes: tuple[str, ...]) -> None:
        coro = self._after_commit(changes, scenes)
        try:
            worker = get_runtime_task_registry().create_task(
                coro, task_name='instance-status-notify', owner_type='agent_runtime',
                owner_id=changes[0].root_id if changes else scenes[0], task_class='instance_status_notification',
            )
        except Exception:
            coro.close()
            logger.exception('agent.instance.notification_schedule_failed')
            return
        self._notifications.add(worker)
        worker.add_done_callback(self._notifications.discard)

    async def adrain_notifications(self) -> None:
        await asyncio.sleep(0)
        while self._notifications:
            await asyncio.gather(*tuple(self._notifications), return_exceptions=True)

    async def _publish_changes(self, changes: tuple[_StatusChange, ...]) -> None:
        publisher = self._status_publisher
        if not publisher:
            return
        for change in changes:
            instance = change.instance
            scope = dict(scene_id=change.scene_id, task_id=instance.task_id,
                         agent_instance_id=instance.instance_id, root_agent_instance_id=change.root_id)
            context = RuntimeCommunicationContext(
                stream_id=f'stream-scene-{change.scene_id}', actor_type='agent_instance',
                actor_id=instance.instance_id, trace_id=instance.trace_id, metadata=scope,
            )
            payload = dict(scope, status_version=str(change.version), agent_definition_id=instance.agent_definition_id)
            if change.removed:
                payload['released'] = True
            else:
                payload.update(instance.status_fields())
                payload['interaction_resolution'] = instance.resolution_fields()
            event = 'agent.instance.removed' if change.removed else 'agent.instance.status_changed'
            try:
                try:
                    if change.version == 1 and self._ensure_scene_stream is not None:
                        await self._ensure_scene_stream(
                            stream_id=context.stream_id, scene_id=change.scene_id,
                            workspace_path=instance.current_working_directory,
                            task_id=instance.task_id, instance=instance,
                        )
                    await publisher.publish(context, event, payload, source='agent_runtime')
                except RuntimeEventNotAccepted as exc:
                    if not await exc.retry():
                        logger.warning('agent.instance.notification_not_accepted')
            except Exception:
                logger.exception('agent.instance.notification_failed')

    @staticmethod
    def _collect(tx: AgentRuntimeTx, fn: Callable) -> tuple[Any, tuple[_StatusChange, ...], tuple[str, ...]]:
        state = _StateTx(tx)
        result = fn(state)
        return result, tuple(state.changes), tuple(state.pending_scenes)

    def _run_write_tx(
        self,
        operation: str,
        fn: Callable[[AgentRuntimeTx], _T],
    ) -> _T:
        run_tx = getattr(self._repository, "run_write_transaction", None)
        with self._lock:
            if callable(run_tx):
                result, changes, scenes = run_tx(operation, lambda tx: self._collect(tx, fn))
            else:
                result, changes, scenes = self._collect(self._repository, fn)
        if (changes and self._status_publisher) or (scenes and self._relay):
            loop = self._event_loop
            if not loop:
                try:
                    loop = asyncio.get_running_loop()
                except RuntimeError:
                    logger.warning('agent.instance.notification_no_runtime_loop')
                    return result
            try:
                loop.call_soon_threadsafe(self._schedule_notifications, changes, scenes)
            except RuntimeError:
                logger.warning('agent.instance.notification_runtime_closed')
        return result

    async def _arun_write_tx(
        self,
        operation: str,
        fn: Callable[[AgentRuntimeTx], _T],
    ) -> _T:
        arun_tx = getattr(self._repository, "arun_write_transaction", None)
        self._event_loop = asyncio.get_running_loop()
        if inspect.iscoroutinefunction(arun_tx):
            result, changes, scenes = await arun_tx(operation, lambda tx: self._collect(tx, fn))
        else:
            with self._lock:
                result, changes, scenes = self._collect(self._repository, fn)
        if scenes or changes:
            await self._after_commit(changes, scenes)
        return result

    async def aget_scene_inventory(self, scene_id: str) -> SceneInventory:
        _require_non_blank(scene_id, 'scene_id')
        return await self._repository.aget_scene_inventory(scene_id)

    async def aget_scene_inventory_version(self, scene_id: str) -> int:
        read = getattr(self._repository, 'aget_scene_inventory_version', None)
        if read:
            return await read(scene_id)
        return (await self.aget_scene_inventory(scene_id)).inventory_version

    def _active_task(self, tx: AgentRuntimeTx, instance: AgentInstance) -> AgentTask:
        task = self._get_required_task_tx(tx, instance.task_id)
        if task.is_terminal:
            raise ValueError('任务已结束。')
        current = instance
        visited = set()
        while current.instance_id != task.root_agent_instance_id:
            edge = task.child_relation_of(current.instance_id)
            if edge is None or edge.is_released or current.instance_id in visited:
                raise ValueError('实例已释放或关系无效。')
            visited.add(current.instance_id)
            current = self._get_required_instance_tx(tx, edge.parent_instance_id)
            if current.task_id != task.task_id:
                raise ValueError('父实例所属任务已变化。')
        return task

    async def acommit_execution_state(
        self, instance_id: str, *, task_id: str, version: int, status: str,
        request: dict | None = None, failure_message: str | None = None,
        wake_conversation_id: str | None = None,
    ) -> AgentInstance:
        def commit(tx: _StateTx) -> AgentInstance:
            instance = self._get_required_instance_tx(tx, instance_id)
            if instance.task_id != task_id or version != instance.status_version:
                raise ValueError('执行已换代。')
            task = self._active_task(tx, instance)
            if instance.waiting_reason == 'user_input':
                raise ValueError('缺少当前交互的回答。')
            if wake_conversation_id is not None and (
                instance.conversation_id != wake_conversation_id or instance.waiting_reason != 'external_event'
            ):
                raise ValueError('定时唤醒已失效。')
            if status == 'running':
                if instance.status == 'running':
                    raise ValueError('已有执行占用实例。')
                tx.save_task(task.mark_started())
            elif instance.status != 'running':
                raise ValueError('执行已结束。')
            elif not failure_message:
                tx.save_task(task.transition_to(AGENT_TASK_STATUS_UNFINISHED))
            if request:
                updated = instance.request_input(request, tx.version(task))
            else:
                updated = instance.transition_to(
                    status, waiting_reason='external_event' if status == 'waiting' else None,
                    failure_message=failure_message,
                )
            saved = tx.commit(task, updated)
            if failure_message and status == 'idle':
                tx.record(task, saved, 'agent.execution.interrupted', str(version),
                          dict(error_message=failure_message, resumable=True, retryable=True))
            return saved
        return await self._arun_write_tx('commit_execution_state', commit)

    async def afind_receipt(self, instance_id: str, command_id: str) -> SubmissionReceipt | None:
        return await self._repository.afind_receipt(instance_id, command_id)

    async def aaccept_instance_message(
        self, instance_id: str, *, task_id: str, pending: PendingAgentUserMessage,
        reply: dict | None, queued: bool, command_id: str | None = None, digest: str | None = None,
    ) -> tuple[AgentInstance, PendingAgentUserMessage, bool, bool]:
        def accept(tx: _StateTx) -> tuple[AgentInstance, PendingAgentUserMessage, bool, bool]:
            instance = self._get_required_instance_tx(tx, instance_id)
            if command_id:
                if not digest:
                    raise ValueError('Missing command digest')
                if receipt := tx.find_receipt(instance_id, command_id):
                    receipt.verify(digest)
                    return instance, replace(pending, message_id=receipt.pending_id), receipt.queued, True
            if queued and reply is not None:
                raise ValueError('运行中的实例不能结算询问。')
            if instance.task_id != task_id:
                raise ValueError('消息所属的任务已变化。')
            resolution = None
            if reply is not None:
                resolution, duplicate = instance.answer_resolution(pending, reply)
                if duplicate:
                    return instance, replace(pending, message_id=resolution['pending_message_id']), False, True
            task = self._active_task(tx, instance)
            if pending.client_message_id:
                if (instance.last_interaction_resolution or {}).get('client_message_id') == pending.client_message_id:
                    raise ValueError('该消息标识已经用于交互回答。')
                for existing in instance.pending_user_messages:
                    if existing.client_message_id == pending.client_message_id:
                        if reply or existing.user_text != pending.user_text or existing.attachments != pending.attachments:
                            raise ValueError('重复提交标识。')
                        return instance, existing, True, True
            if queued != (instance.status == 'running'):
                raise ValueError('执行状态已变化，请刷新后重试。')
            defer = queued or (instance.waiting_reason == 'user_input' and reply is None)
            if command_id and digest:
                tx.save_receipt(SubmissionReceipt(
                    instance_id, command_id, digest, task_id, instance.conversation_id, pending.message_id, defer,
                    {k: v for k, v in resolution.items() if k != 'request_digest'} if resolution else None,
                ))
            updated = instance.enqueue_user_message(pending)
            if defer:
                tx.save_agent_instance(updated)
                return updated, pending, True, False
            if updated.execution_substate == EXECUTION_SUBSTATE_NOTE_UPDATE:
                updated = updated.exit_note_update()
            updated = updated.transition_to('running', resolution=resolution)
            tx.save_task(task.mark_started())
            return tx.commit(task, updated), pending, False, False
        return await self._arun_write_tx('accept_instance_message', accept)

    async def _repo_read_async(self, async_name: str, sync_name: str, *args: Any) -> Any:
        fn = getattr(self._repository, async_name, None)
        if inspect.iscoroutinefunction(fn):
            return await fn(*args)
        return getattr(self._repository, sync_name)(*args)

    # ── 事务内无状态业务逻辑（供 sync / async 双路径复用） ──────────────────

    def _do_create_task_with_root_agent_instance(
        self,
        tx: AgentRuntimeTx,
        *,
        actual_task_id: str,
        actual_root_instance_id: str,
        thread_id: str,
        current_working_directory: str,
        agent_definition_id: str,
        llm_provider_id: str,
        llm_model_binding_id: str,
        llm_policy_group_id: str | None,
        conversation_id: str | None,
        actual_trace_id: str,
        scene_id: str | None,
    ) -> tuple[AgentTask, AgentInstance]:
        _require_non_blank(actual_task_id, "task_id")
        if tx.contains_task(actual_task_id):
            raise ValueError(f"Agent 任务已存在: {actual_task_id}")
        _require_non_blank(actual_root_instance_id, "instance_id")
        if scene_id and tx.has_bound_scene_root(scene_id):
            raise SceneRootAlreadyBound('场景已有绑定的 root 实例。')
        if tx.contains_agent_instance(actual_root_instance_id):
            raise ValueError(f"Agent 实例已存在: {actual_root_instance_id}")
        root_instance = AgentInstance(
            instance_id=actual_root_instance_id,
            task_id=actual_task_id,
            thread_id=thread_id,
            current_working_directory=current_working_directory,
            agent_definition_id=agent_definition_id,
            llm_provider_id=llm_provider_id,
            llm_model_binding_id=llm_model_binding_id,
            conversation_id=conversation_id,
            trace_id=actual_trace_id,
            llm_policy_group_id=llm_policy_group_id,
        )
        task = AgentTask(
            task_id=actual_task_id,
            root_agent_instance_id=actual_root_instance_id,
            agent_instance_ids=(actual_root_instance_id,),
            scene_id=scene_id,
        )
        tx.save_task(task)
        return task, tx.commit(task, root_instance, create=True)

    def _do_create_child_agent_instance(
        self,
        tx: AgentRuntimeTx,
        *,
        task_id: str,
        parent_instance_id: str,
        actual_child_instance_id: str,
        thread_id: str,
        current_working_directory: str,
        agent_definition_id: str,
        llm_provider_id: str,
        llm_model_binding_id: str,
        llm_policy_group_id: str | None,
        conversation_id: str | None,
        actual_trace_id: str,
        actual_relation_id: str,
    ) -> tuple[AgentTask, AgentInstance, AgentParentChildRelation]:
        task = self._get_required_task_tx(tx, task_id)
        parent_instance = self._get_required_instance_tx(tx, parent_instance_id)
        if parent_instance.task_id != task_id:
            raise ValueError("父 Agent 实例不属于指定任务。")
        self._active_task(tx, parent_instance)
        _require_non_blank(actual_child_instance_id, "instance_id")
        if tx.contains_agent_instance(actual_child_instance_id):
            raise ValueError(f"Agent 实例已存在: {actual_child_instance_id}")
        child_instance = AgentInstance(
            instance_id=actual_child_instance_id,
            task_id=task_id,
            thread_id=thread_id,
            current_working_directory=current_working_directory,
            agent_definition_id=agent_definition_id,
            llm_provider_id=llm_provider_id,
            llm_model_binding_id=llm_model_binding_id,
            conversation_id=conversation_id,
            trace_id=actual_trace_id,
            llm_policy_group_id=llm_policy_group_id,
        )
        updated_task = task.add_child_relation(
            child_instance_id=actual_child_instance_id,
            parent_instance_id=parent_instance_id,
            relation_id=actual_relation_id,
        )
        relation = updated_task.parent_child_relations[-1]
        tx.save_task(updated_task)
        return updated_task, tx.commit(updated_task, child_instance, create=True), relation

    def _do_release_child_agent_instance(
        self,
        tx: AgentRuntimeTx,
        parent_instance_id: str,
        child_instance_id: str,
        *,
        reason: str,
        finishing: tuple[str, int] | None = None,
    ) -> tuple[AgentTask, list[AgentInstance]]:
        parent_instance = self._get_required_instance_tx(tx, parent_instance_id)
        child_instance = self._get_required_instance_tx(tx, child_instance_id)
        if parent_instance.task_id != child_instance.task_id:
            raise ValueError("父 Agent 与子 Agent 不属于同一任务。")
        task = self._get_required_task_tx(tx, parent_instance.task_id)
        relation = task.child_relation_of(child_instance_id)
        if relation is None:
            raise ValueError(f"子 Agent 实例不属于任务父子关系树: {child_instance_id}")
        if relation.parent_instance_id != parent_instance_id:
            raise ValueError("只能释放当前 Agent 直接创建的子 Agent。")
        if relation.is_released:
            raise ValueError(f"子 Agent 已释放: {child_instance_id}")
        release_instance_ids = self._collect_unreleased_child_tree(task, child_instance_id)
        if finishing is not None:
            if finishing != (child_instance.task_id, child_instance.status_version) or child_instance.status != 'running':
                raise ValueError('子执行已换代。')
        self._active_task(tx, child_instance)
        for iid in release_instance_ids:
            if finishing is not None and iid == child_instance_id:
                continue
            if self._get_required_instance_tx(tx, iid).status == 'running':
                raise ValueError('不能释放执行中的子 Agent。')
        updated_task = task.release_child_tree(
            child_instance_id,
            released_by_instance_id=parent_instance_id,
            reason=reason,
        )
        released_instances = self._delete_released_agent_instances_tx(tx, release_instance_ids)
        tx.save_task(updated_task)
        return updated_task, released_instances

    def _do_release_task_child_agent_instances(
        self,
        tx: AgentRuntimeTx,
        task_id: str,
        *,
        reason: str,
    ) -> tuple[AgentTask, list[AgentInstance]]:
        task = self._get_required_task_tx(tx, task_id)
        release_instance_ids = tuple(
            relation.child_instance_id
            for relation in task.parent_child_relations
            if not relation.is_released
        )
        if any(self._get_required_instance_tx(tx, iid).status == 'running' for iid in release_instance_ids):
            raise ValueError('不能释放执行中的子 Agent。')
        updated_task = task.release_all_children(
            released_by_instance_id=None,
            reason=reason,
        )
        released_instances = self._delete_released_agent_instances_tx(tx, release_instance_ids)
        tx.save_task(updated_task)
        return updated_task, released_instances

    def _do_start_task(self, tx: AgentRuntimeTx, task_id: str) -> AgentTask:
        task = self._get_required_task_tx(tx, task_id)
        if task.status != AGENT_TASK_STATUS_UNFINISHED:
            return task.transition_to(AGENT_TASK_STATUS_UNFINISHED)
        updated = task.mark_started()
        tx.save_task(updated)
        return updated

    def _do_complete_scene_task_and_reset_root_agent_instance(
        self,
        tx: AgentRuntimeTx,
        task_id: str,
        root_instance_id: str,
        *, expected_root_version: int | None = None,
    ) -> tuple[AgentTask, AgentInstance, list[AgentInstance]]:
        task = self._get_required_task_tx(tx, task_id)
        instance = self._get_required_instance_tx(tx, root_instance_id)
        self._ensure_scene_root_instance(task, instance)
        if expected_root_version is not None and (task.is_terminal or instance.status_version != expected_root_version):
            raise ValueError('任务已结束或 root 已换代。')
        updated_task = task.transition_to(AGENT_TASK_STATUS_COMPLETED).release_all_children(
            released_by_instance_id=None,
            reason="scene_task_completed",
        )
        released_instances = self._delete_released_agent_instances_tx(
            tx,
            tuple(
                relation.child_instance_id
                for relation in task.parent_child_relations
                if not relation.is_released
            ),
        )
        updated_instance = replace(instance.reset_for_next_scene_task(), pending_user_messages=())
        tx.save_task(updated_task)
        saved = tx.commit(updated_task, updated_instance)
        if not task.is_terminal:
            tx.record_undelivered(updated_task, instance)
            tx.record(updated_task, instance, 'agent.task.completed', task_id, {})
        return updated_task, saved, released_instances

    def _do_reset_scene_root_agent_instance_for_next_task(
        self,
        tx: AgentRuntimeTx,
        task_id: str,
        root_instance_id: str,
    ) -> AgentInstance:
        task = self._get_required_task_tx(tx, task_id)
        instance = self._get_required_instance_tx(tx, root_instance_id)
        self._ensure_scene_root_instance(task, instance)
        if not task.is_terminal:
            raise ValueError(f"Scene task 尚未结束，不能重置 root agent instance: {task_id}")
        tx.record_undelivered(task, instance)
        updated_instance = replace(instance.reset_for_next_scene_task(), pending_user_messages=())
        return tx.commit(task, updated_instance)

    def _do_prepare_scene_root_agent_instance_for_new_task(
        self,
        tx: AgentRuntimeTx,
        root_instance_id: str,
    ) -> tuple[AgentTask, AgentInstance, AgentTask | None]:
        instance = self._get_required_instance_tx(tx, root_instance_id)
        previous_task = self._get_required_task_tx(tx, instance.task_id)
        self._ensure_scene_root_instance(previous_task, instance)
        if not previous_task.is_terminal:
            return previous_task, instance, None
        new_task_id = _new_id("task")
        new_thread_id = _new_id("thread")
        new_trace_id = _new_id("trace")
        _require_non_blank(new_task_id, "task_id")
        if tx.contains_task(new_task_id):
            raise ValueError(f"Agent 任务已存在: {new_task_id}")
        next_task = AgentTask(
            task_id=new_task_id,
            root_agent_instance_id=instance.instance_id,
            agent_instance_ids=(instance.instance_id,),
            scene_id=previous_task.scene_id,
        )
        tx.record_undelivered(previous_task, instance)
        updated_instance = replace(instance, pending_user_messages=()).assign_to_new_scene_task(
            task_id=new_task_id,
            thread_id=new_thread_id,
            trace_id=new_trace_id,
        )
        tx.save_task(next_task)
        return next_task, tx.commit(next_task, updated_instance), previous_task

    def _do_bind_agent_instance_conversation(
        self,
        tx: AgentRuntimeTx,
        instance_id: str,
        conversation_id: str,
    ) -> AgentInstance:
        instance = self._get_required_instance_tx(tx, instance_id)
        updated = instance.bind_conversation(conversation_id)
        tx.save_agent_instance(updated)
        return updated

    def _do_switch_agent_instance_conversation(
        self,
        tx: AgentRuntimeTx,
        instance_id: str,
        conversation_id: str,
    ) -> AgentInstance:
        instance = self._get_required_instance_tx(tx, instance_id)
        updated = instance.switch_conversation(conversation_id)
        tx.save_agent_instance(updated)
        return updated

    def _do_update_agent_instance_execution_substate(
        self,
        tx: AgentRuntimeTx,
        instance_id: str,
        execution_substate: str | None,
    ) -> AgentInstance:
        instance = self._get_required_instance_tx(tx, instance_id)
        if execution_substate == EXECUTION_SUBSTATE_NOTE_UPDATE:
            updated = instance.enter_note_update()
        else:
            updated = instance.exit_note_update()
        tx.save_agent_instance(updated)
        return updated

    def _do_enqueue_agent_instance_user_message(
        self,
        tx: AgentRuntimeTx,
        instance_id: str,
        pending_message: PendingAgentUserMessage,
    ) -> tuple[AgentInstance, PendingAgentUserMessage]:
        instance = self._get_required_instance_tx(tx, instance_id)
        updated = instance.enqueue_user_message(pending_message)
        tx.save_agent_instance(updated)
        return updated, pending_message

    def _do_drain_agent_instance_user_messages(
        self,
        tx: AgentRuntimeTx,
        instance_id: str,
        predicate: Callable[[PendingAgentUserMessage], bool] | None,
        claim: tuple[str, int] | None = None,
    ) -> tuple[AgentInstance, tuple[PendingAgentUserMessage, ...]]:
        instance = self._get_required_instance_tx(tx, instance_id)
        self._check_inbox_claim(instance, claim)
        updated, drained_messages = instance.drain_pending_user_messages(predicate=predicate)
        if drained_messages:
            tx.save_agent_instance(updated)
        return updated, drained_messages

    def _do_remove_agent_instance_user_message(
        self,
        tx: AgentRuntimeTx,
        instance_id: str,
        message_id: str,
    ) -> tuple[AgentInstance, PendingAgentUserMessage | None]:
        instance = self._get_required_instance_tx(tx, instance_id)
        updated, removed_message = instance.remove_pending_user_message(message_id)
        if removed_message is not None:
            tx.save_agent_instance(updated)
        return updated, removed_message

    def _do_switch_agent_instance_llm_policy(
        self,
        tx: AgentRuntimeTx,
        instance_id: str,
        *,
        llm_policy_group_id: str,
        llm_provider_id: str,
        llm_model_binding_id: str,
    ) -> AgentInstance:
        instance = self._get_required_instance_tx(tx, instance_id)
        updated = instance.switch_llm_policy(
            llm_policy_group_id=llm_policy_group_id,
            llm_provider_id=llm_provider_id,
            llm_model_binding_id=llm_model_binding_id,
        )
        tx.save_agent_instance(updated)
        return updated

    def _do_transition_task(
        self,
        tx: AgentRuntimeTx,
        task_id: str,
        target_status: AgentTaskStatus,
        *,
        failure_message: str | None = None,
        expected_root_version: int | None = None,
        cancelled: bool = False,
    ) -> tuple[AgentTask, list[AgentInstance]]:
        task = self._get_required_task_tx(tx, task_id)
        if expected_root_version is not None:
            current = self._get_required_instance_tx(tx, task.root_agent_instance_id)
            if task.is_terminal or current.task_id != task_id or current.status_version != expected_root_version:
                raise ValueError('任务已结束或 root 已换代。')
        cleaned_failure_message = failure_message.strip() if failure_message is not None else None
        updated = task.transition_to(
            target_status,
            failure_message=cleaned_failure_message,
        )
        released_instances: list[AgentInstance] = []
        if target_status in {AGENT_TASK_STATUS_COMPLETED, AGENT_TASK_STATUS_FAILED}:
            release_reason = (
                "task_completed"
                if target_status == AGENT_TASK_STATUS_COMPLETED
                else (failure_message or "task_failed")
            )
            release_instance_ids = tuple(
                relation.child_instance_id
                for relation in updated.parent_child_relations
                if not relation.is_released
            )
            updated = updated.release_all_children(
                released_by_instance_id=None,
                reason=release_reason,
            )
            released_instances = self._delete_released_agent_instances_tx(tx, release_instance_ids)
            root = self._get_required_instance_tx(tx, task.root_agent_instance_id)
            if root.task_id != task_id:
                raise ValueError('root 已绑定其他任务。')
            idle = root.transition_to('idle', failure_message=cleaned_failure_message)
            tx.commit(task, replace(idle, pending_user_messages=()))
            if not task.is_terminal:
                tx.record_undelivered(updated, root)
                result = 'cancelled' if cancelled else updated.status
                tx.record(updated, root, f'agent.task.{result}', task_id,
                          dict(failure_message=cleaned_failure_message))
        tx.save_task(updated)
        return updated, released_instances

    def _do_transition_instance(
        self,
        tx: AgentRuntimeTx,
        instance_id: str,
        target_status: AgentInstanceStatus,
        *,
        failure_message: str | None = None,
    ) -> AgentInstance:
        instance = self._get_required_instance_tx(tx, instance_id)
        cleaned_failure_message = failure_message.strip() if failure_message is not None else None
        task = self._get_required_task_tx(tx, instance.task_id)
        if instance.waiting_reason == 'user_input':
            if target_status == 'running':
                raise ValueError('当前交互尚未回答。')
            return instance
        if target_status == 'running':
            self._active_task(tx, instance)
        updated = instance.transition_to(target_status, failure_message=cleaned_failure_message)
        return tx.commit(task, updated)

    # ── 同步公开 API ──────────────────────────────────────────────────────────

    def create_task_with_root_agent_instance(
        self,
        *,
        thread_id: str,
        current_working_directory: str,
        agent_definition_id: str,
        llm_provider_id: str,
        llm_model_binding_id: str,
        llm_policy_group_id: str | None = None,
        task_id: str | None = None,
        root_instance_id: str | None = None,
        conversation_id: str | None = None,
        trace_id: str | None = None,
        scene_id: str | None = None,
    ) -> tuple[AgentTask, AgentInstance]:
        """创建任务并同时创建唯一根 Agent 实例。

        业务规则：
        - 任务创建必须带根 Agent 实例，避免出现无入口任务；
        - 一个任务只能创建一次根实例；
        - 任务数量不设上限；
        - 根实例没有父实例，是 task 内父子关系树的根节点。
        """
        actual_task_id = task_id or _new_id("task")
        actual_root_instance_id = root_instance_id or _new_id("agent-instance")
        actual_trace_id = trace_id or _new_id("trace")
        task, root_instance = self._run_write_tx(
            "create_task_with_root_agent_instance",
            lambda tx: self._do_create_task_with_root_agent_instance(
                tx,
                actual_task_id=actual_task_id,
                actual_root_instance_id=actual_root_instance_id,
                thread_id=thread_id,
                current_working_directory=current_working_directory,
                agent_definition_id=agent_definition_id,
                llm_provider_id=llm_provider_id,
                llm_model_binding_id=llm_model_binding_id,
                llm_policy_group_id=llm_policy_group_id,
                conversation_id=conversation_id,
                actual_trace_id=actual_trace_id,
                scene_id=scene_id,
            ),
        )
        logger.info(
            "创建 Agent 任务及根实例: task_id=%s root_instance_id=%s",
            actual_task_id,
            actual_root_instance_id,
        )
        self._notify_instance_created(root_instance.instance_id, agent_definition_id)
        return task, root_instance

    def create_child_agent_instance(
        self,
        *,
        task_id: str,
        parent_instance_id: str,
        thread_id: str,
        current_working_directory: str,
        agent_definition_id: str,
        llm_provider_id: str,
        llm_model_binding_id: str,
        llm_policy_group_id: str | None = None,
        child_instance_id: str | None = None,
        conversation_id: str | None = None,
        trace_id: str | None = None,
        relation_id: str | None = None,
    ) -> tuple[AgentTask, AgentInstance, AgentParentChildRelation]:
        """在任务父子关系树中创建一个子 Agent 实例。

        业务规则：
        - task 必须存在；
        - parent_instance_id 必须属于该 task；
        - child_instance_id 不能已存在；
        - 子实例创建后立即挂到 parent 下；
        - 非根实例必须有父实例。
        """
        actual_child_instance_id = child_instance_id or _new_id("agent-instance")
        actual_trace_id = trace_id or _new_id("trace")
        actual_relation_id = relation_id or self._build_relation_id(
            task_id,
            parent_instance_id,
            actual_child_instance_id,
        )
        updated_task, child_instance, relation = self._run_write_tx(
            "create_child_agent_instance",
            lambda tx: self._do_create_child_agent_instance(
                tx,
                task_id=task_id,
                parent_instance_id=parent_instance_id,
                actual_child_instance_id=actual_child_instance_id,
                thread_id=thread_id,
                current_working_directory=current_working_directory,
                agent_definition_id=agent_definition_id,
                llm_provider_id=llm_provider_id,
                llm_model_binding_id=llm_model_binding_id,
                llm_policy_group_id=llm_policy_group_id,
                conversation_id=conversation_id,
                actual_trace_id=actual_trace_id,
                actual_relation_id=actual_relation_id,
            ),
        )
        logger.info(
            "创建子 Agent 实例: task_id=%s parent=%s child=%s",
            task_id,
            parent_instance_id,
            actual_child_instance_id,
        )
        self._notify_instance_created(child_instance.instance_id, agent_definition_id)
        return updated_task, child_instance, relation

    def list_tasks(self) -> list[AgentTask]:
        """列出当前项目运行时内所有任务。任务数量不设上限。"""
        return self._repository.list_tasks()

    def get_task(self, task_id: str) -> AgentTask:
        """按 task_id 获取任务，不存在时抛出 KeyError。"""
        return self._get_required_task(task_id)

    def get_agent_instance(self, instance_id: str) -> AgentInstance:
        """按 instance_id 获取 Agent 实例，不存在时抛出 KeyError。"""
        return self._get_required_instance(instance_id)

    def list_task_agent_instances(self, task_id: str) -> list[AgentInstance]:
        """列出任务内所有 Agent 实例。"""
        self._get_required_task(task_id)
        return self._repository.list_agent_instances_by_task(task_id)

    def list_thread_agent_instances(self, thread_id: str) -> list[AgentInstance]:
        """列出某个线程下的全部 Agent 实例。"""
        _require_non_blank(thread_id, "thread_id")
        return self._repository.list_agent_instances_by_thread(thread_id)

    def list_tasks_by_scene_id(self, scene_id: str) -> list[AgentTask]:
        """列出指定 scene 下的全部任务，按 created_at 倒序（最近在前）。"""
        _require_non_blank(scene_id, "scene_id")
        return self._repository.list_tasks_by_scene_id(scene_id)

    def get_active_root_agent_instance_by_scene(
        self,
        scene_id: str,
    ) -> tuple[AgentTask, AgentInstance] | None:
        """查询 scene 下当前活跃的 root agent instance。"""
        _require_non_blank(scene_id, "scene_id")
        tasks = self._repository.list_tasks_by_scene_id(scene_id)
        if not tasks:
            return None
        latest_task = tasks[0]
        if latest_task.is_terminal:
            return None
        instance = self._repository.get_agent_instance(latest_task.root_agent_instance_id)
        if instance is None:
            return None
        return latest_task, instance

    def get_last_root_agent_instance_by_scene(
        self,
        scene_id: str,
    ) -> tuple[AgentTask, AgentInstance] | None:
        """查询 scene 下最近一条 root agent instance，无论是否终态。"""
        _require_non_blank(scene_id, "scene_id")
        tasks = self._repository.list_tasks_by_scene_id(scene_id)
        if not tasks:
            return None
        latest_task = tasks[0]
        instance = self._repository.get_agent_instance(latest_task.root_agent_instance_id)
        if instance is None:
            return None
        return latest_task, instance

    def list_task_parent_child_relations(
        self,
        task_id: str,
    ) -> tuple[AgentParentChildRelation, ...]:
        """列出任务内的 Agent 父子关系树边集合。"""
        task = self._get_required_task(task_id)
        return task.parent_child_relations

    def list_child_agent_instances(self, parent_instance_id: str) -> list[AgentInstance]:
        """列出指定 Agent 实例的全部历史直接子实例。"""
        parent_instance = self._get_required_instance(parent_instance_id)
        task = self._get_required_task(parent_instance.task_id)
        child_ids = task.children_of(parent_instance_id)
        return [self._get_required_instance(child_id) for child_id in child_ids]

    def list_unreleased_child_agent_instances(self, parent_instance_id: str) -> list[AgentInstance]:
        """列出指定 Agent 实例当前仍未释放的直接子实例。"""
        parent_instance = self._get_required_instance(parent_instance_id)
        task = self._get_required_task(parent_instance.task_id)
        child_ids = task.unreleased_children_of(parent_instance_id)
        return [self._get_required_instance(child_id) for child_id in child_ids]

    def release_child_agent_instance(
        self,
        parent_instance_id: str,
        child_instance_id: str,
        *,
        reason: str,
    ) -> tuple[AgentTask, list[AgentInstance]]:
        """释放父 Agent 直接创建的子 Agent 及其未释放后代。"""
        _require_non_blank(reason, "release_reason")
        updated_task, released_instances = self._run_write_tx(
            "release_child_agent_instance",
            lambda tx: self._do_release_child_agent_instance(
                tx,
                parent_instance_id,
                child_instance_id,
                reason=reason,
            ),
        )
        self._notify_instances_released([instance.instance_id for instance in released_instances])
        return updated_task, released_instances

    def release_task_child_agent_instances(
        self,
        task_id: str,
        *,
        reason: str,
    ) -> tuple[AgentTask, list[AgentInstance]]:
        """释放任务内全部未释放子 Agent 租约。"""
        _require_non_blank(reason, "release_reason")
        updated_task, released_instances = self._run_write_tx(
            "release_task_child_agent_instances",
            lambda tx: self._do_release_task_child_agent_instances(
                tx,
                task_id,
                reason=reason,
            ),
        )
        self._notify_instances_released([instance.instance_id for instance in released_instances])
        return updated_task, released_instances

    def get_parent_agent_instance(self, child_instance_id: str) -> AgentInstance | None:
        """查询指定 Agent 实例的父实例；根实例返回 None。"""
        child_instance = self._get_required_instance(child_instance_id)
        task = self._get_required_task(child_instance.task_id)
        parent_id = task.parent_of(child_instance_id)
        if parent_id is None:
            return None
        return self._get_required_instance(parent_id)

    def start_task(self, task_id: str) -> AgentTask:
        """记录 Task 首次真正开始执行，同时保持 unfinished 生命周期状态。"""
        return self._run_write_tx("start_task", lambda tx: self._do_start_task(tx, task_id))

    def pause_task(self, task_id: str) -> AgentTask:
        """确认任务仍处于未完成生命周期状态。"""
        return self._transition_task(task_id, AGENT_TASK_STATUS_UNFINISHED)

    def resume_task(self, task_id: str) -> AgentTask:
        """确认任务仍处于未完成生命周期状态。"""
        return self._transition_task(task_id, AGENT_TASK_STATUS_UNFINISHED)

    def complete_task(self, task_id: str, *, expected_root_version: int | None = None) -> AgentTask:
        """显式标记任务完成。任务完成不由单个实例完成自动推导。"""
        return self._transition_task(task_id, AGENT_TASK_STATUS_COMPLETED, expected_root_version=expected_root_version)

    def complete_scene_task_and_reset_root_agent_instance(
        self,
        task_id: str,
        root_instance_id: str,
        *, expected_root_version: int | None = None,
    ) -> tuple[AgentTask, AgentInstance]:
        """完成 Scene 当前 task，并把长期复用的 root agent instance 恢复为待命状态。"""
        updated_task, updated_instance, released_instances = self._run_write_tx(
            "complete_scene_task_and_reset_root_agent_instance",
            lambda tx: self._do_complete_scene_task_and_reset_root_agent_instance(
                tx, task_id, root_instance_id, expected_root_version=expected_root_version,
            ),
        )
        self._notify_instances_released([instance.instance_id for instance in released_instances])
        self._notify_task_terminal(updated_task.task_id, updated_task.status)
        return updated_task, updated_instance

    def reset_scene_root_agent_instance_for_next_task(
        self,
        task_id: str,
        root_instance_id: str,
    ) -> AgentInstance:
        """把已完成 task 上的 Scene root agent instance 重置为可接收新任务。"""
        return self._run_write_tx(
            "reset_scene_root_agent_instance_for_next_task",
            lambda tx: self._do_reset_scene_root_agent_instance_for_next_task(
                tx,
                task_id,
                root_instance_id,
            ),
        )

    def prepare_scene_root_agent_instance_for_new_task(
        self,
        root_instance_id: str,
    ) -> tuple[AgentTask, AgentInstance]:
        """为同一 Scene 的下一条用户消息创建新 task，并复用既有 root agent instance。"""
        next_task, updated_instance, previous_task = self._run_write_tx(
            "prepare_scene_root_agent_instance_for_new_task",
            lambda tx: self._do_prepare_scene_root_agent_instance_for_new_task(
                tx,
                root_instance_id,
            ),
        )
        if previous_task is not None:
            logger.info(
                "Scene root Agent 实例复用并切换到新任务: scene_id=%s root_instance_id=%s previous_task_id=%s next_task_id=%s",
                previous_task.scene_id,
                root_instance_id,
                previous_task.task_id,
                next_task.task_id,
            )
        return next_task, updated_instance

    def fail_task(
        self, task_id: str, failure_message: str, *, expected_root_version: int | None = None,
    ) -> AgentTask:
        """标记任务失败。"""
        return self._transition_task(
            task_id, AGENT_TASK_STATUS_FAILED, failure_message=failure_message,
            expected_root_version=expected_root_version,
        )

    def cancel_task(self, task_id: str) -> AgentTask:
        """取消任务。取消属于失败结束的一种业务原因。"""
        return self._transition_task(
            task_id,
            AGENT_TASK_STATUS_FAILED,
            failure_message="任务被用户或系统取消。", cancelled=True,
        )

    def start_agent_instance(self, instance_id: str) -> AgentInstance:
        """将 Agent 实例执行载体标记为 running。"""
        return self._transition_instance(instance_id, AGENT_INSTANCE_STATUS_RUNNING)

    def pause_agent_instance(self, instance_id: str) -> AgentInstance:
        """将 Agent 实例执行载体恢复为 ready。"""
        return self._transition_instance(instance_id, AGENT_INSTANCE_STATUS_READY)

    def resume_agent_instance(self, instance_id: str) -> AgentInstance:
        """将 Agent 实例执行载体重新标记为 running。"""
        return self._transition_instance(instance_id, AGENT_INSTANCE_STATUS_RUNNING)

    def complete_agent_instance(self, instance_id: str) -> AgentInstance:
        """任务完成后将 Agent 实例执行载体恢复为 ready。"""
        return self._transition_instance(instance_id, AGENT_INSTANCE_STATUS_READY)

    def fail_agent_instance(
        self,
        instance_id: str,
        failure_message: str,
    ) -> AgentInstance:
        """记录最近失败原因并将执行载体恢复为 ready。"""
        return self._transition_instance(
            instance_id,
            AGENT_INSTANCE_STATUS_READY,
            failure_message=failure_message,
        )

    def interrupt_agent_instance(
        self,
        instance_id: str,
        interruption_message: str,
    ) -> AgentInstance:
        """记录技术性执行中断，并将执行载体恢复为 ready。"""
        return self._transition_instance(
            instance_id,
            AGENT_INSTANCE_STATUS_READY,
            failure_message=interruption_message,
        )

    def cancel_agent_instance(self, instance_id: str) -> AgentInstance:
        """取消当前实例执行载体，把它恢复为 ready。"""
        return self._transition_instance(
            instance_id,
            AGENT_INSTANCE_STATUS_READY,
            failure_message="Agent 实例执行被取消。",
        )

    def bind_agent_instance_conversation(
        self,
        instance_id: str,
        conversation_id: str,
    ) -> AgentInstance:
        """为 Agent 实例绑定历史会话 ID。"""
        return self._run_write_tx(
            "bind_agent_instance_conversation",
            lambda tx: self._do_bind_agent_instance_conversation(tx, instance_id, conversation_id),
        )

    def switch_agent_instance_conversation(
        self,
        instance_id: str,
        conversation_id: str,
    ) -> AgentInstance:
        return self._run_write_tx(
            "switch_agent_instance_conversation",
            lambda tx: self._do_switch_agent_instance_conversation(tx, instance_id, conversation_id),
        )

    def update_agent_instance_execution_substate(
        self,
        instance_id: str,
        execution_substate: str | None,
    ) -> AgentInstance:
        """更新 Agent 实例的执行子状态并持久化。"""
        return self._run_write_tx(
            "update_agent_instance_execution_substate",
            lambda tx: self._do_update_agent_instance_execution_substate(
                tx,
                instance_id,
                execution_substate,
            ),
        )

    def _build_pending_user_message(
        self,
        *,
        user_text: str,
        attachments: tuple[PendingUserMessageAttachment, ...],
        client_message_id: str | None,
        message_id: str | None,
        metadata: dict[str, Any] | None,
    ) -> PendingAgentUserMessage:
        if not isinstance(user_text, str):
            raise ValueError("user_text 必须是字符串。")
        if not user_text.strip() and not attachments:
            raise ValueError("user_text 和 attachments 必须至少提供一个。")
        actual_message_id = message_id or _new_id("pending-user-message")
        return PendingAgentUserMessage(
            message_id=actual_message_id,
            user_text=user_text,
            attachments=attachments,
            client_message_id=client_message_id,
            metadata=dict(metadata or {}),
        )

    def enqueue_agent_instance_user_message(
        self,
        instance_id: str,
        *,
        user_text: str,
        attachments: tuple[PendingUserMessageAttachment, ...] = (),
        client_message_id: str | None = None,
        message_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> tuple[AgentInstance, PendingAgentUserMessage]:
        """把用户消息追加到 Agent 实例待处理队列。"""
        pending_message = self._build_pending_user_message(
            user_text=user_text,
            attachments=attachments,
            client_message_id=client_message_id,
            message_id=message_id,
            metadata=metadata,
        )
        return self._run_write_tx(
            "enqueue_agent_instance_user_message",
            lambda tx: self._do_enqueue_agent_instance_user_message(tx, instance_id, pending_message),
        )

    def drain_agent_instance_user_messages(
        self,
        instance_id: str,
        *,
        predicate: Callable[[PendingAgentUserMessage], bool] | None = None,
        claim: tuple[str, int] | None = None,
    ) -> tuple[AgentInstance, tuple[PendingAgentUserMessage, ...]]:
        """按 FIFO 顺序取出并清空 Agent 实例待处理用户消息队列。"""
        read_empty = getattr(self._repository, "get_empty_inbox_instance", None)
        if callable(read_empty):
            empty = read_empty(instance_id)
            if empty is not None:
                self._check_inbox_claim(empty, claim)
                return empty, ()
        return self._run_write_tx(
            "drain_agent_instance_user_messages",
            lambda tx: self._do_drain_agent_instance_user_messages(tx, instance_id, predicate, claim),
        )

    def remove_agent_instance_user_message(
        self,
        instance_id: str,
        message_id: str,
    ) -> tuple[AgentInstance, PendingAgentUserMessage | None]:
        _require_non_blank(message_id, "message_id")
        return self._run_write_tx(
            "remove_agent_instance_user_message",
            lambda tx: self._do_remove_agent_instance_user_message(tx, instance_id, message_id),
        )

    def switch_agent_instance_llm_policy(
        self,
        instance_id: str,
        *,
        llm_policy_group_id: str,
        llm_provider_id: str,
        llm_model_binding_id: str,
    ) -> AgentInstance:
        return self._run_write_tx(
            "switch_agent_instance_llm_policy",
            lambda tx: self._do_switch_agent_instance_llm_policy(
                tx,
                instance_id,
                llm_policy_group_id=llm_policy_group_id,
                llm_provider_id=llm_provider_id,
                llm_model_binding_id=llm_model_binding_id,
            ),
        )

    # ── 异步公开 API（无 RLock 持锁跨越 await；提交后在事件循环触发观察者） ────

    async def areset_runtime_state(self, lookup: Callable | None = None) -> int:
        self._event_loop = asyncio.get_running_loop()
        recovered = await self._repository.areset_runtime_state(lookup)
        if recovered and self._relay is not None:
            await self._relay.recover()
        return recovered

    async def acreate_task_with_root_agent_instance(
        self,
        *,
        thread_id: str,
        current_working_directory: str,
        agent_definition_id: str,
        llm_provider_id: str,
        llm_model_binding_id: str,
        llm_policy_group_id: str | None = None,
        task_id: str | None = None,
        root_instance_id: str | None = None,
        conversation_id: str | None = None,
        trace_id: str | None = None,
        scene_id: str | None = None,
    ) -> tuple[AgentTask, AgentInstance]:
        actual_task_id = task_id or _new_id("task")
        actual_root_instance_id = root_instance_id or _new_id("agent-instance")
        actual_trace_id = trace_id or _new_id("trace")
        task, root_instance = await self._arun_write_tx(
            "create_task_with_root_agent_instance",
            lambda tx: self._do_create_task_with_root_agent_instance(
                tx,
                actual_task_id=actual_task_id,
                actual_root_instance_id=actual_root_instance_id,
                thread_id=thread_id,
                current_working_directory=current_working_directory,
                agent_definition_id=agent_definition_id,
                llm_provider_id=llm_provider_id,
                llm_model_binding_id=llm_model_binding_id,
                llm_policy_group_id=llm_policy_group_id,
                conversation_id=conversation_id,
                actual_trace_id=actual_trace_id,
                scene_id=scene_id,
            ),
        )
        logger.info(
            "创建 Agent 任务及根实例: task_id=%s root_instance_id=%s",
            actual_task_id,
            actual_root_instance_id,
        )
        self._notify_instance_created(root_instance.instance_id, agent_definition_id)
        return task, root_instance

    async def acreate_child_agent_instance(
        self,
        *,
        task_id: str,
        parent_instance_id: str,
        thread_id: str,
        current_working_directory: str,
        agent_definition_id: str,
        llm_provider_id: str,
        llm_model_binding_id: str,
        llm_policy_group_id: str | None = None,
        child_instance_id: str | None = None,
        conversation_id: str | None = None,
        trace_id: str | None = None,
        relation_id: str | None = None,
    ) -> tuple[AgentTask, AgentInstance, AgentParentChildRelation]:
        actual_child_instance_id = child_instance_id or _new_id("agent-instance")
        actual_trace_id = trace_id or _new_id("trace")
        actual_relation_id = relation_id or self._build_relation_id(
            task_id,
            parent_instance_id,
            actual_child_instance_id,
        )
        updated_task, child_instance, relation = await self._arun_write_tx(
            "create_child_agent_instance",
            lambda tx: self._do_create_child_agent_instance(
                tx,
                task_id=task_id,
                parent_instance_id=parent_instance_id,
                actual_child_instance_id=actual_child_instance_id,
                thread_id=thread_id,
                current_working_directory=current_working_directory,
                agent_definition_id=agent_definition_id,
                llm_provider_id=llm_provider_id,
                llm_model_binding_id=llm_model_binding_id,
                llm_policy_group_id=llm_policy_group_id,
                conversation_id=conversation_id,
                actual_trace_id=actual_trace_id,
                actual_relation_id=actual_relation_id,
            ),
        )
        logger.info(
            "创建子 Agent 实例: task_id=%s parent=%s child=%s",
            task_id,
            parent_instance_id,
            actual_child_instance_id,
        )
        self._notify_instance_created(child_instance.instance_id, agent_definition_id)
        return updated_task, child_instance, relation

    async def alist_tasks(self) -> list[AgentTask]:
        return await self._repo_read_async("alist_tasks", "list_tasks")

    async def aget_task(self, task_id: str) -> AgentTask:
        return await self._aget_required_task(task_id)

    async def aget_agent_instance(self, instance_id: str) -> AgentInstance:
        return await self._aget_required_instance(instance_id)

    async def alist_task_agent_instances(self, task_id: str) -> list[AgentInstance]:
        await self._aget_required_task(task_id)
        return await self._repo_read_async(
            "alist_agent_instances_by_task",
            "list_agent_instances_by_task",
            task_id,
        )

    async def alist_thread_agent_instances(self, thread_id: str) -> list[AgentInstance]:
        _require_non_blank(thread_id, "thread_id")
        return await self._repo_read_async(
            "alist_agent_instances_by_thread",
            "list_agent_instances_by_thread",
            thread_id,
        )

    async def alist_tasks_by_scene_id(self, scene_id: str) -> list[AgentTask]:
        _require_non_blank(scene_id, "scene_id")
        return await self._repo_read_async(
            "alist_tasks_by_scene_id",
            "list_tasks_by_scene_id",
            scene_id,
        )

    async def aget_active_root_agent_instance_by_scene(
        self,
        scene_id: str,
    ) -> tuple[AgentTask, AgentInstance] | None:
        _require_non_blank(scene_id, "scene_id")
        tasks = await self._repo_read_async(
            "alist_tasks_by_scene_id",
            "list_tasks_by_scene_id",
            scene_id,
        )
        if not tasks:
            return None
        latest_task = tasks[0]
        if latest_task.is_terminal:
            return None
        instance = await self._aget_instance_opt(latest_task.root_agent_instance_id)
        if instance is None:
            return None
        return latest_task, instance

    async def aget_last_root_agent_instance_by_scene(
        self,
        scene_id: str,
    ) -> tuple[AgentTask, AgentInstance] | None:
        _require_non_blank(scene_id, "scene_id")
        tasks = await self._repo_read_async(
            "alist_tasks_by_scene_id",
            "list_tasks_by_scene_id",
            scene_id,
        )
        if not tasks:
            return None
        latest_task = tasks[0]
        instance = await self._aget_instance_opt(latest_task.root_agent_instance_id)
        if instance is None:
            return None
        return latest_task, instance

    async def alist_task_parent_child_relations(
        self,
        task_id: str,
    ) -> tuple[AgentParentChildRelation, ...]:
        task = await self._aget_required_task(task_id)
        return task.parent_child_relations

    async def alist_child_agent_instances(self, parent_instance_id: str) -> list[AgentInstance]:
        parent_instance = await self._aget_required_instance(parent_instance_id)
        task = await self._aget_required_task(parent_instance.task_id)
        child_ids = task.children_of(parent_instance_id)
        return [await self._aget_required_instance(child_id) for child_id in child_ids]

    async def alist_unreleased_child_agent_instances(
        self,
        parent_instance_id: str,
    ) -> list[AgentInstance]:
        parent_instance = await self._aget_required_instance(parent_instance_id)
        task = await self._aget_required_task(parent_instance.task_id)
        child_ids = task.unreleased_children_of(parent_instance_id)
        return [await self._aget_required_instance(child_id) for child_id in child_ids]

    async def afinish_child_execution(
        self, parent_id: str, instance_id: str, *, task_id: str, version: int, reason: str,
    ) -> tuple[AgentTask, list[AgentInstance]]:
        task, released = await self._arun_write_tx(
            'finish_child_execution', lambda tx: self._do_release_child_agent_instance(
                tx, parent_id, instance_id, reason=reason, finishing=(task_id, version),
            ),
        )
        self._notify_instances_released([item.instance_id for item in released])
        return task, released

    async def arelease_child_agent_instance(
        self,
        parent_instance_id: str,
        child_instance_id: str,
        *,
        reason: str,
    ) -> tuple[AgentTask, list[AgentInstance]]:
        _require_non_blank(reason, "release_reason")
        updated_task, released_instances = await self._arun_write_tx(
            "release_child_agent_instance",
            lambda tx: self._do_release_child_agent_instance(
                tx,
                parent_instance_id,
                child_instance_id,
                reason=reason,
            ),
        )
        self._notify_instances_released([instance.instance_id for instance in released_instances])
        return updated_task, released_instances

    async def arelease_task_child_agent_instances(
        self,
        task_id: str,
        *,
        reason: str,
    ) -> tuple[AgentTask, list[AgentInstance]]:
        _require_non_blank(reason, "release_reason")
        updated_task, released_instances = await self._arun_write_tx(
            "release_task_child_agent_instances",
            lambda tx: self._do_release_task_child_agent_instances(
                tx,
                task_id,
                reason=reason,
            ),
        )
        self._notify_instances_released([instance.instance_id for instance in released_instances])
        return updated_task, released_instances

    async def aget_parent_agent_instance(self, child_instance_id: str) -> AgentInstance | None:
        child_instance = await self._aget_required_instance(child_instance_id)
        task = await self._aget_required_task(child_instance.task_id)
        parent_id = task.parent_of(child_instance_id)
        if parent_id is None:
            return None
        return await self._aget_required_instance(parent_id)

    async def astart_task(self, task_id: str) -> AgentTask:
        return await self._arun_write_tx("start_task", lambda tx: self._do_start_task(tx, task_id))

    async def apause_task(self, task_id: str) -> AgentTask:
        return await self._atransition_task(task_id, AGENT_TASK_STATUS_UNFINISHED)

    async def aresume_task(self, task_id: str) -> AgentTask:
        return await self._atransition_task(task_id, AGENT_TASK_STATUS_UNFINISHED)

    async def acomplete_task(self, task_id: str, *, expected_root_version: int | None = None) -> AgentTask:
        return await self._atransition_task(
            task_id, AGENT_TASK_STATUS_COMPLETED, expected_root_version=expected_root_version,
        )

    async def acomplete_scene_task_and_reset_root_agent_instance(
        self,
        task_id: str,
        root_instance_id: str,
        *, expected_root_version: int | None = None,
    ) -> tuple[AgentTask, AgentInstance]:
        updated_task, updated_instance, released_instances = await self._arun_write_tx(
            "complete_scene_task_and_reset_root_agent_instance",
            lambda tx: self._do_complete_scene_task_and_reset_root_agent_instance(
                tx, task_id, root_instance_id, expected_root_version=expected_root_version,
            ),
        )
        self._notify_instances_released([instance.instance_id for instance in released_instances])
        self._notify_task_terminal(updated_task.task_id, updated_task.status)
        return updated_task, updated_instance

    async def areset_scene_root_agent_instance_for_next_task(
        self,
        task_id: str,
        root_instance_id: str,
    ) -> AgentInstance:
        return await self._arun_write_tx(
            "reset_scene_root_agent_instance_for_next_task",
            lambda tx: self._do_reset_scene_root_agent_instance_for_next_task(
                tx,
                task_id,
                root_instance_id,
            ),
        )

    async def aprepare_scene_root_agent_instance_for_new_task(
        self,
        root_instance_id: str,
    ) -> tuple[AgentTask, AgentInstance]:
        next_task, updated_instance, previous_task = await self._arun_write_tx(
            "prepare_scene_root_agent_instance_for_new_task",
            lambda tx: self._do_prepare_scene_root_agent_instance_for_new_task(
                tx,
                root_instance_id,
            ),
        )
        if previous_task is not None:
            logger.info(
                "Scene root Agent 实例复用并切换到新任务: scene_id=%s root_instance_id=%s previous_task_id=%s next_task_id=%s",
                previous_task.scene_id,
                root_instance_id,
                previous_task.task_id,
                next_task.task_id,
            )
        return next_task, updated_instance

    async def afail_task(
        self, task_id: str, failure_message: str, *, expected_root_version: int | None = None,
    ) -> AgentTask:
        return await self._atransition_task(
            task_id, AGENT_TASK_STATUS_FAILED, failure_message=failure_message,
            expected_root_version=expected_root_version,
        )

    async def acancel_task(self, task_id: str) -> AgentTask:
        return await self._atransition_task(
            task_id,
            AGENT_TASK_STATUS_FAILED,
            failure_message="任务被用户或系统取消。", cancelled=True,
        )

    async def astart_agent_instance(self, instance_id: str) -> AgentInstance:
        return await self._atransition_instance(instance_id, AGENT_INSTANCE_STATUS_RUNNING)

    async def apause_agent_instance(self, instance_id: str) -> AgentInstance:
        return await self._atransition_instance(instance_id, AGENT_INSTANCE_STATUS_READY)

    async def aresume_agent_instance(self, instance_id: str) -> AgentInstance:
        return await self._atransition_instance(instance_id, AGENT_INSTANCE_STATUS_RUNNING)

    async def acomplete_agent_instance(self, instance_id: str) -> AgentInstance:
        return await self._atransition_instance(instance_id, AGENT_INSTANCE_STATUS_READY)

    async def afail_agent_instance(
        self,
        instance_id: str,
        failure_message: str,
    ) -> AgentInstance:
        return await self._atransition_instance(
            instance_id,
            AGENT_INSTANCE_STATUS_READY,
            failure_message=failure_message,
        )

    async def ainterrupt_agent_instance(
        self,
        instance_id: str,
        interruption_message: str,
    ) -> AgentInstance:
        return await self._atransition_instance(
            instance_id,
            AGENT_INSTANCE_STATUS_READY,
            failure_message=interruption_message,
        )

    async def acancel_agent_instance(self, instance_id: str) -> AgentInstance:
        return await self._atransition_instance(
            instance_id,
            AGENT_INSTANCE_STATUS_READY,
            failure_message="Agent 实例执行被取消。",
        )

    async def abind_agent_instance_conversation(
        self,
        instance_id: str,
        conversation_id: str,
    ) -> AgentInstance:
        return await self._arun_write_tx(
            "bind_agent_instance_conversation",
            lambda tx: self._do_bind_agent_instance_conversation(tx, instance_id, conversation_id),
        )

    async def aswitch_agent_instance_conversation(
        self,
        instance_id: str,
        conversation_id: str,
    ) -> AgentInstance:
        return await self._arun_write_tx(
            "switch_agent_instance_conversation",
            lambda tx: self._do_switch_agent_instance_conversation(tx, instance_id, conversation_id),
        )

    async def aupdate_agent_instance_execution_substate(
        self,
        instance_id: str,
        execution_substate: str | None,
    ) -> AgentInstance:
        return await self._arun_write_tx(
            "update_agent_instance_execution_substate",
            lambda tx: self._do_update_agent_instance_execution_substate(
                tx,
                instance_id,
                execution_substate,
            ),
        )

    async def aenqueue_agent_instance_user_message(
        self,
        instance_id: str,
        *,
        user_text: str,
        attachments: tuple[PendingUserMessageAttachment, ...] = (),
        client_message_id: str | None = None,
        message_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> tuple[AgentInstance, PendingAgentUserMessage]:
        pending_message = self._build_pending_user_message(
            user_text=user_text,
            attachments=attachments,
            client_message_id=client_message_id,
            message_id=message_id,
            metadata=metadata,
        )
        return await self._arun_write_tx(
            "enqueue_agent_instance_user_message",
            lambda tx: self._do_enqueue_agent_instance_user_message(tx, instance_id, pending_message),
        )

    @staticmethod
    def _check_inbox_claim(instance: AgentInstance, claim: tuple[str, int] | None) -> None:
        if claim is not None and (instance.status != 'running' or (instance.task_id, instance.status_version) != claim):
            raise ValueError('执行已失效，不能消费当前来信。')

    async def aclaim_instance_inbox(
        self, instance_id: str, *, claim: tuple[str, int],
    ) -> AgentInstance:
        """认领本轮 FIFO，不提前删除。会话写入成功后由原 drain 按消息 ID 确认。"""
        read_empty = getattr(self._repository, 'aget_empty_inbox_instance', None)
        if inspect.iscoroutinefunction(read_empty):
            empty = await read_empty(instance_id)
            if empty is not None:
                self._check_inbox_claim(empty, claim)
                return empty

        def reserve(tx: AgentRuntimeTx) -> AgentInstance:
            instance = self._get_required_instance_tx(tx, instance_id)
            self._check_inbox_claim(instance, claim)
            if all(message.in_delivery for message in instance.pending_user_messages):
                return instance
            messages = tuple(replace(m, in_delivery=True) for m in instance.pending_user_messages)
            updated = replace(instance, pending_user_messages=messages)
            tx.save_agent_instance(updated)
            return updated

        return await self._arun_write_tx('claim_instance_inbox', reserve)

    async def adrain_agent_instance_user_messages(
        self,
        instance_id: str,
        *,
        predicate: Callable[[PendingAgentUserMessage], bool] | None = None,
        claim: tuple[str, int] | None = None,
    ) -> tuple[AgentInstance, tuple[PendingAgentUserMessage, ...]]:
        read_empty = getattr(self._repository, "aget_empty_inbox_instance", None)
        if inspect.iscoroutinefunction(read_empty):
            empty = await read_empty(instance_id)
            if empty is not None:
                self._check_inbox_claim(empty, claim)
                return empty, ()
        return await self._arun_write_tx(
            "drain_agent_instance_user_messages",
            lambda tx: self._do_drain_agent_instance_user_messages(tx, instance_id, predicate, claim),
        )

    async def aremove_agent_instance_user_message(
        self,
        instance_id: str,
        message_id: str,
    ) -> tuple[AgentInstance, PendingAgentUserMessage | None]:
        _require_non_blank(message_id, "message_id")
        return await self._arun_write_tx(
            "remove_agent_instance_user_message",
            lambda tx: self._do_remove_agent_instance_user_message(tx, instance_id, message_id),
        )

    async def aswitch_agent_instance_llm_policy(
        self,
        instance_id: str,
        *,
        llm_policy_group_id: str,
        llm_provider_id: str,
        llm_model_binding_id: str,
    ) -> AgentInstance:
        return await self._arun_write_tx(
            "switch_agent_instance_llm_policy",
            lambda tx: self._do_switch_agent_instance_llm_policy(
                tx,
                instance_id,
                llm_policy_group_id=llm_policy_group_id,
                llm_provider_id=llm_provider_id,
                llm_model_binding_id=llm_model_binding_id,
            ),
        )

    # ── 内部状态流转、查询及校验辅助 ───────────────────────────────────────────

    def _transition_task(
        self,
        task_id: str,
        target_status: AgentTaskStatus,
        *,
        failure_message: str | None = None,
        expected_root_version: int | None = None,
        cancelled: bool = False,
    ) -> AgentTask:
        """执行任务状态流转并保存。"""
        updated, released_instances = self._run_write_tx(
            f"transition_task:{target_status}",
            lambda tx: self._do_transition_task(
                tx, task_id, target_status, failure_message=failure_message,
                expected_root_version=expected_root_version, cancelled=cancelled,
            ),
        )
        self._notify_instances_released([instance.instance_id for instance in released_instances])
        self._notify_task_terminal(updated.task_id, updated.status)
        return updated

    async def _atransition_task(
        self,
        task_id: str,
        target_status: AgentTaskStatus,
        *,
        failure_message: str | None = None,
        expected_root_version: int | None = None,
        cancelled: bool = False,
    ) -> AgentTask:
        updated, released_instances = await self._arun_write_tx(
            f"transition_task:{target_status}",
            lambda tx: self._do_transition_task(
                tx, task_id, target_status, failure_message=failure_message,
                expected_root_version=expected_root_version, cancelled=cancelled,
            ),
        )
        self._notify_instances_released([instance.instance_id for instance in released_instances])
        self._notify_task_terminal(updated.task_id, updated.status)
        return updated

    def _transition_instance(
        self,
        instance_id: str,
        target_status: AgentInstanceStatus,
        *,
        failure_message: str | None = None,
    ) -> AgentInstance:
        """执行 Agent 实例状态流转并保存。"""
        return self._run_write_tx(
            f"transition_instance:{target_status}",
            lambda tx: self._do_transition_instance(
                tx,
                instance_id,
                target_status,
                failure_message=failure_message,
            ),
        )

    async def _atransition_instance(
        self,
        instance_id: str,
        target_status: AgentInstanceStatus,
        *,
        failure_message: str | None = None,
    ) -> AgentInstance:
        return await self._arun_write_tx(
            f"transition_instance:{target_status}",
            lambda tx: self._do_transition_instance(
                tx,
                instance_id,
                target_status,
                failure_message=failure_message,
            ),
        )

    def _get_required_task_tx(self, tx: AgentRuntimeTx, task_id: str) -> AgentTask:
        _require_non_blank(task_id, "task_id")
        task = tx.get_task(task_id)
        if task is None:
            raise KeyError(f"Agent 任务不存在: {task_id}")
        return task

    def _get_required_instance_tx(self, tx: AgentRuntimeTx, instance_id: str) -> AgentInstance:
        _require_non_blank(instance_id, "instance_id")
        instance = tx.get_agent_instance(instance_id)
        if instance is None:
            raise KeyError(f"Agent 实例不存在: {instance_id}")
        return instance

    def _get_required_task(self, task_id: str) -> AgentTask:
        """获取必然存在的任务。"""
        _require_non_blank(task_id, "task_id")
        task = self._repository.get_task(task_id)
        if task is None:
            raise KeyError(f"Agent 任务不存在: {task_id}")
        return task

    def _get_required_instance(self, instance_id: str) -> AgentInstance:
        """获取必然存在的 Agent 实例。"""
        _require_non_blank(instance_id, "instance_id")
        instance = self._repository.get_agent_instance(instance_id)
        if instance is None:
            raise KeyError(f"Agent 实例不存在: {instance_id}")
        return instance

    async def _aget_task_opt(self, task_id: str) -> AgentTask | None:
        return await self._repo_read_async("aget_task", "get_task", task_id)

    async def _aget_instance_opt(self, instance_id: str) -> AgentInstance | None:
        return await self._repo_read_async("aget_agent_instance", "get_agent_instance", instance_id)

    async def _aget_required_task(self, task_id: str) -> AgentTask:
        _require_non_blank(task_id, "task_id")
        task = await self._aget_task_opt(task_id)
        if task is None:
            raise KeyError(f"Agent 任务不存在: {task_id}")
        return task

    async def _aget_required_instance(self, instance_id: str) -> AgentInstance:
        _require_non_blank(instance_id, "instance_id")
        instance = await self._aget_instance_opt(instance_id)
        if instance is None:
            raise KeyError(f"Agent 实例不存在: {instance_id}")
        return instance

    def _collect_unreleased_child_tree(
        self,
        task: AgentTask,
        child_instance_id: str,
    ) -> tuple[str, ...]:
        """收集指定子 Agent 及其所有未释放后代实例 ID。"""
        ordered: list[str] = []
        stack = [child_instance_id]
        while stack:
            current_id = stack.pop()
            if current_id in ordered:
                continue
            ordered.append(current_id)
            stack.extend(reversed(task.unreleased_children_of(current_id)))
        return tuple(ordered)

    def _delete_released_agent_instances_tx(
        self,
        tx: AgentRuntimeTx,
        instance_ids: tuple[str, ...],
    ) -> list[AgentInstance]:
        """在当前事务内删除已释放的一次性子 Agent 实例，并返回删除前快照供提交后发布事件。"""
        released_instances: list[AgentInstance] = []
        task = None
        for instance_id in instance_ids:
            instance = tx.get_agent_instance(instance_id)
            if instance is None:
                continue
            if task is None:
                task = self._get_required_task_tx(tx, instance.task_id)
            tx.remove(task, instance)
            released_instances.append(instance)
        return released_instances

    def _ensure_scene_root_instance(self, task: AgentTask, instance: AgentInstance) -> None:
        """校验实例是指定 Scene task 的 root agent instance。"""
        if task.scene_id is None:
            raise ValueError(f"任务未绑定 Scene，不能按 Scene root agent instance 复用: {task.task_id}")
        if task.task_id != instance.task_id or task.root_agent_instance_id != instance.instance_id:
            raise ValueError(
                f"Agent 实例不是 Scene task 的 root instance: "
                f"task_id={task.task_id} root={task.root_agent_instance_id} instance={instance.instance_id}"
            )

    def _build_relation_id(
        self,
        task_id: str,
        parent_instance_id: str,
        child_instance_id: str,
    ) -> str:
        """生成任务内父子关系 ID。"""
        return f"relation-{task_id}-{parent_instance_id}-{child_instance_id}"
