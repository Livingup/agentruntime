# -*- coding: utf-8 -*-
"""Agent 运行时任务与实例管理北向网关实现。"""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable
from typing import Any, Callable
from uuid import uuid4

logger = logging.getLogger(__name__)


def _safe_runtime_task_label(value: str | None, *, max_length: int = 80) -> str:
    raw = (value or "unknown").strip()
    safe = "".join(char if char.isalnum() or char in {".", "_", "-"} else "-" for char in raw)
    return (safe.strip("-._") or "unknown")[:max_length]


from agent_runtime.agent.agent_instance import AgentInstance, PendingAgentUserMessage
from agent_runtime.agent.agent_runtime_repository import SceneInventory
from agent_runtime.communication.runtime_event_publisher import CommunicationRuntimeEventPublisher
from agent_runtime.agent.agent_runtime_service import (
    AgentInstanceLifecycleObserver,
    AgentRuntimeService,
    SceneRootAlreadyBound,
)
from agent_runtime.agent.agent_task import AgentParentChildRelation, AgentTask
from agent_runtime.agent.north_gateway.agent_runtime_contracts import (
    AgentRuntimeGateway,
    AttachSceneRequest,
    AttachSceneResponse,
    CreateChildAgentInstanceRequest,
    CreateTaskWithRootAgentInstanceRequest,
    DetachSceneRequest,
    DetachSceneResponse,
)
from agent_runtime.communication.north_gateway.communication_contracts import (
    CommunicationGateway,
    CreateCommunicationStreamRequest,
    call_communication_gateway_async,
)
from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry
from agent_runtime.scene.north_gateway.scene_contracts import SceneGateway, read_scene_async


class AgentRuntimeGatewayImpl(AgentRuntimeGateway):
    """Agent 运行时任务与实例管理北向网关实现。

    该实现只做契约到领域服务的转发，保持北向调用方与领域服务内部实现解耦。
    后续 Agent 执行引擎、内部调度器或管理接口都应依赖 AgentRuntimeGateway 契约。

    可选注入 SceneGateway 以支持 attach_scene 编排：当不需要 scene 维度入口时（例如
    单元测试或纯任务管理脚本）可以省略，调用 attach_scene 会抛 RuntimeError。
    """

    def __init__(
        self,
        service: AgentRuntimeService,
        scene_gateway: SceneGateway | None = None,
        communication_gateway: CommunicationGateway | None = None,
        *,
        file_resource_service_getter: Callable[[], Any] | None = None,
        after_status_publish: Callable[[Any], Awaitable[None]] | None = None,
    ) -> None:
        # Agent 运行时领域服务。负责维护任务、实例状态和任务内父子关系树。
        self._service = service
        # Scene 北向网关。attach_scene 用其读取 bound_agent_definition_id /
        # project.workspace_path，并校验 scene 与 workspace 归属；conversation_id 按 task 维度管理。
        self._scene_gateway = scene_gateway
        self._communication_gateway = communication_gateway
        self._file_resource_service_getter = file_resource_service_getter
        if communication_gateway is not None:
            service.set_status_publisher(
                CommunicationRuntimeEventPublisher(communication_gateway, after_publish=after_status_publish),
                self._aensure_scene_communication_stream,
            )
        self._lifecycle_observer: AgentInstanceLifecycleObserver | None = None
        self._extra_lifecycle_observers: list[AgentInstanceLifecycleObserver] = []
        self._scene_cleanup: set[asyncio.Task] = set()

    def _schedule_scene_cleanup(self, task_id: str) -> None:
        worker = _delete_task_terminals(task_id)
        if worker is not None:
            self._scene_cleanup.add(worker)
            worker.add_done_callback(self._scene_cleanup.discard)

    async def adrain_scene_cleanup(self) -> None:
        # Producers are already stopped by lifespan. Join admitted terminal cleanup.
        while pending := [task for task in self._scene_cleanup if not task.done()]:
            await asyncio.wait(pending)
        await self._service.adrain_notifications()

    def set_after_status_publish(self, after_status_publish: Callable[[Any], Awaitable[None]] | None) -> None:
        if self._communication_gateway is not None:
            self._service.set_status_publisher(
                CommunicationRuntimeEventPublisher(self._communication_gateway, after_publish=after_status_publish),
                self._aensure_scene_communication_stream,
            )

    def set_file_resource_service_getter(self, getter: Callable[[], Any]) -> None:
        self._file_resource_service_getter = getter

    def set_agent_instance_lifecycle_observer(
        self,
        observer: AgentInstanceLifecycleObserver | None,
    ) -> None:
        """透传 Agent 实例生命周期观察者到领域服务（组合根装配外部联动时调用）。"""
        self._lifecycle_observer = observer
        self._service.set_lifecycle_observer(observer)

    def add_agent_instance_lifecycle_observer(
        self,
        observer: AgentInstanceLifecycleObserver,
    ) -> Callable[[], None]:
        """追加额外的 Agent 实例生命周期观察者，返回取消注册函数。"""
        if observer not in self._extra_lifecycle_observers:
            self._extra_lifecycle_observers.append(observer)
        remove_from_service = self._service.add_lifecycle_observer(observer)

        def _remove() -> None:
            if observer in self._extra_lifecycle_observers:
                self._extra_lifecycle_observers.remove(observer)
            remove_from_service()

        return _remove

    def add_task_terminal_listener(
        self,
        listener: Callable[[str, str], None],
    ) -> Callable[[], None]:
        """追加任务进入终态后的非阻塞监听器，返回取消注册函数。"""
        return self._service.add_task_terminal_listener(listener)

    def _notify_instance_activated(self, instance: AgentInstance) -> None:
        """仅在用户 attach Scene、实际取得既有实例后发布激活事件。"""
        observers: list[AgentInstanceLifecycleObserver] = []
        if self._lifecycle_observer is not None:
            observers.append(self._lifecycle_observer)
        for extra in self._extra_lifecycle_observers:
            if extra not in observers:
                observers.append(extra)
        for observer in observers:
            try:
                observer.on_agent_instance_activated(
                    instance.instance_id,
                    instance.agent_definition_id,
                )
            except Exception:
                logger.exception(
                    "Agent 实例激活观察者处理失败: instance_id=%s agent_definition_id=%s",
                    instance.instance_id,
                    instance.agent_definition_id,
                )

    def create_task_with_root_agent_instance(
        self,
        request: CreateTaskWithRootAgentInstanceRequest,
    ) -> tuple[AgentTask, AgentInstance]:
        """创建任务并同时创建唯一根 Agent 实例。"""
        return self._service.create_task_with_root_agent_instance(
            task_id=request.task_id,
            root_instance_id=request.root_instance_id,
            thread_id=request.thread_id,
            current_working_directory=request.current_working_directory,
            agent_definition_id=request.agent_definition_id,
            llm_provider_id=request.llm_provider_id,
            llm_model_binding_id=request.llm_model_binding_id,
            llm_policy_group_id=request.llm_policy_group_id,
            conversation_id=request.conversation_id,
            trace_id=request.trace_id,
            scene_id=request.scene_id,
        )

    def create_child_agent_instance(
        self,
        request: CreateChildAgentInstanceRequest,
    ) -> tuple[AgentTask, AgentInstance, AgentParentChildRelation]:
        """在任务父子关系树中创建一个子 Agent 实例。"""
        return self._service.create_child_agent_instance(
            task_id=request.task_id,
            parent_instance_id=request.parent_instance_id,
            child_instance_id=request.child_instance_id,
            thread_id=request.thread_id,
            current_working_directory=request.current_working_directory,
            agent_definition_id=request.agent_definition_id,
            llm_provider_id=request.llm_provider_id,
            llm_model_binding_id=request.llm_model_binding_id,
            llm_policy_group_id=request.llm_policy_group_id,
            conversation_id=request.conversation_id,
            trace_id=request.trace_id,
            relation_id=request.relation_id,
        )

    def list_tasks(self) -> list[AgentTask]:
        """列出当前运行时内所有任务。"""
        return self._service.list_tasks()

    def list_scene_tasks(self, scene_id: str) -> list[AgentTask]:
        """列出指定 scene 下的全部任务，按 created_at 倒序。"""
        return self._service.list_tasks_by_scene_id(scene_id)

    def get_task(self, task_id: str) -> AgentTask:
        """按 task_id 获取任务。"""
        return self._service.get_task(task_id)

    def get_agent_instance(self, instance_id: str) -> AgentInstance:
        """按 instance_id 获取 Agent 实例。"""
        return self._service.get_agent_instance(instance_id)

    def list_task_agent_instances(self, task_id: str) -> list[AgentInstance]:
        """列出任务内全部 Agent 实例。"""
        return self._service.list_task_agent_instances(task_id)

    def list_thread_agent_instances(self, thread_id: str) -> list[AgentInstance]:
        """列出线程下全部 Agent 实例。"""
        return self._service.list_thread_agent_instances(thread_id)

    def list_task_parent_child_relations(
        self,
        task_id: str,
    ) -> tuple[AgentParentChildRelation, ...]:
        """列出任务内 Agent 父子关系树边集合。"""
        return self._service.list_task_parent_child_relations(task_id)

    def list_child_agent_instances(self, parent_instance_id: str) -> list[AgentInstance]:
        """列出指定 Agent 实例的历史直接子实例。"""
        return self._service.list_child_agent_instances(parent_instance_id)

    def list_unreleased_child_agent_instances(self, parent_instance_id: str) -> list[AgentInstance]:
        """列出指定 Agent 实例当前未释放的直接子实例。"""
        return self._service.list_unreleased_child_agent_instances(parent_instance_id)

    def release_child_agent_instance(
        self,
        parent_instance_id: str,
        child_instance_id: str,
        *,
        reason: str,
    ) -> tuple[AgentTask, list[AgentInstance]]:
        """释放父 Agent 直接创建的子 Agent 及其未释放后代。"""
        return self._service.release_child_agent_instance(
            parent_instance_id,
            child_instance_id,
            reason=reason,
        )

    def release_task_child_agent_instances(
        self,
        task_id: str,
        *,
        reason: str,
    ) -> tuple[AgentTask, list[AgentInstance]]:
        """释放任务内全部未释放子 Agent。"""
        return self._service.release_task_child_agent_instances(
            task_id,
            reason=reason,
        )

    def get_parent_agent_instance(self, child_instance_id: str) -> AgentInstance | None:
        """查询指定 Agent 实例的父实例；根实例返回 None。"""
        return self._service.get_parent_agent_instance(child_instance_id)

    def start_task(self, task_id: str) -> AgentTask:
        """确认任务仍处于未完成生命周期状态。"""
        return self._service.start_task(task_id)

    def pause_task(self, task_id: str) -> AgentTask:
        """暂停不改变 Task 生命周期状态，仅保持未完成。"""
        return self._service.pause_task(task_id)

    def resume_task(self, task_id: str) -> AgentTask:
        """恢复不改变 Task 生命周期状态，仅保持未完成。"""
        return self._service.resume_task(task_id)

    def complete_task(self, task_id: str, *, expected_root_version: int | None = None) -> AgentTask:
        """显式标记任务完成。"""
        return self._service.complete_task(task_id, expected_root_version=expected_root_version)

    def complete_scene_task_and_reset_root_agent_instance(
        self,
        task_id: str,
        root_instance_id: str,
        *, expected_root_version: int | None = None,
    ) -> tuple[AgentTask, AgentInstance]:
        """完成 Scene 当前 task，并把长期复用的 root agent instance 恢复为待命状态。"""
        return self._service.complete_scene_task_and_reset_root_agent_instance(
            task_id, root_instance_id, expected_root_version=expected_root_version,
        )

    def reset_scene_root_agent_instance_for_next_task(
        self,
        task_id: str,
        root_instance_id: str,
    ) -> AgentInstance:
        """兼容恢复已完成 task 上的 Scene root agent instance，使其可接收下一轮任务。"""
        return self._service.reset_scene_root_agent_instance_for_next_task(
            task_id,
            root_instance_id,
        )

    def prepare_scene_root_agent_instance_for_new_task(
        self,
        root_instance_id: str,
    ) -> tuple[AgentTask, AgentInstance]:
        """为下一条用户消息创建新的 Scene task，并复用同一个 root agent instance。"""
        return self._service.prepare_scene_root_agent_instance_for_new_task(root_instance_id)

    def fail_task(
        self, task_id: str, failure_message: str, *, expected_root_version: int | None = None,
    ) -> AgentTask:
        """标记任务失败。"""
        return self._service.fail_task(task_id, failure_message, expected_root_version=expected_root_version)

    def cancel_task(self, task_id: str) -> AgentTask:
        """取消任务。"""
        return self._service.cancel_task(task_id)

    def start_agent_instance(self, instance_id: str) -> AgentInstance:
        """将 Agent 实例执行载体标记为 running。"""
        return self._service.start_agent_instance(instance_id)

    def pause_agent_instance(self, instance_id: str) -> AgentInstance:
        """无待答阻塞时将实例恢复为 idle。"""
        return self._service.pause_agent_instance(instance_id)

    def resume_agent_instance(self, instance_id: str) -> AgentInstance:
        """将 Agent 实例执行载体重新标记为 running。"""
        return self._service.resume_agent_instance(instance_id)

    def complete_agent_instance(self, instance_id: str) -> AgentInstance:
        """无待答阻塞时将实例恢复为 idle。"""
        return self._service.complete_agent_instance(instance_id)

    def fail_agent_instance(
        self,
        instance_id: str,
        failure_message: str,
    ) -> AgentInstance:
        """无待答阻塞时记录失败原因并恢复为 idle。"""
        return self._service.fail_agent_instance(instance_id, failure_message)

    def interrupt_agent_instance(
        self,
        instance_id: str,
        interruption_message: str,
    ) -> AgentInstance:
        """无待答阻塞时记录技术性中断并恢复为 idle。"""
        return self._service.interrupt_agent_instance(instance_id, interruption_message)

    def cancel_agent_instance(self, instance_id: str) -> AgentInstance:
        """取消当前执行，不结算用户待答。"""
        return self._service.cancel_agent_instance(instance_id)

    def bind_agent_instance_conversation(
        self,
        instance_id: str,
        conversation_id: str,
    ) -> AgentInstance:
        """为 Agent 实例绑定历史会话 ID。"""
        return self._service.bind_agent_instance_conversation(
            instance_id,
            conversation_id,
        )

    def switch_agent_instance_conversation(
        self,
        instance_id: str,
        conversation_id: str,
    ) -> AgentInstance:
        return self._service.switch_agent_instance_conversation(
            instance_id,
            conversation_id,
        )

    def update_agent_instance_execution_substate(
        self,
        instance_id: str,
        execution_substate: str | None,
    ) -> AgentInstance:
        return self._service.update_agent_instance_execution_substate(
            instance_id,
            execution_substate,
        )


    def enqueue_agent_instance_user_message(
        self,
        instance_id: str,
        *,
        user_text: str,
        attachments=(),
        client_message_id: str | None = None,
        message_id: str | None = None,
        metadata: dict[str, object] | None = None,
    ):
        """把用户消息追加到 Agent 实例待处理队列。"""
        return self._service.enqueue_agent_instance_user_message(
            instance_id,
            user_text=user_text,
            attachments=attachments,
            client_message_id=client_message_id,
            message_id=message_id,
            metadata=metadata,
        )

    def drain_agent_instance_user_messages(
        self,
        instance_id: str,
        *,
        predicate: Callable[[PendingAgentUserMessage], bool] | None = None,
        claim: tuple[str, int] | None = None,
    ):
        """按 FIFO 顺序取出并清空 Agent 实例待处理用户消息队列。"""
        return self._service.drain_agent_instance_user_messages(instance_id, predicate=predicate, claim=claim)

    def remove_agent_instance_user_message(
        self,
        instance_id: str,
        message_id: str,
    ):
        return self._service.remove_agent_instance_user_message(instance_id, message_id)

    def switch_agent_instance_llm_policy(
        self,
        instance_id: str,
        *,
        llm_policy_group_id: str,
        llm_provider_id: str,
        llm_model_binding_id: str,
    ) -> AgentInstance:
        return self._service.switch_agent_instance_llm_policy(
            instance_id,
            llm_policy_group_id=llm_policy_group_id,
            llm_provider_id=llm_provider_id,
            llm_model_binding_id=llm_model_binding_id,
        )

    def attach_scene(
        self,
        scene_id: str,
        request: AttachSceneRequest,
    ) -> AttachSceneResponse:
        """连接 scene 并自动恢复或首次创建 root agent instance。

        调用顺序：
        1. 通过 SceneGateway（按 ``request.workspace_path`` 路由）读取 scene
           ——拿 ``bound_agent_definition_id`` 与工作目录，工作目录直接取 ``request.workspace_path``。
        2. 拒绝 archived scene。
        3. 查 scene 下「活跃 root instance」，存在即返回 mode=resumed。
        4. 否则查 scene 下「最近 root instance」：存在则恢复同一个 root instance 的待命态并返回 mode=resumed。
        5. Scene 首次 attach 才使用 fallback LLM 创建首个 task + root instance。
        6. conversation_id 按 task 维度创建和清理，不再通过 scene 做跨 task 复用。
        """
        if self._scene_gateway is None:
            raise RuntimeError(
                "AgentRuntimeGatewayImpl 未注入 SceneGateway，无法处理 attach_scene。"
            )

        workspace_path = request.workspace_path
        scene = self._scene_gateway.get_scene(workspace_path, scene_id)
        if scene.status == "archived":
            raise ValueError(f"Scene 已归档，不允许 attach: {scene_id}")

        stream_id = f"stream-scene-{scene_id}"
        event_stream_url = f"/api/communication/streams/{stream_id}/events"

        # 1. Scene 下存在非终态 task 时，直接复用当前 root instance。
        active = self._service.get_active_root_agent_instance_by_scene(scene_id)
        if active is not None:
            task, instance = active
            self._ensure_scene_communication_stream(
                stream_id=stream_id,
                scene_id=scene_id,
                workspace_path=workspace_path,
                task=task,
                instance=instance,
            )
            self._notify_instance_activated(instance)
            return AttachSceneResponse(
                mode="resumed",
                task=task,
                instance=instance,
                communication_stream_id=stream_id,
                event_stream_url=event_stream_url,
            )

        # 2. 若 Scene 已有历史 root instance，则复用同一个 instance 身份。
        #    旧版本 end_task 可能把 root instance 置为 completed；这里只做待命态恢复，
        #    不创建新的 root agent instance。下一条用户消息到来时再创建新的 task/conversation。
        last = self._service.get_last_root_agent_instance_by_scene(scene_id)
        if last is not None:
            task, instance = last
            self._ensure_scene_communication_stream(
                stream_id=stream_id,
                scene_id=scene_id,
                workspace_path=workspace_path,
                task=task,
                instance=instance,
            )
            self._notify_instance_activated(instance)
            return AttachSceneResponse(
                mode="resumed",
                task=task,
                instance=instance,
                communication_stream_id=stream_id,
                event_stream_url=event_stream_url,
            )

        # 3. Scene 首次 attach：创建第一条 task + root instance。
        if not request.fallback_llm_provider_id or not request.fallback_llm_model_binding_id:
            raise ValueError(
                f"Scene 下首次创建 root agent instance 必须提供 fallback LLM"
                f" provider 与 model binding: {scene_id}"
            )
        llm_provider_id = request.fallback_llm_provider_id
        llm_model_binding_id = request.fallback_llm_model_binding_id
        llm_policy_group_id = request.fallback_llm_policy_group_id
        mode = "created"

        # 4. 创建首个 task + root instance；conversation_id 留空，由第一次用户消息创建独立 conversation。
        new_thread_id = f"thread-{uuid4()}"
        try:
            task, instance = self._service.create_task_with_root_agent_instance(
                thread_id=new_thread_id,
                current_working_directory=workspace_path,
                agent_definition_id=scene.bound_agent_definition_id,
                llm_provider_id=llm_provider_id,
                llm_model_binding_id=llm_model_binding_id,
                llm_policy_group_id=llm_policy_group_id,
                conversation_id=None,
                scene_id=scene_id,
            )
        except SceneRootAlreadyBound:
            bound = self._service.get_last_root_agent_instance_by_scene(scene_id)
            if not bound or bound[0].task_id != bound[1].task_id:
                raise
            task, instance = bound
            mode = 'resumed'
            self._notify_instance_activated(instance)

        # 5. Scene 通信流按 scene 维度复用；conversation_id 按 task 维度由执行引擎创建，
        #    不再回写到 scene 形成跨 task 的对话上下文复用。
        self._ensure_scene_communication_stream(
            stream_id=stream_id,
            scene_id=scene_id,
            workspace_path=workspace_path,
            task=task,
            instance=instance,
        )

        return AttachSceneResponse(
            mode=mode,
            task=task,
            instance=instance,
            communication_stream_id=stream_id,
            event_stream_url=event_stream_url,
        )

    def _ensure_scene_communication_stream(
        self,
        *,
        stream_id: str,
        scene_id: str,
        workspace_path: str,
        task: AgentTask,
        instance: AgentInstance,
    ) -> None:
        if self._communication_gateway is None:
            return
        try:
            self._communication_gateway.get_stream(stream_id)
            return
        except KeyError:
            pass
        try:
            self._communication_gateway.create_stream(
                CreateCommunicationStreamRequest(
                    stream_id=stream_id,
                    topic="agent.scene",
                    owner_id=instance.agent_definition_id,
                    metadata={
                        "scene_id": scene_id,
                        "workspace_path": workspace_path,
                        "task_id": task.task_id,
                        "thread_id": instance.thread_id,
                        "agent_instance_id": instance.instance_id,
                        "agent_definition_id": instance.agent_definition_id,
                        "trace_id": instance.trace_id,
                    },
                ),
            )
        except ValueError:
            return

    async def _aensure_scene_communication_stream(
        self,
        *,
        stream_id: str,
        scene_id: str,
        workspace_path: str,
        task_id: str,
        instance: AgentInstance,
    ) -> None:
        if self._communication_gateway is None:
            return
        try:
            await call_communication_gateway_async(
                self._communication_gateway,
                "aget_stream",
                "get_stream",
                stream_id,
            )
            return
        except KeyError:
            pass
        try:
            await call_communication_gateway_async(
                self._communication_gateway,
                "acreate_stream",
                "create_stream",
                CreateCommunicationStreamRequest(
                    stream_id=stream_id,
                    topic="agent.scene",
                    owner_id=instance.agent_definition_id,
                    metadata={
                        "scene_id": scene_id,
                        "workspace_path": workspace_path,
                        "task_id": task_id,
                        "thread_id": instance.thread_id,
                        "agent_instance_id": instance.instance_id,
                        "agent_definition_id": instance.agent_definition_id,
                        "trace_id": instance.trace_id,
                    },
                ),
            )
        except ValueError:
            return

    def detach_scene(
        self,
        scene_id: str,
        request: DetachSceneRequest,
    ) -> DetachSceneResponse:
        """显式停止 scene，将其下未结束 task 标记为失败结束，并让保留的 root 回到 idle。

        遍历 scene 下全部 task（按 created_at DESC），对每个未结束 task：
        - 取消该 task 下全部 instance 的当前执行载体；
        - 将 task 本身标记为失败结束。
        已结束的 task 不受影响（幂等）。
        """
        tasks = self._service.list_tasks_by_scene_id(scene_id)
        cancelled_task_count = 0
        cancelled_instance_count = 0

        for task in tasks:
            if task.is_terminal:
                continue
            for instance_id in task.agent_instance_ids:
                try:
                    self._service.get_agent_instance(instance_id)
                except KeyError:
                    continue
                cancelled_instance_count += 1
            self._schedule_scene_cleanup(task.task_id)
            self._service.cancel_task(task.task_id)
            cancelled_task_count += 1

        logger.info(
            "detach_scene 完成: scene_id=%s, workspace=%s, "
            "cancelled_tasks=%d, cancelled_instances=%d",
            scene_id,
            request.workspace_path,
            cancelled_task_count,
            cancelled_instance_count,
        )
        return DetachSceneResponse(
            cancelled_task_count=cancelled_task_count,
            cancelled_instance_count=cancelled_instance_count,
        )

    # ── 异步北向网关 API（主事件循环非阻塞转发至 AgentRuntimeService） ────────

    async def acreate_task_with_root_agent_instance(
        self,
        request: CreateTaskWithRootAgentInstanceRequest,
    ) -> tuple[AgentTask, AgentInstance]:
        return await self._service.acreate_task_with_root_agent_instance(
            task_id=request.task_id,
            root_instance_id=request.root_instance_id,
            thread_id=request.thread_id,
            current_working_directory=request.current_working_directory,
            agent_definition_id=request.agent_definition_id,
            llm_provider_id=request.llm_provider_id,
            llm_model_binding_id=request.llm_model_binding_id,
            llm_policy_group_id=request.llm_policy_group_id,
            conversation_id=request.conversation_id,
            trace_id=request.trace_id,
            scene_id=request.scene_id,
        )

    async def acreate_child_agent_instance(
        self,
        request: CreateChildAgentInstanceRequest,
    ) -> tuple[AgentTask, AgentInstance, AgentParentChildRelation]:
        return await self._service.acreate_child_agent_instance(
            task_id=request.task_id,
            parent_instance_id=request.parent_instance_id,
            child_instance_id=request.child_instance_id,
            thread_id=request.thread_id,
            current_working_directory=request.current_working_directory,
            agent_definition_id=request.agent_definition_id,
            llm_provider_id=request.llm_provider_id,
            llm_model_binding_id=request.llm_model_binding_id,
            llm_policy_group_id=request.llm_policy_group_id,
            conversation_id=request.conversation_id,
            trace_id=request.trace_id,
            relation_id=request.relation_id,
        )

    async def alist_tasks(self) -> list[AgentTask]:
        return await self._service.alist_tasks()

    async def alist_scene_tasks(self, scene_id: str) -> list[AgentTask]:
        return await self._service.alist_tasks_by_scene_id(scene_id)

    async def aget_task(self, task_id: str) -> AgentTask:
        return await self._service.aget_task(task_id)

    async def aget_agent_instance(self, instance_id: str) -> AgentInstance:
        return await self._service.aget_agent_instance(instance_id)

    async def alist_task_agent_instances(self, task_id: str) -> list[AgentInstance]:
        return await self._service.alist_task_agent_instances(task_id)

    async def alist_thread_agent_instances(self, thread_id: str) -> list[AgentInstance]:
        return await self._service.alist_thread_agent_instances(thread_id)

    async def alist_task_parent_child_relations(
        self,
        task_id: str,
    ) -> tuple[AgentParentChildRelation, ...]:
        return await self._service.alist_task_parent_child_relations(task_id)

    async def alist_child_agent_instances(self, parent_instance_id: str) -> list[AgentInstance]:
        return await self._service.alist_child_agent_instances(parent_instance_id)

    async def alist_unreleased_child_agent_instances(
        self,
        parent_instance_id: str,
    ) -> list[AgentInstance]:
        return await self._service.alist_unreleased_child_agent_instances(parent_instance_id)

    async def arelease_child_agent_instance(
        self,
        parent_instance_id: str,
        child_instance_id: str,
        *,
        reason: str,
    ) -> tuple[AgentTask, list[AgentInstance]]:
        return await self._service.arelease_child_agent_instance(
            parent_instance_id,
            child_instance_id,
            reason=reason,
        )

    async def arelease_task_child_agent_instances(
        self,
        task_id: str,
        *,
        reason: str,
    ) -> tuple[AgentTask, list[AgentInstance]]:
        return await self._service.arelease_task_child_agent_instances(
            task_id,
            reason=reason,
        )

    async def aget_parent_agent_instance(self, child_instance_id: str) -> AgentInstance | None:
        return await self._service.aget_parent_agent_instance(child_instance_id)

    async def astart_task(self, task_id: str) -> AgentTask:
        return await self._service.astart_task(task_id)

    async def apause_task(self, task_id: str) -> AgentTask:
        return await self._service.apause_task(task_id)

    async def aresume_task(self, task_id: str) -> AgentTask:
        return await self._service.aresume_task(task_id)

    async def acomplete_task(self, task_id: str, *, expected_root_version: int | None = None) -> AgentTask:
        return await self._service.acomplete_task(task_id, expected_root_version=expected_root_version)

    async def acomplete_scene_task_and_reset_root_agent_instance(
        self, task_id: str, root_instance_id: str, *, expected_root_version: int | None = None,
    ) -> tuple[AgentTask, AgentInstance]:
        return await self._service.acomplete_scene_task_and_reset_root_agent_instance(
            task_id, root_instance_id, expected_root_version=expected_root_version,
        )

    async def areset_scene_root_agent_instance_for_next_task(
        self,
        task_id: str,
        root_instance_id: str,
    ) -> AgentInstance:
        return await self._service.areset_scene_root_agent_instance_for_next_task(
            task_id,
            root_instance_id,
        )

    async def aprepare_scene_root_agent_instance_for_new_task(
        self,
        root_instance_id: str,
    ) -> tuple[AgentTask, AgentInstance]:
        return await self._service.aprepare_scene_root_agent_instance_for_new_task(
            root_instance_id,
        )

    async def afail_task(
        self, task_id: str, failure_message: str, *, expected_root_version: int | None = None,
    ) -> AgentTask:
        return await self._service.afail_task(task_id, failure_message, expected_root_version=expected_root_version)

    async def acancel_task(self, task_id: str) -> AgentTask:
        return await self._service.acancel_task(task_id)

    async def astart_agent_instance(self, instance_id: str) -> AgentInstance:
        return await self._service.astart_agent_instance(instance_id)

    async def apause_agent_instance(self, instance_id: str) -> AgentInstance:
        return await self._service.apause_agent_instance(instance_id)

    async def aresume_agent_instance(self, instance_id: str) -> AgentInstance:
        return await self._service.aresume_agent_instance(instance_id)

    async def acomplete_agent_instance(self, instance_id: str) -> AgentInstance:
        return await self._service.acomplete_agent_instance(instance_id)

    async def afail_agent_instance(
        self,
        instance_id: str,
        failure_message: str,
    ) -> AgentInstance:
        return await self._service.afail_agent_instance(instance_id, failure_message)

    async def ainterrupt_agent_instance(
        self,
        instance_id: str,
        interruption_message: str,
    ) -> AgentInstance:
        return await self._service.ainterrupt_agent_instance(instance_id, interruption_message)

    async def acancel_agent_instance(self, instance_id: str) -> AgentInstance:
        return await self._service.acancel_agent_instance(instance_id)

    async def abind_agent_instance_conversation(
        self,
        instance_id: str,
        conversation_id: str,
    ) -> AgentInstance:
        return await self._service.abind_agent_instance_conversation(
            instance_id,
            conversation_id,
        )

    async def aswitch_agent_instance_conversation(
        self,
        instance_id: str,
        conversation_id: str,
    ) -> AgentInstance:
        return await self._service.aswitch_agent_instance_conversation(
            instance_id,
            conversation_id,
        )

    async def aupdate_agent_instance_execution_substate(
        self,
        instance_id: str,
        execution_substate: str | None,
    ) -> AgentInstance:
        return await self._service.aupdate_agent_instance_execution_substate(
            instance_id,
            execution_substate,
        )

    async def aenqueue_agent_instance_user_message(
        self,
        instance_id: str,
        *,
        user_text: str,
        attachments=(),
        client_message_id: str | None = None,
        message_id: str | None = None,
        metadata: dict[str, object] | None = None,
    ):
        return await self._service.aenqueue_agent_instance_user_message(
            instance_id,
            user_text=user_text,
            attachments=attachments,
            client_message_id=client_message_id,
            message_id=message_id,
            metadata=metadata,
        )

    async def aclaim_instance_inbox(
        self, instance_id: str, *, claim: tuple[str, int],
    ) -> AgentInstance:
        return await self._service.aclaim_instance_inbox(instance_id, claim=claim)

    async def adrain_agent_instance_user_messages(
        self,
        instance_id: str,
        *,
        predicate: Callable[[Any], bool] | None = None,
        claim: tuple[str, int] | None = None,
    ):
        return await self._service.adrain_agent_instance_user_messages(
            instance_id, predicate=predicate, claim=claim,
        )

    async def aremove_agent_instance_user_message(
        self,
        instance_id: str,
        message_id: str,
    ):
        return await self._service.aremove_agent_instance_user_message(instance_id, message_id)

    async def aswitch_agent_instance_llm_policy(
        self,
        instance_id: str,
        *,
        llm_policy_group_id: str,
        llm_provider_id: str,
        llm_model_binding_id: str,
    ) -> AgentInstance:
        return await self._service.aswitch_agent_instance_llm_policy(
            instance_id,
            llm_policy_group_id=llm_policy_group_id,
            llm_provider_id=llm_provider_id,
            llm_model_binding_id=llm_model_binding_id,
        )

    def bind_projection(self, relay) -> None:
        self._service.bind_projection(relay)

    async def pending_scenes(self, after: str, limit: int) -> list[str]:
        return await self._service.pending_scenes(after, limit)

    async def next_fact(self, scene_id: str | None = None):
        return await self._service.next_fact(scene_id)

    async def confirm_fact(self, fact) -> None:
        await self._service.confirm_fact(fact)

    async def afind_receipt(self, instance_id: str, command_id: str):
        return await self._service.afind_receipt(instance_id, command_id)

    async def areset_runtime_state(self, lookup: Callable | None = None) -> int:
        return await self._service.areset_runtime_state(lookup)

    async def aget_scene_inventory(self, scene_id: str) -> SceneInventory:
        return await self._service.aget_scene_inventory(scene_id)

    async def aget_scene_inventory_version(self, scene_id: str) -> int:
        return await self._service.aget_scene_inventory_version(scene_id)

    async def acommit_execution_state(
        self, instance_id: str, *, task_id: str, version: int, status: str,
        request: dict | None = None, failure_message: str | None = None,
        wake_conversation_id: str | None = None,
    ) -> AgentInstance:
        return await self._service.acommit_execution_state(
            instance_id, task_id=task_id, version=version, status=status, request=request,
            failure_message=failure_message, wake_conversation_id=wake_conversation_id,
        )

    async def aaccept_instance_message(
        self, instance_id: str, *, task_id: str, pending: PendingAgentUserMessage,
        reply: dict | None, queued: bool, command_id: str | None = None, digest: str | None = None,
    ) -> tuple[AgentInstance, PendingAgentUserMessage, bool, bool]:
        return await self._service.aaccept_instance_message(
            instance_id, task_id=task_id, pending=pending, reply=reply, queued=queued,
            command_id=command_id, digest=digest,
        )

    async def afinish_child_execution(
        self, parent_id: str, instance_id: str, *, task_id: str, version: int, reason: str,
    ) -> tuple[AgentTask, list[AgentInstance]]:
        return await self._service.afinish_child_execution(
            parent_id, instance_id, task_id=task_id, version=version, reason=reason,
        )

    async def aattach_scene(
        self,
        scene_id: str,
        request: AttachSceneRequest,
    ) -> AttachSceneResponse:
        if self._scene_gateway is None:
            raise RuntimeError(
                "AgentRuntimeGatewayImpl 未注入 SceneGateway，无法处理 attach_scene。"
            )

        workspace_path = request.workspace_path
        scene = await read_scene_async(self._scene_gateway, workspace_path, scene_id)
        if scene.status == "archived":
            raise ValueError(f"Scene 已归档，不允许 attach: {scene_id}")

        stream_id = f"stream-scene-{scene_id}"
        event_stream_url = f"/api/communication/streams/{stream_id}/events"

        inventory = await self._service.aget_scene_inventory(scene_id)
        task, instance = inventory.task, inventory.root
        if task is not None and instance is not None:
            await self._aensure_scene_communication_stream(
                stream_id=stream_id,
                scene_id=scene_id,
                workspace_path=workspace_path,
                task_id=task.task_id,
                instance=instance,
            )
            self._notify_instance_activated(instance)
            return AttachSceneResponse(
                mode="resumed",
                task=task,
                instance=instance,
                communication_stream_id=stream_id,
                event_stream_url=event_stream_url,
            )

        if not request.fallback_llm_provider_id or not request.fallback_llm_model_binding_id:
            raise ValueError(
                f"Scene 下首次创建 root agent instance 必须提供 fallback LLM"
                f" provider 与 model binding: {scene_id}"
            )
        new_thread_id = f"thread-{uuid4()}"
        mode = 'created'
        try:
            task, instance = await self._service.acreate_task_with_root_agent_instance(
                thread_id=new_thread_id,
                current_working_directory=workspace_path,
                agent_definition_id=scene.bound_agent_definition_id,
                llm_provider_id=request.fallback_llm_provider_id,
                llm_model_binding_id=request.fallback_llm_model_binding_id,
                llm_policy_group_id=request.fallback_llm_policy_group_id,
                conversation_id=None,
                scene_id=scene_id,
            )
        except SceneRootAlreadyBound:
            inventory = await self._service.aget_scene_inventory(scene_id)
            task, instance = inventory.task, inventory.root
            if task is None or instance is None:
                raise
            mode = 'resumed'
            self._notify_instance_activated(instance)
        await self._aensure_scene_communication_stream(
            stream_id=stream_id,
            scene_id=scene_id,
            workspace_path=workspace_path,
            task_id=task.task_id,
            instance=instance,
        )
        return AttachSceneResponse(
            mode=mode,
            task=task,
            instance=instance,
            communication_stream_id=stream_id,
            event_stream_url=event_stream_url,
        )

    async def adetach_scene(
        self,
        scene_id: str,
        request: DetachSceneRequest,
    ) -> DetachSceneResponse:
        tasks = await self._service.alist_tasks_by_scene_id(scene_id)
        cancelled_task_count = 0
        cancelled_instance_count = 0

        for task in tasks:
            if task.is_terminal:
                continue
            for instance_id in task.agent_instance_ids:
                try:
                    await self._service.aget_agent_instance(instance_id)
                except KeyError:
                    continue
                cancelled_instance_count += 1
            self._schedule_scene_cleanup(task.task_id)
            await self._service.acancel_task(task.task_id)
            cancelled_task_count += 1

        logger.info(
            "detach_scene 完成: scene_id=%s, workspace=%s, "
            "cancelled_tasks=%d, cancelled_instances=%d",
            scene_id,
            request.workspace_path,
            cancelled_task_count,
            cancelled_instance_count,
        )
        return DetachSceneResponse(
            cancelled_task_count=cancelled_task_count,
            cancelled_instance_count=cancelled_instance_count,
        )


def _delete_task_terminals(task_id: str) -> asyncio.Task | None:
    async def delete() -> None:
        try:
            from agent_runtime.terminal.terminal_factory import TerminalFactory

            deleted = await TerminalFactory.create().delete_task_terminals(task_id)
            get_runtime_task_registry().mark_progress(
                asyncio.current_task() or task_id,
                diagnostic_context={
                    "phase": "scene_detach_terminal_cleanup.completed",
                    "task_id": task_id,
                    "agent_task_id": task_id,
                    "target_task_id": task_id,
                    "reason": "scene_detach",
                    "deleted_terminal_count": len(deleted),
                },
            )
            if deleted:
                logger.info("Scene detach 清理任务终端完成: task_id=%s terminal_count=%s", task_id, len(deleted))
        except Exception as exc:
            get_runtime_task_registry().mark_progress(
                asyncio.current_task() or task_id,
                diagnostic_context={
                    "phase": "scene_detach_terminal_cleanup.failed",
                    "task_id": task_id,
                    "agent_task_id": task_id,
                    "target_task_id": task_id,
                    "reason": "scene_detach",
                    "error_type": exc.__class__.__name__,
                },
            )
            logger.exception("Scene detach 清理任务终端失败: task_id=%s", task_id)

    try:
        asyncio.get_running_loop()
    except RuntimeError:
        asyncio.run(delete())
    else:
        return get_runtime_task_registry().create_task(
            delete(),
            task_name=f"scene-detach-terminal-cleanup-{_safe_runtime_task_label(task_id)}",
            owner_type="agent_runtime_gateway",
            owner_id=task_id,
            task_class="scene_detach_terminal_cleanup",
            diagnostic_context={
                "phase": "scene_detach_terminal_cleanup.scheduled",
                "task_id": task_id,
                "agent_task_id": task_id,
                "target_task_id": task_id,
                "reason": "scene_detach",
            },
        )
