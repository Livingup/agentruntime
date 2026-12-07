from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence
from datetime import datetime, timezone
import logging
from typing import TYPE_CHECKING, Any

from agent_runtime.agent.agent_instance import PendingUserMessageAttachment
from agent_runtime.agent.file_input_policy import default_file_input_limits
from agent_runtime.agent.north_gateway.agent_runtime_contracts import (
    call_runtime_gateway_async,
)
from agent_runtime.file_resource.north_gateway.resource_access_contracts import call_file_resource_async
from agent_runtime.file_resource.north_gateway.resource_create_contracts import RemoteUrlCreateRequest
from agent_runtime.file_resource.shared_service import get_file_resource_service, resolve_file_resource_service
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry
from agent_runtime.input_modality import INPUT_MODALITY_IMAGE, INPUT_MODALITY_PDF
from agent_runtime.lacp.client import LacpClient
from agent_runtime.lacp.models import (
    LacpClientStatus,
    LacpInboundMessage,
    LacpInstanceRegistration,
    LacpMessageAttachment,
)
from agent_runtime.lacp.registration_registry import LacpRegistrationRegistry
from agent_runtime.lacp.settings_repository import (
    LacpSettingsRepository,
    PostgresLacpSettingsRepository,
)

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from agent_runtime.agent.agent_execution_engine import AgentExecutionEngine
    from agent_runtime.agent.north_gateway.agent_runtime_contracts import AgentRuntimeGateway
    from agent_runtime.agent_definition.north_gateway.agent_definition_contracts import AgentDefinitionNorthGateway


class AgentRuntimeLacpBridge:
    def __init__(
        self,
        *,
        lacp_client: LacpClient,
        registration_registry: LacpRegistrationRegistry,
        runtime_gateway: 'AgentRuntimeGateway',
        agent_definition_gateway: 'AgentDefinitionNorthGateway',
        execution_engine: 'AgentExecutionEngine' | None = None,
        file_resource_service_getter: Callable[[], Any] | None = None,
    ) -> None:
        self._lacp_client = lacp_client
        self._registration_registry = registration_registry
        self._runtime_gateway = runtime_gateway
        self._agent_definition_gateway = agent_definition_gateway
        self._execution_engine = execution_engine
        self._file_resource_service_getter = file_resource_service_getter
        self._lacp_client.set_message_handler(self.handle_inbound_message)

    def set_file_resource_service_getter(self, getter: Callable[[], Any]) -> None:
        self._file_resource_service_getter = getter

    def set_execution_engine(self, execution_engine: 'AgentExecutionEngine') -> None:
        self._execution_engine = execution_engine

    async def enable_instance(self, instance_id: str) -> LacpInstanceRegistration:
        instance = await call_runtime_gateway_async(
            self._runtime_gateway,
            "aget_agent_instance",
            "get_agent_instance",
            instance_id,
        )
        aget_def = getattr(self._agent_definition_gateway, "aget_agent_definition", None)
        if callable(aget_def):
            definition = await aget_def(instance.agent_definition_id)
        else:
            definition = await monitored_to_thread(
                self._agent_definition_gateway.get_agent_definition,
                instance.agent_definition_id,
                operation="lacp.bridge.get_agent_definition",
                caller="AgentRuntimeLacpBridge.enable_instance",
                pool=BlockingPool.DB_CORE,
            )
        registration = LacpInstanceRegistration(
            instance_id=instance.instance_id,
            role_name=definition.name or definition.agent_id,
            description=definition.description or f"AgentRuntime agent definition {definition.agent_id}",
            workspace=instance.current_working_directory,
            enabled=True,
            status="registering",
        )
        return await self._lacp_client.register_instance(registration)

    async def disable_instance(self, instance_id: str) -> LacpInstanceRegistration | None:
        await self._lacp_client.unregister_instance(instance_id)
        return self._registration_registry.get_registration(instance_id)

    def list_registrations(self) -> list[LacpInstanceRegistration]:
        return self._registration_registry.list_registrations()

    def get_registration(self, instance_id: str) -> LacpInstanceRegistration | None:
        return self._registration_registry.get_registration(instance_id)

    def get_registration_view(self, instance_id: str) -> LacpInstanceRegistration:
        registration = self._registration_registry.get_registration(instance_id)
        if registration is not None:
            return registration
        instance = self._runtime_gateway.get_agent_instance(instance_id)
        definition = self._agent_definition_gateway.get_agent_definition(instance.agent_definition_id)
        return LacpInstanceRegistration(
            instance_id=instance.instance_id,
            role_name=definition.name or definition.agent_id,
            description=definition.description or f"AgentRuntime agent definition {definition.agent_id}",
            workspace=instance.current_working_directory,
            enabled=False,
            status="disabled",
        )

    async def aget_registration_view(self, instance_id: str) -> LacpInstanceRegistration:
        aensure = getattr(self._registration_registry, "aensure_loaded", None)
        if callable(aensure):
            await aensure()
        registration = self._registration_registry.get_registration(instance_id)
        if registration is not None:
            return registration
        instance = await call_runtime_gateway_async(
            self._runtime_gateway,
            "aget_agent_instance",
            "get_agent_instance",
            instance_id,
        )
        aget_def = getattr(self._agent_definition_gateway, "aget_agent_definition", None)
        if callable(aget_def):
            definition = await aget_def(instance.agent_definition_id)
        else:
            definition = await monitored_to_thread(
                self._agent_definition_gateway.get_agent_definition,
                instance.agent_definition_id,
                operation="lacp.bridge.get_agent_definition",
                caller="AgentRuntimeLacpBridge.aget_registration_view",
                pool=BlockingPool.DB_CORE,
            )
        return LacpInstanceRegistration(
            instance_id=instance.instance_id,
            role_name=definition.name or definition.agent_id,
            description=definition.description or f"AgentRuntime agent definition {definition.agent_id}",
            workspace=instance.current_working_directory,
            enabled=False,
            status="disabled",
        )

    def client_status(self) -> LacpClientStatus:
        return self._lacp_client.status()

    def registration_counts(self) -> tuple[int, int]:
        """返回（本进程实际使用的注册意图数、当前连接有效注册数）。

        历史注册簿只保存每实例开关，不贡献本进程的注册目标；统计不得扫描实例仓储。
        """
        return self._lacp_client.registration_count, self._lacp_client.registered_count

    async def reload_client_from_config(self) -> None:
        await self._lacp_client.reload_from_config()

    async def handle_inbound_message(self, message: LacpInboundMessage) -> bool:
        if self._execution_engine is None:
            logger.warning("LACP inbound message ignored because execution engine is not configured.")
            return False
        if not self._lacp_client.is_instance_registered(message.to_instance_id):
            logger.warning("LACP inbound message ignored because target instance is not registered on the current connection: %s", message.to_instance_id)
            return False
        if not message.content.strip() and not message.attachments:
            logger.warning(
                "LACP inbound message ignored because content and attachments are both empty: message_id=%s",
                message.message_id,
            )
            return False
        try:
            attachments = await self._resolve_url_attachments(message.attachments)
        except Exception:
            logger.exception("LACP inbound message attachment resolution failed: message_id=%s", message.message_id)
            return False
        user_text = self._build_user_text(message)
        metadata = self._build_message_metadata(message, attachments)
        try:
            await self._execution_engine.submit_agent_instance_message(
                agent_instance_id=message.to_instance_id,
                user_text=user_text,
                attachments=attachments,
                message_metadata=metadata,
            )
            return True
        except Exception:
            logger.exception("LACP inbound message enqueue failed: message_id=%s", message.message_id)
            return False

    @staticmethod
    def _build_user_text(message: LacpInboundMessage) -> str:
        return message.content

    async def _resolve_url_attachments(
        self,
        attachments: tuple[LacpMessageAttachment, ...],
    ) -> tuple[PendingUserMessageAttachment, ...]:
        if not attachments:
            return ()
        requests: list[RemoteUrlCreateRequest] = []
        expected_kinds: list[str] = []
        names: list[str | None] = []
        for index, attachment in enumerate(attachments):
            kind = _normalize_attachment_kind(attachment.kind, index)
            url = _normalize_attachment_url(attachment.url, index)
            mime_type = _normalize_attachment_mime_type(attachment.mime_type)
            requests.append(
                RemoteUrlCreateRequest(
                    resource_url=url,
                    resource_mime_type=mime_type,
                    max_bytes=_attachment_download_limit(kind),
                )
            )
            expected_kinds.append(kind)
            names.append(_normalize_optional_text(attachment.name))
        service = await resolve_file_resource_service(
            self._file_resource_service_getter, caller='lacp', standalone=get_file_resource_service,
        )
        created = await call_file_resource_async(service, 'create_resources_from_remote_urls', requests, caller='lacp')
        resources = await call_file_resource_async(
            service, 'get_resource_metadata_batch', [item.resource_id for item in created], caller='lacp',
        )
        if len(resources) != len(requests):
            raise ValueError('LACP URL 文件资源建档结果数量与请求不一致。')
        resolved: list[PendingUserMessageAttachment] = []
        for index, resource in enumerate(resources):
            if resource is None:
                raise ValueError("LACP URL 文件资源创建后无法读取资源详情。")
            metadata = resource.resource_metadata
            actual_kind = metadata.resource_category
            if actual_kind != expected_kinds[index]:
                raise ValueError(
                    f"LACP 附件类型与 URL 文件实际类型不一致: expected={expected_kinds[index]}, actual={actual_kind}"
                )
            resolved.append(
                PendingUserMessageAttachment(
                    kind=actual_kind,
                    resource_id=resource.resource_id,
                    name=names[index],
                    mime_type=resource.resource_mime_type,
                    size_in_bytes=resource.resource_size_in_bytes,
                    width=getattr(metadata, "image_width", None),
                    height=getattr(metadata, "image_height", None),
                    page_count=getattr(metadata, "pdf_page_count", None),
                )
            )
        return tuple(resolved)

    @staticmethod
    def _build_message_metadata(
        message: LacpInboundMessage,
        attachments: tuple[PendingUserMessageAttachment, ...],
    ) -> dict[str, Any]:
        return {
            "source_type": "remote_agent",
            "transport": "lacp",
            "channel": "lacp",
            "display_text": message.content,
            "text_format": "markdown",
            "attachments": _attachments_metadata(attachments),
            "remote_agent": {
                "name": message.from_role_name,
                "id": message.from_instance_id,
                "instance_id": message.from_instance_id,
                "workspace": message.from_workspace,
            },
            "lacp": {
                "message_id": message.message_id,
                "source_tag": message.source_tag,
                "timestamp": message.timestamp,
            },
        }


class LacpAgentInstanceLifecycleObserver:
    """Agent 实例生命周期到 LACP 注册/注销的联动观察者。

    实现 AgentInstanceLifecycleObserver 协议，由组合根注入 AgentRuntimeService：
    - 实例创建或用户打开 Scene 恢复实例时，仅在该实例开关已开启时投递注册；
    - 新实例默认无注册记录，不会因定义白名单而自动开启；
    - 实例释放（从仓储物理删除）时投递注销，断线场景由客户端 pending 记账补发。

    观察者只做事件循环任务投递，全部判定与网络动作都在异步任务内执行。
    """

    def __init__(
        self,
        *,
        lacp_client: LacpClient,
        registration_registry: LacpRegistrationRegistry,
        runtime_gateway: "AgentRuntimeGateway",
        agent_definition_gateway: "AgentDefinitionNorthGateway",
        settings_repository: LacpSettingsRepository | PostgresLacpSettingsRepository,
    ) -> None:
        self._lacp_client = lacp_client
        self._registration_registry = registration_registry
        self._runtime_gateway = runtime_gateway
        self._agent_definition_gateway = agent_definition_gateway
        self._settings_repository = settings_repository

    def on_agent_instance_created(self, instance_id: str, agent_definition_id: str) -> None:
        self._spawn(
            self._register_instance_if_enabled(instance_id, agent_definition_id),
            task_class="auto_registration",
        )

    def on_agent_instance_activated(self, instance_id: str, agent_definition_id: str) -> None:
        """用户打开 Scene 并实际恢复该实例后，按其实例开关恢复 LACP 注册。"""
        self._spawn(
            self._register_instance_if_enabled(instance_id, agent_definition_id),
            task_class="activation_registration",
        )

    def on_agent_instance_released(self, instance_ids: Sequence[str]) -> None:
        ids = tuple(instance_ids)
        if not ids:
            return
        self._spawn(self._unregister_released_instances(ids), task_class="auto_unregistration")

    async def _register_instance_if_enabled(self, instance_id: str, agent_definition_id: str) -> None:
        try:
            settings = await monitored_to_thread(
                self._settings_repository.get_settings,
                operation="lacp.bridge.get_settings",
                caller="AgentRuntimeLacpBridge._register_instance_if_enabled",
                pool=BlockingPool.DB_CORE,
            )
            if not settings.enabled:
                return
            aensure = getattr(self._registration_registry, "aensure_loaded", None)
            if callable(aensure):
                await aensure()
            current = self._registration_registry.get_registration(instance_id)
            if current is None or not current.enabled:
                return
            instance = await call_runtime_gateway_async(
                self._runtime_gateway,
                "aget_agent_instance",
                "get_agent_instance",
                instance_id,
            )
            aget_def = getattr(self._agent_definition_gateway, "aget_agent_definition", None)
            if callable(aget_def):
                definition = await aget_def(instance.agent_definition_id)
            else:
                definition = await monitored_to_thread(
                    self._agent_definition_gateway.get_agent_definition,
                    instance.agent_definition_id,
                    operation="lacp.bridge.get_agent_definition",
                    caller="AgentRuntimeLacpBridge._register_instance_if_enabled",
                    pool=BlockingPool.DB_CORE,
                )
            registration = LacpInstanceRegistration(
                instance_id=instance.instance_id,
                role_name=definition.name or definition.agent_id,
                description=definition.description
                or f"AgentRuntime agent definition {definition.agent_id}",
                workspace=instance.current_working_directory,
                enabled=True,
                status="registering",
            )
            await self._lacp_client.register_instance(registration)
        except Exception:
            logger.exception(
                "LACP 实例按需注册失败: instance_id=%s agent_definition_id=%s",
                instance_id,
                agent_definition_id,
            )

    async def _unregister_released_instances(self, instance_ids: tuple[str, ...]) -> None:
        for instance_id in instance_ids:
            try:
                await self._lacp_client.unregister_instance(instance_id)
            except Exception:
                logger.exception("LACP 释放注销失败: instance_id=%s", instance_id)

    def _spawn(self, coro, *, task_class: str) -> None:
        try:
            get_runtime_task_registry().create_task(
                coro,
                task_name=f"lacp-lifecycle-{task_class}",
                owner_type="lacp_client",
                owner_id="lifecycle_observer",
                task_class=task_class,
                diagnostic_context={"phase": "observer.spawned"},
            )
        except RuntimeError:
            # 无运行中的事件循环：实例创建/释放的调用链都应在事件循环内，
            # 该路径仅做防御，丢弃协程避免阻塞领域服务。
            coro.close()
            logger.warning("LACP 生命周期观察者投递失败（无事件循环）: task_class=%s", task_class)


def _attachments_metadata(
    attachments: tuple[PendingUserMessageAttachment, ...],
) -> list[dict[str, object | None]]:
    return [
        {
            "kind": attachment.kind,
            "resource_id": attachment.resource_id,
            "name": attachment.name,
            "mime_type": attachment.mime_type,
            "size_in_bytes": attachment.size_in_bytes,
            "width": attachment.width,
            "height": attachment.height,
            "page_count": attachment.page_count,
        }
        for attachment in attachments
    ]


def _normalize_attachment_kind(value: Any, index: int) -> str:
    kind = str(value or "").strip().lower()
    if kind not in {INPUT_MODALITY_IMAGE, INPUT_MODALITY_PDF}:
        raise ValueError(f"attachments[{index}].kind 必须是 image 或 pdf。")
    return kind


def _normalize_attachment_url(value: Any, index: int) -> str:
    url = str(value or "").strip()
    if not url:
        raise ValueError(f"attachments[{index}].url 不能为空。")
    return url


def _normalize_attachment_mime_type(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip().lower()
    return text or None


def _normalize_optional_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _attachment_download_limit(kind: str) -> int:
    limits = default_file_input_limits()
    if kind == INPUT_MODALITY_PDF:
        return limits.max_single_input_file_bytes - 1
    return limits.max_total_image_bytes_per_request
