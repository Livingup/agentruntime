# -*- coding: utf-8 -*-
"""MCP 客户端北向网关实现。

将 McpClientService 领域服务适配为北向网关契约（McpClientGateway），
负责将内部领域对象转换为对外 DTO 数据模型。
"""

from __future__ import annotations

from typing import Any

from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.mcp.mcp_client.mcp_client_service import McpClientService
from agent_runtime.mcp.mcp_client.mcp_service_definition import McpServiceDefinition
from agent_runtime.mcp.mcp_client.mcp_transport_config import (
    MCP_SECRET_MASK,
    StdioTransportConfig,
    StreamableHttpTransportConfig,
    TransportConfig,
)
from agent_runtime.mcp.mcp_client.infrastructure.mcp_session_manager import (
    McpSessionManager,
)
from agent_runtime.mcp.mcp_client.mcp_metadata_cache import (
    JsonMcpMetadataSnapshotRepository,
    McpMetadataRegistry,
)
from agent_runtime.mcp.mcp_client.mcp_metadata_refresh_manager import (
    McpMetadataRefreshManager,
)
from agent_runtime.mcp.mcp_client.north_gateway.mcp_client_contracts import (
    McpResourceContentDTO,
    McpResourceInfoDTO,
    McpServiceAddRequest,
    McpServiceUpdateRequest,
    McpServiceDetailResult,
    McpServiceInfo,
    McpServiceSummary,
    McpTestResult,
    McpToolInfoDTO,
    McpToolResultDTO,
    McpToolSummaryDTO,
)


def _merge_masked_transport_secrets(
    incoming: dict,
    current: TransportConfig,
) -> dict:
    """将提交的 transport 中等于掩码字面量的敏感值还原为已存储的真实值。

    GET 接口默认脱敏返回掩码值，前端编辑回填后原样 PATCH 时，这里按 key
    用已存储定义中的真实值替换掩码，避免掩码落盘破坏密钥。
    掩码值对应的 key 在已存储定义中不存在时拒绝提交（无法还原）。
    """
    merged = dict(incoming)
    current_dict = current.to_dict()
    for section in ("env", "headers"):
        incoming_section = merged.get(section)
        if not isinstance(incoming_section, dict):
            continue
        current_section = current_dict.get(section)
        resolved: dict[str, Any] = {}
        for key, value in incoming_section.items():
            if value == MCP_SECRET_MASK:
                if isinstance(current_section, dict) and key in current_section:
                    resolved[key] = current_section[key]
                else:
                    raise ValueError(
                        f"transport.{section}.{key} 提交了掩码值且无已存储值可还原，请填写真实值后重试"
                    )
            else:
                resolved[key] = value
        merged[section] = resolved
    return merged


def _reject_masked_transport_secrets(transport_dict: dict) -> None:
    """拒绝在新增服务时提交掩码值（新增无已存储值可还原，掩码必然是无效密钥）。"""
    for section in ("env", "headers"):
        value = transport_dict.get(section) if isinstance(transport_dict, dict) else None
        if not isinstance(value, dict):
            continue
        for key, item in value.items():
            if item == MCP_SECRET_MASK:
                raise ValueError(f"transport.{section}.{key} 不能提交掩码值，请填写真实值")


class McpClientGatewayImpl:
    """McpClientGateway 契约的具体实现。

    防腐层：外部看到的是 DTO 数据模型，内部自由使用领域对象。
    """

    def __init__(
        self,
        service: McpClientService,
        session_manager: McpSessionManager,
        *,
        metadata_registry: McpMetadataRegistry,
        snapshot_repository: JsonMcpMetadataSnapshotRepository,
        metadata_refresh_manager: McpMetadataRefreshManager,
    ) -> None:
        self._service = service
        self._session_manager = session_manager
        self._metadata_registry = metadata_registry
        self._snapshot_repository = snapshot_repository
        self._metadata_refresh_manager = metadata_refresh_manager

    # ══════════════════════════════════════════
    # 配置管理
    # ══════════════════════════════════════════

    def list_services(self) -> list[McpServiceSummary]:
        return self._service_summaries(self._service.list_services())

    async def alist_services(self) -> list[McpServiceSummary]:
        alist = getattr(self._service, "alist_services", None)
        if callable(alist):
            definitions = await alist()
        else:
            definitions = await monitored_to_thread(
                self._service.list_services,
                operation="mcp.list_service_definitions",
                caller="mcp.gateway",
                pool=BlockingPool.DB_CORE,
            )
        return self._service_summaries(definitions)

    async def _aget_service_definition(self, service_id: str) -> McpServiceDefinition:
        aget = getattr(self._service, "aget_service", None)
        if callable(aget):
            return await aget(service_id)
        return await monitored_to_thread(
            self._service.get_service,
            service_id,
            operation="mcp.read_service_definition",
            caller="mcp.gateway",
            pool=BlockingPool.DB_CORE,
        )

    def _service_summaries(self, definitions) -> list[McpServiceSummary]:
        items: list[McpServiceSummary] = []
        for d in definitions:
            # The definition came from this snapshot. Do not re-read it N times for status.
            status = self._session_manager.get_connection_status(d.service_id)
            items.append(
                McpServiceSummary(
                    service_id=d.service_id,
                    name=d.name,
                    description=d.description,
                    transport_type=d.transport_type,
                    enabled=d.enabled,
                    connected=status.connected,
                    connection_status=status.status,
                    last_error=status.last_error,
                    retry_attempt=status.retry_attempt,
                    next_retry_at=status.next_retry_at,
                    group=d.group,
                    lifecycle_mode=d.lifecycle_mode,
                    idle_timeout_seconds=d.idle_timeout_seconds,
                    max_concurrent_calls=d.max_concurrent_calls,
                    effective_max_concurrent_calls=d.effective_max_concurrent_calls,
                    call_queue_timeout_seconds=d.call_queue_timeout_seconds,
                )
            )
        return items

    def get_service(self, service_id: str) -> McpServiceInfo:
        """获取服务配置详情。"""
        d = self._service.get_service(service_id)
        return self._service_info(d)

    async def aget_service(self, service_id: str) -> McpServiceInfo:
        """异步获取服务配置详情。"""
        d = await self._aget_service_definition(service_id)
        return self._service_info(d)

    def _service_info(self, d: McpServiceDefinition) -> McpServiceInfo:
        status = self._session_manager.get_connection_status(d.service_id)
        return McpServiceInfo(
            service_id=d.service_id,
            name=d.name,
            description=d.description,
            transport=d.transport.to_dict(),
            enabled=d.enabled,
            connected=status.connected,
            connection_status=status.status,
            last_error=status.last_error,
            retry_attempt=status.retry_attempt,
            next_retry_at=status.next_retry_at,
            group=d.group,
            usage_guide=d.usage_guide,
            lifecycle_mode=d.lifecycle_mode,
            idle_timeout_seconds=d.idle_timeout_seconds,
            max_concurrent_calls=d.max_concurrent_calls,
            effective_max_concurrent_calls=d.effective_max_concurrent_calls,
            call_queue_timeout_seconds=d.call_queue_timeout_seconds,
        )

    def _build_add_definition(self, config: McpServiceAddRequest) -> McpServiceDefinition:
        _reject_masked_transport_secrets(config.transport)
        transport = self._build_transport_config(config.transport)
        return McpServiceDefinition(
            service_id=config.service_id,
            name=config.name,
            transport=transport,
            description=config.description,
            enabled=config.enabled,
            group=config.group,
            usage_guide=config.usage_guide,
            lifecycle_mode=config.lifecycle_mode,
            idle_timeout_seconds=config.idle_timeout_seconds,
            max_concurrent_calls=config.max_concurrent_calls,
            call_queue_timeout_seconds=config.call_queue_timeout_seconds,
        )

    def add_service(self, config: McpServiceAddRequest) -> None:
        """添加 MCP 服务配置。"""
        definition = self._build_add_definition(config)
        self._service.add_service(definition)

    async def aadd_service(self, config: McpServiceAddRequest) -> None:
        """异步添加 MCP 服务配置。"""
        definition = self._build_add_definition(config)
        aadd = getattr(self._service, "aadd_service", None)
        if callable(aadd):
            await aadd(definition)
            return
        await monitored_to_thread(
            self._service.add_service,
            definition,
            operation="mcp.add_service",
            caller="mcp.gateway",
            pool=BlockingPool.DB_CORE,
        )

    def update_service(self, service_id: str, update: McpServiceUpdateRequest) -> None:
        """更新 MCP 服务配置（部分更新）。

        提交的 transport 中等于掩码字面量的敏感值会被还原为已存储的真实值，
        防止「GET 默认脱敏 → 编辑回填 → PATCH 落盘」链路把掩码写回配置。
        """
        current_transport = (
            self._service.get_service(service_id).transport
            if update.transport is not None
            else None
        )
        kwargs = self._build_update_kwargs(update, current_transport=current_transport)
        self._service.update_service(service_id, **kwargs)
        if kwargs.keys() - {"lifecycle_mode", "idle_timeout_seconds"}:
            self._remove_metadata_snapshot(service_id)

    async def aupdate_service(self, service_id: str, update: McpServiceUpdateRequest) -> None:
        """异步部分更新 MCP 服务配置。"""
        current_transport = (
            (await self._aget_service_definition(service_id)).transport
            if update.transport is not None
            else None
        )
        kwargs = self._build_update_kwargs(update, current_transport=current_transport)
        aupdate = getattr(self._service, "aupdate_service", None)
        if callable(aupdate):
            await aupdate(service_id, **kwargs)
        else:
            await monitored_to_thread(
                lambda: self._service.update_service(service_id, **kwargs),
                operation="mcp.update_service",
                caller="mcp.gateway",
                pool=BlockingPool.DB_CORE,
            )
        # 休眠服务不会主动刷新，单独切换模式或调整空闲阈值不应清除能力快照。
        if kwargs.keys() - {"lifecycle_mode", "idle_timeout_seconds"}:
            await self._aremove_metadata_snapshot(service_id)

    def _build_update_kwargs(
        self,
        update: McpServiceUpdateRequest,
        *,
        current_transport: TransportConfig | None,
    ) -> dict[str, Any]:
        kwargs: dict[str, Any] = {}
        if update.name is not None:
            kwargs["name"] = update.name
        if update.description is not None:
            kwargs["description"] = update.description
        if update.transport is not None:
            assert current_transport is not None
            kwargs["transport"] = self._build_transport_config(
                _merge_masked_transport_secrets(update.transport, current_transport)
            )
        if update.group is not None:
            kwargs["group"] = update.group
        if update.usage_guide is not None:
            kwargs["usage_guide"] = update.usage_guide
        if update.lifecycle_mode is not None:
            kwargs["lifecycle_mode"] = update.lifecycle_mode
        if update.idle_timeout_seconds is not None:
            kwargs["idle_timeout_seconds"] = update.idle_timeout_seconds
        if update.max_concurrent_calls is not None:
            kwargs["max_concurrent_calls"] = update.max_concurrent_calls
        if update.call_queue_timeout_seconds is not None:
            kwargs["call_queue_timeout_seconds"] = update.call_queue_timeout_seconds
        return kwargs

    @staticmethod
    def _build_transport_config(transport_dict: dict) -> TransportConfig:
        """从嵌套字典构建 TransportConfig 值对象。"""
        transport_type = transport_dict.get("type", "stdio")
        if transport_type == "stdio":
            return StdioTransportConfig.from_dict(transport_dict)
        elif transport_type == "streamable-http":
            return StreamableHttpTransportConfig.from_dict(transport_dict)
        else:
            raise ValueError(f"不支持的传输方式: {transport_type}")

    def _remove_metadata_snapshot(self, service_id: str) -> None:
        """清理本地缓存中的指定服务元数据快照。"""
        self._metadata_registry.remove(service_id)
        self._snapshot_repository.delete(service_id)

    async def _aremove_metadata_snapshot(self, service_id: str) -> None:
        """异步清理本地缓存中的指定服务元数据快照。"""
        self._metadata_registry.remove(service_id)
        adelete = getattr(self._snapshot_repository, "adelete", None)
        if callable(adelete):
            await adelete(service_id)
        else:
            await monitored_to_thread(
                self._snapshot_repository.delete,
                service_id,
                operation="mcp.delete_metadata_snapshot",
                caller="mcp.gateway",
                pool=BlockingPool.DIAGNOSTIC,
            )

    async def remove_service(self, service_id: str) -> None:
        """删除 MCP 服务配置并断开连接。"""
        await self._service.remove_service(service_id)
        await self._aremove_metadata_snapshot(service_id)

    def enable_service(self, service_id: str) -> None:
        """启用 MCP 服务。"""
        self._service.enable_service(service_id)

    async def aenable_service(self, service_id: str) -> None:
        """异步启用 MCP 服务。"""
        aenable = getattr(self._service, "aenable_service", None)
        if callable(aenable):
            await aenable(service_id)
            return
        await monitored_to_thread(
            self._service.enable_service,
            service_id,
            operation="mcp.enable_service",
            caller="mcp.gateway",
            pool=BlockingPool.DB_CORE,
        )

    def disable_service(self, service_id: str) -> None:
        """禁用 MCP 服务。"""
        self._service.disable_service(service_id)
        self._remove_metadata_snapshot(service_id)

    async def adisable_service(self, service_id: str) -> None:
        """异步禁用 MCP 服务。"""
        adisable = getattr(self._service, "adisable_service", None)
        if callable(adisable):
            await adisable(service_id)
        else:
            await monitored_to_thread(
                self._service.disable_service,
                service_id,
                operation="mcp.disable_service",
                caller="mcp.gateway",
                pool=BlockingPool.DB_CORE,
            )
        await self._aremove_metadata_snapshot(service_id)

    async def test_connection(self, service_id: str) -> McpTestResult:
        """测试连接。"""
        try:
            caps = await self._service.test_connection(service_id)
            return McpTestResult(
                success=True,
                server_name=caps.server_name,
                server_version=caps.server_version,
                supports_tools=caps.supports_tools,
                supports_resources=caps.supports_resources,
            )
        except Exception as e:
            return McpTestResult(success=False, error=str(e))

    # ══════════════════════════════════════════
    # 协议操作
    # ══════════════════════════════════════════

    async def connect_all_enabled(self) -> dict[str, str | None]:
        """启动时尝试连接所有已启用的 MCP 服务。

        单个服务连接失败不影响其他服务。

        Returns:
            {service_id: None} 成功，{service_id: "错误信息"} 失败。
        """
        return await self._service.connect_all_enabled()

    async def connect_service(self, service_id: str) -> None:
        """手动连接指定 MCP 服务。"""
        await self._service.connect_service(service_id)

    async def reconcile_connections(self) -> None:
        """根据当前配置状态对齐连接池。

        断开已删除/禁用的连接，连接新增已启用的服务。
        """
        await self._service.reconcile_connections()

    async def reconcile_if_config_changed(self) -> None:
        """若配置目录 mtime 变化，则 reconcile 连接池。

        懒检测：REST 调用前执行，感知 CLI / 手动编辑导致的配置变更。
        """
        await self._service.reconcile_if_config_changed()

    async def load_cached_metadata(self) -> None:
        """从本地持久化缓存加载 MCP 元数据到内存。"""
        await self._metadata_refresh_manager.load_persisted_metadata()

    def start_metadata_refresh(self) -> None:
        """启动 MCP 元数据后台刷新轮询。"""
        self._metadata_refresh_manager.start()

    async def stop_metadata_refresh(self) -> None:
        """停止 MCP 元数据后台刷新轮询。"""
        await self._metadata_refresh_manager.stop()

    async def refresh_metadata_once(self) -> None:
        """立即执行一轮 MCP 元数据刷新。"""
        await self._metadata_refresh_manager.refresh_once()

    async def ensure_connected(self, service_id: str) -> None:
        """确保与指定 MCP 服务的连接已建立。"""
        await self._service.ensure_connected(service_id)

    async def get_service_detail(self, service_id: str) -> McpServiceDetailResult:
        """从内存缓存获取服务能力和 instructions。"""
        definition = await self._aget_service_definition(service_id)
        snapshot = self._metadata_registry.get_snapshot(service_id)
        if snapshot is None:
            return McpServiceDetailResult(
                supports_tools=False,
                supports_resources=False,
                server_name="",
                server_version="",
                instructions=definition.usage_guide,
            )
        return McpServiceDetailResult(
            supports_tools=snapshot.supports_tools,
            supports_resources=snapshot.supports_resources,
            server_name=snapshot.server_name,
            server_version=snapshot.server_version,
            instructions=snapshot.instructions if snapshot.instructions is not None else definition.usage_guide,
        )

    async def list_tools(self, service_id: str) -> list[McpToolSummaryDTO]:
        """从内存缓存列出指定服务的所有工具。"""
        await self._aget_service_definition(service_id)
        tools = self._metadata_registry.get_tool_summaries(service_id)
        return [
            McpToolSummaryDTO(name=t.name, description=t.description) for t in tools
        ]

    async def get_tool_detail(
        self, service_id: str, tool_names: list[str]
    ) -> list[McpToolInfoDTO]:
        """从内存缓存批量获取工具的 inputSchema。"""
        await self._aget_service_definition(service_id)
        tools = self._metadata_registry.get_tool_details(service_id, tool_names)
        return [
            McpToolInfoDTO(
                name=t.name,
                description=t.description,
                input_schema=t.input_schema,
            )
            for t in tools
        ]

    async def call_tool(
        self, service_id: str, tool_name: str, arguments: dict[str, Any]
    ) -> McpToolResultDTO:
        """执行 MCP 工具。"""
        result = await self._service.call_tool(service_id, tool_name, arguments)
        return McpToolResultDTO(
            content=result.content,
            content_blocks=result.content_blocks,
            structured_content=result.structured_content,
            is_error=result.is_error,
        )

    async def list_resources(self, service_id: str) -> list[McpResourceInfoDTO]:
        """从内存缓存列出指定服务的资源。"""
        await self._aget_service_definition(service_id)
        resources = self._metadata_registry.get_resources(service_id)
        return [
            McpResourceInfoDTO(
                uri=r.uri,
                name=r.name,
                description=r.description,
                mime_type=r.mime_type,
            )
            for r in resources
        ]

    async def read_resource(self, service_id: str, uri: str) -> McpResourceContentDTO:
        """读取指定资源内容。"""
        content = await self._service.read_resource(service_id, uri)
        return McpResourceContentDTO(
            uri=content.uri,
            mime_type=content.mime_type,
            text=content.text,
            blob=content.blob,
        )

    # ── 生命周期与运行态观测 ──

    def start_maintenance(self) -> None:
        """启动后台空闲连接回收器与主动健康探活器。"""
        self._session_manager.start_maintenance_loops()

    def capacity_snapshot(self) -> dict[str, int]:
        """返回低基数 MCP 并发与生命周期计数快照。"""
        return self._session_manager.capacity_snapshot()

    async def shutdown(self) -> None:
        """停止元数据刷新、后台维护循环并断开所有 MCP 连接。"""
        await self.stop_metadata_refresh()
        await self._session_manager.stop_maintenance_loops()
        await self._session_manager.disconnect_all()
