# -*- coding: utf-8 -*-
"""MCP 客户端 REST API 接入适配。

拆分为两组路由：
- /api/mcp-config：MCP 服务配置管理（管理后台，纯本地 CRUD）
- /api/mcp：MCP 服务使用（C 端消费，需连接远程服务）
"""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.mcp.mcp_client.mcp_service_definition import MCP_DEFAULT_IDLE_TIMEOUT_SECONDS
from agent_runtime.mcp.mcp_client.mcp_transport_config import MCP_SECRET_MASK
from agent_runtime.mcp.mcp_client.mcp_value_objects import McpCallConcurrencyError
from agent_runtime.mcp.mcp_client.north_gateway.mcp_client_contracts import (
    McpClientGateway,
    McpServiceAddRequest,
    McpServiceUpdateRequest,
)


# ══════════════════════════════════════════
# Pydantic 请求 / 响应模型
# ══════════════════════════════════════════


class McpServiceSummaryResponse(BaseModel):
    """MCP 服务摘要。"""

    service_id: str
    name: str
    description: str | None = None
    transport_type: str
    enabled: bool
    connected: bool
    connection_status: str = "disconnected"
    last_error: str | None = None
    retry_attempt: int = 0
    next_retry_at: float | None = None
    group: str = "default"
    lifecycle_mode: str = "persistent"
    idle_timeout_seconds: int = MCP_DEFAULT_IDLE_TIMEOUT_SECONDS
    max_concurrent_calls: int | None = None
    effective_max_concurrent_calls: int = 16
    call_queue_timeout_seconds: float | None = None


class McpServiceInfoResponse(BaseModel):
    """MCP 服务配置详情。

    transport 是嵌套字典，如：
        {"type": "stdio", "command": ..., "args": [...], "env": {...}}
        {"type": "streamable-http", "url": ..., "headers": {...}}
    """

    service_id: str
    name: str
    description: str | None = None
    transport: dict[str, Any]
    enabled: bool
    connected: bool
    connection_status: str = "disconnected"
    last_error: str | None = None
    retry_attempt: int = 0
    next_retry_at: float | None = None
    group: str = "default"
    usage_guide: str | None = None
    lifecycle_mode: str = "persistent"
    idle_timeout_seconds: int = MCP_DEFAULT_IDLE_TIMEOUT_SECONDS
    max_concurrent_calls: int | None = None
    effective_max_concurrent_calls: int = 16
    call_queue_timeout_seconds: float | None = None


class McpServiceAddBody(BaseModel):
    """添加 MCP 服务请求体。

    transport 是嵌套字典，结构同 McpServiceInfoResponse.transport。
    """

    service_id: str
    name: str
    transport: dict[str, Any]
    description: str | None = None
    enabled: bool = True
    group: str = "default"
    usage_guide: str | None = None
    lifecycle_mode: str = "persistent"
    idle_timeout_seconds: int = MCP_DEFAULT_IDLE_TIMEOUT_SECONDS
    max_concurrent_calls: int | None = None
    call_queue_timeout_seconds: float | None = None


class McpServiceUpdateBody(BaseModel):
    """更新 MCP 服务请求体（部分更新）。

    transport 若提供，为完整的嵌套字典（整体替换）。
    """

    name: str | None = None
    description: str | None = None
    transport: dict[str, Any] | None = None
    group: str | None = None
    usage_guide: str | None = None
    lifecycle_mode: str | None = None
    idle_timeout_seconds: int | None = None
    max_concurrent_calls: int | None = None
    call_queue_timeout_seconds: float | None = None


class McpTestResultResponse(BaseModel):
    """连接测试结果。"""

    success: bool
    server_name: str = ""
    server_version: str = ""
    supports_tools: bool = False
    supports_resources: bool = False
    error: str | None = None


class McpServiceDetailResponse(BaseModel):
    """服务能力详情。"""

    supports_tools: bool
    supports_resources: bool
    server_name: str
    server_version: str
    instructions: str | None = None


class McpToolSummaryResponse(BaseModel):
    """工具摘要。"""

    name: str
    description: str | None = None


class McpToolInfoResponse(BaseModel):
    """工具详情（含 inputSchema）。"""

    name: str
    description: str | None = None
    input_schema: dict[str, Any] = {}


class McpToolResultResponse(BaseModel):
    """工具执行结果。"""

    content: str
    content_blocks: list[dict[str, Any]] = Field(default_factory=list)
    structured_content: dict | None = None
    is_error: bool = False


class McpResourceInfoResponse(BaseModel):
    """资源信息。"""

    uri: str
    name: str
    description: str | None = None
    mime_type: str | None = None


class McpResourceContentResponse(BaseModel):
    """资源内容。"""

    uri: str
    mime_type: str | None = None
    text: str | None = None
    blob: str | None = None


class McpToolCallBody(BaseModel):
    """工具调用请求体。"""

    tool_name: str
    arguments: dict[str, Any] = {}


class McpToolDetailBody(BaseModel):
    """批量获取工具详情请求体。"""

    tool_names: list[str]


class StatusResponse(BaseModel):
    """操作状态响应。"""

    status: str
    message: str


# ══════════════════════════════════════════
# 配置管理路由：/api/mcp-config
# ══════════════════════════════════════════


def create_mcp_config_router(gateway: McpClientGateway) -> APIRouter:
    """创建 MCP 服务配置管理 REST API 路由。

    Args:
        gateway: MCP 客户端北向网关实例。

    Returns:
        APIRouter，挂载到 /api/mcp-config 下。
    """
    router = APIRouter()

    @router.get("/", response_model=list[McpServiceSummaryResponse])
    async def list_services() -> list[dict]:
        """列出所有已配置的 MCP 服务。"""
        await gateway.reconcile_if_config_changed()
        alist = getattr(gateway, "alist_services", None)
        if callable(alist):
            services = await alist()
        else:
            services = await monitored_to_thread(
                gateway.list_services,
                operation="mcp_rest.list_services",
                caller="mcp_client_rest_adapter.list_services",
                pool=BlockingPool.DB_CORE,
            )
        return [
            {
                "service_id": s.service_id,
                "name": s.name,
                "description": s.description,
                "transport_type": s.transport_type,
                "enabled": s.enabled,
                "connected": s.connected,
                "connection_status": s.connection_status,
                "last_error": s.last_error,
                "retry_attempt": s.retry_attempt,
                "next_retry_at": s.next_retry_at,
                "group": s.group,
                "lifecycle_mode": s.lifecycle_mode,
                "idle_timeout_seconds": s.idle_timeout_seconds,
                "max_concurrent_calls": s.max_concurrent_calls,
                "effective_max_concurrent_calls": s.effective_max_concurrent_calls,
                "call_queue_timeout_seconds": s.call_queue_timeout_seconds,
            }
            for s in services
        ]

    @router.get("/{service_id}", response_model=McpServiceInfoResponse)
    async def get_service(service_id: str, include_secrets: bool = False) -> dict:
        """获取指定 MCP 服务的定义配置；默认脱敏 env/header 中的敏感值。"""
        await gateway.reconcile_if_config_changed()
        try:
            aget = getattr(gateway, "aget_service", None)
            if callable(aget):
                info = await aget(service_id)
            else:
                info = await monitored_to_thread(
                    gateway.get_service,
                    service_id,
                    operation="mcp_rest.get_service",
                    caller="mcp_client_rest_adapter.get_service",
                    pool=BlockingPool.DB_CORE,
                )
        except KeyError as e:
            raise HTTPException(status_code=404, detail=str(e))
        return {
            "service_id": info.service_id,
            "name": info.name,
            "description": info.description,
            "transport": info.transport if include_secrets else _mask_transport(info.transport),
            "enabled": info.enabled,
            "connected": info.connected,
            "connection_status": info.connection_status,
            "last_error": info.last_error,
            "retry_attempt": info.retry_attempt,
            "next_retry_at": info.next_retry_at,
            "group": info.group,
            "usage_guide": info.usage_guide,
            "lifecycle_mode": info.lifecycle_mode,
            "idle_timeout_seconds": info.idle_timeout_seconds,
            "max_concurrent_calls": info.max_concurrent_calls,
            "effective_max_concurrent_calls": info.effective_max_concurrent_calls,
            "call_queue_timeout_seconds": info.call_queue_timeout_seconds,
        }

    @router.post("/", response_model=StatusResponse, status_code=201)
    async def add_service(body: McpServiceAddBody) -> dict:
        """添加 MCP 服务配置。"""
        try:
            config = McpServiceAddRequest(
                service_id=body.service_id,
                name=body.name,
                transport=body.transport,
                description=body.description,
                enabled=body.enabled,
                group=body.group,
                usage_guide=body.usage_guide,
                lifecycle_mode=body.lifecycle_mode,
                idle_timeout_seconds=body.idle_timeout_seconds,
                max_concurrent_calls=body.max_concurrent_calls,
                call_queue_timeout_seconds=body.call_queue_timeout_seconds,
            )
            aadd = getattr(gateway, "aadd_service", None)
            if callable(aadd):
                await aadd(config)
            else:
                await monitored_to_thread(
                    gateway.add_service,
                    config,
                    operation="mcp_rest.add_service",
                    caller="mcp_client_rest_adapter.add_service",
                    pool=BlockingPool.DB_CORE,
                )
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        await gateway.reconcile_connections()
        return {"status": "success", "message": f"已添加 MCP 服务: {body.service_id}"}

    @router.patch("/{service_id}", response_model=StatusResponse)
    async def update_service(service_id: str, body: McpServiceUpdateBody) -> dict:
        """更新 MCP 服务配置（部分更新）。"""
        try:
            update = McpServiceUpdateRequest(
                name=body.name,
                description=body.description,
                transport=body.transport,
                group=body.group,
                usage_guide=body.usage_guide,
                lifecycle_mode=body.lifecycle_mode,
                idle_timeout_seconds=body.idle_timeout_seconds,
                max_concurrent_calls=body.max_concurrent_calls,
                call_queue_timeout_seconds=body.call_queue_timeout_seconds,
            )
            aupdate = getattr(gateway, "aupdate_service", None)
            if callable(aupdate):
                await aupdate(service_id, update)
            else:
                await monitored_to_thread(
                    gateway.update_service,
                    service_id,
                    update,
                    operation="mcp_rest.update_service",
                    caller="mcp_client_rest_adapter.update_service",
                    pool=BlockingPool.DB_CORE,
                )
        except KeyError as e:
            raise HTTPException(status_code=404, detail=str(e))
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        await gateway.reconcile_connections()
        return {"status": "success", "message": f"已更新 MCP 服务: {service_id}"}

    @router.delete("/{service_id}", response_model=StatusResponse)
    async def remove_service(service_id: str) -> dict:
        """删除 MCP 服务配置。"""
        try:
            await gateway.remove_service(service_id)
        except KeyError as e:
            raise HTTPException(status_code=404, detail=str(e))
        return {"status": "success", "message": f"已删除 MCP 服务: {service_id}"}

    @router.post("/{service_id}/enable", response_model=StatusResponse)
    async def enable_service(service_id: str) -> dict:
        """启用 MCP 服务。"""
        try:
            aenable = getattr(gateway, "aenable_service", None)
            if callable(aenable):
                await aenable(service_id)
            else:
                await monitored_to_thread(
                    gateway.enable_service,
                    service_id,
                    operation="mcp_rest.enable_service",
                    caller="mcp_client_rest_adapter.enable_service",
                    pool=BlockingPool.DB_CORE,
                )
        except KeyError as e:
            raise HTTPException(status_code=404, detail=str(e))
        await gateway.reconcile_connections()
        return {"status": "success", "message": f"已启用 MCP 服务: {service_id}"}

    @router.post("/{service_id}/disable", response_model=StatusResponse)
    async def disable_service(service_id: str) -> dict:
        """禁用 MCP 服务。"""
        try:
            adisable = getattr(gateway, "adisable_service", None)
            if callable(adisable):
                await adisable(service_id)
            else:
                await monitored_to_thread(
                    gateway.disable_service,
                    service_id,
                    operation="mcp_rest.disable_service",
                    caller="mcp_client_rest_adapter.disable_service",
                    pool=BlockingPool.DB_CORE,
                )
        except KeyError as e:
            raise HTTPException(status_code=404, detail=str(e))
        await gateway.reconcile_connections()
        return {"status": "success", "message": f"已禁用 MCP 服务: {service_id}"}

    @router.post("/{service_id}/connect", response_model=StatusResponse)
    async def connect_service(service_id: str) -> dict:
        """手动连接指定 MCP 服务。"""
        try:
            await gateway.connect_service(service_id)
        except KeyError as e:
            raise HTTPException(status_code=404, detail=str(e))
        except (ConnectionError, ValueError) as e:
            raise HTTPException(status_code=400, detail=str(e))
        return {"status": "success", "message": f"已连接 MCP 服务: {service_id}"}

    return router


def _mask_transport(transport: dict[str, Any]) -> dict[str, Any]:
    masked = dict(transport)
    for key in ("env", "headers"):
        value = masked.get(key)
        if isinstance(value, dict):
            masked[key] = _mask_secret_mapping(value)
    return masked


def _mask_secret_mapping(values: dict[str, Any]) -> dict[str, Any]:
    sensitive_markers = ("authorization", "api-key", "apikey", "x-api-key", "token", "secret", "password", "key")
    masked: dict[str, Any] = {}
    for key, value in values.items():
        name = str(key)
        masked[name] = MCP_SECRET_MASK if any(marker in name.lower() for marker in sensitive_markers) else value
    return masked


# ══════════════════════════════════════════
# MCP 服务使用路由：/api/mcp
# ══════════════════════════════════════════


def create_mcp_router(gateway: McpClientGateway) -> APIRouter:
    """创建 MCP 服务使用 REST API 路由。

    Args:
        gateway: MCP 客户端北向网关实例。

    Returns:
        APIRouter，挂载到 /api/mcp 下。
    """
    router = APIRouter()

    @router.post("/{service_id}/test", response_model=McpTestResultResponse)
    async def test_connection(service_id: str) -> dict:
        """测试 MCP 服务连接。"""
        try:
            result = await gateway.test_connection(service_id)
        except KeyError as e:
            raise HTTPException(status_code=404, detail=str(e))
        data: dict[str, Any] = {"success": result.success}
        if result.success:
            data["server_name"] = result.server_name
            data["server_version"] = result.server_version
            data["supports_tools"] = result.supports_tools
            data["supports_resources"] = result.supports_resources
        else:
            data["error"] = result.error
        return data

    @router.get("/{service_id}/inspect", response_model=McpServiceDetailResponse)
    async def inspect_service(service_id: str) -> dict:
        """查看 MCP 服务的能力和使用指南。"""
        try:
            detail = await gateway.get_service_detail(service_id)
        except KeyError as e:
            raise HTTPException(status_code=404, detail=str(e))
        except (ConnectionError, ValueError) as e:
            raise HTTPException(status_code=502, detail=str(e))
        return {
            "supports_tools": detail.supports_tools,
            "supports_resources": detail.supports_resources,
            "server_name": detail.server_name,
            "server_version": detail.server_version,
            "instructions": detail.instructions,
        }

    @router.get(
        "/{service_id}/tools", response_model=list[McpToolSummaryResponse]
    )
    async def list_tools(service_id: str) -> list[dict]:
        """列出 MCP 服务的工具。"""
        try:
            tools = await gateway.list_tools(service_id)
        except KeyError as e:
            raise HTTPException(status_code=404, detail=str(e))
        except (ConnectionError, ValueError) as e:
            raise HTTPException(status_code=502, detail=str(e))
        return [{"name": t.name, "description": t.description} for t in tools]

    @router.post(
        "/{service_id}/tool-detail", response_model=list[McpToolInfoResponse]
    )
    async def get_tool_detail(service_id: str, body: McpToolDetailBody) -> list[dict]:
        """批量获取工具参数定义。"""
        try:
            tools = await gateway.get_tool_detail(service_id, body.tool_names)
        except KeyError as e:
            raise HTTPException(status_code=404, detail=str(e))
        except (ConnectionError, ValueError) as e:
            raise HTTPException(status_code=502, detail=str(e))
        return [
            {
                "name": t.name,
                "description": t.description,
                "input_schema": t.input_schema,
            }
            for t in tools
        ]

    @router.post(
        "/{service_id}/call-tool", response_model=McpToolResultResponse
    )
    async def call_tool(service_id: str, body: McpToolCallBody) -> dict:
        """执行 MCP 工具。"""
        try:
            result = await gateway.call_tool(
                service_id, body.tool_name, body.arguments
            )
        except KeyError as e:
            raise HTTPException(status_code=404, detail=str(e))
        except McpCallConcurrencyError as e:
            raise HTTPException(status_code=429, detail=str(e))
        except (ConnectionError, ValueError) as e:
            raise HTTPException(status_code=502, detail=str(e))
        data: dict[str, Any] = {
            "content": result.content,
            "content_blocks": list(result.content_blocks),
            "is_error": result.is_error,
        }
        if result.structured_content:
            data["structured_content"] = result.structured_content
        return data

    @router.get(
        "/{service_id}/resources", response_model=list[McpResourceInfoResponse]
    )
    async def list_resources(service_id: str) -> list[dict]:
        """列出 MCP 服务的资源。"""
        try:
            resources = await gateway.list_resources(service_id)
        except KeyError as e:
            raise HTTPException(status_code=404, detail=str(e))
        except (ConnectionError, ValueError) as e:
            raise HTTPException(status_code=502, detail=str(e))
        return [
            {
                "uri": r.uri,
                "name": r.name,
                "description": r.description,
                "mime_type": r.mime_type,
            }
            for r in resources
        ]

    @router.get("/{service_id}/resources/{uri:path}", response_model=McpResourceContentResponse)
    async def read_resource(service_id: str, uri: str) -> dict:
        """读取 MCP 服务的资源内容。"""
        try:
            content = await gateway.read_resource(service_id, uri)
        except KeyError as e:
            raise HTTPException(status_code=404, detail=str(e))
        except (ConnectionError, ValueError) as e:
            raise HTTPException(status_code=502, detail=str(e))
        data: dict[str, Any] = {
            "uri": content.uri,
            "mime_type": content.mime_type,
        }
        if content.text is not None:
            data["text"] = content.text
        if content.blob is not None:
            data["blob"] = content.blob
        return data

    return router
