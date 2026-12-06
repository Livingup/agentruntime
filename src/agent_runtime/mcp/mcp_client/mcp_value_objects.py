# -*- coding: utf-8 -*-
"""MCP 客户端值对象 — 运行时从 MCP 服务获取的数据模型。

这些值对象不持久化，没有唯一标识，用于在各层之间传递 MCP 协议数据。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

MCP_CONNECTION_STATUS_CONNECTED = "connected"
MCP_CONNECTION_STATUS_CONNECTING = "connecting"
MCP_CONNECTION_STATUS_RECONNECTING = "reconnecting"
MCP_CONNECTION_STATUS_FAILED = "failed"
MCP_CONNECTION_STATUS_DISCONNECTED = "disconnected"
MCP_CONNECTION_STATUS_DISABLED = "disabled"
MCP_CONNECTION_STATUS_IDLE = "idle"


class McpCallConcurrencyError(RuntimeError):
    """单服务 MCP 工具调用达到并发上限或排队超时（不拆健康共享连接）。"""

    def __init__(
        self,
        *,
        service_id: str,
        limit: int,
        in_flight: int,
        queued: int,
        queue_limit: int,
        reason: str,
        wait_timeout_seconds: float | None = None,
    ) -> None:
        self.service_id = service_id
        self.limit = limit
        self.in_flight = in_flight
        self.queued = queued
        self.queue_limit = queue_limit
        self.reason = reason
        self.wait_timeout_seconds = wait_timeout_seconds
        if reason == "queue_timeout":
            detail = (
                f"MCP 服务 '{service_id}' 并发调用排队超过 {wait_timeout_seconds}s "
                f"（上限 {limit}，在途 {in_flight}，排队 {queued}/{queue_limit}），已拒绝本次调用。"
            )
        else:
            detail = (
                f"MCP 服务 '{service_id}' 并发调用已满 "
                f"（上限 {limit}，在途 {in_flight}，排队 {queued}/{queue_limit}），已拒绝本次调用。"
            )
        super().__init__(detail)


@dataclass(frozen=True)
class McpConnectionStatus:
    """MCP 服务连接运行态。"""

    service_id: str
    status: str = MCP_CONNECTION_STATUS_DISCONNECTED
    connected: bool = False
    last_error: str | None = None
    retry_attempt: int = 0
    next_retry_at: float | None = None
    last_connected_at: float | None = None
    last_disconnected_at: float | None = None


@dataclass(frozen=True)
class McpServiceCapabilities:
    """MCP 服务能力 — initialize 响应中协商的能力信息。"""

    supports_tools: bool = False
    """是否支持 tools 能力。"""

    supports_resources: bool = False
    """是否支持 resources 能力。"""

    server_name: str = ""
    """服务端名称（来自 serverInfo.name）。"""

    server_version: str = ""
    """服务端版本（来自 serverInfo.version）。"""

    instructions: str | None = None
    """服务级使用指南（来自 initialize 响应的 instructions 字段）。"""

    supports_tools_list_changed: bool = False
    """服务端是否声明支持 notifications/tools/list_changed 推送。"""

    supports_resources_list_changed: bool = False
    """服务端是否声明支持 notifications/resources/list_changed 推送。"""


@dataclass(frozen=True)
class McpToolInfo:
    """MCP 工具信息 — 包含完整的 inputSchema。"""

    name: str
    """工具名称。"""

    description: str | None = None
    """工具描述。"""

    input_schema: dict = field(default_factory=dict)
    """工具入参的 JSON Schema（标准 JSON Schema 2020-12）。"""


@dataclass(frozen=True)
class McpToolSummary:
    """MCP 工具摘要 — 仅名称和描述，不含 schema。"""

    name: str
    """工具名称。"""

    description: str | None = None
    """工具描述。"""


@dataclass(frozen=True)
class McpResourceInfo:
    """MCP 资源信息。"""

    uri: str
    """资源 URI。"""

    name: str
    """资源名称。"""

    description: str | None = None
    """资源描述。"""

    mime_type: str | None = None
    """资源 MIME 类型。"""


@dataclass(frozen=True)
class McpResourceContent:
    """MCP 资源内容 — read_resource 的返回结果。"""

    uri: str
    """资源 URI。"""

    mime_type: str | None = None
    """资源 MIME 类型。"""

    text: str | None = None
    """文本内容（TextResourceContents）。"""

    blob: str | None = None
    """二进制内容的 base64 编码（BlobResourceContents）。"""


@dataclass(frozen=True)
class McpToolResult:
    """MCP 工具执行结果。"""

    content: str = ""
    """工具返回的文本内容（多个 TextContent 拼接）。"""

    content_blocks: tuple[dict[str, Any], ...] = field(default_factory=tuple)

    structured_content: dict | None = None
    """工具返回的结构化内容。"""

    is_error: bool = False
    """工具执行是否报错。"""
