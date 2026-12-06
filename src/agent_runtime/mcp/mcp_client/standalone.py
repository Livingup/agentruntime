"""In-repository MCP protocol client for trusted, explicitly supplied service definitions.

No Runtime configuration, metadata cache, reconnect loop or Agent tool registration.
Use ``async with open_mcp_session(definition) as session`` in a running asyncio loop.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

from agent_runtime.infrastructure.runtime_task_registry import RuntimeTaskRegistry
from agent_runtime.mcp.mcp_client.infrastructure.mcp_session_manager import McpSessionManager
from agent_runtime.mcp.mcp_client.mcp_service_definition import McpServiceDefinition
from agent_runtime.mcp.mcp_client.mcp_transport_config import StdioTransportConfig, StreamableHttpTransportConfig
from agent_runtime.mcp.mcp_client.mcp_value_objects import (
    McpResourceContent, McpResourceInfo, McpServiceCapabilities, McpToolInfo, McpToolResult, McpToolSummary,
)

__all__ = [
    "McpServiceDefinition", "StdioTransportConfig", "StreamableHttpTransportConfig",
    "McpSession", "open_mcp_session",
]


@dataclass(frozen=True, slots=True)
class McpSession:
    """Live operations on one connection; not the host's cached discovery gateway."""

    service_id: str
    capabilities: McpServiceCapabilities
    _manager: McpSessionManager = field(repr=False)

    async def list_tools(self) -> list[McpToolSummary]:
        return await self._manager.list_tools(self.service_id)

    async def get_tool_detail(self, names: list[str]) -> list[McpToolInfo]:
        return await self._manager.get_tool_detail(self.service_id, names)

    async def call_tool(self, name: str, arguments: dict[str, Any]) -> McpToolResult:
        return await self._manager.call_tool(self.service_id, name, arguments)

    async def list_resources(self) -> list[McpResourceInfo]:
        return await self._manager.list_resources(self.service_id)

    async def read_resource(self, uri: str) -> McpResourceContent:
        return await self._manager.read_resource(self.service_id, uri)


@asynccontextmanager
async def open_mcp_session(definition: McpServiceDefinition) -> AsyncIterator[McpSession]:
    """Connect once, using the same protocol implementation as Runtime. No catalog lookup.

    The caller selects and trusts the subprocess/endpoint. An Agent must instead use
    its authorized gateway. Leaving the scope does not undo completed remote work.
    """
    definition.validate()
    if not definition.enabled:
        raise ValueError(f"MCP 服务 '{definition.service_id}' 已禁用")
    registry = RuntimeTaskRegistry()
    manager = McpSessionManager(task_registry=registry, observe_host_metrics=False)
    try:
        capabilities = await manager.connect(definition)
        yield McpSession(definition.service_id, capabilities, manager)
    finally:
        try:
            await manager.disconnect_all()
        finally:
            # A business timeout may already have evicted the connection and scheduled
            # owner cleanup. Join that cleanup before returning; never drain a host registry.
            drained = await registry.shutdown(cancel=False, timeout=12.0)
            if drained["pending"]:
                stopped = await registry.shutdown(cancel=True, timeout=5.0)
                if stopped["pending"]:
                    raise RuntimeError("MCP session tasks did not stop before the close deadline")
