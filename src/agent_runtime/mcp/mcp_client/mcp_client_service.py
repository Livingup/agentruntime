# -*- coding: utf-8 -*-
"""MCP 客户端领域服务。

无状态，协调仓储和会话管理器完成业务用例。
分为两类用例：配置管理（同步）和协议操作（异步）。
"""

from __future__ import annotations

import asyncio
import logging
import time
from contextlib import suppress
from typing import Any

from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.mcp.mcp_client.mcp_service_definition import (
    MCP_LIFECYCLE_MODE_ON_DEMAND,
    MCP_LIFECYCLE_MODE_PERSISTENT,
    McpServiceDefinition,
)
from agent_runtime.mcp.mcp_client.mcp_service_repository import McpServiceRepository
from agent_runtime.mcp.mcp_client.mcp_value_objects import (
    MCP_CONNECTION_STATUS_FAILED,
    McpCallConcurrencyError,
    McpConnectionStatus,
    McpResourceContent,
    McpResourceInfo,
    McpServiceCapabilities,
    McpToolInfo,
    McpToolResult,
    McpToolSummary,
)
from agent_runtime.mcp.mcp_client.infrastructure.mcp_session_manager import (
    McpSessionManager,
)

logger = logging.getLogger(__name__)


class McpClientService:
    """MCP 客户端领域服务。

    协调 McpServiceRepository（配置持久化）和 McpSessionManager（连接管理）
    完成所有 MCP 客户端业务用例。
    """

    def __init__(
        self,
        repository: McpServiceRepository,
        session_manager: McpSessionManager,
    ) -> None:
        self._repository = repository
        self._session_manager = session_manager
        # mtime 快照：用于检测外部进程（CLI / 手动编辑）对配置文件的修改
        self._last_config_mtime: float = 0.0

    def _snapshot_mtime(self) -> None:
        """更新 mtime 快照为当前值（本进程写操作后调用，避免触发不必要的 reconcile）。"""
        self._last_config_mtime = self._repository.config_dir_mtime()

    async def _config_mtime(self) -> float:
        aconfig = getattr(self._repository, "aconfig_dir_mtime", None)
        if callable(aconfig):
            return await aconfig()
        return await monitored_to_thread(
            self._repository.config_dir_mtime, operation='mcp.config_mtime',
            caller='mcp.service', pool=BlockingPool.DB_CORE,
        )

    async def reconcile_if_config_changed(self) -> None:
        """若配置目录 mtime 变化，则 reconcile 连接池。

        仅在被调用时经既有配置工作池检查 mtime。
        用于 REST 进程感知 CLI / 手动编辑导致的配置变更。
        """
        if await self._config_mtime() != self._last_config_mtime:
            logger.info("检测到 MCP 配置目录变更（mtime 变化），执行 reconcile…")
            await self.reconcile_connections()
            self._last_config_mtime = await self._config_mtime()

    # ══════════════════════════════════════════
    # 配置管理用例
    # ══════════════════════════════════════════

    def list_services(self) -> list[McpServiceDefinition]:
        """列出所有已配置的 MCP 服务。"""
        return self._repository.find_all()

    def get_service(self, service_id: str) -> McpServiceDefinition:
        """获取指定服务的配置定义。

        Raises:
            KeyError: 服务不存在。
        """
        definition = self._repository.find_by_id(service_id)
        if definition is None:
            raise KeyError(f"MCP 服务 '{service_id}' 不存在")
        return definition

    async def aget_service(self, service_id: str) -> McpServiceDefinition:
        """Fresh definition, not a cached capability; never move the session manager off-loop."""
        afind = getattr(self._repository, "afind_by_id", None)
        if callable(afind):
            definition = await afind(service_id)
            if definition is None:
                raise KeyError(f"MCP 服务 '{service_id}' 不存在")
            return definition
        return await monitored_to_thread(
            self.get_service, service_id, operation='mcp.read_service_definition',
            caller='mcp.service', pool=BlockingPool.DB_CORE,
        )

    async def alist_services(self) -> list[McpServiceDefinition]:
        afind_all = getattr(self._repository, "afind_all", None)
        if callable(afind_all):
            return await afind_all()
        return await monitored_to_thread(
            self.list_services, operation='mcp.list_service_definitions',
            caller='mcp.service', pool=BlockingPool.DB_CORE,
        )

    async def aadd_service(self, definition: McpServiceDefinition) -> None:
        """异步添加 MCP 服务配置；若底层仓储支持原生异步则直连。"""
        acontains = getattr(self._repository, "acontains", None)
        asave = getattr(self._repository, "asave", None)
        if callable(acontains) and callable(asave):
            definition.validate()
            if await acontains(definition.service_id):
                raise ValueError(
                    f"MCP 服务 '{definition.service_id}' 已存在，"
                    "请使用其他 service_id 或先删除已有配置"
                )
            await asave(definition)
            self._last_config_mtime = await self._config_mtime()
            return
        await monitored_to_thread(
            self.add_service,
            definition,
            operation="mcp_client.add_service",
            caller="McpClientService.aadd_service",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"service_id": definition.service_id},
        )

    async def aupdate_service(self, service_id: str, **kwargs: Any) -> None:
        """异步部分更新 MCP 服务配置；若底层仓储支持原生异步则直连。"""
        asave = getattr(self._repository, "asave", None)
        if callable(getattr(self._repository, "afind_by_id", None)) and callable(asave):
            definition = await self.aget_service(service_id)
            for field_name, value in kwargs.items():
                if value is not None and hasattr(definition, field_name):
                    setattr(definition, field_name, value)
            definition.validate()
            await asave(definition)
            self._last_config_mtime = await self._config_mtime()
            return
        await monitored_to_thread(
            lambda: self.update_service(service_id, **kwargs),
            operation="mcp_client.update_service",
            caller="McpClientService.aupdate_service",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"service_id": service_id},
        )

    async def aenable_service(self, service_id: str) -> None:
        """异步启用 MCP 服务。"""
        asave = getattr(self._repository, "asave", None)
        if callable(getattr(self._repository, "afind_by_id", None)) and callable(asave):
            definition = await self.aget_service(service_id)
            definition.enabled = True
            await asave(definition)
            self._last_config_mtime = await self._config_mtime()
            return
        await monitored_to_thread(
            self.enable_service,
            service_id,
            operation="mcp_client.enable_service",
            caller="McpClientService.aenable_service",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"service_id": service_id},
        )

    async def adisable_service(self, service_id: str) -> None:
        """异步禁用 MCP 服务。"""
        asave = getattr(self._repository, "asave", None)
        if callable(getattr(self._repository, "afind_by_id", None)) and callable(asave):
            definition = await self.aget_service(service_id)
            definition.enabled = False
            await asave(definition)
            self._last_config_mtime = await self._config_mtime()
            return
        await monitored_to_thread(
            self.disable_service,
            service_id,
            operation="mcp_client.disable_service",
            caller="McpClientService.adisable_service",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"service_id": service_id},
        )

    def add_service(self, definition: McpServiceDefinition) -> None:
        """添加 MCP 服务配置。

        校验配置完整性后持久化。

        Raises:
            ValueError: 配置校验失败或 service_id 已存在。
        """
        definition.validate()

        if self._repository.contains(definition.service_id):
            raise ValueError(
                f"MCP 服务 '{definition.service_id}' 已存在，"
                "请使用其他 service_id 或先删除已有配置"
            )

        self._repository.save(definition)
        self._snapshot_mtime()

    def update_service(self, service_id: str, **kwargs: Any) -> None:
        """更新 MCP 服务配置（部分更新）。

        仅更新传入的非 None 字段，其余保持不变。

        Raises:
            KeyError: 服务不存在。
            ValueError: 更新后的配置校验失败。
        """
        definition = self.get_service(service_id)

        for field_name, value in kwargs.items():
            if value is not None and hasattr(definition, field_name):
                setattr(definition, field_name, value)

        definition.validate()
        self._repository.save(definition)
        self._snapshot_mtime()

    def enable_service(self, service_id: str) -> None:
        """启用 MCP 服务。

        Raises:
            KeyError: 服务不存在。
        """
        definition = self.get_service(service_id)
        definition.enabled = True
        self._repository.save(definition)
        self._snapshot_mtime()

    def disable_service(self, service_id: str) -> None:
        """禁用 MCP 服务。

        Raises:
            KeyError: 服务不存在。
        """
        definition = self.get_service(service_id)
        definition.enabled = False
        self._repository.save(definition)
        self._snapshot_mtime()

    async def remove_service(self, service_id: str) -> None:
        """删除 MCP 服务配置并断开连接。

        Raises:
            KeyError: 服务不存在。
        """
        acontains = getattr(self._repository, "acontains", None)
        if callable(acontains):
            exists = await acontains(service_id)
        else:
            exists = await monitored_to_thread(
                self._repository.contains,
                service_id,
                operation="mcp_client.remove_service.contains",
                caller="McpClientService.remove_service",
                pool=BlockingPool.DB_CORE,
                diagnostic_context={"service_id": service_id},
            )
        if not exists:
            raise KeyError(f"MCP 服务 '{service_id}' 不存在")

        await self._session_manager.mark_disabled(service_id)
        adelete = getattr(self._repository, "adelete", None)
        if callable(adelete):
            await adelete(service_id)
        else:
            await monitored_to_thread(
                self._repository.delete,
                service_id,
                operation="mcp_client.remove_service.delete",
                caller="McpClientService.remove_service",
                pool=BlockingPool.DB_CORE,
                diagnostic_context={"service_id": service_id},
            )
        self._last_config_mtime = await self._config_mtime()

    # ══════════════════════════════════════════
    # 启动连接
    # ══════════════════════════════════════════

    async def connect_all_enabled(self) -> dict[str, str | None]:
        results: dict[str, str | None] = {}
        definitions = await self.alist_services()

        for definition in definitions:
            if not definition.enabled:
                await self._session_manager.mark_disabled(definition.service_id)
                continue
            self._session_manager.configure_service_policy(definition)
            if definition.lifecycle_mode == MCP_LIFECYCLE_MODE_ON_DEMAND:
                await self._session_manager.mark_idle(definition.service_id)
            else:
                self._session_manager.schedule_reconnect(definition)
            status = self._session_manager.get_connection_status(definition.service_id)
            results[definition.service_id] = status.last_error

        self._last_config_mtime = await self._config_mtime()
        return results

    async def reconcile_connections(self) -> None:
        """根据当前配置状态对齐连接池。

        对比仓储中的服务定义与 McpSessionManager 中的活跃连接：
        - 已删除或已禁用的服务 → 断开连接
        - 传输参数已变更的连接 → 先断开旧会话再按新配置建连/休眠
        - 已启用的 persistent 服务 → 调度连接；on_demand 未连接服务 → 置 idle
        """
        definitions = {d.service_id: d for d in await self.alist_services()}
        known_ids = self._session_manager.known_service_ids()

        for sid in known_ids:
            if sid not in definitions or not definitions[sid].enabled:
                logger.info("Reconcile: 断开不再需要的 MCP 服务连接: %s", sid)
                await self._session_manager.mark_disabled(sid)

        for sid, defn in definitions.items():
            if not defn.enabled:
                await self._session_manager.mark_disabled(sid)
                continue
            self._session_manager.configure_service_policy(defn)
            if self._session_manager.is_connected(sid) and self._session_manager.needs_transport_reconnect(defn):
                logger.info("Reconcile: 传输配置变化，断开并重构 MCP 服务连接: %s", sid)
                await self._session_manager.disconnect(sid)
            if defn.lifecycle_mode == MCP_LIFECYCLE_MODE_ON_DEMAND:
                if not self._session_manager.is_connected(sid):
                    await self._session_manager.mark_idle(sid)
            else:
                self._session_manager.schedule_reconnect(defn)

    # ══════════════════════════════════════════
    # 协议操作用例
    # ══════════════════════════════════════════

    async def ensure_connected(self, service_id: str) -> None:
        """确保与指定 MCP 服务的连接已建立。

        如果未连接，按配置建立连接并完成 initialize 握手。

        Raises:
            KeyError: 服务不存在。
            ConnectionError: 连接失败。
        """
        if self._session_manager.is_connected(service_id):
            return

        definition = await self.aget_service(service_id)
        if not definition.enabled:
            raise ValueError(f"MCP 服务 '{service_id}' 已禁用")

        try:
            await self._session_manager.connect(definition)
        except (Exception, asyncio.CancelledError):
            self._session_manager.schedule_reconnect(definition)
            raise

    async def connect_service(self, service_id: str) -> None:
        definition = await self.aget_service(service_id)
        if not definition.enabled:
            raise ValueError(f"MCP 服务 '{service_id}' 已禁用")
        try:
            await self._session_manager.reconnect_now(definition)
        except (Exception, asyncio.CancelledError):
            self._session_manager.schedule_reconnect(definition)
            raise

    def get_connection_status(self, service_id: str) -> McpConnectionStatus:
        self.get_service(service_id)
        return self._session_manager.get_connection_status(service_id)

    def get_capabilities(self, service_id: str) -> McpServiceCapabilities | None:
        """读取已连接 MCP 服务的能力快照（供元数据刷新判断是否支持 listChanged 推送）。"""
        return self._session_manager.get_capabilities(service_id)

    async def get_metadata_refresh_defer_reason(self, service_id: str) -> str | None:
        """若目标服务未连接且处于 on_demand 休眠、重连退避冷却期或正在连接中，返回跳过周期性主动刷新的原因。"""
        if self._session_manager.is_connected(service_id):
            return None
        definition = await self.aget_service(service_id)
        if not definition.enabled:
            return None
        if definition.lifecycle_mode == MCP_LIFECYCLE_MODE_ON_DEMAND:
            return f"on_demand_idle: MCP 服务 '{service_id}' 处于按需休眠态，跳过后台主动刷新"
        reason = self._session_manager.get_reconnect_backoff_reason(service_id)
        if reason is not None:
            self._session_manager.schedule_reconnect(definition)
        return reason

    async def test_connection(self, service_id: str) -> McpServiceCapabilities:
        """测试连接：临时建立 → initialize → 获取能力 → 断开。

        用于验证服务配置是否正确、服务是否可达。

        Returns:
            协商后的服务能力信息。

        Raises:
            KeyError: 服务不存在。
            ConnectionError: 连接或初始化失败。
        """
        definition = await self.aget_service(service_id)

        # 使用独立的 session manager 做临时连接
        temp_manager = McpSessionManager()
        try:
            capabilities = await temp_manager.connect(definition)
            return capabilities
        finally:
            await temp_manager.disconnect_all()

    async def get_service_detail(self, service_id: str) -> dict[str, Any]:
        """获取服务能力和 instructions。

        连接后返回 capabilities 和合并的 instructions。

        Returns:
            {
                "supports_tools": bool,
                "supports_resources": bool,
                "server_name": str,
                "server_version": str,
                "instructions": str | None,
            }
        """
        await self.ensure_connected(service_id)
        definition = await self.aget_service(service_id)
        capabilities = self._session_manager.get_capabilities(service_id)

        if capabilities is None:
            raise ConnectionError(f"MCP 服务 '{service_id}' 能力信息不可用")

        # 合并 instructions：MCP 服务自带 + 本地 usage_guide
        instructions = self._merge_instructions(
            capabilities.instructions, definition.usage_guide
        )

        return {
            "supports_tools": capabilities.supports_tools,
            "supports_resources": capabilities.supports_resources,
            "server_name": capabilities.server_name,
            "server_version": capabilities.server_version,
            "instructions": instructions,
        }

    async def list_tool_infos(self, service_id: str) -> list[McpToolInfo]:
        """Collect tool summaries and schemas together for a metadata refresh."""
        await self.ensure_connected(service_id)
        try:
            return await self._session_manager.list_tool_infos(service_id)
        except (TimeoutError, asyncio.CancelledError):
            raise
        except Exception as e:
            await self._handle_protocol_failure(service_id, e)
            raise ConnectionError(f"MCP 服务 '{service_id}' 工具列表获取失败: {e}") from e

    async def list_tools(self, service_id: str) -> list[McpToolSummary]:
        """列出指定服务的所有工具（名称 + 描述）。"""
        await self.ensure_connected(service_id)
        try:
            return await self._session_manager.list_tools(service_id)
        except (TimeoutError, asyncio.CancelledError):
            raise
        except Exception as e:
            await self._handle_protocol_failure(service_id, e)
            raise ConnectionError(f"MCP 服务 '{service_id}' 工具列表获取失败: {e}") from e

    async def get_tool_detail(
        self, service_id: str, tool_names: list[str]
    ) -> list[McpToolInfo]:
        """批量获取工具的 inputSchema。"""
        await self.ensure_connected(service_id)
        try:
            return await self._session_manager.get_tool_detail(service_id, tool_names)
        except (TimeoutError, asyncio.CancelledError):
            raise
        except Exception as e:
            await self._handle_protocol_failure(service_id, e)
            raise ConnectionError(f"MCP 服务 '{service_id}' 工具详情获取失败: {e}") from e

    async def call_tool(
        self, service_id: str, tool_name: str, arguments: dict[str, Any]
    ) -> McpToolResult:
        """执行 MCP 工具。"""
        definition = await self.aget_service(service_id)
        if not definition.enabled:
            raise ValueError(f"MCP 服务 '{service_id}' 已禁用")
        self._session_manager.configure_service_policy(definition)

        status = self._session_manager.get_connection_status(service_id)
        if not status.connected:
            if definition.lifecycle_mode == MCP_LIFECYCLE_MODE_ON_DEMAND:
                if (
                    status.status == MCP_CONNECTION_STATUS_FAILED
                    and status.next_retry_at is not None
                    and time.time() < status.next_retry_at
                ):
                    raise ConnectionError(self._build_unavailable_message(service_id, status))
                await self._session_manager.connect(definition)
            else:
                self._session_manager.schedule_reconnect(definition)
                raise ConnectionError(self._build_unavailable_message(service_id, status))

        generation = self._session_manager.connection_generation(service_id)
        try:
            return await self._session_manager.call_tool(
                service_id,
                tool_name,
                arguments,
                definition=definition,
            )
        except McpCallConcurrencyError:
            # 单服务并发限流/排队超时绝不能驱逐或破坏健康共享连接
            raise
        except Exception as e:
            # Caller cancellation is not a failure of the shared connection.
            await self._handle_protocol_failure(service_id, e, tool_generation=generation)
            raise ConnectionError(f"MCP 服务 '{service_id}' 工具执行失败: {e}") from e

    async def list_resources(self, service_id: str) -> list[McpResourceInfo]:
        """列出指定服务的资源。"""
        await self.ensure_connected(service_id)
        try:
            return await self._session_manager.list_resources(service_id)
        except (TimeoutError, asyncio.CancelledError):
            raise
        except Exception as e:
            await self._handle_protocol_failure(service_id, e)
            raise ConnectionError(f"MCP 服务 '{service_id}' 资源列表获取失败: {e}") from e

    async def read_resource(self, service_id: str, uri: str) -> McpResourceContent:
        """读取指定资源内容（支持 on_demand 服务按需唤醒）。"""
        definition = await self.aget_service(service_id)
        if not definition.enabled:
            raise ValueError(f"MCP 服务 '{service_id}' 已禁用")
        self._session_manager.configure_service_policy(definition)
        status = self._session_manager.get_connection_status(service_id)
        if not status.connected:
            if definition.lifecycle_mode == MCP_LIFECYCLE_MODE_ON_DEMAND:
                if (
                    status.status == MCP_CONNECTION_STATUS_FAILED
                    and status.next_retry_at is not None
                    and time.time() < status.next_retry_at
                ):
                    raise ConnectionError(self._build_unavailable_message(service_id, status))
                await self._session_manager.connect(definition)
            else:
                await self.ensure_connected(service_id)
        try:
            return await self._session_manager.read_resource(service_id, uri)
        except (Exception, asyncio.CancelledError) as e:
            await self._handle_protocol_failure(service_id, e)
            raise ConnectionError(f"MCP 服务 '{service_id}' 资源读取失败: {e}") from e

    # ── 内部方法 ──

    @staticmethod
    def _merge_instructions(
        server_instructions: str | None,
        local_usage_guide: str | None,
    ) -> str | None:
        """合并 MCP 服务自带的 instructions 和本地 usage_guide。

        两者都有时用换行拼接，服务自带的在前。
        """
        parts = []
        if server_instructions:
            parts.append(server_instructions.strip())
        if local_usage_guide:
            parts.append(local_usage_guide.strip())

        return "\n\n".join(parts) if parts else None

    @staticmethod
    def _build_unavailable_message(service_id: str, status: McpConnectionStatus) -> str:
        status_text = status.status or "disconnected"
        message = f"MCP 服务 '{service_id}' 当前不可用（状态: {status_text}），工具调用已快速失败。"
        details: list[str] = []
        if status.last_error:
            details.append(f"最近错误: {status.last_error}")
        if status.next_retry_at is not None:
            details.append(f"后台重连计划时间戳: {status.next_retry_at}")
        if status.retry_attempt:
            details.append(f"重连尝试次数: {status.retry_attempt}")
        if details:
            message = f"{message} {'；'.join(details)}。"
        return message

    async def _handle_protocol_failure(
        self, service_id: str, error: BaseException, *, tool_generation: int | None = None,
    ) -> None:
        manager = self._session_manager
        if tool_generation is not None and manager.connection_generation(service_id) != tool_generation:
            return
        state = manager.get_connection_status(service_id)
        with suppress(KeyError):
            definition = await self.aget_service(service_id)
            # The configuration read may yield to a disconnect, disable, or replacement.
            if manager.get_connection_status(service_id) != state:
                return
            if tool_generation is None:
                await manager.mark_connection_lost(service_id, str(error))
            elif manager.connection_generation(service_id) == tool_generation:
                manager.mark_connection_lost_nowait(service_id, str(error))
            else:
                return
            if definition.enabled and definition.lifecycle_mode == MCP_LIFECYCLE_MODE_PERSISTENT:
                manager.schedule_reconnect(definition)
