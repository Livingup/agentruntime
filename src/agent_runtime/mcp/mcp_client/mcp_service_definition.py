# -*- coding: utf-8 -*-
"""MCP 服务配置定义 — 领域实体（聚合根）。"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass

from agent_runtime.mcp.mcp_client.mcp_transport_config import (
    StdioTransportConfig,
    StreamableHttpTransportConfig,
    TransportConfig,
)


# service_id 允许的格式：小写字母、数字、连字符、下划线，3~64 字符
_SERVICE_ID_PATTERN = re.compile(r"^[a-z0-9][a-z0-9\-_]{1,62}[a-z0-9]$")

MCP_LIFECYCLE_MODE_PERSISTENT = "persistent"
MCP_LIFECYCLE_MODE_ON_DEMAND = "on_demand"
MCP_LIFECYCLE_MODES = (MCP_LIFECYCLE_MODE_PERSISTENT, MCP_LIFECYCLE_MODE_ON_DEMAND)

MCP_DEFAULT_STDIO_MAX_CONCURRENT_CALLS = 4
MCP_DEFAULT_HTTP_MAX_CONCURRENT_CALLS = 16
MCP_DEFAULT_CALL_QUEUE_TIMEOUT_SECONDS = 30.0
MCP_DEFAULT_IDLE_TIMEOUT_SECONDS = 30 * 60


@dataclass
class McpServiceDefinition:
    """MCP 服务配置定义。

    描述一个外部 MCP 服务的连接方式和元数据。
    作为聚合根，自身携带业务规则校验。
    """

    service_id: str
    """服务唯一标识，同时也是 YAML 配置文件名（不含后缀）。"""

    name: str
    """人类可读的服务名称。"""

    transport: TransportConfig
    """传输配置（StdioTransportConfig 或 StreamableHttpTransportConfig）。"""

    description: str | None = None
    """服务描述。"""

    enabled: bool = True
    """是否启用此服务。"""

    group: str = "default"
    """服务分组标签，用于管理界面分组展示。"""

    usage_guide: str | None = None
    """本地补充的使用指南。与 MCP 服务自带的 instructions 合并后返回给 Agent。"""

    lifecycle_mode: str = MCP_LIFECYCLE_MODE_PERSISTENT
    """生命周期模式：persistent（启动预热常驻）或 on_demand（按需唤醒 + 空闲回收）。"""

    idle_timeout_seconds: int = MCP_DEFAULT_IDLE_TIMEOUT_SECONDS
    """on_demand 模式下的空闲回收阈值（秒），范围 30..86400。"""

    max_concurrent_calls: int | None = None
    """单服务工具调用最大并发数（1..128）；None 时按传输方式使用默认值（stdio=4, streamable-http=16）。"""

    call_queue_timeout_seconds: float | None = None
    """并发满时排队等待超时（秒，0..300；0 表示立即快速失败）；None 时默认 30.0。"""

    # ── 便捷属性 ──

    @property
    def transport_type(self) -> str:
        """传输方式标识：'stdio' 或 'streamable-http'。"""
        if isinstance(self.transport, StdioTransportConfig):
            return "stdio"
        return "streamable-http"

    @property
    def effective_max_concurrent_calls(self) -> int:
        """生效的单服务最大工具调用并发数。"""
        if self.max_concurrent_calls is not None:
            return int(self.max_concurrent_calls)
        if isinstance(self.transport, StdioTransportConfig):
            return MCP_DEFAULT_STDIO_MAX_CONCURRENT_CALLS
        return MCP_DEFAULT_HTTP_MAX_CONCURRENT_CALLS

    @property
    def effective_call_queue_timeout_seconds(self) -> float:
        """生效的并发排队等待超时时间（秒）。"""
        if self.call_queue_timeout_seconds is not None:
            return float(self.call_queue_timeout_seconds)
        return MCP_DEFAULT_CALL_QUEUE_TIMEOUT_SECONDS

    # ── 业务规则 ──

    def validate(self) -> None:
        """校验配置完整性。

        校验规则：
        - service_id 必须符合文件名规范（小写字母、数字、连字符/下划线，3~64 字符）
        - name 不能为空
        - transport 必须是 StdioTransportConfig 或 StreamableHttpTransportConfig
        - lifecycle_mode / idle_timeout_seconds / max_concurrent_calls / call_queue_timeout_seconds 必须合法

        Raises:
            ValueError: 校验失败时抛出，包含具体错误描述。
        """
        if not _SERVICE_ID_PATTERN.match(self.service_id):
            raise ValueError(
                f"service_id '{self.service_id}' 格式无效，"
                "要求：小写字母/数字/连字符/下划线，3~64 字符，不能以连字符开头或结尾"
            )

        if not self.name or not self.name.strip():
            raise ValueError("name 不能为空")

        if not isinstance(self.transport, (StdioTransportConfig, StreamableHttpTransportConfig)):
            raise ValueError(
                f"transport 类型 '{type(self.transport).__name__}' 无效，"
                "支持的类型：StdioTransportConfig, StreamableHttpTransportConfig"
            )

        if self.lifecycle_mode not in MCP_LIFECYCLE_MODES:
            raise ValueError(
                f"lifecycle_mode '{self.lifecycle_mode}' 无效，仅支持: {', '.join(MCP_LIFECYCLE_MODES)}"
            )

        if (
            isinstance(self.idle_timeout_seconds, bool)
            or not isinstance(self.idle_timeout_seconds, int)
            or not (30 <= self.idle_timeout_seconds <= 86400)
        ):
            raise ValueError("idle_timeout_seconds 必须为 30~86400 之间的整数（秒）")

        if self.max_concurrent_calls is not None:
            if (
                isinstance(self.max_concurrent_calls, bool)
                or not isinstance(self.max_concurrent_calls, int)
                or not (1 <= self.max_concurrent_calls <= 128)
            ):
                raise ValueError("max_concurrent_calls 必须为 1~128 之间的整数")

        if self.call_queue_timeout_seconds is not None:
            if (
                isinstance(self.call_queue_timeout_seconds, bool)
                or not isinstance(self.call_queue_timeout_seconds, (int, float))
                or not math.isfinite(float(self.call_queue_timeout_seconds))
                or not (0.0 <= float(self.call_queue_timeout_seconds) <= 300.0)
            ):
                raise ValueError("call_queue_timeout_seconds 必须为 0.0~300.0 之间的有限数值（秒）")

    def to_dict(self) -> dict:
        """将实体转换为字典（用于 YAML 序列化）。

        不包含 service_id，因为 service_id 是文件名。
        """
        data: dict = {
            "name": self.name,
            "transport": self.transport.to_dict(),
            "enabled": self.enabled,
        }
        if self.description:
            data["description"] = self.description
        if self.group != "default":
            data["group"] = self.group
        if self.usage_guide:
            data["usage_guide"] = self.usage_guide
        if self.lifecycle_mode != MCP_LIFECYCLE_MODE_PERSISTENT:
            data["lifecycle_mode"] = self.lifecycle_mode
        if self.idle_timeout_seconds != MCP_DEFAULT_IDLE_TIMEOUT_SECONDS or self.lifecycle_mode == MCP_LIFECYCLE_MODE_ON_DEMAND:
            data["idle_timeout_seconds"] = self.idle_timeout_seconds
        if self.max_concurrent_calls is not None:
            data["max_concurrent_calls"] = self.max_concurrent_calls
        if self.call_queue_timeout_seconds is not None:
            data["call_queue_timeout_seconds"] = float(self.call_queue_timeout_seconds)
        return data

    @classmethod
    def from_dict(cls, service_id: str, data: dict) -> McpServiceDefinition:
        """从字典（YAML 反序列化结果）创建实体。

        Args:
            service_id: 服务唯一标识（来自文件名）。
            data: YAML 文件解析后的字典。

        Returns:
            McpServiceDefinition 实例。
        """
        transport_data = data.get("transport", {})
        transport_type = transport_data.get("type", "stdio") if isinstance(transport_data, dict) else transport_data

        if transport_type == "stdio":
            transport_dict = transport_data if isinstance(transport_data, dict) else {}
            transport: TransportConfig = StdioTransportConfig.from_dict(transport_dict)
        elif transport_type == "streamable-http":
            transport_dict = transport_data if isinstance(transport_data, dict) else {}
            transport = StreamableHttpTransportConfig.from_dict(transport_dict)
        else:
            raise ValueError(f"不支持的传输方式: {transport_type}")

        idle_raw = data.get("idle_timeout_seconds", MCP_DEFAULT_IDLE_TIMEOUT_SECONDS)
        if isinstance(idle_raw, bool):
            idle_timeout = -1  # 交给 validate() 拒绝
        elif isinstance(idle_raw, int):
            idle_timeout = idle_raw
        else:
            idle_timeout = idle_raw

        queue_timeout_raw = data.get("call_queue_timeout_seconds")
        queue_timeout = (
            float(queue_timeout_raw)
            if queue_timeout_raw is not None and not isinstance(queue_timeout_raw, bool) and isinstance(queue_timeout_raw, (int, float))
            else queue_timeout_raw
        )

        return cls(
            service_id=service_id,
            name=data.get("name", ""),
            transport=transport,
            description=data.get("description"),
            enabled=data.get("enabled", True),
            group=data.get("group", "default"),
            usage_guide=data.get("usage_guide"),
            lifecycle_mode=data.get("lifecycle_mode", MCP_LIFECYCLE_MODE_PERSISTENT),
            idle_timeout_seconds=idle_timeout,
            max_concurrent_calls=data.get("max_concurrent_calls"),
            call_queue_timeout_seconds=queue_timeout,
        )
