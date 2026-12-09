# -*- coding: utf-8 -*-
"""通用 LLM 请求客户端内部请求与结果模型。"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable

from agent_runtime.conversation_message.message.models import (
    Conversation,
    AssistantMessage,
)
from agent_runtime.communication.runtime_event_publisher import RuntimeCommunicationContext
from agent_runtime.llm_model_registry.llm_model_registry_service import (
    ResolvedLlmProviderModel,
)


@dataclass(frozen=True, slots=True)
class LlmToolDefinition:
    """一次 LLM 请求可用的工具定义。

    schema 是已经转换到当前 SDK 平台可识别格式的工具声明。
    调度器在执行前仍会按 AgentDefinition 的 allowlist 再次校验权限。
    """

    # LLM 看到并返回的工具名称。
    name: str

    # 当前 sdk_platform 下的工具 schema。
    schema: dict[str, Any]

    # 工具来源：local 或 mcp。
    source: str = "local"

    # MCP 服务 ID。source=mcp 时有值。
    mcp_service_id: str | None = None

    # MCP 原始工具名。source=mcp 时有值。
    mcp_tool_name: str | None = None


@dataclass(frozen=True, slots=True)
class LlmPromptRequest:
    """通用 LLM 单轮请求。

    上层传入包含定义引用的 Conversation 和目标 provider/binding 配置。
    请求服务按目标协议解析当前模板、工具及 Agent 定义，再构造请求。
    """

    # 当前 Agent 实例的完整历史会话。
    conversation: Conversation

    # LLM 注册模块解析出的最终调用配置快照。
    resolved_model: ResolvedLlmProviderModel

    render_options: dict[str, Any] = field(default_factory=dict)

    # 本轮请求额外参数，会覆盖 registry 中 custom_request_params 的同名字段。
    request_overrides: dict[str, Any] = field(default_factory=dict)

    # 可选运行时通信上下文。LLM 请求服务在关键节点通过该上下文发布实时事件。
    communication_context: RuntimeCommunicationContext | None = None

    # 可选用途标识，随 llm.request.* / llm.response.* 事件下发，供前端区分压缩等特殊调用。
    purpose: str | None = None

    llm_call_id: str | None = None

    candidate_index: int = 0

    next_resolved_model: ResolvedLlmProviderModel | None = None

    cancellation_checker: Callable[[], bool] | None = None

    request_canceller_observer: Callable[[Callable[[], None]], Callable[[], None] | None] | None = None

    request_attempt_observer: Callable[[dict[str, Any]], None] | None = None

    request_event_observer: Callable[[str, dict[str, Any]], None] | None = None

@dataclass(frozen=True, slots=True)
class LlmPromptResponse:
    """通用 LLM 请求结果。"""

    # 原始响应 JSON 对象。
    raw_response: Any

    # 已归一化但尚未追加的 assistant 消息；调用方显式采纳。
    assistant_message: AssistantMessage

    # 本次实际使用的 API Key 序号，用于排障；不暴露 key 明文。
    normalization_result: Any = None

    render_state: dict[str, Any] = field(default_factory=dict)

    definition_fingerprint: str | None = None

    api_key_index: int | None = None

    # 本次请求尝试次数。
    attempt_count: int = 1

    token_usage: dict[str, int] = field(default_factory=dict)

    context_window_max: int | None = None

    provider_id: str | None = None

    binding_id: str | None = None

    model_id: str | None = None

    model_alias: str | None = None

    llm_call_id: str | None = None

    llm_request_id: str | None = None

    # 本次 LLM 请求计算出的费用明细（单位：元，未配置价格时为 None）。
    cost: dict[str, Any] | None = None

    # 本轮请求发生判据②/③降级时的脱敏提示摘要。
    media_degradation_notices: tuple[dict[str, Any], ...] = ()


@dataclass(frozen=True, slots=True)
class LlmTokenCountRequest:
    """统一会话对象到目标协议的精确输入 Token 计数请求。"""

    conversation: Conversation
    resolved_model: ResolvedLlmProviderModel
    render_options: dict[str, Any] = field(default_factory=dict)
    request_overrides: dict[str, Any] = field(default_factory=dict)
    cancellation_checker: Callable[[], bool] | None = None
    fallback_overhead_tokens: int = 0
    fallback_fixed_tokens: int | None = None
    fallback_message_scale: float | None = None


@dataclass(frozen=True, slots=True)
class LlmTokenCountResult:
    """精确或校准降级后的输入 Token 计数结果。"""

    input_tokens: int
    measurement_source: str  # "provider_api" | "calibrated_local_estimate"
    api_format: str
    fallback_reason: str | None = None
