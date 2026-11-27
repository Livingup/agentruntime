# -*- coding: utf-8 -*-
"""全局消息路由管家（RouterAgentRunner）：LASP Hub 进程内轻量 LLM + 8 工具调度器。"""
from __future__ import annotations

import hashlib
import inspect
import json
import logging
import re
from collections.abc import Mapping
from contextvars import ContextVar
from dataclasses import dataclass, field, is_dataclass, replace
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Protocol

from agent_runtime.llm_api_protocol import API_FORMAT_ANTHROPIC_MESSAGES

from agent_runtime.conversation_message.message.json_value import thaw_json
from agent_runtime.conversation_message.message.message_codec import (
    message_from_dict,
    message_to_dict,
    message_to_json_line,
)
from agent_runtime.conversation_message.message.models import (
    Conversation,
    TextPart,
    ToolMessage,
    ToolResultPart,
    ToolUsePart,
    UserMessage,
)
from agent_runtime.conversation_message.message.tool_result_output import (
    normalize_tool_result_output,
)
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.lasp_hub.models import (
    HubAttachmentRef,
    HubGroupMessage,
    ManagedLaspInstance,
    RegisteredLaspClient,
)
from agent_runtime.llm_client.llm_client_factory import LlmClientFactory
from agent_runtime.llm_client.llm_request_models import LlmPromptRequest
from agent_runtime.llm_client.llm_request_service import (
    LlmRequestService,
    accept_prompt_response,
)
from agent_runtime.llm_client.request_definitions import ResolvedRequestDefinitions
from agent_runtime.llm_model_registry.north_gateway.llm_model_registry_contracts import (
    LlmModelRegistryGateway,
    ResolvedLlmProviderModel,
)
from agent_runtime.tool.local_tool_definition import LocalToolDefinition
from agent_runtime.tool.local_tool_factory import LocalToolFactory
from agent_runtime.tool.tool_schema_cache import ToolSchemaCache

logger = logging.getLogger(__name__)

_ROUTER_CONVERSATION_ID = "lasp-hub-router"
_ROUTER_PROMPT_TEMPLATE_ID = "general"

_SYSTEM_PROMPT = """你是 Spread AI 的「全局消息路由管家」（LASP Router Steward）。
你的唯一职责是：当人类用户直接向主频道发送未在最开头指定 `@<实例>` 的消息时，理解用户意图并决定如何协同本机及远端接入的多个受管 Agent 会话实例。

工作规则：
1. 你没有工作区文件读写工具、没有终端、也没有内部上下文管理能力，只能使用当前提供的 8 个受管会话调度工具。
2. 当用户的意图明确对应某个已有受管实例（例如同客户端、同项目目录或最近活跃会话）时，直接调用 `forward_message(instance_id, content)` 转达纯粹的工作指令；不要臆造未发生的执行结果。
3. 当用户要求创建新会话或找不到对应实例、且已提供明确（或唯一可选）的 `client_id`、`agent_id`、`workspace_path` 时，可先调用 `list_clients` / `list_instances` 核对精确标识，再调用 `create_instance`，必要时接着调用 `forward_message`。
4. 若关键参数缺失或存在多个相似候选无法安全消歧，请用简洁中文向人类用户确认（列清可选项），不要盲猜创建或误投递。
5. 当用户只是查询状态、读取某个实例最近的对话记录或控制中断/重置/删除时，调用对应工具后如实、简洁地汇报结果。
6. 严禁虚构 `client_id`、`agent_id`、`instance_id` 或操作结果。
"""


class RouterHubPort(Protocol):
    async def list_clients_snapshot(self) -> list[RegisteredLaspClient]: ...
    async def list_instances_snapshot(self) -> list[ManagedLaspInstance]: ...
    async def router_create_instance(
        self,
        *,
        client_id: str,
        agent_id: str,
        workspace_path: str,
        nickname: str | None = None,
    ) -> dict[str, Any]: ...
    async def router_forward_message(
        self,
        *,
        instance_id: str,
        content: str,
        attachments: tuple[HubAttachmentRef, ...] = (),
    ) -> dict[str, Any]: ...
    async def router_interrupt_instance(self, instance_id: str) -> dict[str, Any]: ...
    async def router_reset_instance(
        self, instance_id: str, *, force_abort: bool = False,
    ) -> dict[str, Any]: ...
    async def router_delete_instance(self, instance_id: str) -> dict[str, Any]: ...
    async def router_read_instance_messages(
        self, instance_id: str, *, limit: int = 20,
    ) -> list[HubGroupMessage]: ...


@dataclass(slots=True)
class _RouterTurnContext:
    hub: RouterHubPort
    user_attachments: tuple[HubAttachmentRef, ...] = ()
    forwarded_instance_ids: list[str] = field(default_factory=list)


_current_turn: ContextVar[_RouterTurnContext | None] = ContextVar("lasp_router_turn", default=None)


def _require_turn() -> _RouterTurnContext:
    ctx = _current_turn.get()
    if ctx is None:
        raise RuntimeError("Router turn context is not active.")
    return ctx


async def list_clients() -> dict[str, Any]:
    """列出所有已登记到 LASP 注册中心的客户端、在线状态及其当前可创建的 Agent 定义目录。"""
    turn = _require_turn()
    clients = await turn.hub.list_clients_snapshot()
    return {
        "clients": [client.to_dict() for client in clients],
    }


async def list_instances(
    client_id: str | None = None,
    workspace_path: str | None = None,
) -> dict[str, Any]:
    """列出当前活跃（未删除）的受管会话实例及其状态与所属项目目录。

    Args:
        client_id: 可选，按客户端 ID 过滤。
        workspace_path: 可选，按工作目录路径过滤（大小写不敏感子串或精确匹配）。
    """
    turn = _require_turn()
    instances = await turn.hub.list_instances_snapshot()
    norm_ws = workspace_path.strip().lower() if isinstance(workspace_path, str) and workspace_path.strip() else None
    norm_client = client_id.strip() if isinstance(client_id, str) and client_id.strip() else None
    filtered: list[dict[str, Any]] = []
    for item in instances:
        if item.deleted:
            continue
        if norm_client and item.client_id != norm_client:
            continue
        if norm_ws and norm_ws not in item.workspace_path.lower():
            continue
        filtered.append(item.to_dict())
    return {"instances": filtered}


async def create_instance(
    client_id: str,
    agent_id: str,
    workspace_path: str,
    nickname: str | None = None,
) -> dict[str, Any]:
    """在指定在线客户端上按其已暴露的 agent_id 与本机工作目录创建受管会话实例。

    Args:
        client_id: 目标客户端 ID（须在线且具备 can_create 能力）。
        agent_id: 目标客户端暴露的 Agent 定义 ID。
        workspace_path: 目标机器上的项目目录绝对路径。
        nickname: 可选，给该受管会话起的简短名称。
    """
    turn = _require_turn()
    return await turn.hub.router_create_instance(
        client_id=client_id,
        agent_id=agent_id,
        workspace_path=workspace_path,
        nickname=nickname,
    )


async def forward_message(
    instance_id: str,
    content: str,
    include_attachments: bool = True,
) -> dict[str, Any]:
    """向指定活跃受管会话实例注入纯净人类工作指令。

    Args:
        instance_id: 目标受管实例 ID。
        content: 发送给目标会话的纯粹工作消息正文（不要加任何协议前缀）。
        include_attachments: 当用户本轮随消息附带图片/PDF 时，是否一并转发这些附件。
    """
    turn = _require_turn()
    attachments = turn.user_attachments if include_attachments else ()
    result = await turn.hub.router_forward_message(
        instance_id=instance_id,
        content=content,
        attachments=attachments,
    )
    if result.get("success") and instance_id not in turn.forwarded_instance_ids:
        turn.forwarded_instance_ids.append(instance_id)
    return result


async def interrupt_instance(instance_id: str) -> dict[str, Any]:
    """中断指定受管会话实例当前正在执行的轮次（保留既有上下文）。

    Args:
        instance_id: 目标受管实例 ID。
    """
    turn = _require_turn()
    return await turn.hub.router_interrupt_instance(instance_id)


async def reset_instance(instance_id: str, force_abort: bool = False) -> dict[str, Any]:
    """清空并重置指定受管会话实例的上下文进入新一轮 epoch。

    Args:
        instance_id: 目标受管实例 ID。
        force_abort: 若实例正在执行或阻塞交互，是否先强制中止再重置。
    """
    turn = _require_turn()
    return await turn.hub.router_reset_instance(instance_id, force_abort=force_abort)


async def delete_instance(instance_id: str) -> dict[str, Any]:
    """删除（下线并解绑）指定受管会话实例。

    Args:
        instance_id: 目标受管实例 ID。
    """
    turn = _require_turn()
    return await turn.hub.router_delete_instance(instance_id)


async def read_instance_messages(instance_id: str, limit: int = 20) -> dict[str, Any]:
    """读取指定受管会话实例当前有效纪元下的最近人机沟通记录。

    Args:
        instance_id: 目标受管实例 ID。
        limit: 最多返回的消息条数（1-50）。
    """
    turn = _require_turn()
    bounded = max(1, min(int(limit), 50))
    messages = await turn.hub.router_read_instance_messages(instance_id, limit=bounded)
    return {
        "instance_id": instance_id,
        "messages": [
            {
                "role": msg.role,
                "kind": msg.kind,
                "source": msg.source,
                "seq": msg.seq,
                "created_at": msg.created_at,
                "content": msg.content,
            }
            for msg in messages
        ],
    }


def _build_router_tool_definitions() -> tuple[LocalToolDefinition, ...]:
    defs = (
        ("list_clients", "列出所有已注册 LASP 客户端与暴露的 Agent 目录。", list_clients),
        ("list_instances", "列出所有未删除的受管会话实例。", list_instances),
        ("create_instance", "在在线客户端上创建新的受管会话实例。", create_instance),
        ("forward_message", "向指定受管会话实例发送人类消息指令。", forward_message),
        ("interrupt_instance", "中断指定受管会话实例当前的执行。", interrupt_instance),
        ("reset_instance", "清空重置指定受管会话实例上下文。", reset_instance),
        ("delete_instance", "删除并注销指定受管会话实例。", delete_instance),
        ("read_instance_messages", "查看指定受管实例当前纪元最近沟通内容。", read_instance_messages),
    )
    return tuple(
        LocalToolDefinition(
            tool_name=name,
            description=desc,
            fn=fn,
            group="lasp_router",
            public=False,
        )
        for name, desc, fn in defs
    )


class _RouterDefinitionResolver:
    """按候选模型协议动态生成 8 个内置工具 Schema，绝不污染 LocalToolRegistry。"""

    def __init__(
        self,
        *,
        tools: tuple[LocalToolDefinition, ...],
        schema_cache: ToolSchemaCache,
        catalog_snapshot_provider: Callable[[], str],
    ) -> None:
        self._tools = tools
        self._schema_cache = schema_cache
        self._catalog_snapshot_provider = catalog_snapshot_provider

    async def resolve(
        self,
        request: LlmPromptRequest,
        resolved_model: ResolvedLlmProviderModel,
    ) -> ResolvedRequestDefinitions:
        del request
        platform = resolved_model.sdk_platform
        if platform not in self._schema_cache.registered_platforms:
            platform = resolved_model.api_format
        schemas = tuple(self._schema_cache.get_schema(tool, platform) for tool in self._tools)
        instructions = f"{_SYSTEM_PROMPT}\n{self._catalog_snapshot_provider()}".strip()
        fp_src = json.dumps(
            {"instructions": instructions, "tools": schemas},
            ensure_ascii=False,
            sort_keys=True,
        )
        return ResolvedRequestDefinitions(
            instructions=instructions,
            tools=schemas,
            agent_definitions={},
            fingerprint=hashlib.sha256(fp_src.encode("utf-8")).hexdigest()[:16],
        )


def _format_catalog_snapshot(
    clients: list[RegisteredLaspClient],
    instances: list[ManagedLaspInstance],
    attachments: tuple[HubAttachmentRef, ...],
) -> str:
    lines = ["## 当前 LASP 注册中心实时目录快照"]
    if not clients:
        lines.append("- 客户端：当前暂无已注册客户端。")
    else:
        for c in clients:
            status = "在线" if c.online else "离线"
            agents_str = ", ".join(f"{a.agent_id}({a.name})" for a in c.agents) or "无已暴露Agent"
            lines.append(
                f"- 客户端 `{c.client_id}` [{c.client_type}, {status}] | 能力={json.dumps(c.capabilities, ensure_ascii=False)} | 可用Agents=[{agents_str}]"
            )
    active = [inst for inst in instances if not inst.deleted]
    if not active:
        lines.append("- 受管会话实例：当前暂无活跃实例。")
    else:
        for inst in active:
            label = inst.nickname or inst.agent_name
            lines.append(
                f"- 实例 `{inst.instance_id}` ({label}) | client=`{inst.client_id}` | agent=`{inst.agent_id}` | dir=`{inst.workspace_path}` | epoch={inst.active_epoch} | state={inst.state}"
            )
    if attachments:
        att_names = ", ".join(f"{a.kind}:{a.name or a.attachment_id or 'file'}" for a in attachments)
        lines.append(f"- 当前用户本轮附带附件（{len(attachments)} 个）：[{att_names}]，可通过 forward_message(..., include_attachments=True) 转发。")
    return "\n".join(lines)


def _extract_assistant_text(assistant_message: Any) -> str:
    chunks: list[str] = []
    for part in getattr(assistant_message, "content", ()):
        if isinstance(part, TextPart) and part.text:
            chunks.append(part.text)
    return "\n".join(chunks).strip()


def _sanitize_tool_choice_dict(
    params: dict[str, Any],
    *,
    api_format: str,
) -> tuple[dict[str, Any], bool]:
    """Strip forced tool-calling directives while preserving safe auto/parallel flags."""
    sanitized = dict(params)
    changed = False

    for cfg_key in ("toolConfig", "tool_config"):
        cfg_val = sanitized.get(cfg_key)
        if not isinstance(cfg_val, dict):
            continue
        next_cfg = dict(cfg_val)
        cfg_changed = False
        for fc_key in ("functionCallingConfig", "function_calling_config"):
            fc_val = next_cfg.get(fc_key)
            if not isinstance(fc_val, dict):
                continue
            mode = str(fc_val.get("mode") or "").strip().upper()
            has_allowed = bool(
                fc_val.get("allowedFunctionNames") or fc_val.get("allowed_function_names")
            )
            if mode != "AUTO" or has_allowed:
                next_cfg.pop(fc_key, None)
                cfg_changed = True
        if cfg_changed:
            changed = True
            if next_cfg:
                sanitized[cfg_key] = next_cfg
            else:
                sanitized.pop(cfg_key, None)

    if "tool_choice" in sanitized:
        tc_val = sanitized["tool_choice"]
        if isinstance(tc_val, str):
            if tc_val.strip().lower() != "auto":
                sanitized.pop("tool_choice", None)
                changed = True
        elif isinstance(tc_val, dict):
            tc_type = str(tc_val.get("type") or "").strip().lower()
            if tc_type != "auto":
                if (
                    api_format == API_FORMAT_ANTHROPIC_MESSAGES
                    and "disable_parallel_tool_use" in tc_val
                ):
                    sanitized["tool_choice"] = {
                        "type": "auto",
                        "disable_parallel_tool_use": tc_val["disable_parallel_tool_use"],
                    }
                else:
                    sanitized.pop("tool_choice", None)
                changed = True
        elif tc_val is not None:
            sanitized.pop("tool_choice", None)
            changed = True

    return sanitized, changed


def _sanitize_tool_choice_json(
    raw_json: str | None,
    *,
    fallback_key: str,
    api_format: str,
) -> tuple[str | None, bool]:
    if not isinstance(raw_json, str) or not raw_json.strip():
        return raw_json, False
    try:
        parsed = json.loads(raw_json)
    except ValueError:
        return raw_json, False

    if isinstance(parsed, dict):
        sanitized, changed = _sanitize_tool_choice_dict(parsed, api_format=api_format)
        if not changed:
            return raw_json, False
        if not sanitized:
            return None, True
        return json.dumps(sanitized, ensure_ascii=False), True

    sanitized, changed = _sanitize_tool_choice_dict({fallback_key: parsed}, api_format=api_format)
    if not changed:
        return raw_json, False
    if fallback_key not in sanitized:
        return None, True
    return json.dumps(sanitized[fallback_key], ensure_ascii=False), True


def _relax_forced_tool_choice_for_router(
    resolved_model: ResolvedLlmProviderModel,
) -> tuple[ResolvedLlmProviderModel, bool]:
    """RouterAgentRunner terminates via plain-text replies and cannot use forced tool modes."""
    api_format = getattr(resolved_model, "api_format", "")
    next_tool_choice, tc_changed = _sanitize_tool_choice_json(
        getattr(resolved_model, "tool_choice", None),
        fallback_key="tool_choice",
        api_format=api_format,
    )
    next_custom_params, cp_changed = _sanitize_tool_choice_json(
        getattr(resolved_model, "custom_request_params", None),
        fallback_key="custom_request_params",
        api_format=api_format,
    )
    if not (tc_changed or cp_changed):
        return resolved_model, False
    if not is_dataclass(resolved_model):
        return resolved_model, False
    return (
        replace(
            resolved_model,
            tool_choice=next_tool_choice,
            custom_request_params=next_custom_params,
        ),
        True,
    )


def _parse_tool_args(raw_input: Any) -> dict[str, Any]:
    if isinstance(raw_input, Mapping):
        thawed = thaw_json(raw_input)
        return thawed if isinstance(thawed, dict) else {}
    if isinstance(raw_input, str):
        try:
            parsed = json.loads(raw_input)
            return parsed if isinstance(parsed, dict) else {}
        except ValueError:
            return {}
    return {}


@dataclass(frozen=True, slots=True)
class RouterTurnResult:
    reply_text: str
    forwarded_instance_ids: tuple[str, ...] = ()
    routing_summary: str | None = None


class RouterAgentRunner:
    """LASP Hub 内置全局消息路由 Agent 执行器（独立于 AgentExecutionEngine）。"""

    def __init__(
        self,
        *,
        llm_model_registry_gateway: LlmModelRegistryGateway | None = None,
        llm_request_service: LlmRequestService | None = None,
        schema_cache: ToolSchemaCache | None = None,
        max_tool_rounds: int = 8,
    ) -> None:
        self._llm_model_registry_gateway = llm_model_registry_gateway
        self._tools = _build_router_tool_definitions()
        self._tool_map = {t.tool_name: t for t in self._tools}
        self._schema_cache = schema_cache or LocalToolFactory.create_schema_cache()
        self._current_catalog_snapshot = ""
        self._definition_resolver = _RouterDefinitionResolver(
            tools=self._tools,
            schema_cache=self._schema_cache,
            catalog_snapshot_provider=lambda: self._current_catalog_snapshot,
        )
        self._llm_request_service = llm_request_service
        self._max_tool_rounds = max(1, int(max_tool_rounds))

    def _ensure_llm_request_service(self) -> LlmRequestService:
        if self._llm_request_service is None:
            self._llm_request_service = LlmClientFactory.create(
                definition_resolver=self._definition_resolver,
            )
        elif hasattr(self._llm_request_service, "set_definition_resolver"):
            self._llm_request_service.set_definition_resolver(self._definition_resolver)
        return self._llm_request_service

    async def _send_prompt_with_candidates(
        self,
        *,
        conversation: Conversation,
        candidates: tuple[Any, ...],
        llm_service: LlmRequestService,
    ) -> Any:
        last_error: Exception | None = None
        for idx, candidate in enumerate(candidates):
            effective_model, relaxed = _relax_forced_tool_choice_for_router(candidate.resolved_model)
            if relaxed:
                logger.info(
                    "LASP 路由管家已放宽候选模型的强制工具调用约束以便支持纯文本收尾: candidate=%s/%s provider=%s model=%s api_format=%s",
                    idx + 1,
                    len(candidates),
                    getattr(effective_model, "provider_id", "?"),
                    getattr(effective_model, "model_id", "?"),
                    getattr(effective_model, "api_format", "?"),
                )
            next_raw = candidates[idx + 1].resolved_model if idx + 1 < len(candidates) else None
            next_model = (
                _relax_forced_tool_choice_for_router(next_raw)[0] if next_raw is not None else None
            )
            try:
                return await llm_service.send_prompt(
                    LlmPromptRequest(
                        conversation=conversation,
                        resolved_model=effective_model,
                        render_options={},
                        request_overrides={},
                        communication_context=None,
                        purpose="lasp_router",
                        candidate_index=idx,
                        next_resolved_model=next_model,
                    )
                )
            except Exception as exc:
                last_error = exc
                logger.warning(
                    "LASP 路由 LLM 候选 %s/%s 调用失败: %s",
                    idx + 1,
                    len(candidates),
                    exc,
                    exc_info=True,
                )
        if last_error is not None:
            raise last_error
        raise RuntimeError("LLM 策略组没有可用的模型候选项。")

    async def run_turn(
        self,
        *,
        hub: RouterHubPort,
        policy_group_id: str | None,
        user_content: str,
        attachments: tuple[HubAttachmentRef, ...] = (),
        history_records: list[dict[str, Any]] = (),
        persist_message: Callable[[str, str], Awaitable[None]] | None = None,
    ) -> RouterTurnResult:
        if not policy_group_id or not policy_group_id.strip():
            raise ValueError("尚未在「消息路由中心」输入栏左下角配置路由管家所使用的 LLM 策略组。")
        if self._llm_model_registry_gateway is None:
            raise RuntimeError("LLM 模型注册网关未初始化，无法执行全局消息路由。")

        resolved_policy = await monitored_to_thread(
            self._llm_model_registry_gateway.resolve_execution_policy,
            policy_group_id.strip(),
            caller="lasp_hub.router_agent",
            operation="resolve_execution_policy",
            pool=BlockingPool.DB_CORE,
        )
        candidates = resolved_policy.candidates
        if not candidates:
            raise ValueError(f"LLM 策略组 {policy_group_id} 没有可用模型候选项。")

        clients = await hub.list_clients_snapshot()
        instances = await hub.list_instances_snapshot()
        self._current_catalog_snapshot = _format_catalog_snapshot(clients, instances, attachments)
        active_instance_count = sum(1 for item in instances if not item.deleted)
        logger.info(
            "LASP 路由管家开始处理消息: policy_group_id=%s candidates=%s clients=%s active_instances=%s history=%s attachments=%s",
            policy_group_id.strip(),
            len(candidates),
            len(clients),
            active_instance_count,
            len(history_records),
            len(attachments),
        )

        restored_messages = []
        for raw in history_records:
            try:
                msg = message_from_dict(raw)
                restored_messages.append(msg)
            except Exception:
                continue

        conversation = Conversation(
            id=_ROUTER_CONVERSATION_ID,
            general_system_prompt_template_id=_ROUTER_PROMPT_TEMPLATE_ID,
            tool_ids=(),
            messages=restored_messages,
        )
        prompt_text = user_content
        if attachments:
            att_note = ", ".join(f"{a.kind}:{a.name or a.attachment_id}" for a in attachments)
            prompt_text = f"{user_content}\n\n[附带附件：{att_note}]" if user_content else f"[附带附件：{att_note}]"
        user_message = UserMessage(content=(TextPart(text=prompt_text),))
        conversation.append_message(user_message)
        if persist_message is not None:
            await persist_message(message_to_json_line(user_message), datetime.now(timezone.utc).isoformat())

        llm_service = self._ensure_llm_request_service()
        turn_ctx = _RouterTurnContext(hub=hub, user_attachments=attachments)
        token = _current_turn.set(turn_ctx)
        final_text = ""
        rounds_executed = 0
        try:
            for round_idx in range(self._max_tool_rounds):
                rounds_executed = round_idx + 1
                response = await self._send_prompt_with_candidates(
                    conversation=conversation,
                    candidates=candidates,
                    llm_service=llm_service,
                )
                accept_prompt_response(conversation, response)
                assistant = response.assistant_message
                calls = [p for p in assistant.content if isinstance(p, ToolUsePart)]
                if not calls:
                    final_text = _extract_assistant_text(assistant)
                    if persist_message is not None and final_text:
                        summary_assistant = type(assistant)(
                            content=(TextPart(text=final_text),),
                            source_provider=assistant.source_provider,
                        )
                        await persist_message(
                            message_to_json_line(summary_assistant),
                            datetime.now(timezone.utc).isoformat(),
                        )
                    break

                logger.info(
                    "LASP 路由管家执行工具批次: round=%s/%s tools=%s",
                    rounds_executed,
                    self._max_tool_rounds,
                    [call.name for call in calls],
                )
                results: list[ToolResultPart] = []
                for call in calls:
                    tool_def = self._tool_map.get(call.name)
                    if tool_def is None:
                        logger.warning(
                            "LASP 路由管家请求了未知工具: round=%s tool=%s",
                            rounds_executed,
                            call.name,
                        )
                        results.append(
                            ToolResultPart(
                                tool_use_id=call.tool_use_id,
                                is_error=True,
                                output=normalize_tool_result_output(
                                    json.dumps({"error": f"Unknown router tool: {call.name}"}, ensure_ascii=False)
                                ),
                            )
                        )
                        continue
                    kwargs = _parse_tool_args(call.input)
                    try:
                        out = tool_def.fn(**kwargs)
                        if inspect.isawaitable(out):
                            out = await out
                        logger.info(
                            "LASP 路由管家工具执行成功: round=%s tool=%s target_client=%s target_instance=%s",
                            rounds_executed,
                            call.name,
                            kwargs.get("client_id"),
                            kwargs.get("instance_id")
                            or (
                                out.get("instance", {}).get("instance_id")
                                if isinstance(out, Mapping) and isinstance(out.get("instance"), Mapping)
                                else None
                            ),
                        )
                        results.append(
                            ToolResultPart(
                                tool_use_id=call.tool_use_id,
                                is_error=False,
                                output=normalize_tool_result_output(
                                    json.dumps(out, ensure_ascii=False)
                                ),
                            )
                        )
                    except Exception as exc:
                        logger.warning(
                            "LASP 路由管家工具执行失败: round=%s tool=%s err=%s",
                            rounds_executed,
                            call.name,
                            exc,
                            exc_info=True,
                        )
                        results.append(
                            ToolResultPart(
                                tool_use_id=call.tool_use_id,
                                is_error=True,
                                output=normalize_tool_result_output(
                                    json.dumps({"error": str(exc)}, ensure_ascii=False)
                                ),
                            )
                        )
                conversation.append_message(ToolMessage(results=tuple(results)))
                # 刷新最新目录快照以反映工具调用后的变化
                clients = await hub.list_clients_snapshot()
                instances = await hub.list_instances_snapshot()
                self._current_catalog_snapshot = _format_catalog_snapshot(clients, instances, attachments)
            else:
                logger.warning(
                    "LASP 路由管家达到单轮工具调用上限: max_rounds=%s forwarded=%s",
                    self._max_tool_rounds,
                    turn_ctx.forwarded_instance_ids,
                )
                final_text = final_text or "路由管家达到了单轮工具调用上限，请确认后补充指令。"
                if persist_message is not None:
                    await persist_message(
                        json.dumps({"role": "assistant", "content": [{"kind": "text", "text": final_text}]}, ensure_ascii=False),
                        datetime.now(timezone.utc).isoformat(),
                    )
        finally:
            _current_turn.reset(token)

        if not final_text and turn_ctx.forwarded_instance_ids:
            final_text = f"已转发指令至受管实例: {', '.join(turn_ctx.forwarded_instance_ids)}"
        summary = (
            f"已路由至 {', '.join(turn_ctx.forwarded_instance_ids)}"
            if turn_ctx.forwarded_instance_ids
            else None
        )
        logger.info(
            "LASP 路由管家轮次结束: rounds=%s forwarded=%s reply_len=%s",
            rounds_executed,
            turn_ctx.forwarded_instance_ids,
            len(final_text),
        )
        return RouterTurnResult(
            reply_text=final_text or "已处理完成。",
            forwarded_instance_ids=tuple(turn_ctx.forwarded_instance_ids),
            routing_summary=summary,
        )
