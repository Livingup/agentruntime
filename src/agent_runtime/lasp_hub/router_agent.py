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
    HubMessagePageResult,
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
你的核心职责是：当人类用户直接向主频道发送未在最开头指定 `@<实例>` 的消息时，理解用户意图，统筹创建、转发、更新摘要、查询与结束/重置跨客户端的受管 Agent 会话实例。

## 上下文结构与认知边界（务必牢记，切勿误判！）
每次调用你时，系统会在下方实时注入最新环境快照，分为两部分：
1. **「全量未结束受管会话列表」**：这是当前注册中心**全部**活跃（未删除）会话的完整索引，附带稳定标题（`title`）与当前任务内容摘要（`task_summary`），**故意不展示内部聊天记录以节约上下文**。
2. **「最近活跃会话近期消息预览（非全量！）」**：此处**仅**按近期活跃排序挑选了少数热点会话，分别给出最近数条沟通摘录，且单条超长内容已做头尾截断。
   - ⚠️ **严禁把该预览误以为是整个系统的全部会话消息！**
   - 未出现在“近期消息预览”中的会话，可能同样拥有大量历史对话记录（只是近期活跃靠后）；
   - 已出现在预览中的会话，在预览之外也可能存在更早对话轮次，或某条被截断的报错/代码原文。
   - 凡涉及回顾较早上下文、确认冷门会话内容或阅读被截断的详细输出，**必须先调用 `read_instance_messages` 进行向前分页查询**，严禁凭空臆测或断言“该会话没有历史”。
3. **快照权威性高于过往路由滑窗**：若历史路由对话（`lasp_router_window`）中的旧陈述与上方实时快照冲突（例如某实例已被外部重置或更新摘要），一律以**实时快照与最新分页查询结果**为准。

## 工作规则与工具分工（仅限当前 9 个调度工具；无文件读写/终端/MCP）
1. **精准投递与新建**：
   - 当用户意图明确匹配某个已有未结束会话（结合目录、标题、`task_summary` 与近期对话判断）时，直接调用 `forward_message(instance_id, content, ...)` 转达纯粹工作指令；
   - 若用户要求创建新会话或找不到合适实例、且能明确（或唯一确定）`client_id`、`agent_id`、`workspace_path` 时，调用 `create_instance`，务必同时传入简洁短标题 `nickname`（概括任务主题）和概括当前任务目的的 `task_summary`。
2. **动态维护 `task_summary`（任务内容摘要）**：
   - `nickname` 作为界面稳定短标题（供用户与 `@` 识别），一般保持稳定，不要频繁改写；
   - `task_summary` 描述该会话**当前正在实施的任务目标与阶段焦点**（1~2 句话）。每当你向某会话转发了新任务/切换子目标，或通过近期消息/分页读取发现其实际任务目的已演进，可在 `forward_message` 中附带更新 `task_summary`，或单独调用 `update_instance_summary(instance_id, task_summary=...)` 实时修正。
3. **结束/重置 vs 中断 vs 彻底删除（严禁混淆）**：
   - **`reset_instance`（结束并重置会话）**：当用户说“结束这个会话 / 任务做完了清掉重新开始 / 换全新主题复用这个槽位”时使用。它会清零历史消息（`epoch+1`）、清空标题 `nickname` 与任务摘要 `task_summary` 并将状态复位为空闲 `idle_empty`——**绝不能只清历史不清标题和摘要**。
   - **`interrupt_instance`（仅中断执行）**：仅打断正在执行的轮次，保留历史上下文、标题与摘要，便于立即改派指令。
   - **`delete_instance`（彻底销毁注销）**：仅当用户明确要求删除、下线不再保留该会话槽位时使用。
4. **消歧与真实性铁律**：关键参数缺失或存在多个相似候选无法安全消歧时，先用简洁中文向人类用户确认并列清可选项，不要盲猜创建或误投递；严禁虚构 `client_id`、`agent_id`、`instance_id` 或操作结果。
"""


class RouterHubPort(Protocol):
    async def list_clients_snapshot(self) -> list[RegisteredLaspClient]: ...
    async def list_instances_snapshot(self) -> list[ManagedLaspInstance]: ...
    async def router_get_context_snapshot(
        self,
    ) -> tuple[
        list[RegisteredLaspClient],
        list[ManagedLaspInstance],
        list[tuple[ManagedLaspInstance, list[HubGroupMessage]]],
        dict[str, int],
    ]: ...
    async def router_create_instance(
        self,
        *,
        client_id: str,
        agent_id: str,
        workspace_path: str,
        nickname: str | None = None,
        task_summary: str | None = None,
    ) -> dict[str, Any]: ...
    async def router_forward_message(
        self,
        *,
        instance_id: str,
        content: str,
        attachments: tuple[HubAttachmentRef, ...] = (),
        task_summary: str | None = None,
        nickname: str | None = None,
    ) -> dict[str, Any]: ...
    async def router_update_instance_summary(
        self,
        instance_id: str,
        *,
        task_summary: str | None = None,
        nickname: str | None = None,
    ) -> dict[str, Any]: ...
    async def router_interrupt_instance(self, instance_id: str) -> dict[str, Any]: ...
    async def router_reset_instance(
        self, instance_id: str, *, force_abort: bool = False,
    ) -> dict[str, Any]: ...
    async def router_delete_instance(self, instance_id: str) -> dict[str, Any]: ...
    async def router_read_instance_messages(
        self,
        instance_id: str,
        *,
        limit: int = 20,
        before_order_ns: int | None = None,
        before_entry_id: str | None = None,
    ) -> HubMessagePageResult | list[HubGroupMessage]: ...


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
    task_summary: str | None = None,
) -> dict[str, Any]:
    """在指定在线客户端上按其已暴露的 agent_id 与本机工作目录创建受管会话实例。

    Args:
        client_id: 目标客户端 ID（须在线且具备 can_create 能力）。
        agent_id: 目标客户端暴露的 Agent 定义 ID。
        workspace_path: 目标机器上的项目目录绝对路径。
        nickname: 可选，给该受管会话起的简短稳定标题（用于列表展示与 `@` 识别）。
        task_summary: 可选，对该会话当前承担任务内容与目标的简明摘要（建议创建时一并填写）。
    """
    turn = _require_turn()
    return await turn.hub.router_create_instance(
        client_id=client_id,
        agent_id=agent_id,
        workspace_path=workspace_path,
        nickname=nickname,
        task_summary=task_summary,
    )


async def forward_message(
    instance_id: str,
    content: str,
    include_attachments: bool = True,
    task_summary: str | None = None,
    nickname: str | None = None,
) -> dict[str, Any]:
    """向指定活跃受管会话实例注入纯净人类工作指令，并可顺带同步更新该会话的任务摘要。

    Args:
        instance_id: 目标受管实例 ID。
        content: 发送给目标会话的纯粹工作消息正文（不要加任何协议前缀）。
        include_attachments: 当用户本轮随消息附带图片/PDF 时，是否一并转发这些附件。
        task_summary: 可选；当本次派发开启新任务或任务目标明显变化时，同步写入最新的任务内容摘要。
        nickname: 可选；仅当会话尚无自定义标题或标题已彻底过时时才传入调整。
    """
    turn = _require_turn()
    attachments = turn.user_attachments if include_attachments else ()
    result = await turn.hub.router_forward_message(
        instance_id=instance_id,
        content=content,
        attachments=attachments,
        task_summary=task_summary,
        nickname=nickname,
    )
    if result.get("success") and instance_id not in turn.forwarded_instance_ids:
        turn.forwarded_instance_ids.append(instance_id)
    return result


async def update_instance_summary(
    instance_id: str,
    task_summary: str | None = None,
    nickname: str | None = None,
) -> dict[str, Any]:
    """根据该会话最新对话动态更新任务内容摘要（或调整空缺的会话标题），不向会话发送新指令。

    Args:
        instance_id: 目标受管实例 ID。
        task_summary: 结合最新沟通总结出的当前实施任务目的（1~2 句话）；传 None 表示保持不变。
        nickname: 可选；仅在需要补充或纠正显示标题时传入；传 None 表示保持不变。
    """
    turn = _require_turn()
    if task_summary is None and nickname is None:
        return {"success": False, "error": "task_summary 与 nickname 不能同时为空。"}
    return await turn.hub.router_update_instance_summary(
        instance_id,
        task_summary=task_summary,
        nickname=nickname,
    )


async def interrupt_instance(instance_id: str) -> dict[str, Any]:
    """中断指定受管会话实例当前正在执行的轮次（保留既有上下文、标题与任务摘要）。

    Args:
        instance_id: 目标受管实例 ID。
    """
    turn = _require_turn()
    return await turn.hub.router_interrupt_instance(instance_id)


async def reset_instance(instance_id: str, force_abort: bool = False) -> dict[str, Any]:
    """【结束并重置会话】结束当前任务轮次，清空历史聊天消息（epoch+1）、标题 nickname 与任务摘要 task_summary，使会话回到空闲 idle_empty 状态待下个任务复用。

    Args:
        instance_id: 目标受管实例 ID。
        force_abort: 若实例正在执行或阻塞交互，是否先强制中止再结束重置。
    """
    turn = _require_turn()
    return await turn.hub.router_reset_instance(instance_id, force_abort=force_abort)


async def delete_instance(instance_id: str) -> dict[str, Any]:
    """彻底删除并注销指定受管会话实例（不可复用）；仅需结束当前对话并清空重建请改用 reset_instance。

    Args:
        instance_id: 目标受管实例 ID。
    """
    turn = _require_turn()
    return await turn.hub.router_delete_instance(instance_id)


async def read_instance_messages(
    instance_id: str,
    limit: int = 20,
    before_order_ns: int | None = None,
    before_entry_id: str | None = None,
) -> dict[str, Any]:
    """按游标向前分页查询指定受管会话当前纪元下的人机沟通完整历史记录（默认返回最新一页）。

    Args:
        instance_id: 目标受管实例 ID。
        limit: 本页最多返回的消息条数（1-50）。
        before_order_ns: 翻看更早历史时传入上一页返回的 `next_cursor.before_order_ns`。
        before_entry_id: 翻看更早历史时配合传入上一页返回的 `next_cursor.before_entry_id`。
    """
    turn = _require_turn()
    bounded = max(1, min(int(limit), 50))
    page = await turn.hub.router_read_instance_messages(
        instance_id,
        limit=bounded,
        before_order_ns=before_order_ns,
        before_entry_id=before_entry_id,
    )
    if isinstance(page, HubMessagePageResult):
        messages = page.messages
        has_more = page.has_more
        next_cursor = (
            {
                "before_order_ns": page.next_before_order_ns,
                "before_entry_id": page.next_before_entry_id,
            }
            if page.has_more and page.next_before_order_ns is not None
            else None
        )
    else:
        messages = list(page)
        has_more = False
        next_cursor = None
    return {
        "instance_id": instance_id,
        "messages": [
            {
                "entry_id": msg.entry_id,
                "role": msg.role,
                "kind": msg.kind,
                "source": msg.source,
                "seq": msg.seq,
                "created_at": msg.created_at,
                "content": msg.content,
            }
            for msg in messages
        ],
        "has_more": has_more,
        "next_cursor": next_cursor,
    }


def _build_router_tool_definitions() -> tuple[LocalToolDefinition, ...]:
    defs = (
        ("list_clients", "列出所有已注册 LASP 客户端与暴露的 Agent 目录。", list_clients),
        ("list_instances", "列出所有未结束（未删除）受管会话实例及标题与任务内容摘要。", list_instances),
        ("create_instance", "在在线客户端上创建新的受管会话实例，可同时写入标题与任务内容摘要。", create_instance),
        ("forward_message", "向指定受管会话实例发送人类消息指令，并可同步更新任务内容摘要。", forward_message),
        ("update_instance_summary", "动态更新受管会话的任务内容摘要或补充标题（不发送新指令）。", update_instance_summary),
        ("interrupt_instance", "中断指定受管会话实例当前的执行（保留上下文与摘要）。", interrupt_instance),
        ("reset_instance", "结束当前会话并重置：清空历史消息（epoch+1）、会话标题与任务内容摘要，回到空闲待复用。", reset_instance),
        ("delete_instance", "彻底删除并注销指定受管会话实例（不可复用）。", delete_instance),
        ("read_instance_messages", "按游标向前分页查看指定受管会话当前纪元的完整沟通记录（含 has_more 与 next_cursor）。", read_instance_messages),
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


def _truncate_preview_text(raw: str, max_chars: int) -> str:
    text = (raw or "").strip()
    if max_chars <= 0 or len(text) <= max_chars:
        return text
    head_len = max(40, int(max_chars * 0.6))
    tail_len = max(24, int(max_chars * 0.25))
    if head_len + tail_len >= len(text):
        return text
    return (
        f"{text[:head_len]} ... [已截断，原文共 {len(text)} 字；如需全文请调用 read_instance_messages] ... "
        f"{text[-tail_len:]}"
    )


def _format_catalog_snapshot(
    clients: list[RegisteredLaspClient],
    instances: list[ManagedLaspInstance],
    attachments: tuple[HubAttachmentRef, ...],
    *,
    active_previews: list[tuple[ManagedLaspInstance, list[HubGroupMessage]]] = (),
    budgets: dict[str, int] | None = None,
) -> str:
    cfg = budgets or {}
    top_k = max(1, int(cfg.get("top_instances", 5)))
    per_k = max(1, int(cfg.get("per_instance_limit", 6)))
    msg_max_chars = max(80, int(cfg.get("message_max_chars", 400)))
    total_chars_budget = max(800, int(cfg.get("total_chars", 10_000)))

    lines = ["## 1. 客户端目录"]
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
    lines.append("")
    lines.append("## 2. 全量未结束受管会话列表（完整索引，此处不展示历史消息正文）")
    if not active:
        lines.append("- 当前暂无未结束受管会话实例。")
    else:
        for inst in active:
            title_kind = "自定义标题" if inst.nickname else "默认标题"
            label = inst.nickname or inst.agent_name
            summary = inst.task_summary or "（尚未设置任务内容摘要）"
            lines.append(
                f"- 实例 `{inst.instance_id}` | {title_kind}=`{label}` | 任务内容摘要=`{summary}` | "
                f"client=`{inst.client_id}` | agent=`{inst.agent_id}` | dir=`{inst.workspace_path}` | "
                f"epoch={inst.active_epoch} | state={inst.state} | updated_at={inst.updated_at or '-'}"
            )

    lines.append("")
    lines.append(
        f"## 3. 最近活跃会话近期消息预览（非全量！仅展示最近活跃最多 {top_k} 个会话、每个最多最近 {per_k} 条且已截断；"
        "未出现在此的会话同样可能存在历史消息，查看更早轮次或全文必须调用 `read_instance_messages`）"
    )
    if not active_previews:
        lines.append("- 当前暂无包含有效对话的活跃会话消息预览。")
    else:
        used_chars = 0
        omitted_count = 0
        for idx, (inst, msgs) in enumerate(active_previews):
            if not msgs:
                continue
            label = inst.nickname or inst.agent_name
            header = f"### 活跃会话 {idx + 1}: `{inst.instance_id}` (`{label}`) [state={inst.state}, dir=`{inst.workspace_path}`]"
            if used_chars + len(header) > total_chars_budget and idx > 0:
                omitted_count += 1
                continue
            lines.append(header)
            used_chars += len(header)
            formatted_msgs: list[str] = []
            for msg in msgs:
                role_label = (
                    "提问卡(已答复)" if msg.role == "interaction" and msg.interaction_resolved
                    else "提问卡(待答复)" if msg.role == "interaction"
                    else "Agent" if msg.role == "assistant"
                    else "用户" if msg.role == "user"
                    else msg.role
                )
                body = _truncate_preview_text(msg.content, msg_max_chars)
                formatted_msgs.append(f"  - [{role_label} | {msg.created_at}] {body}")
            block_chars = sum(len(line) + 1 for line in formatted_msgs)
            if used_chars + block_chars > total_chars_budget and len(formatted_msgs) > 1:
                formatted_msgs = [formatted_msgs[-1]]
                lines.append("  - *(总预览预算已满，仅保留最近 1 条，完整历史请调用 `read_instance_messages`)*")
            lines.extend(formatted_msgs)
            used_chars += sum(len(line) + 1 for line in formatted_msgs)
        if omitted_count > 0:
            lines.append(f"- *（另有 {omitted_count} 个近期活跃会话因超出总预览字数上限略过消息预览，请按需调用 `read_instance_messages` 查询）*")

    if attachments:
        att_names = ", ".join(f"{a.kind}:{a.name or a.attachment_id or 'file'}" for a in attachments)
        lines.append("")
        lines.append("## 4. 当前用户本轮附带附件")
        lines.append(f"- 附带附件（{len(attachments)} 个）：[{att_names}]，可通过 forward_message(..., include_attachments=True) 转发。")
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

    async def _load_context_snapshot(
        self,
        hub: RouterHubPort,
    ) -> tuple[
        list[RegisteredLaspClient],
        list[ManagedLaspInstance],
        list[tuple[ManagedLaspInstance, list[HubGroupMessage]]],
        dict[str, int],
    ]:
        getter = getattr(hub, "router_get_context_snapshot", None)
        if callable(getter):
            return await getter()
        clients = await hub.list_clients_snapshot()
        instances = await hub.list_instances_snapshot()
        return clients, instances, [], {}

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

        clients, instances, active_previews, preview_budgets = await self._load_context_snapshot(hub)
        self._current_catalog_snapshot = _format_catalog_snapshot(
            clients,
            instances,
            attachments,
            active_previews=active_previews,
            budgets=preview_budgets,
        )
        active_instance_count = sum(1 for item in instances if not item.deleted)
        logger.info(
            "LASP 路由管家开始处理消息: policy_group_id=%s candidates=%s clients=%s active_instances=%s active_previews=%s history=%s attachments=%s",
            policy_group_id.strip(),
            len(candidates),
            len(clients),
            active_instance_count,
            len(active_previews),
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
                # 刷新最新目录快照与活跃对话预览以反映工具调用后的变化
                clients, instances, active_previews, preview_budgets = await self._load_context_snapshot(hub)
                self._current_catalog_snapshot = _format_catalog_snapshot(
                    clients,
                    instances,
                    attachments,
                    active_previews=active_previews,
                    budgets=preview_budgets,
                )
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
