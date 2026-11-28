# -*- coding: utf-8 -*-
"""全局消息路由管家（RouterAgentRunner）：LASP Hub 进程内轻量 LLM + 9 工具调度器。"""
from __future__ import annotations

import hashlib
import inspect
import json
import logging
import re
from collections.abc import Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass, field, is_dataclass, replace
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Literal, Protocol

from agent_runtime.llm_api_protocol import API_FORMAT_ANTHROPIC_MESSAGES

from agent_runtime.conversation_message.message.json_value import thaw_json
from agent_runtime.conversation_message.message.message_codec import (
    message_from_dict,
    message_to_dict,
    message_to_json_line,
)
from agent_runtime.conversation_message.message.models import (
    AssistantMessage,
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
    HubDispatchBindType,
    HubGroupMessage,
    HubMessagePageResult,
    HubPendingDispatch,
    ManagedLaspInstance,
    RegisteredLaspClient,
    format_expired_interaction_summary,
    is_interaction_expired,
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

_SYSTEM_PROMPT = """你是 Spread AI 的纯系统级「全局消息路由调度器」（Message Router）。
**核心身份铁律（绝对不能违背）**：
- 你**不是**业务执行 Agent，也**不是**聊天对话助手，更**不负责**真实投递消息！
- 人类用户在本频道发送的消息（未带 `@` 前缀），全部交由你进行**目标绑定判定（或会话生命周期操作）**；你只需调用 `bind_message_target` 完成消息与目标会话的绑定关系，**下游底层程序会自动接管发送与失败重试**，你无需也无法自行发送网络消息。
- **零对话原则**：严禁亲自回答用户的业务问题、严禁在工具参数或回复中替目标 Agent 写第三人称解释/提示词模板、严禁向用户闲聊或反问与本次绑定无关的运维建议。
- 你的唯一职责只有四件事：① 调用 `bind_message_target` 将消息绑定到一个或多个在线受管会话；② 维护会话任务摘要（`task_summary`）与首次简短标题（`nickname`）；③ 仅在完全合法场景下新建会话；④ 执行用户明确要求的生命周期指令（`reset_instance` / `interrupt_instance` / `delete_instance`）。

## 上下文结构与认知边界（务必牢记，切勿误判！）
每次调用你时，系统会在下方实时注入最新环境快照，主要包含：
1. **「客户端目录」与「全量未结束受管会话列表」**：当前注册中心全部客户端与**全部**未删除会话的完整索引，含标题（`title`）、状态（`state`）与任务摘要（`task_summary`），**故意不含消息正文**。
2. **「最近活跃会话近期消息预览（非全量！）」**：此处**仅**按近期活跃排序挑选了少数热点会话的最近数条消息且已做头尾截断。
   - ⚠️ **严禁把该预览误以为是整个系统的全部会话消息！** 未在预览中的会话也可能有大量历史；已出现的会话也可能有更早轮次或被截断原文。
   - 凡需回顾更早上下文、确认冷门会话或被截断原文，**必须先调用 `read_instance_messages` 向前分页查询**。
3. **「近期路由记录（已完结历史）」**与**「当前已绑定但尚未送达/待重发列表（如有）」**：仅供理解“刚才那个会话”这类指代，**严禁把过往用户消息重新打包合并进本次绑定，也严禁将其当作正在进行的多轮聊天来续聊**。
4. **快照权威性高于历史路由记录**：若历史记录与实时快照冲突，一律以**实时快照与最新分页查询**为准。

## 工作规则与禁止红线（仅限当前 9 个调度工具；无文件读写/终端/MCP）
1. **`bind_message_target` 绑定模式与保真铁律**：
   - `type = "verbatim"`（**原文绑定，默认首选**）：将用户本轮原始输入原封不动绑定给目标会话；此时**必须省略 `content` 参数**（无需重复输出，节省 Token、杜绝改写）。
   - `type = "adjusted"`（**调整后内容绑定**）：仅在用户消息夹带显式寻址外壳需要剥离（如「让后端助手检查……：请跑单测」→「请跑单测」）、需要将混合多意图的单条消息拆分成不同指令绑定给多个目标会话、或需略作指令清晰化整理时使用；此时**必须显式提供完整的 `content`**。
   - **绝对禁止**：无论 `verbatim` 还是 `adjusted`，严禁添加「【用户消息…】」「请据此处理：」「这是一条真实人类用户消息」等元提示词包装，严禁把过往历史轮次内容缝合进 `content`！
   - 若用户一句话明确包含需交由不同会话分别处理的多个独立任务，可在同一轮依次调用多次 `bind_message_target` 绑定到各自目标，底层程序会按队列依次发送。
2. **严禁绑定或替补断连（`disconnected`）会话（防路由错位）**：
   - 匹配已有会话时，若其处于 `disconnected`（离线/断连）状态：**严禁调用 `bind_message_target`，也绝对禁止自作主张调用 `create_instance` 新建空白会话替原会话接盘！**
   - 若无法找到可绑定的在线目标，不要新建替补，直接用 1 句话客观说明原因并结束本轮（系统会自动记为路由失败，供用户查看或等待会话上线后重试）。
   - 仅在以下两种情况才允许 `create_instance`：① 用户本轮**明确指令**新建/新开会话；② 目标客户端与工作目录下**不存在任何已有会话（含 `disconnected`）**且用户给出了明确的工作目录与客户端/Agent 上下文。
3. **动态维护 `task_summary`（仅 Hub 内部使用）与 `nickname`**：
   - `nickname` 作为 `@` 与树节点展示的稳定短标题，新建或空缺时设置，保持简短稳定；
   - `task_summary` 用 1~2 句概括该会话当前正在推进的任务目的，可在 `create_instance` / `bind_message_target` 时顺带写入，或调用 `update_instance_summary` 修正。
4. **结束/重置 vs 中断 vs 彻底删除（仅在用户明确要求时执行）**：
   - `reset_instance`（结束并重置）：清空历史消息（`epoch+1`）、标题 `nickname` 与任务摘要 `task_summary`，复位为 `idle_empty`；
   - `interrupt_instance`：仅中断当前轮次，保留上下文与标题摘要；
   - `delete_instance`：彻底注销不可复用。
5. **极简结束规则**：
   - 完成 `bind_message_target` 或生命周期工具调用后，只需用极简 1 句话结束（如 `已完成绑定。`），**绝不输出长篇汇报或闲聊内容**。
"""


class RouterRoutingError(RuntimeError):
    """路由绑定阶段失败异常（用于触发 routing_failed 态与纯内存错误提示）。"""

    def __init__(self, error_code: str, message: str) -> None:
        super().__init__(message)
        self.error_code = error_code
        self.message = message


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


_FORBIDDEN_REWRITE_MARKERS: tuple[str, ...] = (
    "【用户消息",
    "请据此处理",
    "真实的人类用户消息",
    "真实人类用户消息",
    "用户随后补充",
    "用户要求在这个会话",
    "请直接执行",
)

_EXPLICIT_NEW_SESSION_RE = re.compile(
    r"(新建|新开|新起|另开|另起|重开一个|创建新?会话|开一个新|new\s+session|new\s+conversation|create\s+a?\s*new)",
    re.IGNORECASE,
)


def _norm_ws(text: str) -> str:
    return re.sub(r"\s+", " ", (text or "").strip())


def _normalize_workspace_key(path: str) -> str:
    return (path or "").strip().rstrip("\\/").lower()


def _user_explicitly_requests_new_session(raw_user_content: str) -> bool:
    return bool(_EXPLICIT_NEW_SESSION_RE.search(raw_user_content or ""))


def _resolve_and_validate_bind_content(
    bind_type: str,
    content: str | None,
    raw_user_content: str,
    *,
    has_attachments: bool,
) -> tuple[HubDispatchBindType, str]:
    """校验 `bind_message_target` 的绑定模式（verbatim 原文 / adjusted 调整后）并拦截图谋注入模板。"""
    normalized_type = str(bind_type or "verbatim").strip().lower()
    if normalized_type not in ("verbatim", "adjusted"):
        raise ValueError(
            f"INVALID_BIND_TYPE: 不支持的绑定类型 `{bind_type}`，type 必须为 `'verbatim'` 或 `'adjusted'`。"
        )
    raw = (raw_user_content or "").strip()

    if content is not None and str(content).strip():
        candidate = str(content).strip()
        if candidate != raw:
            for marker in _FORBIDDEN_REWRITE_MARKERS:
                if marker in candidate and marker not in raw:
                    raise ValueError(
                        "REJECTED_REWRITE: 严禁给用户消息添加「【用户消息…】」「请据此处理」等提示词包装或第三人称改写！"
                        "原文发送请设 type='verbatim' 并省略 content；确需拆句或去寻址壳请设 type='adjusted' 并仅保留纯粹指令。"
                    )

    if normalized_type == "verbatim":
        if content is not None and str(content).strip() and str(content).strip() != raw:
            raise ValueError(
                "REJECTED_VERBATIM_MISMATCH: type='verbatim'（原文绑定）时严禁传入改写后的 content，请直接省略 content 参数；"
                "若确实需要剥离寻址前缀、拆分多目标指令或调整表述，请显式传入 type='adjusted' 与完整 content。"
            )
        if not raw and not has_attachments:
            raise ValueError("绑定消息正文与附件不能同时为空。")
        return "verbatim", raw

    candidate = str(content or "").strip()
    if not candidate:
        if has_attachments and not raw:
            return "adjusted", ""
        raise ValueError(
            "ADJUSTED_CONTENT_REQUIRED: type='adjusted'（调整后内容绑定）时必须显式提供完整非空的 `content`。"
        )
    return "adjusted", candidate


@dataclass(frozen=True, slots=True)
class BoundMessageTarget:
    instance_id: str
    bind_type: HubDispatchBindType
    resolved_content: str
    include_attachments: bool = True
    task_summary: str | None = None
    nickname: str | None = None


@dataclass(slots=True)
class _RouterTurnContext:
    hub: RouterHubPort
    raw_user_content: str = ""
    user_attachments: tuple[HubAttachmentRef, ...] = ()
    instance_labels: dict[str, str] = field(default_factory=dict)
    instance_workspaces: dict[str, tuple[str, str, str]] = field(default_factory=dict)
    bound_targets: list[BoundMessageTarget] = field(default_factory=list)
    lifecycle_actions: list[str] = field(default_factory=list)
    created_instance_ids: list[str] = field(default_factory=list)
    failed_bind_instance_ids: list[str] = field(default_factory=list)


_current_turn: ContextVar[_RouterTurnContext | None] = ContextVar("lasp_router_turn", default=None)


def _format_instance_display(inst: ManagedLaspInstance) -> str:
    label = (inst.nickname or "").strip() or (inst.agent_name or "").strip() or inst.instance_id
    ws_name = inst.workspace_path.rstrip("\\/").split("\\")[-1].split("/")[-1] or inst.workspace_path
    return f"{label} ({ws_name}, {inst.instance_id})"


def _sync_turn_instances(
    turn: _RouterTurnContext,
    instances: list[ManagedLaspInstance],
) -> None:
    for inst in instances:
        if inst.deleted:
            continue
        turn.instance_labels[inst.instance_id] = _format_instance_display(inst)
        turn.instance_workspaces[inst.instance_id] = (
            inst.client_id,
            _normalize_workspace_key(inst.workspace_path),
            inst.state,
        )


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

    注意：严禁在已有匹配会话处于 disconnected 或 forward_message 失败后擅自用本工具新建会话替代；
    仅当用户明确指令新建会话，或该目录/客户端完全无已有会话时才调用。

    Args:
        client_id: 目标客户端 ID（须在线且具备 can_create 能力）。
        agent_id: 目标客户端暴露的 Agent 定义 ID。
        workspace_path: 目标机器上的项目目录绝对路径。
        nickname: 可选，给该受管会话起的简短稳定标题（用于列表展示与 `@` 识别）。
        task_summary: 可选，对该会话当前承担任务内容与目标的简明摘要（建议创建时一并填写）。
    """
    turn = _require_turn()
    explicit_new = _user_explicitly_requests_new_session(turn.raw_user_content)
    if turn.failed_bind_instance_ids and not explicit_new:
        raise ValueError(
            "REJECTED_AUTO_CREATE: 本轮匹配的既有受管会话已断连或不可绑定，"
            "严禁擅自新建会话替代！请停止新建并只用 1~2 句话说明原会话不可达。"
        )
    norm_ws = _normalize_workspace_key(workspace_path)
    if not explicit_new and any(
        c_id == client_id and ws_key == norm_ws and st == "disconnected"
        for c_id, ws_key, st in turn.instance_workspaces.values()
    ):
        raise ValueError(
            "REJECTED_AUTO_CREATE: 该客户端工作目录下存在断连（disconnected）的已有受管会话，"
            "用户未明确要求新建会话时严禁擅自新开会话替补！请向用户简短说明原会话已离线并等待确认。"
        )

    result = await turn.hub.router_create_instance(
        client_id=client_id,
        agent_id=agent_id,
        workspace_path=workspace_path,
        nickname=nickname,
        task_summary=task_summary,
    )
    inst_dict = result.get("instance") if isinstance(result, Mapping) else None
    if isinstance(inst_dict, Mapping):
        new_id = str(inst_dict.get("instance_id") or "").strip()
        if new_id:
            if new_id not in turn.created_instance_ids:
                turn.created_instance_ids.append(new_id)
            label = (
                str(inst_dict.get("nickname") or "").strip()
                or str(inst_dict.get("agent_name") or "").strip()
                or new_id
            )
            ws_raw = str(inst_dict.get("workspace_path") or workspace_path)
            ws_name = ws_raw.rstrip("\\/").split("\\")[-1].split("/")[-1] or ws_raw
            turn.instance_labels[new_id] = f"{label} ({ws_name}, {new_id})"
            turn.instance_workspaces[new_id] = (
                client_id,
                _normalize_workspace_key(ws_raw),
                str(inst_dict.get("state") or "idle_empty"),
            )
    return result


async def bind_message_target(
    instance_id: str,
    type: Literal["verbatim", "adjusted"] = "verbatim",
    content: str | None = None,
    include_attachments: bool = True,
    task_summary: str | None = None,
    nickname: str | None = None,
) -> dict[str, Any]:
    """将当前用户消息绑定到指定在线受管会话（仅判定归属与正文，不执行实际发送 RPC）。

    Args:
        instance_id: 目标受管实例 ID（须未删除且非 disconnected 状态）。
        type: 绑定方式。`'verbatim'` 表示原文绑定（默认首选，请省略 content）；`'adjusted'` 表示调整后内容绑定（剥离寻址词或拆句时必填完整 content）。
        content: 仅当 `type='adjusted'` 时必填调整后的完整消息正文；`type='verbatim'` 时必须省略不填。
        include_attachments: 本轮若附带图片/PDF，是否在程序发送时一并携带这些附件。
        task_summary: 可选；当本次派发开启新任务或任务目标变化时顺带写入，程序将在送达后更新。
        nickname: 可选；仅当会话尚无自定义标题或确需重命名时传入调整，程序将在送达后更新。
    """
    turn = _require_turn()
    latest_instances = await turn.hub.list_instances_snapshot()
    _sync_turn_instances(turn, latest_instances)
    target = next(
        (inst for inst in latest_instances if not inst.deleted and inst.instance_id == instance_id),
        None,
    )
    if target is None:
        if instance_id not in turn.failed_bind_instance_ids:
            turn.failed_bind_instance_ids.append(instance_id)
        raise ValueError(f"INSTANCE_NOT_FOUND: 受管实例不存在或已删除: {instance_id}")
    if target.state == "disconnected":
        if instance_id not in turn.failed_bind_instance_ids:
            turn.failed_bind_instance_ids.append(instance_id)
        raise ValueError(
            f"HOST_DISCONNECTED: 目标受管会话 `{instance_id}` 当前处于断连（disconnected）状态，不可绑定发送；"
            "严禁擅自新建会话替代，请直接停止并说明原会话离线。"
        )
    if any(b.instance_id == instance_id for b in turn.bound_targets):
        raise ValueError(f"DUPLICATE_TARGET_BIND: 本轮已绑定过目标 `{instance_id}`，请勿重复绑定。")

    attachments = turn.user_attachments if include_attachments else ()
    resolved_type, resolved_body = _resolve_and_validate_bind_content(
        type,
        content,
        turn.raw_user_content,
        has_attachments=bool(attachments),
    )
    turn.bound_targets.append(
        BoundMessageTarget(
            instance_id=instance_id,
            bind_type=resolved_type,
            resolved_content=resolved_body,
            include_attachments=bool(include_attachments),
            task_summary=task_summary.strip() if isinstance(task_summary, str) and task_summary.strip() else None,
            nickname=nickname.strip() if isinstance(nickname, str) and nickname.strip() else None,
        )
    )
    return {
        "success": True,
        "bound": True,
        "instance_id": instance_id,
        "type": resolved_type,
    }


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
    res = await turn.hub.router_update_instance_summary(
        instance_id,
        task_summary=task_summary,
        nickname=nickname,
    )
    if res.get("success"):
        turn.lifecycle_actions.append(f"update_summary:{instance_id}")
    return res


async def interrupt_instance(instance_id: str) -> dict[str, Any]:
    """中断指定受管会话实例当前正在执行的轮次（保留既有上下文、标题与任务摘要）。

    Args:
        instance_id: 目标受管实例 ID。
    """
    turn = _require_turn()
    res = await turn.hub.router_interrupt_instance(instance_id)
    if res.get("success"):
        turn.lifecycle_actions.append(f"interrupt:{instance_id}")
    return res


async def reset_instance(instance_id: str, force_abort: bool = False) -> dict[str, Any]:
    """【结束并重置会话】结束当前任务轮次，清空历史聊天消息（epoch+1）、标题 nickname 与任务摘要 task_summary，使会话回到空闲 idle_empty 状态待下个任务复用。

    Args:
        instance_id: 目标受管实例 ID。
        force_abort: 若实例正在执行或阻塞交互，是否先强制中止再结束重置。
    """
    turn = _require_turn()
    res = await turn.hub.router_reset_instance(instance_id, force_abort=force_abort)
    if res.get("success"):
        turn.lifecycle_actions.append(f"reset:{instance_id}")
    return res


async def delete_instance(instance_id: str) -> dict[str, Any]:
    """彻底删除并注销指定受管会话实例（不可复用）；仅需结束当前对话并清空重建请改用 reset_instance。

    Args:
        instance_id: 目标受管实例 ID。
    """
    turn = _require_turn()
    res = await turn.hub.router_delete_instance(instance_id)
    if res.get("success"):
        turn.lifecycle_actions.append(f"delete:{instance_id}")
    return res


def _describe_interaction_for_router(msg: HubGroupMessage) -> tuple[str, str | None, bool, str | None]:
    """统一生成路由管家可见的交互状态标签与作答/作废摘要。"""
    if msg.role != "interaction":
        return (
            "Agent" if msg.role == "assistant" else "用户" if msg.role == "user" else msg.role,
            None,
            False,
            None,
        )
    expired = is_interaction_expired(msg)
    is_settled = bool(msg.interaction_resolved or expired)
    eff_res = msg.interaction_resolution or ("expired" if expired else ("submitted" if msg.interaction_resolved else None))
    if not is_settled:
        hint = f"等待截止: {msg.interaction_expires_at}" if msg.interaction_expires_at else None
        return "提问卡(待答复)", hint, False, None
    label_map = {
        "submitted": "提问卡(已答复)",
        "skipped": "提问卡(已跳过)",
        "external": "提问卡(已在原端处理)",
        "expired": "提问卡(已超时作废)",
    }
    label = label_map.get(eff_res or "", "提问卡(已答复)")
    summary = (msg.interaction_resolved_summary or "").strip() or (
        format_expired_interaction_summary(msg.interaction_expires_at)
        if eff_res == "expired"
        else "已跳过此询问"
        if eff_res == "skipped"
        else None
    )
    return label, summary, True, eff_res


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
    serialized_messages: list[dict[str, Any]] = []
    for msg in messages:
        item: dict[str, Any] = {
            "entry_id": msg.entry_id,
            "role": msg.role,
            "kind": msg.kind,
            "source": msg.source,
            "seq": msg.seq,
            "created_at": msg.created_at,
            "content": msg.content,
        }
        if msg.role == "interaction":
            _, summary, settled, eff_res = _describe_interaction_for_router(msg)
            item["interaction_resolved"] = settled
            if eff_res is not None:
                item["interaction_resolution"] = eff_res
            if summary is not None:
                item["interaction_resolved_summary"] = summary
            if msg.interaction_expires_at is not None:
                item["interaction_expires_at"] = msg.interaction_expires_at
        serialized_messages.append(item)
    return {
        "instance_id": instance_id,
        "messages": serialized_messages,
        "has_more": has_more,
        "next_cursor": next_cursor,
    }


def _build_router_tool_definitions() -> tuple[LocalToolDefinition, ...]:
    defs = (
        ("list_clients", "列出所有已注册 LASP 客户端与暴露的 Agent 目录。", list_clients),
        ("list_instances", "列出所有未结束（未删除）受管会话实例及标题与任务内容摘要。", list_instances),
        ("create_instance", "在在线客户端上创建新的受管会话实例，可同时写入标题与任务内容摘要。", create_instance),
        ("bind_message_target", "将本轮用户消息绑定到指定在线受管会话（支持 verbatim 原文绑定 / adjusted 调整后内容绑定，不做实际发送）。", bind_message_target),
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
    """按候选模型协议动态生成 9 个内置工具 Schema，绝不污染 LocalToolRegistry。"""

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


def _extract_history_text(raw: Mapping[str, Any]) -> tuple[str, str]:
    role = str(raw.get("type") or raw.get("role") or "").strip().lower()
    text = ""
    try:
        msg = message_from_dict(raw)
        chunks = [p.text for p in getattr(msg, "content", ()) if isinstance(p, TextPart) and p.text]
        text = "\n".join(chunks).strip()
    except Exception:
        raw_content = raw.get("content")
        if isinstance(raw_content, str):
            text = raw_content.strip()
        elif isinstance(raw_content, list):
            parts = [str(p.get("text") or "") for p in raw_content if isinstance(p, Mapping)]
            text = "\n".join(x for x in parts if x).strip()
    return role, text


def _format_recent_routing_log(history_records: Sequence[Mapping[str, Any]]) -> list[str]:
    if not history_records:
        return ["- 暂无历史调度记录。"]
    recent = list(history_records)[-8:]
    lines: list[str] = []
    for raw in recent:
        if not isinstance(raw, Mapping):
            continue
        role, text = _extract_history_text(raw)
        if not text:
            continue
        label = "已调度用户指令" if role == "user" else "已完结路由结果"
        lines.append(f"- [{label}] {_truncate_preview_text(text, 180)}")
    return lines or ["- 暂无历史调度记录。"]


def _format_catalog_snapshot(
    clients: list[RegisteredLaspClient],
    instances: list[ManagedLaspInstance],
    attachments: tuple[HubAttachmentRef, ...],
    *,
    active_previews: list[tuple[ManagedLaspInstance, list[HubGroupMessage]]] = (),
    budgets: dict[str, int] | None = None,
    routing_history: Sequence[Mapping[str, Any]] = (),
    pending_dispatches: Sequence[HubPendingDispatch] = (),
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
            state_note = (
                f"{inst.state} ⚠️已断连不可投递(禁止擅自create_instance替代)"
                if inst.state == "disconnected"
                else inst.state
            )
            lines.append(
                f"- 实例 `{inst.instance_id}` | {title_kind}=`{label}` | 任务内容摘要=`{summary}` | "
                f"client=`{inst.client_id}` | agent=`{inst.agent_id}` | dir=`{inst.workspace_path}` | "
                f"epoch={inst.active_epoch} | state={state_note} | updated_at={inst.updated_at or '-'}"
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
                role_label, outcome_note, _, _ = _describe_interaction_for_router(msg)
                body = _truncate_preview_text(msg.content, msg_max_chars)
                if outcome_note:
                    body = f"{body} -> [{_truncate_preview_text(outcome_note, 140)}]"
                formatted_msgs.append(f"  - [{role_label} | {msg.created_at}] {body}")
            block_chars = sum(len(line) + 1 for line in formatted_msgs)
            if used_chars + block_chars > total_chars_budget and len(formatted_msgs) > 1:
                formatted_msgs = [formatted_msgs[-1]]
                lines.append("  - *(总预览预算已满，仅保留最近 1 条，完整历史请调用 `read_instance_messages`)*")
            lines.extend(formatted_msgs)
            used_chars += sum(len(line) + 1 for line in formatted_msgs)
        if omitted_count > 0:
            lines.append(f"- *（另有 {omitted_count} 个近期活跃会话因超出总预览字数上限略过消息预览，请按需调用 `read_instance_messages` 查询）*")

    if routing_history:
        lines.append("")
        lines.append("## 4. 近期路由记录（已完结！仅供指代消歧参考，严禁把过往指令并入本次绑定或继续聊天）")
        lines.extend(_format_recent_routing_log(routing_history))

    outbound_items = [
        d for d in pending_dispatches if d.state in ("sending", "queued_send", "send_failed")
    ]
    if outbound_items:
        lines.append("")
        lines.append("## 4b. 当前已绑定但尚未送达/待重发的出站队列（只读背景状态，切勿重复绑定前序任务）")
        for item in outbound_items[-6:]:
            tgt = item.target_nickname or item.target_agent_name or item.target_instance_id or "未知会话"
            state_note = (
                "发送失败等待人工重试"
                if item.state == "send_failed"
                else "正在网络发送"
                if item.state == "sending"
                else "等待前序发送完成后发出"
            )
            preview = _truncate_preview_text(item.resolved_content or item.raw_content, 100)
            lines.append(f"- [{state_note} -> `{tgt}` ({item.target_instance_id})] {preview}")

    if attachments:
        att_names = ", ".join(f"{a.kind}:{a.name or a.attachment_id or 'file'}" for a in attachments)
        lines.append("")
        lines.append("## 5. 当前用户本轮附带附件")
        lines.append(f"- 附带附件（{len(attachments)} 个）：[{att_names}]，可通过 bind_message_target(..., include_attachments=True) 附带给目标会话。")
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
    bound_targets: tuple[BoundMessageTarget, ...] = ()
    lifecycle_actions: tuple[str, ...] = ()
    created_instance_ids: tuple[str, ...] = ()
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
        pending_dispatches: Sequence[HubPendingDispatch] = (),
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
            routing_history=history_records,
            pending_dispatches=pending_dispatches,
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

        # 仅保留当前单轮待路由消息；历史路由记录已作为只读完结参考放入 instructions，避免多轮聊天/缝合
        conversation = Conversation(
            id=_ROUTER_CONVERSATION_ID,
            general_system_prompt_template_id=_ROUTER_PROMPT_TEMPLATE_ID,
            tool_ids=(),
            messages=[],
        )
        prompt_text = user_content
        if attachments:
            att_note = ", ".join(f"{a.kind}:{a.name or a.attachment_id}" for a in attachments)
            prompt_text = f"{user_content}\n\n[附带附件：{att_note}]" if user_content else f"[附带附件：{att_note}]"
        user_message = UserMessage(content=(TextPart(text=prompt_text),))
        conversation.append_message(user_message)

        llm_service = self._ensure_llm_request_service()
        turn_ctx = _RouterTurnContext(
            hub=hub,
            raw_user_content=user_content.strip(),
            user_attachments=attachments,
        )
        _sync_turn_instances(turn_ctx, instances)
        token = _current_turn.set(turn_ctx)
        final_text = ""
        rounds_executed = 0
        last_assistant_provider = None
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
                last_assistant_provider = assistant.source_provider
                calls = [p for p in assistant.content if isinstance(p, ToolUsePart)]
                if not calls:
                    final_text = _extract_assistant_text(assistant)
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
                _sync_turn_instances(turn_ctx, instances)
                self._current_catalog_snapshot = _format_catalog_snapshot(
                    clients,
                    instances,
                    attachments,
                    active_previews=active_previews,
                    budgets=preview_budgets,
                    routing_history=history_records,
                    pending_dispatches=pending_dispatches,
                )
            else:
                logger.warning(
                    "LASP 路由管家达到单轮工具调用上限: max_rounds=%s bound=%s",
                    self._max_tool_rounds,
                    [b.instance_id for b in turn_ctx.bound_targets],
                )
                final_text = final_text or "路由管家达到了单轮工具调用上限，未能完成目标绑定。"
        finally:
            _current_turn.reset(token)

        bound_ids = [b.instance_id for b in turn_ctx.bound_targets]
        if not bound_ids and not turn_ctx.lifecycle_actions and not turn_ctx.created_instance_ids:
            err_code = "HOST_DISCONNECTED" if turn_ctx.failed_bind_instance_ids else "TARGET_NOT_BOUND"
            err_msg = final_text or "路由管家未能将该消息绑定到任何受管会话，请确认目标会话状态后重试或改用 @ 指定会话。"
            logger.warning(
                "LASP 路由管家未完成任何目标绑定或生命周期操作: error_code=%s failed_targets=%s reason=%s",
                err_code,
                turn_ctx.failed_bind_instance_ids,
                err_msg,
            )
            raise RouterRoutingError(err_code, err_msg)

        if bound_ids:
            labels = [turn_ctx.instance_labels.get(iid, iid) for iid in bound_ids]
            if all(iid in turn_ctx.created_instance_ids for iid in bound_ids):
                resolved_reply = f"已新建会话并绑定目标：{'、'.join(labels)}"
            else:
                resolved_reply = f"已绑定目标会话：{'、'.join(labels)}"
        else:
            resolved_reply = final_text or "已执行受管会话管理操作。"

        if persist_message is not None:
            now_iso = datetime.now(timezone.utc).isoformat()
            await persist_message(message_to_json_line(user_message), now_iso)
            compact_assistant = AssistantMessage(
                content=(TextPart(text=resolved_reply),),
                source_provider=last_assistant_provider,
            )
            await persist_message(message_to_json_line(compact_assistant), now_iso)

        summary = (
            f"已绑定至 {', '.join(bound_ids)}"
            if bound_ids
            else (", ".join(turn_ctx.lifecycle_actions) if turn_ctx.lifecycle_actions else None)
        )
        logger.info(
            "LASP 路由管家轮次结束: rounds=%s bound=%s lifecycle=%s reply_len=%s",
            rounds_executed,
            bound_ids,
            turn_ctx.lifecycle_actions,
            len(resolved_reply),
        )
        return RouterTurnResult(
            reply_text=resolved_reply,
            bound_targets=tuple(turn_ctx.bound_targets),
            lifecycle_actions=tuple(turn_ctx.lifecycle_actions),
            created_instance_ids=tuple(turn_ctx.created_instance_ids),
            routing_summary=summary,
        )
