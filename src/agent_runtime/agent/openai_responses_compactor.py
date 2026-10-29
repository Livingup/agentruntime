"""OpenAI Responses 原生云端上下文压缩切分与执行模块。

基于 OpenAI Responses 原生协议（POST /v1/responses + {"type": "compaction_trigger"}），
实现无状态云端上下文压缩，包括：
1. 倒序寻界切分算法：
   - 末尾保留不超过 40,000 tokens 的有效最近上下文；
   - 保留切片的第一条消息必须是 assistant 消息；
   - 若末尾单一 assistant 连带其 tool 结果即超过 40k，直接全量送去压缩（保留切片为空）。
2. 云端压缩执行与重装：
   - 调用 OpenAI Responses 接口，在 input 尾部压入 compaction_trigger；
   - 提取 compaction.encrypted_content；
   - 构造携带 raw compaction 块的 assistant 快照消息重装会话真相源并持久化。
"""
from __future__ import annotations

import json
import logging
from typing import Any, Sequence

import httpx

from agent_runtime.conversation_message.message.context_token_estimator import (
    _estimate_message_tokens,
    estimate_full_context_tokens,
)
from agent_runtime.conversation_message.message.models import (
    PROVIDER_OPENAI,
    ROLE_ASSISTANT,
    Conversation,
    TextPart,
    UniMessage,
)
from agent_runtime.conversation_message.message.openai_protocol import OpenAIAdapter
from agent_runtime.conversation_message.south_gateway.resource_resolver.contracts import (
    ResourceResolver,
)
from agent_runtime.llm_model_registry.llm_model_registry_service import (
    ResolvedLlmProviderModel,
)

logger = logging.getLogger(__name__)

MAX_PRESERVED_TOKENS: int = 40_000


def split_messages_for_openai_responses_compaction(
    messages: Sequence[UniMessage],
    max_preserved_tokens: int = MAX_PRESERVED_TOKENS,
) -> tuple[list[UniMessage], list[UniMessage]]:
    """倒序寻界切分会话消息。

    切分规则：
    1. 保留切片 preserved_messages 的总估算 token 必须 <= max_preserved_tokens (默认 40k)。
    2. 保留切片如果不为空，其第一条消息（即断点后的首条消息）必须是 assistant 消息。
    3. 特殊边界规则：如果最后一条 assistant 消息连带其对应的工具执行结果（tool outputs）本身就已经超过了
       max_preserved_tokens，直接将全量历史消息送去压缩（保留切片为空），绝不强行保留超额轮次。

    返回: (to_compress_messages, preserved_messages)
    """
    msg_list = list(messages)
    if not msg_list:
        return [], []

    # 预计算各条消息的估算 token 数
    msg_tokens = [_estimate_message_tokens(m) for m in msg_list]

    # 找到所有 assistant 消息的索引
    assistant_indices = [
        i for i, m in enumerate(msg_list) if m.role == ROLE_ASSISTANT
    ]

    if not assistant_indices:
        # 没有 assistant 消息，全量送去压缩
        return msg_list, []

    last_assistant_idx = assistant_indices[-1]
    # 计算从最后一个 assistant 消息到末尾的所有消息的 token 之和
    last_assistant_suffix_tokens = sum(msg_tokens[last_assistant_idx:])

    # 核心边界：若最后一个 assistant + 对应工具结果就已经 > 40k，直接全部拿去压缩！
    if last_assistant_suffix_tokens > max_preserved_tokens:
        return msg_list, []

    # 倒序向前寻找最靠前的合法 assistant 作为断点
    best_cut_idx = last_assistant_idx
    for idx in reversed(assistant_indices[:-1]):
        suffix_tokens = sum(msg_tokens[idx:])
        if suffix_tokens <= max_preserved_tokens:
            best_cut_idx = idx
        else:
            # 已经超过 40k，停止向前搜索
            break

    to_compress = msg_list[:best_cut_idx]
    preserved = msg_list[best_cut_idx:]
    return to_compress, preserved


async def execute_openai_responses_compaction(
    *,
    to_compress_messages: Sequence[UniMessage],
    preserved_messages: Sequence[UniMessage],
    resolved_model: ResolvedLlmProviderModel,
    conversation: Conversation,
    resource_resolver: ResourceResolver,
    client_timeout: float = 120.0,
) -> Conversation:
    """向底层 OpenAI Responses 服务商发送流内原生压缩请求，并重装会话。

    请求 payload 在 input 末尾追加: {"type": "compaction_trigger"}
    返回提取: {"type": "compaction", "encrypted_content": "..."}
    """
    if not to_compress_messages:
        return conversation

    adapter = OpenAIAdapter()
    temp_conv = Conversation(
        id=conversation.id,
        messages=list(to_compress_messages),
        system_prompt=getattr(conversation, "system_prompt", None),
        tools=getattr(conversation, "tools", ()),
        timeline=getattr(conversation, "timeline", []),
    )
    render_result = await adapter.render(temp_conv, resource_resolver)

    input_items = list(render_result.input)
    # 在历史消息 input 数组末尾压入 OpenAI 官方协议的 compaction_trigger 标记
    input_items.append({"type": "compaction_trigger"})

    # 确定请求 Base URL
    base_url = (resolved_model.api_base_url or "").rstrip("/")
    if not base_url:
        raise ValueError(
            f"服务商模型「{resolved_model.provider_id}/{resolved_model.binding_id}」未配置有效的 Base URL"
        )

    # 规范化端点路径
    if base_url.endswith("/v1"):
        endpoint_url = f"{base_url}/responses"
    elif "/v1" in base_url:
        endpoint_url = f"{base_url}/responses"
    else:
        endpoint_url = f"{base_url}/v1/responses"

    # 提取 API Keys 字符串列表（支持多 Key 轮换重试）
    raw_api_keys = [
        k.key if hasattr(k, "key") else str(k)
        for k in (resolved_model.api_keys or [])
        if (k.key if hasattr(k, "key") else str(k))
    ]
    if not raw_api_keys:
        raw_api_keys = [None]

    request_payload = {
        "model": resolved_model.model_alias or resolved_model.model_id,
        "input": input_items,
        "store": False,
    }

    logger.info(
        "触发 OpenAI Responses 云端上下文压缩: url=%s, model=%s, to_compress_count=%d, preserved_count=%d, key_count=%d",
        endpoint_url,
        request_payload["model"],
        len(to_compress_messages),
        len(preserved_messages),
        len(raw_api_keys),
    )

    data = None
    last_resp_error = None
    async with httpx.AsyncClient(timeout=client_timeout) as client:
        for key in raw_api_keys:
            headers = {"Content-Type": "application/json"}
            for k, v in resolved_model.custom_headers.items():
                headers[k] = str(v)
            if not any(k.lower() == "x-relay-session-id" for k in headers):
                headers["x-relay-session-id"] = conversation.id
            if key:
                headers["Authorization"] = f"Bearer {key}"

            resp = await client.post(endpoint_url, json=request_payload, headers=headers)
            if resp.status_code == 200:
                data = resp.json()
                break
            last_resp_error = f"HTTP {resp.status_code} - {resp.text}"
            logger.warning(
                "OpenAI Responses 云端压缩尝试单 Key 失败 (key_prefix=%s): %s",
                (key[:8] + "...") if key else "none",
                last_resp_error,
            )

    if data is None:
        raise RuntimeError(f"OpenAI Responses 云端压缩请求失败: {last_resp_error}")

    # 从响应中提取 compaction item
    output_items = data.get("output") or []
    compaction_item = None
    for item in output_items:
        if isinstance(item, dict) and item.get("type") == "compaction":
            compaction_item = item
            break

    if not compaction_item or not compaction_item.get("encrypted_content"):
        # 部分网关可能将 compaction 放在 response 根级
        if isinstance(data.get("compaction"), dict) and data["compaction"].get("encrypted_content"):
            compaction_item = data["compaction"]
        else:
            raise RuntimeError(
                "底层服务商响应中未找到有效的 compaction.encrypted_content，"
                "请确认该服务商渠道是否原生支持 OpenAI Responses 流内压缩。"
            )

    encrypted_blob = compaction_item["encrypted_content"]

    # 构造挂载原生 compaction 密文快照的 assistant 消息
    compaction_message = UniMessage(
        role=ROLE_ASSISTANT,
        content=[TextPart(text="[OpenAI Responses 云端上下文压缩快照]")],
        source_provider=PROVIDER_OPENAI,
        provider_extras={
            PROVIDER_OPENAI: {
                "raw": [
                    {
                        "type": "compaction",
                        "encrypted_content": encrypted_blob,
                    }
                ],
            }
        },
    )

    # 重装会话真相源
    new_messages = [compaction_message] + list(preserved_messages)
    conversation.messages = new_messages

    # 刷新 token 用量统计
    new_total_tokens = estimate_full_context_tokens(conversation)
    conversation.state.last_context_usage = {
        "token_usage": {"total_tokens": new_total_tokens},
        "context_window_used_tokens": int(new_total_tokens),
        "context_window_max": resolved_model.context_window,
        "provider_id": resolved_model.provider_id,
        "binding_id": resolved_model.binding_id,
        "model_id": resolved_model.model_id,
        "model_alias": resolved_model.model_alias,
        "recorded_message_count": len(conversation.messages),
    }

    logger.info(
        "OpenAI Responses 云端上下文压缩成功重装: 新消息总数=%d, 估算Token=%d",
        len(conversation.messages),
        new_total_tokens,
    )
    return conversation
