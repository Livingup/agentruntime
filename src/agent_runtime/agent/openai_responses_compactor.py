"""OpenAI Responses 原生云端上下文压缩切分与执行模块。

基于 OpenAI Responses 原生协议（POST /v1/responses + {"type": "compaction_trigger"}），
实现无状态云端上下文压缩，包括：
1. 倒序寻界切分算法：
   - 末尾保留不超过 30,000 tokens 的有效最近上下文；
   - 保留的尾部 30k 区间中不能超过 10 次 LLM 请求（若超过则断点选择保留尾部的 10 次 LLM 请求）；
   - 保留切片的第一条消息必须是 assistant 消息；
   - 若末尾单一 assistant 连带其 tool 结果即超过 30k，直接全量送去压缩（保留切片为空）。
2. 云端压缩执行与重装：
   - 支持独立全局配置的云端流内压缩策略组（多服务商候选、多 Key 轮换与重试）；
   - 在 input 尾部压入 compaction_trigger；
   - 调度请求向前端实时广播 llm.request.started / llm.response.completed 事件驱动 LLM TimeLine 展示；
   - 提取 compaction.encrypted_content；
   - 构造携带 raw compaction 块的 assistant 快照消息重装会话真相源并持久化。
"""
from __future__ import annotations

import copy
import json
import logging
import time
import uuid
from typing import Any, Sequence

from agent_runtime.conversation_message.message.context_token_estimator import (
    _estimate_message_tokens,
    estimate_full_context_tokens,
)
from agent_runtime.conversation_message.message.models import (
    PROVIDER_OPENAI,
    ROLE_ASSISTANT,
    Conversation,
    TextPart,
    Message, CompactionMessage, AgentDefinitionMessage,
)
from agent_runtime.conversation_message.message.operations import render_messages
from agent_runtime.conversation_message.message.conversation_state import recompute_state
from agent_runtime.llm_client.llm_cost_calculator import calculate_llm_request_cost
from agent_runtime.llm_client.llm_request_models import LlmPromptRequest
from agent_runtime.conversation_message.south_gateway.resource_resolver.contracts import (
    ResourceResolver,
)
from agent_runtime.llm_model_registry.llm_model_registry_service import (
    ResolvedLlmProviderModel,
)

logger = logging.getLogger(__name__)

MAX_PRESERVED_TOKENS: int = 30_000
MAX_PRESERVED_LLM_REQUESTS: int = 10


def split_messages_for_openai_responses_compaction(
    messages: Sequence[Message],
    max_preserved_tokens: int = MAX_PRESERVED_TOKENS,
    max_preserved_llm_requests: int = MAX_PRESERVED_LLM_REQUESTS,
) -> tuple[list[Message], list[Message]]:
    """倒序寻界切分会话消息。

    切分规则：
    1. 保留切片 preserved_messages 的总估算 token 必须 <= max_preserved_tokens (默认 30k)。
    2. 保留切片中的 LLM 请求次数（assistant 消息数）不能超过 max_preserved_llm_requests (默认 10 次)。
       如果尾部 30k 范围内存在超过 10 次 LLM 请求，则断点选择保留尾部最新的 10 次 LLM 请求。
    3. 保留切片如果不为空，其第一条消息（即断点后的首条消息）必须是 assistant 消息。
    4. 特殊边界规则：如果最后一条 assistant 消息连带其对应的工具执行结果（tool outputs）本身就已经超过了
       max_preserved_tokens，直接将全量历史消息送去压缩（保留切片为空），绝不强行保留超额轮次。

    返回: (to_compress_messages, preserved_messages)
    """
    msg_list = list(messages)
    if not msg_list or max_preserved_llm_requests <= 0:
        return msg_list, []

    msg_tokens = [_estimate_message_tokens(m) for m in msg_list]

    assistant_indices = [
        i for i, m in enumerate(msg_list) if m.TYPE == ROLE_ASSISTANT
    ]

    if not assistant_indices:
        return msg_list, []

    last_assistant_idx = assistant_indices[-1]
    last_assistant_suffix_tokens = sum(msg_tokens[last_assistant_idx:])

    if last_assistant_suffix_tokens > max_preserved_tokens:
        return msg_list, []

    # 候选 assistant 消息：从最后一条 assistant 往前最多寻找 max_preserved_llm_requests 条
    # 例如如果有 15 条 assistant，仅考虑后 10 条（assistant_indices[-10:]），绝不超过 10 次 LLM 请求
    candidate_assistant_indices = assistant_indices[-max_preserved_llm_requests:]

    best_cut_idx = last_assistant_idx
    for idx in reversed(candidate_assistant_indices[:-1]):
        suffix_tokens = sum(msg_tokens[idx:])
        if suffix_tokens <= max_preserved_tokens:
            best_cut_idx = idx
        else:
            break

    to_compress = msg_list[:best_cut_idx]
    preserved = msg_list[best_cut_idx:]
    return to_compress, preserved


async def execute_openai_responses_compaction(
    *,
    to_compress_messages: Sequence[Message],
    preserved_messages: Sequence[Message],
    conversation: Conversation,
    llm_request_service: Any,
    resolved_model: ResolvedLlmProviderModel | None = None,
    candidates: Sequence[ResolvedLlmProviderModel] | None = None,
    communication_context: Any = None,
    event_publisher: Any = None,
    prompt_cache_key: str | None = None,
) -> Conversation:
    """通过系统统一 LLM 客户端向底层的 OpenAI Responses 发送流内原生压缩分支请求，并重装会话。

    请求 payload 在 input 末尾追加: {"type": "compaction_trigger"}
    返回提取: {"type": "compaction", "encrypted_content": "..."}
    支持多候选服务商重试与多 API Key 轮换，并通过 event_publisher 驱动右侧 LLM TimeLine 展示过程。
    """
    if not to_compress_messages:
        return conversation

    # 规范化候选模型列表
    candidate_list: list[ResolvedLlmProviderModel] = []
    if candidates:
        candidate_list = [c for c in candidates if c is not None]
    elif resolved_model is not None:
        candidate_list = [resolved_model]

    if not candidate_list:
        raise ValueError("execute_openai_responses_compaction 需要至少一个候选模型。")

    resolver = getattr(llm_request_service, "_resource_resolver", None)
    if resolver is None:
        from agent_runtime.llm_client.llm_client_factory import _TextOnlyResourceResolver
        resolver = _TextOnlyResourceResolver()

    cache_key = prompt_cache_key or conversation.id
    temp_conv = Conversation(
        id=conversation.id, general_system_prompt_template_id=conversation.general_system_prompt_template_id,
        tool_ids=conversation.tool_ids, messages=list(to_compress_messages),
    )
    llm_call_id = f"llm-call-compact-{uuid.uuid4().hex[:12]}"
    attempt_count = 0
    data = None
    last_resp_error = None
    successful_model: ResolvedLlmProviderModel | None = None
    compaction_item: dict[str, Any] | None = None

    logger.info(
        "触发 OpenAI Responses 云端上下文压缩: 候选数=%d, 待压缩消息数=%d, 保留消息数=%d",
        len(candidate_list),
        len(to_compress_messages),
        len(preserved_messages),
    )

    for candidate_index, current_model in enumerate(candidate_list):
        raw_api_keys = [
            k.key if hasattr(k, "key") else str(k)
            for k in (current_model.api_keys or [])
            if (k.key if hasattr(k, "key") else str(k))
        ]
        if not raw_api_keys:
            raw_api_keys = [None]

        max_retries = getattr(getattr(current_model, "retry", None), "max_retries_per_key", 1) or 1

        for key_index, key_str in enumerate(raw_api_keys):
            raw_key_obj = current_model.api_keys[key_index] if current_model.api_keys and key_index < len(current_model.api_keys) else None
            key_label = getattr(raw_key_obj, "label", None) or (f"key-{key_index + 1}" if key_str else "default")

            for retry_index in range(max_retries + 1):
                attempt_count += 1
                attempt_start_time = time.perf_counter()
                llm_request_id = f"{llm_call_id}:retry-{attempt_count - 1}"

                # 向通信流广播 llm.request.started，驱动前端 LLM TimeLine 展示执行状态
                if event_publisher is not None and communication_context is not None:
                    try:
                        await event_publisher.publish(
                            communication_context,
                            "llm.request.started",
                            {
                                "llm_call_id": llm_call_id,
                                "llm_request_id": llm_request_id,
                                "provider_id": current_model.provider_id,
                                "model_binding_id": current_model.binding_id,
                                "model": current_model.model_alias or current_model.model_id,
                                "model_alias": current_model.model_alias or current_model.model_id,
                                "candidate_index": candidate_index,
                                "api_key_index": key_index,
                                "api_key_label": key_label,
                                "retry_index": retry_index,
                                "attempt_count": attempt_count,
                                "tool_count": 0,
                                "api_key_count": len(raw_api_keys),
                                "status": "waiting",
                                "label": "云端流内压缩请求中...",
                                "purpose": "context_compression",
                            },
                            source="llm_client",
                            metadata={"conversation_id": conversation.id},
                        )
                    except Exception as pub_err:
                        logger.debug("发布压缩 llm.request.started 失败: %s", pub_err)

                try:
                    definitions = await llm_request_service.resolve_request_definitions(
                        LlmPromptRequest(conversation=temp_conv, resolved_model=current_model,
                                         communication_context=communication_context), current_model)
                    rendered = await render_messages(temp_conv, current_model.api_format, resolver, {
                        "prompt_cache_key": cache_key, "agent_definitions": definitions.agent_definitions,
                        "supported_input_modalities": current_model.supported_input_modalities,
                    })
                    input_items = [*rendered.input, {"type": "compaction_trigger"}]
                    data = await llm_request_service.request_standard_responses(
                        resolved_model=current_model,
                        conversation_id=conversation.id,
                        input_items=input_items,
                        system_prompt=definitions.instructions,
                        tools=definitions.tools,
                        request_params={"store": False, "stream": True},
                        api_key=key_str,
                        prompt_cache_key=cache_key,
                    )

                    # 提取 compaction item
                    output_items = data.get("output") or []
                    target_item = None
                    for item in output_items:
                        if isinstance(item, dict) and item.get("type") == "compaction":
                            target_item = item
                            break
                    if not target_item and isinstance(data.get("compaction"), dict):
                        target_item = data["compaction"]

                    if target_item and target_item.get("encrypted_content"):
                        compaction_item = target_item
                        successful_model = current_model
                        duration_ms = int((time.perf_counter() - attempt_start_time) * 1000)

                        if event_publisher is not None and communication_context is not None:
                            try:
                                raw_usage = data.get("usage") or {}
                                request_cost = calculate_llm_request_cost(current_model, raw_usage)
                                await event_publisher.publish(
                                    communication_context,
                                    "llm.response.completed",
                                    {
                                        "llm_call_id": llm_call_id,
                                        "llm_request_id": llm_request_id,
                                        "provider_id": current_model.provider_id,
                                        "model_binding_id": current_model.binding_id,
                                        "model": current_model.model_alias or current_model.model_id,
                                        "model_alias": current_model.model_alias or current_model.model_id,
                                        "candidate_index": candidate_index,
                                        "api_key_index": key_index,
                                        "api_key_label": key_label,
                                        "retry_index": retry_index,
                                        "attempt_count": attempt_count,
                                        "duration_ms": duration_ms,
                                        "tool_use_part_count": 0,
                                        "thinking_part_count": 0,
                                        "token_usage": raw_usage,
                                        "cost": request_cost,
                                        "context_window_max": current_model.context_window,
                                        "label": "云端上下文压缩完成",
                                        "purpose": "context_compression",
                                    },
                                    source="llm_client",
                                    metadata={"conversation_id": conversation.id},
                                )
                            except Exception as pub_err:
                                logger.debug("发布压缩 llm.response.completed 失败: %s", pub_err)
                        break
                    else:
                        raise RuntimeError(
                            "底层服务商响应中未找到有效的 compaction.encrypted_content，"
                            "请确认该服务商渠道是否原生支持 OpenAI Responses 流内压缩。"
                        )
                except Exception as exc:
                    last_resp_error = exc
                    duration_ms = int((time.perf_counter() - attempt_start_time) * 1000)
                    is_last_attempt = (
                        candidate_index == len(candidate_list) - 1
                        and key_index == len(raw_api_keys) - 1
                        and retry_index == max_retries
                    )
                    will_retry = not is_last_attempt
                    logger.warning(
                        "OpenAI Responses 云端压缩尝试未成功: model=%s, key=%s, retry=%d, error=%s",
                        current_model.model_alias or current_model.model_id,
                        key_label,
                        retry_index,
                        exc,
                    )
                    if event_publisher is not None and communication_context is not None:
                        try:
                            await event_publisher.publish(
                                communication_context,
                                "llm.request.failed",
                                {
                                    "llm_call_id": llm_call_id,
                                    "llm_request_id": llm_request_id,
                                    "provider_id": current_model.provider_id,
                                    "model_binding_id": current_model.binding_id,
                                    "model": current_model.model_alias or current_model.model_id,
                                    "model_alias": current_model.model_alias or current_model.model_id,
                                    "candidate_index": candidate_index,
                                    "api_key_index": key_index,
                                    "api_key_label": key_label,
                                    "retry_index": retry_index,
                                    "attempt_count": attempt_count,
                                    "duration_ms": duration_ms,
                                    "error_message": str(exc),
                                    "will_retry": will_retry,
                                    "label": f"云端压缩失败准备重试: {exc}" if will_retry else "云端压缩请求失败",
                                    "purpose": "context_compression",
                                },
                                source="llm_client",
                                metadata={"conversation_id": conversation.id},
                            )
                        except Exception as pub_err:
                            logger.debug("发布压缩 llm.request.failed 失败: %s", pub_err)

            if compaction_item:
                break
        if compaction_item:
            break

    if not compaction_item or not compaction_item.get("encrypted_content") or successful_model is None:
        raise RuntimeError(f"OpenAI Responses 云端压缩请求失败: {last_resp_error}")

    compaction_message = CompactionMessage(content=(), source_provider=successful_model.api_format, raw=compaction_item)
    identities = [m for m in conversation.messages if isinstance(m, AgentDefinitionMessage)]
    preserved_ids = {m.message_id for m in preserved_messages}
    latest_identity = identities[-1:] if identities and identities[-1].message_id not in preserved_ids else []
    conversation.messages = [compaction_message, *latest_identity, *preserved_messages]
    conversation.state = await recompute_state(conversation.messages, resolver, conversation.state)
    # 刷新 token 用量统计
    new_total_tokens = estimate_full_context_tokens(conversation)
    conversation.state.last_context_usage = {
        "token_usage": {"total_tokens": new_total_tokens},
        "context_window_used_tokens": int(new_total_tokens),
        "context_window_max": successful_model.context_window,
        "provider_id": successful_model.provider_id,
        "binding_id": successful_model.binding_id,
        "model_id": successful_model.model_id,
        "model_alias": successful_model.model_alias,
        "recorded_message_count": len(conversation.messages),
    }

    logger.info(
        "OpenAI Responses 云端上下文压缩成功重装: 模型=%s, 新消息总数=%d, 估算Token=%d",
        successful_model.model_alias or successful_model.model_id,
        len(conversation.messages),
        new_total_tokens,
    )
    return conversation
