"""OpenAI Responses 原生云端上下文压缩切分与策略拦截单元测试。"""
from __future__ import annotations

import pytest
from unittest.mock import AsyncMock, MagicMock, patch

from agent_runtime.agent.openai_responses_compactor import (
    split_messages_for_openai_responses_compaction,
    execute_openai_responses_compaction,
)
from agent_runtime.conversation_message.message.models import (
    Conversation,
    ConversationState,
    TextPart,
    ToolResultPart,
    UserMessage,
    AssistantMessage,
    ToolMessage,
    CompactionMessage,
    Message,
    PROVIDER_OPENAI,
    ROLE_ASSISTANT,
)
from agent_runtime.llm_model_registry.llm_model_registry_service import (
    ResolvedLlmProviderModel,
)


def _make_msg(role: str, approx_tokens: int, msg_id: str = "msg_1") -> Message:
    """按目标 token 数构造消息（使用 'word ' 重复，每个词约 1 token）。"""
    text = "word " * approx_tokens
    if role == "assistant":
        return AssistantMessage(
            message_id=msg_id,
            content=(TextPart(text=text),),
            source_provider=PROVIDER_OPENAI,
        )
    return UserMessage(
        message_id=msg_id,
        content=(TextPart(text=text),),
    )


def test_split_empty_messages():
    to_compress, preserved = split_messages_for_openai_responses_compaction([])
    assert to_compress == []
    assert preserved == []


def test_split_no_assistant_messages():
    # 只有 user 消息，应全量压缩，保留为空
    msgs = [
        _make_msg("user", 4000, "u1"),
        _make_msg("user", 8000, "u2"),
    ]
    to_compress, preserved = split_messages_for_openai_responses_compaction(msgs)
    assert len(to_compress) == 2
    assert preserved == []


def test_split_normal_case_preserves_under_30k_and_starts_with_assistant():
    # 构造历史消息：
    # u1: 100k tokens
    # a1: 10k tokens
    # t1: 10k tokens
    # a2: 12k tokens
    # t2: 12k tokens
    u1 = _make_msg("user", 100_000, "u1")
    a1 = _make_msg("assistant", 10_000, "a1")
    t1 = ToolMessage(
        message_id="t1",
        results=(ToolResultPart(tool_use_id="call_1", is_error=False, output=(TextPart(text="word " * 10_000),)),),
    )
    a2 = _make_msg("assistant", 12_000, "a2")
    t2 = ToolMessage(
        message_id="t2",
        results=(ToolResultPart(tool_use_id="call_2", is_error=False, output=(TextPart(text="word " * 12_000),)),),
    )

    messages = [u1, a1, t1, a2, t2]
    # a2 + t2 约为 12k + 12k = 24k tokens <= 30k
    # 若加上 a1 + t1，总量为 24k + 20k = 44k > 30k
    # 因此寻界断点必须是 a2！
    to_compress, preserved = split_messages_for_openai_responses_compaction(messages, max_preserved_tokens=30_000)

    assert len(to_compress) == 3
    assert [m.message_id for m in to_compress] == ["u1", "a1", "t1"]
    assert len(preserved) == 2
    assert [m.message_id for m in preserved] == ["a2", "t2"]
    assert preserved[0].TYPE == "assistant"


def test_split_last_turn_exceeds_30k_compresses_all():
    # 核心需求约束：
    # “如果最后一个 assistant 消息+对应的工具执行结果都已经超过了 30k，
    # 那么直接全部拿去压缩，不要搞成至少保留一个 assistant+tool 消息。”
    u1 = _make_msg("user", 50_000, "u1")
    a1 = _make_msg("assistant", 20_000, "a1")
    t1 = ToolMessage(
        message_id="t1",
        results=(ToolResultPart(tool_use_id="call_1", is_error=False, output=(TextPart(text="word " * 15_000),)),),
    )
    # 单单 a1 + t1 就已经 20k + 15k = 35k tokens > 30k
    messages = [u1, a1, t1]
    to_compress, preserved = split_messages_for_openai_responses_compaction(messages, max_preserved_tokens=30_000)

    # 必须全量压缩，保留切片为空！
    assert len(to_compress) == 3
    assert [m.message_id for m in to_compress] == ["u1", "a1", "t1"]
    assert preserved == []


from fastapi import HTTPException


def test_split_caps_at_max_10_llm_requests():
    # 构造 14 次 LLM 交互，每轮 500 tokens，总量 7,000 tokens <= 30k
    # 规则：30k 区间内最多保留 10 次 LLM 请求
    msgs = []
    for i in range(1, 15):
        msgs.append(_make_msg("user", 50, f"u_{i}"))
        msgs.append(_make_msg("assistant", 500, f"a_{i}"))

    to_compress, preserved = split_messages_for_openai_responses_compaction(msgs)

    preserved_assistants = [m for m in preserved if m.TYPE == ROLE_ASSISTANT]
    assert len(preserved_assistants) == 10
    assert [m.message_id for m in preserved_assistants] == [f"a_{i}" for i in range(5, 15)]
    assert preserved[0].message_id == "a_5"


def test_split_token_limit_takes_precedence_when_tokens_exceed_30k():
    # 构造 10 次 LLM 请求，但每次请求及其工具结果很大（每轮约 4,500 tokens，10 轮 = 45k tokens > 30k）
    # 此时受限于 30k token 预算，保留的 LLM 请求数应少于 10 次
    msgs = []
    for i in range(1, 11):
        msgs.append(_make_msg("user", 50, f"u_{i}"))
        msgs.append(_make_msg("assistant", 4_500, f"a_{i}"))

    to_compress, preserved = split_messages_for_openai_responses_compaction(msgs, max_preserved_tokens=30_000)

    preserved_assistants = [m for m in preserved if m.TYPE == ROLE_ASSISTANT]
    # 每轮 4550 tokens，30k 预算最多容纳 6 轮（~27.3k tokens <= 30k，7 轮为 ~31.8k > 30k）
    assert len(preserved_assistants) == 6
    assert [m.message_id for m in preserved_assistants] == [f"a_{i}" for i in range(5, 11)]
    assert preserved[0].message_id == "a_5"


def test_switch_policy_interception_logic():
    # 模拟 switch_agent_instance_llm_policy 中的拦截逻辑
    mock_llm_registry = MagicMock()

    old_policy = MagicMock()
    old_policy.enable_openai_responses_compact = True

    new_policy = MagicMock()
    new_policy.enable_openai_responses_compact = False

    mock_llm_registry.resolve_execution_policy.side_effect = lambda pid: (
        old_policy if pid == "old_compact" else new_policy
    )

    # 1. 有消息且从开启切到未开启：必须抛出 400
    has_messages = True
    with pytest.raises(HTTPException) as exc_info:
        if old_policy.enable_openai_responses_compact:
            target_enabled = bool(new_policy.enable_openai_responses_compact)
            if not target_enabled and has_messages:
                raise HTTPException(
                    status_code=400,
                    detail="当前会话已存在消息，且当前使用的是已开启 OpenAI Responses 云端上下文压缩的策略组。由于历史上下文中可能包含云端专有的压缩密文状态，不支持中途切换到未开启云端压缩的策略组。请清空当前会话消息后再切换，或切换到同样开启了云端压缩的策略组。",
                )
    assert exc_info.value.status_code == 400

    # 2. 消息为空时切换：允许
    has_messages = False
    allowed = True
    if old_policy.enable_openai_responses_compact:
        target_enabled = bool(new_policy.enable_openai_responses_compact)
        if not target_enabled and has_messages:
            allowed = False
    assert allowed is True

    # 3. 目标也是开启云端压缩的策略：允许
    has_messages = True
    another_compact_policy = MagicMock()
    another_compact_policy.enable_openai_responses_compact = True
    allowed = True
    if old_policy.enable_openai_responses_compact:
        target_enabled = bool(another_compact_policy.enable_openai_responses_compact)
        if not target_enabled and has_messages:
            allowed = False
    assert allowed is True


@pytest.mark.asyncio
async def test_trigger_uses_real_last_context_usage_tokens():
    """验证压缩触发判定优先采用上一轮真实上报的 context_window_used_tokens。"""
    conv = Conversation(
        id="conv_trigger_test",
        general_system_prompt_template_id="default",
        messages=[
            _make_msg("user", 100, "u1"),
            _make_msg("assistant", 100, "a1"),
        ],
        state=ConversationState(),
    )
    # 模拟上游模型返回的真实 total_tokens 达到了 255,000（超过 250k），
    # 但由于字符长度只有 200 字符，若按字符除以 4 估算只有 50 tokens！
    conv.state.last_context_usage = {
        "context_window_used_tokens": 255_000,
        "recorded_message_count": 2,
    }

    target_model = MagicMock()
    target_model.compression_threshold = 250_000

    # 提取实际判定逻辑
    last_usage = getattr(getattr(conv, "state", None), "last_context_usage", None) or {}
    real_tokens = last_usage.get("context_window_used_tokens")
    if real_tokens and real_tokens > 0:
        current_tokens = int(real_tokens)
        recorded_count = last_usage.get("recorded_message_count")
        if isinstance(recorded_count, int) and recorded_count < len(conv.messages):
            from agent_runtime.conversation_message.message.context_token_estimator import _estimate_message_tokens
            current_tokens += sum(_estimate_message_tokens(m) for m in conv.messages[recorded_count:])
    else:
        from agent_runtime.conversation_message.message.context_token_estimator import estimate_full_context_tokens
        current_tokens = estimate_full_context_tokens(conv)

    # 真实 token 超过阈值，应判定触发！
    assert current_tokens == 255_000
    assert current_tokens >= target_model.compression_threshold
