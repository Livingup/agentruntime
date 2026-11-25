"""OpenAI Responses 原生云端上下文压缩切分与策略拦截单元测试。"""
from __future__ import annotations

import asyncio
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from agent_runtime.agent import agent_execution_engine as engine
from agent_runtime.agent import openai_responses_compactor as compact
from agent_runtime.conversation_message.message import context_token_estimator as estimator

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


@pytest.mark.parametrize(('roles', 'limit', 'budget', 'cut', 'max_counts'), [
    ('uuuu', 2, 50, 4, 0),        # no assistant can begin a retained suffix
    ('uauauaua', 2, 50, 5, 3),    # nothing before the last two assistants is a candidate
    ('uuauau', 8, 4, 2, 4),       # equality fits; preceding users cannot be retained
    ('auauau', 5, 1, 6, 2),       # the last complete turn alone exceeds the budget
    ('auauau', 5, 2, 4, 3),       # stop as soon as the next older turn cannot fit
    ('au', 0, 50, 2, 0),
    ('', 2, 50, 0, 0),
])
def test_split_avoids_tokenizing_excluded_history(monkeypatch, roles, limit, budget, cut, max_counts):
    msgs = [_make_msg('assistant' if r == 'a' else 'user', 1, str(i)) for i, r in enumerate(roles)]
    counted = []
    def unit(message):
        counted.append(message.message_id)
        return 1
    monkeypatch.setattr(compact, '_estimate_message_tokens', unit)
    prefix, tail = split_messages_for_openai_responses_compaction(msgs, budget, limit)
    assert prefix == msgs[:cut] and tail == msgs[cut:]
    assert len(counted) <= max_counts and len(counted) == len(set(counted))


def test_split_matches_suffix_definition_across_budgets(monkeypatch):
    from itertools import product
    for roles in product('ua', repeat=5):
        msgs = [_make_msg('assistant' if r == 'a' else 'user', 1, str(i)) for i, r in enumerate(roles)]
        costs = [3, 1, 4, 1, 2]
        monkeypatch.setattr(compact, '_estimate_message_tokens', lambda m: costs[int(m.message_id)])
        for limit in range(4):
            for budget in range(13):
                cut = next((i for i, r in enumerate(roles) if r == 'a' and roles[i:].count('a') <= limit
                            and sum(costs[i:]) <= budget), len(msgs))
                assert split_messages_for_openai_responses_compaction(msgs, budget, limit) == (msgs[:cut], msgs[cut:])


def _guard_fixture(monkeypatch):
    service = SimpleNamespace(_llm_request_service=object(), _event_publisher=AsyncMock(),
                              _conversation_repository=AsyncMock(), _record_execution_instance_event=MagicMock())
    # Observe the boundary reached after the real guard, without running another tokenizer or a provider.
    split = MagicMock(side_effect=lambda messages: (list(messages), []))
    transport = AsyncMock()
    monkeypatch.setattr(compact, 'split_messages_for_openai_responses_compaction', split)
    monkeypatch.setattr(compact, 'execute_openai_responses_compaction', transport)
    async def check(conv, threshold):
        await engine.AgentExecutionEngine._maybe_trigger_openai_responses_compact(
            service, instance=SimpleNamespace(instance_id=conv.id, task_id=conv.id), conversation=conv,
            resolved_model=SimpleNamespace(compression_threshold=threshold),
        )
    return check, service, split, transport


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['off', 'covered_low', 'covered_equal', 'tail', 'fallback'])
async def test_cloud_threshold_calls_real_engine(monkeypatch, path):
    check, service, split, transport = _guard_fixture(monkeypatch)
    messages = [_make_msg('user', 4, 'old'), _make_msg('user', 3, 'new')]
    conv = Conversation('C', 'general', messages=messages)
    conv.state.audio_duration_seconds = 1.25
    conv.state.video_duration_seconds = 2.25
    conv.state.last_context_usage = {'context_window_used_tokens': 100, 'recorded_message_count': 2}
    counted = []
    def count(message):
        counted.append(message.message_id)
        return 11
    monkeypatch.setattr(estimator, '_estimate_message_tokens', count)
    if path in ('off', 'fallback'):
        conv.state.last_context_usage = None
    if path == 'tail':
        conv.state.last_context_usage['recorded_message_count'] = 1
    threshold = {'off': 0, 'covered_low': 101, 'covered_equal': 100, 'tail': 111, 'fallback': 504}[path]
    await check(conv, threshold)
    assert counted == {'off': [], 'covered_low': [], 'covered_equal': [], 'tail': ['new'], 'fallback': ['old', 'new']}[path]
    if path in ('off', 'covered_low'):
        split.assert_not_called()
        transport.assert_not_awaited()
        service._conversation_repository.save.assert_not_awaited()
    else:
        assert service._record_execution_instance_event.call_args_list[0].kwargs['details']['current_tokens'] == threshold
        transport.assert_awaited_once()
        service._conversation_repository.save.assert_awaited_once_with(conv)


@pytest.mark.asyncio
@pytest.mark.parametrize('baseline', [None, {'context_window_used_tokens': 5, 'recorded_message_count': 0}])
async def test_cloud_count_allows_peer_result_before_cancel(monkeypatch, baseline):
    check, service, split, transport = _guard_fixture(monkeypatch)
    a = Conversation('A', 'general', messages=[_make_msg('user', 2, 'a')])
    b = Conversation('B', 'general', messages=[_make_msg('user', 2, 'b')])
    a.state.last_context_usage = baseline
    b.state.last_context_usage = {'context_window_used_tokens': 20, 'recorded_message_count': 1}
    loop = asyncio.get_running_loop()
    entered, finished = asyncio.Event(), asyncio.Event()
    release, expired = threading.Event(), threading.Event()
    def hold(message):
        assert message.message_id == 'a'
        loop.call_soon_threadsafe(entered.set)
        if not release.wait(3):
            expired.set()
        loop.call_soon_threadsafe(finished.set)
        return 100
    monkeypatch.setattr(estimator, '_estimate_message_tokens', hold)
    task = asyncio.create_task(check(a, 10))
    try:
        await asyncio.wait_for(entered.wait(), 4)
        assert not expired.is_set() and not task.done(), 'A count blocked the event loop'
        await asyncio.wait_for(check(b, 20), 1)
        assert not release.is_set()
        transport.assert_awaited_once()
        service._conversation_repository.save.assert_awaited_once_with(b)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        release.set()
        await asyncio.wait_for(finished.wait(), 2)
        assert split.call_count == 1 and a.state.last_context_usage is baseline
        service._conversation_repository.save.assert_awaited_once_with(b)
    finally:
        release.set()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
async def test_cloud_split_peer_completes_while_tail_is_held(monkeypatch):
    check, service, _, transport = _guard_fixture(monkeypatch)
    monkeypatch.setattr(compact, 'split_messages_for_openai_responses_compaction', split_messages_for_openai_responses_compaction)
    def conversation(key):
        c = Conversation(key, 'general', messages=[_make_msg('user', 2, key + '-old'),
                                                   _make_msg('assistant', 2, key + '-tail')])
        c.state.last_context_usage = {'context_window_used_tokens': 40, 'recorded_message_count': 2}
        return c
    a, b = conversation('A'), conversation('B')
    entered, finished = asyncio.Event(), asyncio.Event()
    release, expired = threading.Event(), threading.Event()
    loop = asyncio.get_running_loop()
    def count(message):
        if message.message_id == 'A-tail':
            loop.call_soon_threadsafe(entered.set)
            if not release.wait(3):
                expired.set()
            loop.call_soon_threadsafe(finished.set)
        return 1
    monkeypatch.setattr(compact, '_estimate_message_tokens', count)
    task = asyncio.create_task(check(a, 40))
    try:
        await asyncio.wait_for(entered.wait(), 4)
        assert not expired.is_set() and not task.done(), 'A split held the event loop'
        await asyncio.wait_for(check(b, 40), 1)
        assert not release.is_set()
        args = transport.await_args.kwargs
        assert args['to_compress_messages'] == b.messages[:1] and args['preserved_messages'] == b.messages[1:]
        service._conversation_repository.save.assert_awaited_once_with(b)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        release.set()
        await asyncio.wait_for(finished.wait(), 2)
        transport.assert_awaited_once()
        service._conversation_repository.save.assert_awaited_once_with(b)
    finally:
        release.set()
        await asyncio.gather(task, return_exceptions=True)
