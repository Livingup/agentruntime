"""Tests for T2 finish_compaction online token gate, rejection loop, and restart recovery."""
from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from agent_runtime.communication.runtime_event_publisher import (
    NoopRuntimeEventPublisher,
    RuntimeCommunicationContext,
)
from agent_runtime.conversation_message.infrastructure.in_memory_conversation_repository import (
    InMemoryConversationRepository,
)
from agent_runtime.conversation_message.message.models import (
    AgentDefinitionMessage,
    AssistantMessage,
    Conversation,
    TextPart,
    ToolMessage,
    ToolUsePart,
    UserMessage,
)
from agent_runtime.focus_context.focus_service import FocusContextService
from agent_runtime.focus_context.models import FocusState
from agent_runtime.focus_context.t2_compactor import T2CompactorRunner
from agent_runtime.llm_client.llm_protocol_clients import LlmRequestCancelled
from agent_runtime.llm_client.llm_request_models import LlmPromptResponse, LlmTokenCountResult
from agent_runtime.tool.local_tool_factory import LocalToolFactory
from test_t2_compaction_protocol import _add_round, _finish_review, _focus, _resolve


CTX = RuntimeCommunicationContext(
    stream_id='stream-agent-task-task1',
    metadata={'task_id': 'task1', 'agent_instance_id': 'inst1'},
)


def _base_conv(cid: str = 'conv-main') -> Conversation:
    conv = Conversation(id=cid, general_system_prompt_template_id='runtime.general')
    conv.append_message(
        AgentDefinitionMessage(message_id='msg_def', agent_definition_id='software-builder-v2')
    )
    return conv


def _llm_resp(*parts):
    return LlmPromptResponse(
        assistant_message=AssistantMessage(content=list(parts), source_provider='openai_responses'),
        raw_response={},
    )


@pytest.mark.asyncio
async def test_finish_compaction_rejects_over_target_without_extra_user_msg_then_passes_and_writes_usage():
    conv = _base_conv()
    pid = _focus(conv, call_id='f-1')
    _add_round(conv, 'file_read', {'call_id': 'r-1', 'problem_id': pid}, output='noisy read ' * 40)
    _add_round(conv, 'file_read', {'call_id': 'r-2', 'problem_id': pid}, output='noisy read 2 ' * 40)
    _resolve(conv, pid, call_id='res-1', outcome='solved')
    conv.state.last_context_usage = {'context_window_used_tokens': 360_000, 'recorded_message_count': len(conv.messages)}
    repo = InMemoryConversationRepository()
    await repo.create(conv, task_id='task1', thread_id='t1', agent_id='software-builder-v2', agent_instance_id='inst1')

    repo = InMemoryConversationRepository()
    await repo.create(conv, task_id='task1', thread_id='t1', agent_id='software-builder-v2', agent_instance_id='inst1')

    round_num = 0

    async def send_prompt(req):
        nonlocal round_num
        round_num += 1
        if round_num == 1:
            # First finish attempt before doing any compression -> 240k > 150k -> rejected via ToolMessage
            return _llm_resp(ToolUsePart(tool_use_id='fin-1', name='finish_compaction', input=_finish_review()))
        if round_num == 2:
            # Verify no extra UserMessage was injected after finish rejection; the rejection is in ToolMessage
            assert isinstance(req.conversation.messages[-1], ToolMessage)
            assert req.conversation.messages[-1].results[0].is_error is True
            return _llm_resp(
                ToolUsePart(
                    tool_use_id='ew-1',
                    name='edit_work',
                    input={'edits': [{'op': 'delete_problem_work', 'problem_ids': [pid]}]},
                )
            )
        return _llm_resp(ToolUsePart(tool_use_id='fin-2', name='finish_compaction', input=_finish_review()))

    async def count_tokens(req):
        # Before deletion -> 240k; after deletion -> 118k
        has_reads = any(
            isinstance(m, AssistantMessage)
            and any(isinstance(p, ToolUsePart) and p.tool_use_id == 'r-1' for p in m.content)
            for m in req.conversation.messages
        )
        return LlmTokenCountResult(
            input_tokens=240_000 if has_reads else 118_000,
            measurement_source='provider_api',
            api_format='openai_responses',
        )

    llm = SimpleNamespace(send_prompt=send_prompt, count_tokens=count_tokens)
    runner = T2CompactorRunner(
        llm_request_service=llm,
        local_tool_gateway=LocalToolFactory.create(),
        llm_registry_gateway=None,
        runtime_gateway=None,
        conversation_repository=repo,
    )
    service = FocusContextService(
        repository=None,
        conversation_repository=repo,
        event_publisher=NoopRuntimeEventPublisher(),
        t2_runner=runner,
    )

    changed = await service.maybe_run_t2_compaction(
        conv,
        CTX,
        resolved_model=SimpleNamespace(api_format='openai_responses'),
        high_water_tokens=350_000,
        target_budget_tokens=180_000,
    )
    assert changed is True
    assert round_num == 3
    assert conv.state.last_context_usage['context_window_used_tokens'] == 118_000
    assert conv.state.last_context_usage['recorded_message_count'] == len(conv.messages)
    # Temporary T2 conversation deleted after commit
    assert await repo.list_by_task('task1') == [conv.id]
    state = FocusState.from_dict(conv.state.focus_state)
    assert state.active_t2_conversation_id is None
    assert state.active_t2_until_message_id is None


@pytest.mark.asyncio
async def test_finish_compaction_accepts_on_third_attempt_after_two_rejects():
    conv = _base_conv()
    _add_round(conv, 'file_read', {'call_id': 'r-only', 'problem_id': None}, output='data')

    attempts = 0

    async def send_prompt(_req):
        nonlocal attempts
        attempts += 1
        return _llm_resp(
            ToolUsePart(tool_use_id=f'fin-{attempts}', name='finish_compaction', input=_finish_review())
        )

    async def count_tokens(_req):
        return LlmTokenCountResult(
            input_tokens=220_000,
            measurement_source='provider_api',
            api_format='openai_responses',
        )

    runner = T2CompactorRunner(
        llm_request_service=SimpleNamespace(send_prompt=send_prompt, count_tokens=count_tokens),
        local_tool_gateway=LocalToolFactory.create(),
        llm_registry_gateway=None,
        runtime_gateway=None,
    )
    _, _, summary = await runner.run(
        conv,
        resolved_model=SimpleNamespace(api_format='openai_responses'),
        high_water_tokens=350_000,
        target_budget_tokens=180_000,
    )
    assert attempts == 3
    assert summary['finish_reject_count'] == 2
    assert summary['quality_status'] == 'over_target_below_high_water'
    assert summary['real_input_tokens'] == 220_000


@pytest.mark.asyncio
async def test_t2_interrupt_persists_session_and_resumes_after_restart_preserving_new_user_tail():
    conv = _base_conv('conv-restart')
    pid1 = _focus(conv, call_id='f-1', title='old issue')
    _add_round(conv, 'file_read', {'call_id': 'r-1', 'problem_id': pid1}, output='old log ' * 40)
    _resolve(conv, pid1, call_id='res-1', outcome='solved')
    conv.state.last_context_usage = {'context_window_used_tokens': 360_000, 'recorded_message_count': len(conv.messages)}
    repo = InMemoryConversationRepository()
    await repo.create(conv, task_id='task1', thread_id='t1', agent_id='software-builder-v2', agent_instance_id='inst1')

    repo = InMemoryConversationRepository()
    await repo.create(conv, task_id='task1', thread_id='t1', agent_id='software-builder-v2', agent_instance_id='inst1')

    # Phase 1: T2 runs round 1 (deletes pid1), then is interrupted before round 2 LLM call
    interrupt = {'flag': False}
    phase1_calls = 0

    async def send_phase1(_req):
        nonlocal phase1_calls
        phase1_calls += 1
        interrupt['flag'] = True
        return _llm_resp(
            ToolUsePart(
                tool_use_id='ew-p1',
                name='edit_work',
                input={'edits': [{'op': 'delete_problem_work', 'problem_ids': [pid1]}]},
            )
        )

    runner1 = T2CompactorRunner(
        llm_request_service=SimpleNamespace(
            send_prompt=send_phase1,
            count_tokens=AsyncMock(
                return_value=LlmTokenCountResult(input_tokens=110_000, measurement_source='provider_api', api_format='openai_responses')
            ),
        ),
        local_tool_gateway=LocalToolFactory.create(),
        llm_registry_gateway=None,
        runtime_gateway=None,
        conversation_repository=repo,
    )
    svc1 = FocusContextService(
        repository=None,
        conversation_repository=repo,
        event_publisher=NoopRuntimeEventPublisher(),
        t2_runner=runner1,
    )
    with pytest.raises(LlmRequestCancelled):
        await svc1.maybe_run_t2_compaction(
            conv,
            CTX,
            resolved_model=SimpleNamespace(api_format='openai_responses'),
            high_water_tokens=350_000,
            target_budget_tokens=180_000,
            cancellation_checker=lambda: interrupt['flag'],
        )
    assert phase1_calls == 1
    persisted_state = FocusState.from_dict(conv.state.focus_state)
    t2_cid = persisted_state.active_t2_conversation_id
    assert t2_cid is not None
    assert persisted_state.active_t2_until_message_id == conv.messages[-1].message_id

    # Simulate process restart + user opens agent and sends a new message U_new
    reloaded_conv = await repo.get('conv-restart')
    new_user_msg = UserMessage(message_id='msg_after_restart', content=[TextPart(text='Continue with new task!')])
    reloaded_conv.append_message(new_user_msg)
    await repo.save(reloaded_conv)

    phase2_seen_round_history = []

    async def send_phase2(req):
        # Resumed T2 must still see its previous round 1 tool result in its own conversation history!
        phase2_seen_round_history.append(len(req.conversation.messages))
        assert any(isinstance(m, ToolMessage) for m in req.conversation.messages)
        return _llm_resp(ToolUsePart(tool_use_id='fin-resume', name='finish_compaction', input=_finish_review()))

    async def count_phase2(req):
        # Preview must include both compressed prefix and U_new!
        assert any(m.message_id == 'msg_after_restart' for m in req.conversation.messages)
        return LlmTokenCountResult(
            input_tokens=95_000,
            measurement_source='provider_api',
            api_format='openai_responses',
        )

    runner2 = T2CompactorRunner(
        llm_request_service=SimpleNamespace(send_prompt=send_phase2, count_tokens=count_phase2),
        local_tool_gateway=LocalToolFactory.create(),
        llm_registry_gateway=None,
        runtime_gateway=None,
        conversation_repository=repo,
    )
    svc2 = FocusContextService(
        repository=None,
        conversation_repository=repo,
        event_publisher=NoopRuntimeEventPublisher(),
        t2_runner=runner2,
    )
    resumed = await svc2.maybe_run_t2_compaction(
        reloaded_conv,
        CTX,
        resolved_model=SimpleNamespace(api_format='openai_responses'),
        high_water_tokens=350_000,
        target_budget_tokens=180_000,
    )
    assert resumed is True
    assert len(phase2_seen_round_history) == 1
    # r-1 from pid1 was already deleted in phase 1 and preserved across restart; U_new stays at tail
    mids = [m.message_id for m in reloaded_conv.messages]
    assert mids[-1] == 'msg_after_restart'
    assert not any(
        isinstance(m, AssistantMessage)
        and any(isinstance(p, ToolUsePart) and p.tool_use_id == 'r-1' for p in m.content)
        for m in reloaded_conv.messages
    )
    assert reloaded_conv.state.last_context_usage['context_window_used_tokens'] == 95_000
    assert FocusState.from_dict(reloaded_conv.state.focus_state).active_t2_conversation_id is None
    with pytest.raises(KeyError):
        await repo.get(t2_cid)


@pytest.mark.asyncio
async def test_t2_resume_repairs_dangling_assistant_tool_call_from_crash():
    conv = _base_conv('conv-crash')
    conv.state.last_context_usage = {'context_window_used_tokens': 360_000, 'recorded_message_count': len(conv.messages)}
    repo = InMemoryConversationRepository()
    await repo.create(conv, task_id='task1', thread_id='t1', agent_id='software-builder-v2', agent_instance_id='inst1')
    repo = InMemoryConversationRepository()
    await repo.create(conv, task_id='task1', thread_id='t1', agent_id='software-builder-v2', agent_instance_id='inst1')

    # Simulate crash right after T2 AssistantMessage(ToolUsePart) saved, before ToolMessage written
    t2_conv = Conversation(id='conv_t2_crashed', general_system_prompt_template_id='runtime.general')
    t2_conv.append_message(AgentDefinitionMessage(agent_definition_id='context_compactor'))
    t2_conv.append_message(UserMessage(content=[TextPart(text='index')]))
    t2_conv.append_message(
        AssistantMessage(
            content=[ToolUsePart(tool_use_id='crashed-call', name='edit_work', input={'edits': []})],
            source_provider='openai_responses',
        )
    )
    from agent_runtime.focus_context.t2_compactor import T2StagingEditor
    editor = T2StagingEditor(conv, target_budget_tokens=180_000, high_water_tokens=350_000)
    editor.rounds = 1
    t2_conv.state.focus_state = editor.export_checkpoint(
        source_conversation_id=conv.id,
        until_message_id=conv.messages[-1].message_id,
    )
    await repo.create(t2_conv, task_id='task1', thread_id='t2:conv-crash', agent_id='context_compactor', agent_instance_id='t2:inst1')
    conv.state.focus_state = FocusState(
        active_t2_conversation_id=t2_conv.id,
        active_t2_until_message_id=conv.messages[-1].message_id,
    ).to_dict()
    await repo.save(conv)

    seen_repair = False

    async def send_after_crash(req):
        nonlocal seen_repair
        last = req.conversation.messages[-1]
        if isinstance(last, ToolMessage) and last.results[0].tool_use_id == 'crashed-call' and last.results[0].is_error:
            seen_repair = True
        return _llm_resp(ToolUsePart(tool_use_id='fin-ok', name='finish_compaction', input=_finish_review()))

    runner = T2CompactorRunner(
        llm_request_service=SimpleNamespace(
            send_prompt=send_after_crash,
            count_tokens=AsyncMock(
                return_value=LlmTokenCountResult(input_tokens=10_000, measurement_source='provider_api', api_format='openai_responses')
            ),
        ),
        local_tool_gateway=LocalToolFactory.create(),
        llm_registry_gateway=None,
        runtime_gateway=None,
        conversation_repository=repo,
    )
    svc = FocusContextService(
        repository=None,
        conversation_repository=repo,
        event_publisher=NoopRuntimeEventPublisher(),
        t2_runner=runner,
    )
    assert await svc.maybe_run_t2_compaction(
        conv, CTX, resolved_model=SimpleNamespace(api_format='openai_responses'),
    )
    assert seen_repair is True


@pytest.mark.asyncio
async def test_proportional_calibration_unifies_edit_feedback_and_180k_finish_gate():
    from agent_runtime.conversation_message.message.context_token_estimator import estimate_message_tokens

    conv = _base_conv('conv-prop-cal')
    pid1 = _focus(conv, call_id='f-c1', title='heavy step 1')
    _add_round(conv, 'file_read', {'call_id': 'r-c1', 'problem_id': pid1}, output='noisy payload ' * 600)
    _resolve(conv, pid1, call_id='res-c1', outcome='solved')
    pid2 = _focus(conv, call_id='f-c2', title='active step 2')
    _add_round(conv, 'file_read', {'call_id': 'r-c2', 'problem_id': pid2}, output='kept small')
    for idx in range(4):
        conv.append_message(AssistantMessage(content=[TextPart(text=f'tail {idx}')], source_provider='test'))

    local_entry = sum(estimate_message_tokens(m) for m in conv.messages)
    # Simulate provider usage = 360k (fixed=40k + scaled messages ~320k) while local_entry is smaller:
    # Old additive overhead would lock > 180k permanently; proportional calibration scales with deleted messages!
    conv.state.last_context_usage = {'context_window_used_tokens': 360_000, 'recorded_message_count': len(conv.messages)}
    repo = InMemoryConversationRepository()
    await repo.create(conv, task_id='task1', thread_id='t1', agent_id='software-builder-v2', agent_instance_id='inst1')

    observed_edit_receipt: dict[str, object] = {}

    async def send_prompt(req):
        if len(req.conversation.messages) and isinstance(req.conversation.messages[-1], ToolMessage):
            import json as _json
            text = ''.join(p.text for p in req.conversation.messages[-1].results[0].output if hasattr(p, 'text'))
            observed_edit_receipt.update(_json.loads(text))
            return _llm_resp(ToolUsePart(tool_use_id='fin-cal', name='finish_compaction', input=_finish_review()))
        return _llm_resp(
            ToolUsePart(
                tool_use_id='ew-cal',
                name='edit_work',
                input={'edits': [{'op': 'delete_problem_work', 'problem_ids': [pid1]}]},
            )
        )

    from agent_runtime.llm_client.llm_request_service import LlmRequestService
    from agent_runtime.llm_client.llm_protocol_clients import LlmProtocolClient

    class _UnsupportedClient(LlmProtocolClient):
        api_format = 'openai_chat_completions'
        async def request(self, **_kwargs):
            raise NotImplementedError

    llm_svc = LlmRequestService(
        protocol_clients=(_UnsupportedClient(),),
        resource_resolver=None,
        definition_resolver=SimpleNamespace(
            resolve=AsyncMock(return_value=SimpleNamespace(instructions='sys ' * 2000, tools=(), agent_definitions={'software-builder-v2': 'DEF'}, fingerprint='fp'))
        ),
    )
    llm_svc.send_prompt = send_prompt  # type: ignore[method-assign]
    llm_svc.estimate_fixed_tokens = AsyncMock(return_value=40_000)  # type: ignore[method-assign]

    runner = T2CompactorRunner(
        llm_request_service=llm_svc,
        local_tool_gateway=LocalToolFactory.create(),
        llm_registry_gateway=None,
        runtime_gateway=None,
        conversation_repository=repo,
    )
    svc = FocusContextService(
        repository=None,
        conversation_repository=repo,
        event_publisher=NoopRuntimeEventPublisher(),
        t2_runner=runner,
    )
    from test_llm_count_tokens import _model as _test_model
    changed = await svc.maybe_run_t2_compaction(
        conv,
        CTX,
        resolved_model=_test_model('openai_chat_completions', provider_id='opencode'),
        high_water_tokens=350_000,
        target_budget_tokens=180_000,
    )
    assert changed is True
    assert observed_edit_receipt['calibration_fixed_tokens'] == 40_000
    assert observed_edit_receipt['calibration_message_scale'] > 1.5
    assert observed_edit_receipt['estimated_total_tokens_after'] < 180_000
    assert observed_edit_receipt['budget_met'] is True
    assert conv.state.last_context_usage['context_window_used_tokens'] == observed_edit_receipt['estimated_total_tokens_after']
    assert local_entry > 0
