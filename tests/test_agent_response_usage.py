"""Response accounting: real provider totals, media estimates and independent turns."""
import asyncio
import threading

import pytest

from agent_runtime.agent import agent_execution_engine as engine
from agent_runtime.conversation_message.message import context_token_estimator as estimator
from agent_runtime.conversation_message.message.models import AssistantMessage, Conversation, TextPart
from agent_runtime.llm_client.llm_request_models import LlmPromptResponse


def response(usage):
    return LlmPromptResponse(raw_response={}, assistant_message=AssistantMessage(source_provider='openai_responses', content=(TextPart('accepted'),)),
                             token_usage=usage, context_window_max=4096, provider_id='p', binding_id='b', model_id='m', model_alias='alias')


@pytest.mark.asyncio
@pytest.mark.parametrize('total', [None, 0, -1, 'invalid', 431])
async def test_response_accounting_preserves_total_media_and_metadata(monkeypatch, total):
    reply = response({} if total is None else {'total_tokens': total})
    conv = Conversation('a', 'general', messages=[reply.assistant_message])
    conv.state.audio_duration_seconds, conv.state.video_duration_seconds = 2.25, 3.75
    expected = 431 if total == 431 else estimator.estimate_full_context_tokens(conv)
    if total == 431:
        def no_worker(*args, **kwargs):
            pytest.fail('valid provider total must not schedule a worker')
        monkeypatch.setattr(engine, 'monitored_to_thread', no_worker)
        monkeypatch.setattr(estimator, '_estimate_message_tokens', no_worker)
    await engine._record_last_context_usage(conv, reply)
    assert conv.state.last_context_usage == {
        'token_usage': reply.token_usage, 'context_window_used_tokens': expected, 'context_window_max': 4096,
        'provider_id': 'p', 'binding_id': 'b', 'model_id': 'm', 'model_alias': 'alias', 'recorded_message_count': 1,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize('cancel', [False, True])
async def test_peer_finishes_before_estimate_and_late_worker_cannot_overwrite(monkeypatch, cancel):
    loop = asyncio.get_running_loop()
    reply, peer_reply = response({}), response({'total_tokens': 732})
    target = Conversation('A', 'general', messages=[reply.assistant_message])
    peer = Conversation('B', 'general', messages=[peer_reply.assistant_message])
    target.state.audio_duration_seconds = 1.25
    expected = estimator.estimate_full_context_tokens(target)
    old_usage = target.state.last_context_usage = {'context_window_used_tokens': 10}
    entered, returned = asyncio.Event(), asyncio.Event()
    release, watchdog = threading.Event(), threading.Event()
    original = estimator._estimate_message_tokens
    def hold(message):
        loop.call_soon_threadsafe(entered.set)
        if not release.wait(3):
            watchdog.set()
        try:
            return original(message)
        finally:
            loop.call_soon_threadsafe(returned.set)
    monkeypatch.setattr(estimator, '_estimate_message_tokens', hold)
    async def account(conv, result):
        await engine._record_last_context_usage(conv, result)
        return conv.state.last_context_usage
    a = asyncio.create_task(account(target, reply))
    try:
        await asyncio.wait_for(entered.wait(), 4)
        assert not watchdog.is_set() and not a.done(), 'native count held the event loop until watchdog expired'
        b = await asyncio.wait_for(account(peer, peer_reply), 1)
        assert b['context_window_used_tokens'] == 732 and not release.is_set()
        assert target.state.last_context_usage is old_usage
        target.messages.append(AssistantMessage(source_provider='openai_responses', content=(TextPart('new tail'),)))
        target.state.audio_duration_seconds = 20
        if cancel:
            a.cancel()
            with pytest.raises(asyncio.CancelledError):
                await a
        release.set()
        await asyncio.wait_for(returned.wait(), 2)
        if cancel:
            assert target.state.last_context_usage is old_usage
        else:
            recorded = await a
            assert (recorded['context_window_used_tokens'], recorded['recorded_message_count']) == (expected, 1)
    finally:
        release.set()
        await asyncio.gather(a, return_exceptions=True)
