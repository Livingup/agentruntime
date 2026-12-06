"""Tests for unified Conversation -> target protocol online token counting and fallback."""
from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from agent_runtime.conversation_message.message.models import (
    AgentDefinitionMessage,
    Conversation,
    TextPart,
    UserMessage,
)
from agent_runtime.llm_client.codex_sdk_protocol_client import CodexResponsesProtocolClient
from agent_runtime.llm_client.llm_protocol_clients import (
    AnthropicMessagesProtocolClient,
    GeminiGenerateContentProtocolClient,
    LlmRequestCancelled,
    OpenAIChatCompletionsProtocolClient,
    OpenAIResponsesProtocolClient,
    ZhipuChatCompletionsProtocolClient,
)
from agent_runtime.llm_client.llm_request_models import LlmTokenCountRequest
from agent_runtime.llm_client.llm_request_service import LlmRequestService
from agent_runtime.llm_client.pythonsdk_bridge.clients import (
    PythonSdkClaudeMessagesClient,
    PythonSdkGeminiStreamClient,
    PythonSdkOpenAIChatCompletionsClient,
    PythonSdkOpenAIResponsesClient,
    PythonSdkZhipuChatCompletionsClient,
)
from agent_runtime.llm_client.request_definitions import ResolvedRequestDefinitions
from agent_runtime.llm_model_registry.llm_model_registry_service import ResolvedLlmProviderModel
from agent_runtime.llm_model_registry.llm_provider_definition import LlmApiKey, LlmRetryPolicy


def _model(
    api_format: str,
    *,
    api_base_url: str = 'https://api.example.com',
    api_keys: tuple[LlmApiKey, ...] = (LlmApiKey(key='sk-primary', name='k1'),),
    provider_id: str = 'test_provider',
) -> ResolvedLlmProviderModel:
    sdk_platform = (
        'anthropic' if api_format == 'anthropic_messages'
        else 'gemini' if api_format == 'gemini_generate_content'
        else 'zhipu' if api_format == 'zhipu_chat_completions'
        else 'openai'
    )
    return ResolvedLlmProviderModel(
        provider_id=provider_id,
        binding_id='binding-1',
        model_id='model-1',
        model_alias='test-model',
        api_format=api_format,
        sdk_platform=sdk_platform,
        api_base_url=api_base_url,
        api_keys=api_keys,
        custom_headers={},
        retry=LlmRetryPolicy(),
        tool_choice=None,
        thinking=None,
        custom_request_params=None,
        context_window=400_000,
        max_output_tokens=8192,
        compression_threshold=350_000,
        supports_tool_calling=True,
        supports_structured_output=True,
        supported_input_modalities=('text', 'image', 'pdf'),
    )


def _conversation() -> Conversation:
    conv = Conversation(
        id='conv-count-test',
        general_system_prompt_template_id='runtime.general',
        tool_ids=('file_read',),
    )
    conv.append_message(AgentDefinitionMessage(agent_definition_id='software-builder-v2'))
    conv.append_message(UserMessage(content=[TextPart(text='Check count_tokens projection accuracy.')]))
    return conv


def _service(clients) -> LlmRequestService:
    resolver = SimpleNamespace(
        resolve=AsyncMock(
            return_value=ResolvedRequestDefinitions(
                instructions='System instructions',
                tools=({'type': 'function', 'name': 'file_read', 'parameters': {'type': 'object'}},),
                agent_definitions={'software-builder-v2': 'Builder def'},
                fingerprint='fp-1',
            )
        )
    )
    return LlmRequestService(
        protocol_clients=tuple(clients),
        resource_resolver=None,
        definition_resolver=resolver,
    )


@pytest.mark.parametrize(
    ('client_cls', 'api_format', 'expected_url_suffix', 'response_json', 'expected_tokens'),
    [
        (
            OpenAIResponsesProtocolClient,
            'openai_responses',
            '/responses/input_tokens',
            {'object': 'response.input_tokens', 'input_tokens': 123456},
            123456,
        ),
        (
            PythonSdkOpenAIResponsesClient,
            'openai_responses',
            '/responses/input_tokens',
            {'object': 'response.input_tokens', 'input_tokens': 123456},
            123456,
        ),
        (
            AnthropicMessagesProtocolClient,
            'anthropic_messages',
            '/v1/messages/count_tokens',
            {'input_tokens': 98765},
            98765,
        ),
        (
            PythonSdkClaudeMessagesClient,
            'anthropic_messages',
            '/v1/messages/count_tokens',
            {'input_tokens': 98765},
            98765,
        ),
        (
            GeminiGenerateContentProtocolClient,
            'gemini_generate_content',
            '/v1beta/models/test-model:countTokens',
            {'totalTokens': 54321},
            54321,
        ),
        (
            PythonSdkGeminiStreamClient,
            'gemini_generate_content',
            '/v1beta/models/test-model:countTokens',
            {'totalTokens': 54321},
            54321,
        ),
    ],
)
@pytest.mark.asyncio
async def test_count_tokens_calls_official_provider_endpoints_for_all_three_protocols(
    monkeypatch,
    client_cls,
    api_format,
    expected_url_suffix,
    response_json,
    expected_tokens,
):
    captured = []

    class FakeAsyncClient:
        def __init__(self, **_kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def post(self, url, *, content=None, headers=None):
            captured.append((url, json.loads(content.decode('utf-8')), dict(headers or {})))
            return httpx.Response(200, json=response_json)

    monkeypatch.setattr(httpx, 'AsyncClient', FakeAsyncClient)

    svc = _service([client_cls()])
    res = await svc.count_tokens(
        LlmTokenCountRequest(
            conversation=_conversation(),
            resolved_model=_model(api_format),
        )
    )
    assert res.measurement_source == 'provider_api'
    assert res.input_tokens == expected_tokens
    assert res.fallback_reason is None
    assert len(captured) == 1
    url, body, _headers = captured[0]
    assert expected_url_suffix in url
    if api_format == 'openai_responses':
        assert body['model'] == 'test-model'
        assert body['instructions'] == 'System instructions'
        assert body['tools']
        assert body['input']
    elif api_format == 'anthropic_messages':
        assert body['model'] == 'test-model'
        assert body['system']
        assert body['tools']
        assert body['messages']
    elif api_format == 'gemini_generate_content':
        assert 'generateContentRequest' in body
        gen_req = body['generateContentRequest']
        assert gen_req['model'] == 'models/test-model'
        assert gen_req['systemInstruction']
        assert gen_req['contents']


@pytest.mark.asyncio
async def test_count_tokens_rotates_api_keys_and_falls_back_when_all_fail(monkeypatch):
    seen_auth = []

    class FlakyClient:
        def __init__(self, **_kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def post(self, url, *, content=None, headers=None):
            auth = (headers or {}).get('Authorization', '')
            seen_auth.append(auth)
            if 'sk-bad' in auth:
                return httpx.Response(404, text='not found')
            return httpx.Response(200, json={'input_tokens': 44444})

    monkeypatch.setattr(httpx, 'AsyncClient', FlakyClient)
    svc = _service([OpenAIResponsesProtocolClient()])
    res = await svc.count_tokens(
        LlmTokenCountRequest(
            conversation=_conversation(),
            resolved_model=_model(
                'openai_responses',
                api_keys=(LlmApiKey(key='sk-bad'), LlmApiKey(key='sk-good')),
            ),
            fallback_overhead_tokens=500,
        )
    )
    assert res.measurement_source == 'provider_api'
    assert res.input_tokens == 44444
    assert seen_auth == ['Bearer sk-bad', 'Bearer sk-good']

    # Now make all keys fail -> smooth fallback to calibrated_local_estimate
    class BrokenClient(FlakyClient):
        async def post(self, url, *, content=None, headers=None):
            raise httpx.ReadTimeout('timed out')

    monkeypatch.setattr(httpx, 'AsyncClient', BrokenClient)
    res_fallback = await svc.count_tokens(
        LlmTokenCountRequest(
            conversation=_conversation(),
            resolved_model=_model('openai_responses'),
            fallback_overhead_tokens=1200,
        )
    )
    assert res_fallback.measurement_source == 'calibrated_local_estimate'
    assert res_fallback.input_tokens > 1200
    assert res_fallback.fallback_reason and 'ReadTimeout' in res_fallback.fallback_reason


@pytest.mark.parametrize(
    ('client_cls', 'api_format', 'provider_id'),
    [
        (OpenAIChatCompletionsProtocolClient, 'openai_chat_completions', 'test'),
        (ZhipuChatCompletionsProtocolClient, 'zhipu_chat_completions', 'test'),
        (PythonSdkOpenAIChatCompletionsClient, 'openai_chat_completions', 'test'),
        (PythonSdkZhipuChatCompletionsClient, 'zhipu_chat_completions', 'test'),
        (lambda: CodexResponsesProtocolClient(SimpleNamespace()), 'codex_responses', 'sub2api_codex'),
    ],
)
@pytest.mark.asyncio
async def test_count_tokens_falls_back_gracefully_for_protocols_without_remote_endpoint(
    client_cls, api_format, provider_id,
):
    svc = _service([client_cls()])
    res = await svc.count_tokens(
        LlmTokenCountRequest(
            conversation=_conversation(),
            resolved_model=_model(api_format, provider_id=provider_id),
            fallback_overhead_tokens=800,
        )
    )
    assert res.measurement_source == 'calibrated_local_estimate'
    assert res.input_tokens >= 800
    assert res.fallback_reason == f'endpoint_unsupported:{api_format}'


@pytest.mark.asyncio
async def test_count_tokens_respects_cancellation_checker():
    svc = _service([OpenAIResponsesProtocolClient()])
    with pytest.raises(LlmRequestCancelled):
        await svc.count_tokens(
            LlmTokenCountRequest(
                conversation=_conversation(),
                resolved_model=_model('openai_responses'),
                cancellation_checker=lambda: True,
            )
        )
