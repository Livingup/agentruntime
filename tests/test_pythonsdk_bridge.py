# -*- coding: utf-8 -*-
"""pythonsdk 桥接层与客户端适配器单元测试套件。"""
from __future__ import annotations

import asyncio
from unittest.mock import MagicMock

import pytest
from pythonsdk import (
    ExchangeCompleteWireContext,
    ErrorKind,
    LLMClientError,
    RequestWireContext,
    ResponseHeadersWireContext,
    ResponseCompleteEvent,
    ResponseStartEvent,
    TextDeltaEvent,
    ThinkingDeltaEvent,
    TokenUsage,
    ToolCallStartEvent,
)

from agent_runtime.llm_api_protocol import (
    API_FORMAT_ANTHROPIC_MESSAGES,
    API_FORMAT_GEMINI_GENERATE_CONTENT,
    API_FORMAT_OPENAI_CHAT_COMPLETIONS,
    API_FORMAT_OPENAI_RESPONSES,
    API_FORMAT_ZHIPU_CHAT_COMPLETIONS,
)
from agent_runtime.llm_client.llm_protocol_clients import (
    LlmHttpRequestError,
    LlmProviderResponseError,
    LlmRequestCancelled,
)
from agent_runtime.llm_client.pythonsdk_bridge import (
    CancellationBridge,
    PythonSdkClaudeMessagesClient,
    PythonSdkGeminiStreamClient,
    PythonSdkOpenAIChatCompletionsClient,
    PythonSdkOpenAIResponsesClient,
    PythonSdkZhipuChatCompletionsClient,
    RuntimeHttpTraceInspector,
    map_sdk_error_to_runtime_error,
)
from agent_runtime.llm_client.pythonsdk_bridge.clients import _consume_sdk_stream
from agent_runtime.llm_http_trace.models import LlmHttpTraceContext


def test_error_mapper_aborted():
    sdk_err = LLMClientError(
        kind=ErrorKind.ABORTED,
        message="Stream was aborted",
        is_retryable=False,
        attempt=1,
    )
    mapped = map_sdk_error_to_runtime_error(sdk_err)
    assert isinstance(mapped, LlmRequestCancelled)


def test_error_mapper_http_status_error():
    sdk_err = LLMClientError(
        kind=ErrorKind.SERVER_ERROR,
        status_code=500,
        raw_body='{"error": "Internal Error"}',
        message="500 Internal Error",
        is_retryable=True,
        attempt=1,
    )
    mapped = map_sdk_error_to_runtime_error(sdk_err)
    assert isinstance(mapped, LlmHttpRequestError)
    assert mapped.status_code == 500
    assert mapped.response_text == '{"error": "Internal Error"}'


def test_error_mapper_network_or_protocol_error():
    sdk_err = LLMClientError(
        kind=ErrorKind.NETWORK_ERROR,
        message="Connection reset",
        is_retryable=True,
        attempt=1,
    )
    mapped = map_sdk_error_to_runtime_error(sdk_err)
    assert isinstance(mapped, LlmProviderResponseError)


def test_cancellation_bridge_initial_cancelled():
    bridge = CancellationBridge(cancellation_checker=lambda: True)
    assert bridge.token.is_cancelled is True


@pytest.mark.asyncio
async def test_cancellation_bridge_watchdog():
    cancelled_flag = False

    def checker():
        return cancelled_flag

    bridge = CancellationBridge(cancellation_checker=checker, poll_interval_seconds=0.01)
    assert bridge.token.is_cancelled is False

    bridge.start_watchdog()
    cancelled_flag = True
    await asyncio.sleep(0.05)
    assert bridge.token.is_cancelled is True
    bridge.stop_watchdog()


def test_trace_inspector_lifecycle_callbacks():
    mock_trace_service = MagicMock()
    mock_trace_service.enabled = True
    trace_context = LlmHttpTraceContext(
        llm_request_id="req-123",
        llm_call_id="call-123",
        provider_id="test-provider",
        binding_id="test-binding",
        model_id="test-model",
        model_alias="test-alias",
        api_format="openai_chat_completions",
    )

    inspector = RuntimeHttpTraceInspector(mock_trace_service, trace_context, is_stream=True)
    assert inspector.enabled is True

    # 1. on_request
    req_ctx = RequestWireContext(
        trace_id="trace-1",
        attempt=1,
        provider="openai",
        timestamp_ms=1000,
        method="POST",
        url="https://api.openai.com/v1/chat/completions",
        headers={"Content-Type": "application/json"},
        body_object={"model": "gpt-4o"},
        raw_body='{"model": "gpt-4o"}',
    )
    inspector.on_request(req_ctx)
    mock_trace_service.record_started.assert_called_once()

    # 2. on_response_headers
    resp_ctx = ResponseHeadersWireContext(
        trace_id="trace-1",
        attempt=1,
        provider="openai",
        timestamp_ms=1050,
        status=200,
        status_text="OK",
        headers={"content-type": "text/event-stream"},
        ttfb_ms=50,
    )
    inspector.on_response_headers(resp_ctx)

    # 3. on_exchange_complete
    complete_ctx = ExchangeCompleteWireContext(
        trace_id="trace-1",
        attempt=1,
        provider="openai",
        timestamp_ms=1200,
        outcome="completed",
        duration_ms=200,
        raw_response_body="data: [DONE]\n\n",
    )
    inspector.on_exchange_complete(complete_ctx)
    mock_trace_service.record_completed.assert_called_once()


def test_client_api_formats():
    assert PythonSdkOpenAIChatCompletionsClient().api_format == API_FORMAT_OPENAI_CHAT_COMPLETIONS
    assert PythonSdkZhipuChatCompletionsClient().api_format == API_FORMAT_ZHIPU_CHAT_COMPLETIONS
    assert PythonSdkClaudeMessagesClient().api_format == API_FORMAT_ANTHROPIC_MESSAGES
    assert PythonSdkGeminiStreamClient().api_format == API_FORMAT_GEMINI_GENERATE_CONTENT
    assert PythonSdkOpenAIResponsesClient().api_format == API_FORMAT_OPENAI_RESPONSES


@pytest.mark.asyncio
async def test_consume_sdk_stream_event_mapping():
    # Mock an SDK client that yields standard events
    class MockSdkClient:
        async def stream(self, req, options):
            yield ResponseStartEvent(trace_id="t1", attempt=1, response_id="resp-1", model="gpt-4o")
            yield ThinkingDeltaEvent(block_index=0, delta="thinking step 1")
            yield TextDeltaEvent(block_index=0, delta="Hello ")
            yield TextDeltaEvent(block_index=0, delta="World")
            yield ToolCallStartEvent(block_index=1, call_id="call-1", name="search_docs", tool_type="function")
            yield ResponseCompleteEvent(
                response_id="resp-1",
                stop_reason="stop",
                usage=TokenUsage(input_tokens=10, output_tokens=20, total_tokens=30),
                output=[{"role": "assistant", "content": "Hello World"}],
            )

    emitted_events = []

    async def mock_handler(event):
        emitted_events.append(event)

    cancel_bridge = CancellationBridge()
    trace_inspector = RuntimeHttpTraceInspector(None, None)

    output, usage = await _consume_sdk_stream(
        MockSdkClient(),
        {},
        cancel_bridge=cancel_bridge,
        trace_inspector=trace_inspector,
        stream_event_handler=mock_handler,
    )

    event_types = [e["event_type"] for e in emitted_events]
    assert "llm.response.stream.started" in event_types
    assert "llm.thinking.delta" in event_types
    assert "llm.content.delta" in event_types
    assert "llm.tool_call.started" in event_types
    assert "llm.response.stream.completed" in event_types
    assert usage.input_tokens == 10
    assert usage.output_tokens == 20


@pytest.mark.asyncio
async def test_openai_responses_client_request_construction(monkeypatch):
    from unittest.mock import AsyncMock
    from agent_runtime.conversation_message.message.openai_protocol import OpenAIRenderResult
    from agent_runtime.llm_model_registry.llm_model_registry_service import ResolvedLlmProviderModel
    from pythonsdk import OpenAIResponsesRequest

    client = PythonSdkOpenAIResponsesClient()
    captured_req = []

    async def fake_consume(sdk_client, sdk_req, **kwargs):
        captured_req.append(sdk_req)
        return [{"role": "assistant", "content": "test output"}], None

    monkeypatch.setattr("agent_runtime.llm_client.pythonsdk_bridge.clients._consume_sdk_stream", fake_consume)

    resolved_model = MagicMock()
    resolved_model.provider_id = "openai-provider"
    resolved_model.binding_id = "openai-binding"
    resolved_model.model_id = "gpt-6-astra"
    resolved_model.model_alias = "gpt-6-astra"
    resolved_model.api_base_url = "https://api.openai.com/v1"
    resolved_model.api_format = API_FORMAT_OPENAI_RESPONSES
    resolved_model.max_output_tokens = 4096
    resolved_model.custom_headers = {"X-Test": "Val"}

    rendered_messages = OpenAIRenderResult(
        input=[{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "hello"}]}],
        prompt_cache_key="cache_k_123",
        prompt_cache_options={"mode": "explicit", "ttl": "30m"},
        include=["reasoning.encrypted_content"],
    )

    tools = (
        {"type": "function", "name": "test_tool", "description": "test", "parameters": {}},
    )

    res = await client.request(
        resolved_model=resolved_model,
        rendered_messages=rendered_messages,
        system_prompt="system instructions",
        tools=tools,
        request_params={"temperature": 0.7, "include": ["web_search_call.results"]},
        api_key="sk-test",
    )

    assert len(captured_req) == 1
    req: OpenAIResponsesRequest = captured_req[0]
    assert req.model == "gpt-6-astra"
    assert req.instructions == "system instructions"
    assert req.tools == list(tools)
    assert req.parallel_tool_calls is True
    assert req.prompt_cache_key == "cache_k_123"
    assert req.prompt_cache_options == {"mode": "explicit", "ttl": "30m"}
    assert "reasoning.encrypted_content" in req.include
    assert "web_search_call.results" in req.include
    assert req.extra_fields.get("temperature") == 0.7
    assert res["output"] == [{"role": "assistant", "content": "test output"}]


@pytest.mark.asyncio
async def test_openai_chat_completions_client_request_construction(monkeypatch):
    from agent_runtime.conversation_message.message.openai_chat_protocol import OpenAIChatRenderResult
    from pythonsdk import OpenAIChatCompletionsRequest

    client = PythonSdkOpenAIChatCompletionsClient()
    captured_req = []
    captured_config = []

    async def fake_consume(sdk_client, sdk_req, **kwargs):
        captured_req.append(sdk_req)
        captured_config.append(sdk_client._config)
        usage = TokenUsage(
            input_tokens=15,
            output_tokens=25,
            reasoning_tokens=5,
            cache_read_input_tokens=10,
            total_tokens=45,
        )
        return [{"role": "assistant", "content": "hello chat"}], usage

    monkeypatch.setattr("agent_runtime.llm_client.pythonsdk_bridge.clients._consume_sdk_stream", fake_consume)

    resolved_model = MagicMock()
    resolved_model.model_alias = "gpt-4o"
    resolved_model.api_base_url = "https://api.openai.com/v1/chat/completions"
    resolved_model.max_output_tokens = 2048
    resolved_model.custom_headers = {}

    rendered_messages = OpenAIChatRenderResult(
        messages=[{"role": "user", "content": "hi"}],
    )
    tools = ({"type": "function", "function": {"name": "calc", "parameters": {}}},)

    res = await client.request(
        resolved_model=resolved_model,
        rendered_messages=rendered_messages,
        system_prompt="you are an assistant",
        tools=tools,
        request_params={"stream": True, "temperature": 0.5},
        api_key="sk-test",
    )

    req: OpenAIChatCompletionsRequest = captured_req[0]
    assert req.model == "gpt-4o"
    assert req.max_tokens == 2048
    assert req.messages[0] == {"role": "system", "content": "you are an assistant"}
    assert req.messages[1] == {"role": "user", "content": "hi"}
    assert req.tools == list(tools)
    assert req.parallel_tool_calls is True
    assert "stream" not in req.extra_fields
    assert req.extra_fields["temperature"] == 0.5

    # Check base_url normalization: trailing /chat/completions stripped
    assert captured_config[0].base_url == "https://api.openai.com/v1"

    # Check token usage mapping
    assert res["usage"]["prompt_tokens_details"]["cached_tokens"] == 10
    assert res["usage"]["completion_tokens_details"]["reasoning_tokens"] == 5


@pytest.mark.asyncio
async def test_claude_messages_client_request_construction(monkeypatch):
    from agent_runtime.conversation_message.message.claude_protocol import ClaudeRenderResult
    from pythonsdk import ClaudeMessagesRequest

    client = PythonSdkClaudeMessagesClient()
    captured_req = []
    captured_config = []

    async def fake_consume(sdk_client, sdk_req, **kwargs):
        captured_req.append(sdk_req)
        captured_config.append(sdk_client._config)
        usage = TokenUsage(
            input_tokens=20,
            output_tokens=30,
            cache_read_input_tokens=15,
            cache_creation_input_tokens=5,
            total_tokens=70,
        )
        return [{"type": "text", "text": "claude response"}], usage

    monkeypatch.setattr("agent_runtime.llm_client.pythonsdk_bridge.clients._consume_sdk_stream", fake_consume)

    resolved_model = MagicMock()
    resolved_model.model_alias = "claude-3-7-sonnet-20250219"
    resolved_model.api_base_url = "https://api.anthropic.com"  # Missing /v1
    resolved_model.max_output_tokens = 4096
    resolved_model.custom_headers = {}

    rendered_messages = ClaudeRenderResult(
        messages=[{"role": "user", "content": "hello claude"}],
        applied_cache_breakpoint_indexes=[],
    )
    tools = ({"name": "fetch_data", "description": "fetches data", "input_schema": {}},)

    res = await client.request(
        resolved_model=resolved_model,
        rendered_messages=rendered_messages,
        system_prompt="claude instructions",
        tools=tools,
        request_params={"stream": True, "thinking": {"type": "enabled", "budget_tokens": 1024}},
        api_key="ant-key",
    )

    req: ClaudeMessagesRequest = captured_req[0]
    assert req.model == "claude-3-7-sonnet-20250219"
    assert req.max_tokens == 4096
    assert req.thinking == {"type": "enabled", "budget_tokens": 1024}
    assert req.system == [{"type": "text", "text": "claude instructions", "cache_control": {"type": "ephemeral"}}]
    assert len(req.tools) == 1
    assert req.tools[0]["cache_control"] == {"type": "ephemeral"}

    # Base URL should be normalized to https://api.anthropic.com/v1
    assert captured_config[0].base_url == "https://api.anthropic.com/v1"

    # Token usage correctly reported
    assert res["usage"]["cache_read_input_tokens"] == 15
    assert res["usage"]["cache_creation_input_tokens"] == 5


@pytest.mark.asyncio
async def test_gemini_stream_client_request_construction(monkeypatch):
    from agent_runtime.conversation_message.message.gemini_protocol import GeminiRenderResult
    from pythonsdk import GeminiStreamRequest

    client = PythonSdkGeminiStreamClient()
    captured_req = []
    captured_config = []

    async def fake_consume(sdk_client, sdk_req, **kwargs):
        captured_req.append(sdk_req)
        captured_config.append(sdk_client._config)
        usage = TokenUsage(
            input_tokens=100,
            output_tokens=50,
            reasoning_tokens=20,
            cache_read_input_tokens=40,
            total_tokens=170,
            raw_usage={"groundingMetadata": {"webSearchQueries": ["google query"]}},
        )
        return {"role": "model", "parts": [{"text": "gemini answer"}]}, usage

    monkeypatch.setattr("agent_runtime.llm_client.pythonsdk_bridge.clients._consume_sdk_stream", fake_consume)

    resolved_model = MagicMock()
    resolved_model.model_alias = "gemini-2.5-flash"
    resolved_model.api_base_url = "https://generativelanguage.googleapis.com"  # Missing /v1beta
    resolved_model.max_output_tokens = 8192
    resolved_model.custom_headers = {}

    rendered_messages = GeminiRenderResult(
        contents=[{"role": "user", "parts": [{"text": "search something"}]}],
        cached_content="cached_123",
    )
    tools = ({"name": "google_search", "description": "search tool"},)

    res = await client.request(
        resolved_model=resolved_model,
        rendered_messages=rendered_messages,
        system_prompt="gemini instruction",
        tools=tools,
        request_params={"temperature": 0.2, "top_p": 0.95, "stream": True},
        api_key="gemini-key",
    )

    req: GeminiStreamRequest = captured_req[0]
    assert req.model == "gemini-2.5-flash"
    assert req.cachedContent == "cached_123"
    assert req.systemInstruction == {"parts": [{"text": "gemini instruction"}]}

    # Check generationConfig has maxOutputTokens, temperature, topP
    assert req.generationConfig["maxOutputTokens"] == 8192
    assert req.generationConfig["temperature"] == 0.2
    assert req.generationConfig["topP"] == 0.95

    # Check tools have functionDeclarations
    assert "functionDeclarations" in req.tools[0]
    assert req.tools[0]["functionDeclarations"][0]["name"] == "google_search"

    # Base URL should be normalized to https://generativelanguage.googleapis.com/v1beta
    assert captured_config[0].base_url == "https://generativelanguage.googleapis.com/v1beta"

    # Check token usage & groundingMetadata mapping
    assert res["usageMetadata"]["cachedContentTokenCount"] == 40
    assert res["usageMetadata"]["thoughtsTokenCount"] == 20
    assert "groundingMetadata" in res["candidates"][0]


