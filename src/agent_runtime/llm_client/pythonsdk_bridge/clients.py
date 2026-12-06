# -*- coding: utf-8 -*-
"""基于 pythonsdk 的 agentruntime 南向协议客户端适配器实现。"""
from __future__ import annotations

import asyncio
import copy
import inspect
import json
import logging
import urllib.parse
from dataclasses import asdict, is_dataclass
from typing import Any, Awaitable, Callable, Sequence

from pythonsdk import (
    BaseProtocolClient,
    ClaudeMessagesClient,
    ClaudeMessagesRequest,
    ClientConfig,
    GeminiStreamClient,
    GeminiStreamRequest,
    HttpInspector,
    OpenAIChatCompletionsClient,
    OpenAIChatCompletionsRequest,
    OpenAIResponsesClient,
    OpenAIResponsesRequest,
    RequestOptions,
    ResponseHeadersWireContext,
    RetryPolicy,
    TransportTimeouts,
)
from pythonsdk.base_client import to_serializable_dict

from agent_runtime.conversation_message.message.claude_protocol import ClaudeRenderResult
from agent_runtime.conversation_message.message.gemini_protocol import GeminiRenderResult
from agent_runtime.conversation_message.message.openai_chat_protocol import OpenAIChatRenderResult
from agent_runtime.conversation_message.message.openai_protocol import OpenAIRenderResult
from agent_runtime.conversation_message.message.zhipu_protocol import ZhipuChatRenderResult
from agent_runtime.llm_api_protocol import (
    API_FORMAT_ANTHROPIC_MESSAGES,
    API_FORMAT_GEMINI_GENERATE_CONTENT,
    API_FORMAT_OPENAI_CHAT_COMPLETIONS,
    API_FORMAT_OPENAI_RESPONSES,
    API_FORMAT_ZHIPU_CHAT_COMPLETIONS,
)
from agent_runtime.llm_client.llm_protocol_clients import (
    CancellationChecker,
    LlmProviderResponseError,
    LlmRequestCancelled,
    StreamEventHandler,
    _count_anthropic_messages_tokens,
    _count_gemini_tokens,
    _count_openai_responses_tokens,
)
from agent_runtime.llm_client.provider_admission import parse_retry_after_seconds
from agent_runtime.llm_client.settings_repository import aresolve_llm_response_header_timeout_seconds
from agent_runtime.llm_http_trace.models import LlmHttpTraceContext
from agent_runtime.llm_http_trace.service import LlmHttpTraceService
from agent_runtime.llm_model_registry.llm_model_registry_service import ResolvedLlmProviderModel

from .cancellation_bridge import CancellationBridge
from .error_mapper import map_sdk_error_to_runtime_error
from .trace_inspector import RuntimeHttpTraceInspector

logger = logging.getLogger(__name__)


async def _build_transport_timeouts() -> TransportTimeouts:
    """按本次尝试的环境覆盖或异步读取的设置构造传输超时。"""
    timeout_seconds = await aresolve_llm_response_header_timeout_seconds()
    timeout_ms = int(max(1.0, timeout_seconds) * 1000)
    return TransportTimeouts(
        connect_timeout_ms=15000,
        response_header_timeout_ms=timeout_ms,
        stream_idle_timeout_ms=120000,
    )


async def _emit_stream_event(
    handler: StreamEventHandler | None,
    event_type: str,
    payload: dict[str, Any],
) -> None:
    """向上层生命周期观察器分发语义流事件。"""
    if handler is None:
        return
    res = handler({"event_type": event_type, "payload": payload})
    if inspect.isawaitable(res):
        await res


class _RetryAfterInspector(HttpInspector):
    """Keep only the explicit Retry-After. SDK error hints can also originate from unrelated reset headers."""

    def __init__(self) -> None:
        self.seconds: float | None = None

    def on_response_headers(self, ctx: ResponseHeadersWireContext) -> None:
        if ctx.status >= 400:
            header = next((value for name, value in ctx.headers.items() if name.lower() == "retry-after"), None)
            self.seconds = parse_retry_after_seconds(header)


async def _consume_sdk_stream(
    sdk_client: BaseProtocolClient[Any, Any, Any],
    sdk_request: Any,
    *,
    cancel_bridge: CancellationBridge,
    trace_inspector: RuntimeHttpTraceInspector,
    stream_event_handler: StreamEventHandler | None,
    custom_body_json: str | None = None,
    response_metadata: dict[str, Any] | None = None,
) -> tuple[Any, Any]:
    """统一消费 pythonsdk 流式生命周期事件，并映射为 agentruntime 内部语义流。"""
    retry_after = _RetryAfterInspector()
    inspectors: list[HttpInspector] = [retry_after]
    if trace_inspector.enabled:
        inspectors.append(trace_inspector)
    options = RequestOptions(
        cancel_token=cancel_bridge.token,
        custom_body_json=custom_body_json,
        inspectors=inspectors,
        retry_policy=RetryPolicy(max_attempts=1, retry_on_mid_stream_error=False),
    )

    cancel_bridge.start_watchdog()
    stream_started_emitted = False
    final_output: Any = None
    final_usage: Any = None
    event_count = 0
    stream = None

    try:
        cancel_bridge.check_and_cancel_if_needed()
        stream = sdk_client.stream(sdk_request, options)
        async for ev in stream:
            cancel_bridge.check_and_cancel_if_needed()
            event_count += 1

            if not stream_started_emitted and ev.type in (
                "response_start",
                "thinking_start",
                "text_start",
                "tool_call_start",
            ):
                stream_started_emitted = True
                await _emit_stream_event(
                    stream_event_handler,
                    "llm.response.stream.started",
                    {"content_type": "text/event-stream"},
                )

            if ev.type == "thinking_start":
                await _emit_stream_event(
                    stream_event_handler,
                    "llm.thinking.started",
                    {"part_id": str(getattr(ev, "block_index", 0))},
                )
            elif ev.type == "thinking_delta":
                await _emit_stream_event(
                    stream_event_handler,
                    "llm.thinking.delta",
                    {"delta": ev.delta, "text_delta": ev.delta},
                )
            elif ev.type == "thinking_stop":
                await _emit_stream_event(
                    stream_event_handler,
                    "llm.thinking.completed",
                    {
                        "part_id": str(getattr(ev, "block_index", 0)),
                        "text": getattr(ev, "text", ""),
                    },
                )
            elif ev.type == "text_start":
                await _emit_stream_event(
                    stream_event_handler,
                    "llm.content.started",
                    {"part_id": str(getattr(ev, "block_index", 0))},
                )
            elif ev.type == "text_delta":
                await _emit_stream_event(
                    stream_event_handler,
                    "llm.content.delta",
                    {"delta": ev.delta, "text_delta": ev.delta},
                )
            elif ev.type == "text_stop":
                await _emit_stream_event(
                    stream_event_handler,
                    "llm.content.completed",
                    {
                        "part_id": str(getattr(ev, "block_index", 0)),
                        "text": getattr(ev, "text", ""),
                    },
                )
            elif ev.type == "tool_call_start":
                await _emit_stream_event(
                    stream_event_handler,
                    "llm.tool_call.started",
                    {
                        "tool_call_id": ev.call_id,
                        "tool_name": ev.name,
                        "index": getattr(ev, "block_index", 0),
                    },
                )
            elif ev.type == "tool_call_delta":
                await _emit_stream_event(
                    stream_event_handler,
                    "llm.tool_call.arguments.delta",
                    {
                        "tool_call_id": ev.call_id,
                        "delta": ev.arguments_delta,
                        "arguments_delta": ev.arguments_delta,
                    },
                )
            elif ev.type == "tool_call_stop":
                await _emit_stream_event(
                    stream_event_handler,
                    "llm.tool_call.completed",
                    {
                        "tool_call_id": ev.call_id,
                        "tool_name": ev.name,
                        "arguments": getattr(ev, "arguments_raw", "{}"),
                    },
                )
            elif ev.type == "response_complete":
                final_output = ev.output
                final_usage = ev.usage
                if response_metadata is not None:
                    response_metadata["response_id"] = ev.response_id
                    response_metadata["stop_reason"] = ev.stop_reason

        if not stream_started_emitted:
            await _emit_stream_event(
                stream_event_handler,
                "llm.response.stream.started",
                {"content_type": "text/event-stream"},
            )

        await _emit_stream_event(
            stream_event_handler,
            "llm.response.stream.completed",
            {"event_count": event_count},
        )
        return final_output, final_usage
    except asyncio.CancelledError:
        cancel_bridge.token.cancel("LLM stream consumer cancelled.")
        try:
            abort = getattr(stream_event_handler, "abort", None)
            if abort is not None:
                await abort()
        finally:
            close = getattr(stream, "aclose", None)
            if close is not None:
                try:
                    await close()
                except Exception:
                    logger.warning("Failed to close cancelled LLM stream", exc_info=True)
        raise
    except Exception as exc:
        mapped = map_sdk_error_to_runtime_error(exc, retry_after_seconds=retry_after.seconds)
        await _emit_stream_event(
            stream_event_handler,
            "llm.response.stream.failed",
            {
                "event_count": event_count,
                "error_type": mapped.__class__.__name__,
                "error_message": str(mapped),
            },
        )
        raise mapped from None
    finally:
        cancel_bridge.stop_watchdog()


class PythonSdkOpenAIChatCompletionsClient:
    """基于 pythonsdk 的 OpenAI Chat Completions API 协议客户端。"""

    @property
    def api_format(self) -> str:
        return API_FORMAT_OPENAI_CHAT_COMPLETIONS

    async def request(
        self,
        *,
        resolved_model: ResolvedLlmProviderModel,
        rendered_messages: Any,
        system_prompt: str | None,
        tools: tuple[dict[str, Any], ...],
        request_params: dict[str, Any],
        api_key: str | None,
        stream_event_handler: StreamEventHandler | None = None,
        http_trace_service: LlmHttpTraceService | None = None,
        http_trace_context: LlmHttpTraceContext | None = None,
        cancellation_checker: CancellationChecker | None = None,
    ) -> Any:
        if not isinstance(rendered_messages, OpenAIChatRenderResult):
            raise TypeError("openai_chat_completions 渲染结果类型不正确。")

        messages = list(rendered_messages.messages)
        if system_prompt:
            messages.insert(0, {"role": "system", "content": system_prompt})

        params = dict(request_params)
        params.pop("stream", None)
        max_tokens = params.pop("max_tokens", resolved_model.max_output_tokens)
        parallel_tool_calls = params.pop("parallel_tool_calls", True) if tools else None

        base_url = (resolved_model.api_base_url or "").rstrip("/")
        if base_url.endswith("/chat/completions"):
            base_url = base_url[:-len("/chat/completions")].rstrip("/")

        sdk_req = OpenAIChatCompletionsRequest(
            model=resolved_model.model_alias,
            messages=messages,
            max_tokens=max_tokens,
            tools=list(tools) if tools else None,
            parallel_tool_calls=parallel_tool_calls,
            extra_fields=params,
        )

        config = ClientConfig(
            api_key=api_key or "",
            base_url=base_url or None,
            custom_headers=resolved_model.custom_headers,
            timeouts=await _build_transport_timeouts(),
            retry_policy=RetryPolicy(max_attempts=1, retry_on_mid_stream_error=False),
        )
        client = OpenAIChatCompletionsClient(config)
        cancel_bridge = CancellationBridge(cancellation_checker)
        trace_inspector = RuntimeHttpTraceInspector(http_trace_service, http_trace_context, is_stream=True)

        output, usage = await _consume_sdk_stream(
            client,
            sdk_req,
            cancel_bridge=cancel_bridge,
            trace_inspector=trace_inspector,
            stream_event_handler=stream_event_handler,
        )

        first_msg = output[0] if (isinstance(output, Sequence) and output) else {}
        usage_dict = to_serializable_dict(usage) if usage else {}

        return {
            "choices": [{"index": 0, "message": to_serializable_dict(first_msg)}],
            "usage": {
                "prompt_tokens": usage_dict.get("input_tokens", 0),
                "completion_tokens": usage_dict.get("output_tokens", 0),
                "total_tokens": usage_dict.get("total_tokens", 0),
                "prompt_tokens_details": {"cached_tokens": usage_dict.get("cache_read_input_tokens", 0)},
                "completion_tokens_details": {"reasoning_tokens": usage_dict.get("reasoning_tokens", 0)},
            },
        }

    async def count_tokens(
        self,
        *,
        resolved_model: ResolvedLlmProviderModel,
        rendered_messages: Any,
        system_prompt: str | None,
        tools: tuple[dict[str, Any], ...],
        request_params: dict[str, Any],
        api_key: str | None,
        cancellation_checker: CancellationChecker | None = None,
    ) -> int | None:
        del resolved_model, rendered_messages, system_prompt, tools, request_params, api_key, cancellation_checker
        return None


class PythonSdkZhipuChatCompletionsClient:
    """基于 pythonsdk 的智谱 GLM Chat Completions API 协议客户端。"""

    @property
    def api_format(self) -> str:
        return API_FORMAT_ZHIPU_CHAT_COMPLETIONS

    async def request(
        self,
        *,
        resolved_model: ResolvedLlmProviderModel,
        rendered_messages: Any,
        system_prompt: str | None,
        tools: tuple[dict[str, Any], ...],
        request_params: dict[str, Any],
        api_key: str | None,
        stream_event_handler: StreamEventHandler | None = None,
        http_trace_service: LlmHttpTraceService | None = None,
        http_trace_context: LlmHttpTraceContext | None = None,
        cancellation_checker: CancellationChecker | None = None,
    ) -> Any:
        if not isinstance(rendered_messages, ZhipuChatRenderResult):
            raise TypeError("zhipu_chat_completions 渲染结果类型不正确。")

        messages = list(rendered_messages.messages)
        if system_prompt:
            messages.insert(0, {"role": "system", "content": system_prompt})

        params = dict(request_params)
        params.pop("stream", None)
        max_tokens = params.pop("max_tokens", resolved_model.max_output_tokens)
        parallel_tool_calls = params.pop("parallel_tool_calls", True) if tools else None
        params.setdefault("thinking", {"type": "enabled", "clear_thinking": False})
        if tools:
            params.setdefault("tool_stream", True)

        base_url = (resolved_model.api_base_url or "").rstrip("/")
        if base_url.endswith("/chat/completions"):
            base_url = base_url[:-len("/chat/completions")].rstrip("/")

        sdk_req = OpenAIChatCompletionsRequest(
            model=resolved_model.model_alias,
            messages=messages,
            max_tokens=max_tokens,
            tools=list(tools) if tools else None,
            parallel_tool_calls=parallel_tool_calls,
            extra_fields=params,
        )

        config = ClientConfig(
            api_key=api_key or "",
            base_url=base_url or None,
            custom_headers=resolved_model.custom_headers,
            timeouts=await _build_transport_timeouts(),
            retry_policy=RetryPolicy(max_attempts=1, retry_on_mid_stream_error=False),
        )
        client = OpenAIChatCompletionsClient(config)
        cancel_bridge = CancellationBridge(cancellation_checker)
        trace_inspector = RuntimeHttpTraceInspector(http_trace_service, http_trace_context, is_stream=True)

        output, usage = await _consume_sdk_stream(
            client,
            sdk_req,
            cancel_bridge=cancel_bridge,
            trace_inspector=trace_inspector,
            stream_event_handler=stream_event_handler,
        )

        first_msg = output[0] if (isinstance(output, Sequence) and output) else {}
        usage_dict = to_serializable_dict(usage) if usage else {}

        return {
            "choices": [{"index": 0, "message": to_serializable_dict(first_msg)}],
            "usage": {
                "prompt_tokens": usage_dict.get("input_tokens", 0),
                "completion_tokens": usage_dict.get("output_tokens", 0),
                "total_tokens": usage_dict.get("total_tokens", 0),
                "prompt_tokens_details": {"cached_tokens": usage_dict.get("cache_read_input_tokens", 0)},
                "completion_tokens_details": {"reasoning_tokens": usage_dict.get("reasoning_tokens", 0)},
            },
        }

    async def count_tokens(
        self,
        *,
        resolved_model: ResolvedLlmProviderModel,
        rendered_messages: Any,
        system_prompt: str | None,
        tools: tuple[dict[str, Any], ...],
        request_params: dict[str, Any],
        api_key: str | None,
        cancellation_checker: CancellationChecker | None = None,
    ) -> int | None:
        del resolved_model, rendered_messages, system_prompt, tools, request_params, api_key, cancellation_checker
        return None


class PythonSdkClaudeMessagesClient:
    """基于 pythonsdk 的 Anthropic Claude Messages API 协议客户端。"""

    @property
    def api_format(self) -> str:
        return API_FORMAT_ANTHROPIC_MESSAGES

    async def request(
        self,
        *,
        resolved_model: ResolvedLlmProviderModel,
        rendered_messages: Any,
        system_prompt: str | None,
        tools: tuple[dict[str, Any], ...],
        request_params: dict[str, Any],
        api_key: str | None,
        stream_event_handler: StreamEventHandler | None = None,
        http_trace_service: LlmHttpTraceService | None = None,
        http_trace_context: LlmHttpTraceContext | None = None,
        cancellation_checker: CancellationChecker | None = None,
    ) -> Any:
        if not isinstance(rendered_messages, ClaudeRenderResult):
            raise TypeError("anthropic_messages 渲染结果类型不正确。")

        from agent_runtime.llm_client.llm_protocol_clients import (
            _build_claude_cached_system,
            _build_claude_cached_tools,
        )

        params = dict(request_params)
        params.pop("stream", None)
        max_tokens = params.pop("max_tokens", resolved_model.max_output_tokens)
        system_blocks = _build_claude_cached_system(system_prompt) if system_prompt else None
        cached_tools = _build_claude_cached_tools(tools) if tools else None

        base_url = (resolved_model.api_base_url or "").rstrip("/")
        if base_url.endswith("/messages"):
            base_url = base_url[:-len("/messages")].rstrip("/")
        if base_url and not base_url.endswith("/v1"):
            base_url = f"{base_url}/v1"

        sdk_req = ClaudeMessagesRequest(
            model=resolved_model.model_alias,
            max_tokens=max_tokens,
            messages=rendered_messages.messages,
            system=system_blocks,
            tools=cached_tools,
            thinking=params.pop("thinking", None),
            tool_choice=params.pop("tool_choice", None),
            output_config=params.pop("output_config", None),
            extra_fields=params,
        )

        custom_headers = dict(resolved_model.custom_headers)
        custom_headers.setdefault("anthropic-version", "2023-06-01")

        config = ClientConfig(
            api_key=api_key or "",
            base_url=base_url or None,
            custom_headers=custom_headers,
            timeouts=await _build_transport_timeouts(),
            retry_policy=RetryPolicy(max_attempts=1, retry_on_mid_stream_error=False),
        )
        client = ClaudeMessagesClient(config)
        cancel_bridge = CancellationBridge(cancellation_checker)
        trace_inspector = RuntimeHttpTraceInspector(http_trace_service, http_trace_context, is_stream=True)

        output, usage = await _consume_sdk_stream(
            client,
            sdk_req,
            cancel_bridge=cancel_bridge,
            trace_inspector=trace_inspector,
            stream_event_handler=stream_event_handler,
        )

        content_list = [to_serializable_dict(b) for b in (output or [])]
        usage_dict = to_serializable_dict(usage) if usage else {}

        return {
            "content": content_list,
            "usage": {
                "input_tokens": usage_dict.get("input_tokens", 0),
                "output_tokens": usage_dict.get("output_tokens", 0),
                "cache_read_input_tokens": usage_dict.get("cache_read_input_tokens", 0),
                "cache_creation_input_tokens": usage_dict.get("cache_creation_input_tokens", 0),
            },
        }

    async def count_tokens(
        self,
        *,
        resolved_model: ResolvedLlmProviderModel,
        rendered_messages: Any,
        system_prompt: str | None,
        tools: tuple[dict[str, Any], ...],
        request_params: dict[str, Any],
        api_key: str | None,
        cancellation_checker: CancellationChecker | None = None,
    ) -> int | None:
        return await _count_anthropic_messages_tokens(
            resolved_model=resolved_model,
            rendered_messages=rendered_messages,
            system_prompt=system_prompt,
            tools=tools,
            request_params=request_params,
            api_key=api_key,
            cancellation_checker=cancellation_checker,
        )


class PythonSdkGeminiStreamClient:
    """基于 pythonsdk 的 Google Gemini generateContent API 协议客户端。"""

    @property
    def api_format(self) -> str:
        return API_FORMAT_GEMINI_GENERATE_CONTENT

    async def request(
        self,
        *,
        resolved_model: ResolvedLlmProviderModel,
        rendered_messages: Any,
        system_prompt: str | None,
        tools: tuple[dict[str, Any], ...],
        request_params: dict[str, Any],
        api_key: str | None,
        stream_event_handler: StreamEventHandler | None = None,
        http_trace_service: LlmHttpTraceService | None = None,
        http_trace_context: LlmHttpTraceContext | None = None,
        cancellation_checker: CancellationChecker | None = None,
    ) -> Any:
        if not isinstance(rendered_messages, GeminiRenderResult):
            raise TypeError("gemini_generate_content 渲染结果类型不正确。")

        params = dict(request_params)
        params.pop("stream", None)
        system_instruction = (
            {"parts": [{"text": system_prompt}]} if system_prompt else None
        )

        gemini_tools = None
        if tools:
            fn_decls = [copy.deepcopy(t) for t in tools if "name" in t]
            gemini_tools = []
            if fn_decls:
                gemini_tools.append({
                    "functionDeclarations": fn_decls,
                    "function_declarations": fn_decls,
                })
            gemini_tools.extend([copy.deepcopy(t) for t in tools if "name" not in t])

        generation_config = dict(
            params.pop("generationConfig", params.pop("generation_config", {})) or {}
        )
        if (
            resolved_model.max_output_tokens
            and "maxOutputTokens" not in generation_config
            and "max_output_tokens" not in generation_config
        ):
            generation_config["maxOutputTokens"] = resolved_model.max_output_tokens

        for key in ("temperature", "topP", "top_p", "topK", "top_k", "candidateCount", "candidate_count"):
            if key in params:
                val = params.pop(key)
                camel_key = (
                    "topP" if key == "top_p"
                    else "topK" if key == "top_k"
                    else "candidateCount" if key == "candidate_count"
                    else key
                )
                generation_config.setdefault(camel_key, val)

        tool_config = params.pop("toolConfig", params.pop("tool_config", None))
        safety_settings = params.pop("safetySettings", params.pop("safety_settings", None))

        base_url = (resolved_model.api_base_url or "").rstrip("/")
        if base_url:
            for method in (":streamGenerateContent", ":generateContent"):
                if base_url.endswith(method):
                    base_url = base_url[:-len(method)].rstrip("/")
            if base_url.endswith("/models"):
                base_url = base_url[:-len("/models")].rstrip("/")
            if not (base_url.endswith("/v1beta") or base_url.endswith("/v1")):
                base_url = f"{base_url}/v1beta"

        sdk_req = GeminiStreamRequest(
            model=resolved_model.model_alias,
            contents=rendered_messages.contents,
            systemInstruction=system_instruction,
            tools=gemini_tools,
            toolConfig=tool_config,
            safetySettings=safety_settings,
            generationConfig=generation_config or None,
            cachedContent=rendered_messages.cached_content,
            extra_fields=params,
        )

        config = ClientConfig(
            api_key=api_key or "",
            base_url=base_url or None,
            custom_headers=resolved_model.custom_headers,
            timeouts=await _build_transport_timeouts(),
            retry_policy=RetryPolicy(max_attempts=1, retry_on_mid_stream_error=False),
        )
        client = GeminiStreamClient(config)
        cancel_bridge = CancellationBridge(cancellation_checker)
        trace_inspector = RuntimeHttpTraceInspector(http_trace_service, http_trace_context, is_stream=True)

        output, usage = await _consume_sdk_stream(
            client,
            sdk_req,
            cancel_bridge=cancel_bridge,
            trace_inspector=trace_inspector,
            stream_event_handler=stream_event_handler,
        )

        model_content = to_serializable_dict(output) if output else {"role": "model", "parts": []}
        usage_dict = to_serializable_dict(usage) if usage else {}
        raw_usage = usage_dict.get("raw_usage") or {}

        candidate: dict[str, Any] = {
            "content": model_content,
            "finishReason": "STOP",
        }
        if "groundingMetadata" in raw_usage:
            candidate["groundingMetadata"] = raw_usage["groundingMetadata"]
        if "urlContextMetadata" in raw_usage:
            candidate["urlContextMetadata"] = raw_usage["urlContextMetadata"]
        if "safetyRatings" in raw_usage:
            candidate["safetyRatings"] = raw_usage["safetyRatings"]

        return {
            "candidates": [candidate],
            "usageMetadata": {
                "promptTokenCount": usage_dict.get("input_tokens", 0),
                "candidatesTokenCount": usage_dict.get("output_tokens", 0),
                "totalTokenCount": usage_dict.get("total_tokens", 0),
                "cachedContentTokenCount": usage_dict.get("cache_read_input_tokens", 0),
                "thoughtsTokenCount": usage_dict.get("reasoning_tokens", 0),
            },
        }

    async def count_tokens(
        self,
        *,
        resolved_model: ResolvedLlmProviderModel,
        rendered_messages: Any,
        system_prompt: str | None,
        tools: tuple[dict[str, Any], ...],
        request_params: dict[str, Any],
        api_key: str | None,
        cancellation_checker: CancellationChecker | None = None,
    ) -> int | None:
        return await _count_gemini_tokens(
            resolved_model=resolved_model,
            rendered_messages=rendered_messages,
            system_prompt=system_prompt,
            tools=tools,
            request_params=request_params,
            api_key=api_key,
            cancellation_checker=cancellation_checker,
        )


class PythonSdkOpenAIResponsesClient:
    """基于 pythonsdk 的 OpenAI Responses API 协议客户端。"""

    @property
    def api_format(self) -> str:
        return API_FORMAT_OPENAI_RESPONSES

    async def request(
        self,
        *,
        resolved_model: ResolvedLlmProviderModel,
        rendered_messages: Any,
        system_prompt: str | None,
        tools: tuple[dict[str, Any], ...],
        request_params: dict[str, Any],
        api_key: str | None,
        stream_event_handler: StreamEventHandler | None = None,
        http_trace_service: LlmHttpTraceService | None = None,
        http_trace_context: LlmHttpTraceContext | None = None,
        cancellation_checker: CancellationChecker | None = None,
    ) -> Any:
        if not isinstance(rendered_messages, OpenAIRenderResult):
            raise TypeError("openai_responses 渲染结果类型不正确。")

        from agent_runtime.llm_client.llm_protocol_clients import _ensure_include_item

        params = dict(request_params)
        params.pop("stream", None)
        params.pop("store", None)
        params.pop("previous_response_id", None)

        merged_include = list(rendered_messages.include) if rendered_messages.include else []
        param_include = params.pop("include", None)
        if param_include:
            if isinstance(param_include, str):
                param_include = [param_include]
            for inc in param_include:
                if inc not in merged_include:
                    merged_include.append(inc)
        include_items = _ensure_include_item(
            merged_include,
            "reasoning.encrypted_content",
        )

        cache_options = copy.deepcopy(rendered_messages.prompt_cache_options)
        if "prompt_cache_options" in params:
            requested_cache_options = params.pop("prompt_cache_options")
            if requested_cache_options is None:
                cache_options = None
            elif isinstance(requested_cache_options, dict):
                cache_options = {
                    **(cache_options or {}),
                    **copy.deepcopy(requested_cache_options),
                }
            else:
                raise TypeError("prompt_cache_options 必须是对象或 None。")

        parallel_tool_calls = params.pop("parallel_tool_calls", True) if tools else None

        base_url = (resolved_model.api_base_url or "").rstrip("/")
        if base_url.endswith("/responses"):
            base_url = base_url[:-len("/responses")].rstrip("/")

        sdk_req = OpenAIResponsesRequest(
            model=resolved_model.model_alias,
            input=rendered_messages.input,
            instructions=system_prompt,
            tools=list(tools) if tools else None,
            parallel_tool_calls=parallel_tool_calls,
            store=False,
            include=include_items,
            prompt_cache_key=rendered_messages.prompt_cache_key or None,
            prompt_cache_options=cache_options,
            max_output_tokens=params.pop("max_output_tokens", resolved_model.max_output_tokens),
            extra_fields=params,
        )

        config = ClientConfig(
            api_key=api_key or "",
            base_url=base_url or None,
            custom_headers=resolved_model.custom_headers,
            timeouts=await _build_transport_timeouts(),
            retry_policy=RetryPolicy(max_attempts=1, retry_on_mid_stream_error=False),
        )
        client = OpenAIResponsesClient(config)
        cancel_bridge = CancellationBridge(cancellation_checker)
        trace_inspector = RuntimeHttpTraceInspector(http_trace_service, http_trace_context, is_stream=True)

        response_metadata: dict[str, Any] = {}
        output, usage = await _consume_sdk_stream(
            client,
            sdk_req,
            cancel_bridge=cancel_bridge,
            trace_inspector=trace_inspector,
            stream_event_handler=stream_event_handler,
            response_metadata=response_metadata,
        )

        output_items = [to_serializable_dict(item) for item in (output or [])]
        usage_dict = to_serializable_dict(usage) if usage else {}

        return {
            "id": response_metadata.get("response_id"),
            "stop_reason": response_metadata.get("stop_reason"),
            "output": output_items,
            "usage": {
                "input_tokens": usage_dict.get("input_tokens", 0),
                "output_tokens": usage_dict.get("output_tokens", 0),
                "total_tokens": usage_dict.get("total_tokens", 0),
                "input_tokens_details": {"cached_tokens": usage_dict.get("cache_read_input_tokens", 0)},
                "output_tokens_details": {"reasoning_tokens": usage_dict.get("reasoning_tokens", 0)},
            },
        }

    async def count_tokens(
        self,
        *,
        resolved_model: ResolvedLlmProviderModel,
        rendered_messages: Any,
        system_prompt: str | None,
        tools: tuple[dict[str, Any], ...],
        request_params: dict[str, Any],
        api_key: str | None,
        cancellation_checker: CancellationChecker | None = None,
    ) -> int | None:
        return await _count_openai_responses_tokens(
            resolved_model=resolved_model,
            rendered_messages=rendered_messages,
            system_prompt=system_prompt,
            tools=tools,
            request_params=request_params,
            api_key=api_key,
            cancellation_checker=cancellation_checker,
        )
