# -*- coding: utf-8 -*-
"""通用 LLM 请求客户端的南向协议适配器。"""
from __future__ import annotations

import asyncio
import copy
import inspect
import json
import time
import urllib.parse
from dataclasses import asdict, is_dataclass
from typing import Any, Awaitable, Callable, Protocol

import httpx

from agent_runtime.conversation_message.message.claude_protocol import ClaudeRenderResult
from agent_runtime.infrastructure.http_ssl import get_shared_httpx_ssl_context
from agent_runtime.conversation_message.message.gemini_protocol import GeminiRenderResult
from agent_runtime.conversation_message.message.openai_chat_protocol import OpenAIChatRenderResult
from agent_runtime.conversation_message.message.openai_protocol import (
    OpenAIRenderResult,
    is_openai_hosted_tool,
)
from agent_runtime.llm_api_protocol import (
    API_FORMAT_ANTHROPIC_MESSAGES,
    API_FORMAT_GEMINI_GENERATE_CONTENT,
    API_FORMAT_OPENAI_CHAT_COMPLETIONS,
    API_FORMAT_OPENAI_RESPONSES,
    API_FORMAT_ZHIPU_CHAT_COMPLETIONS,
)
from agent_runtime.llm_model_registry.llm_model_registry_service import (
    ResolvedLlmProviderModel,
)
from agent_runtime.llm_http_trace.models import LlmHttpTraceContext
from agent_runtime.llm_http_trace.service import LlmHttpTraceService


StreamEventHandler = Callable[[dict[str, Any]], Awaitable[None] | None]
CancellationChecker = Callable[[], bool]
_DEFAULT_USER_AGENT = "mindloop.ai"
_DEFAULT_LLM_HTTP_TIMEOUT_SECONDS = 300.0
_DEFAULT_LLM_HTTP_CONNECT_TIMEOUT_SECONDS = 30.0


async def _resolve_llm_http_read_timeout_seconds() -> float:
    try:
        from agent_runtime.llm_client.settings_repository import aresolve_llm_response_header_timeout_seconds
    except ImportError:
        return _DEFAULT_LLM_HTTP_TIMEOUT_SECONDS
    return await aresolve_llm_response_header_timeout_seconds()


class LlmRequestCancelled(Exception):
    pass


class LlmProtocolClient(Protocol):
    """具体 API 协议请求客户端。"""

    @property
    def api_format(self) -> str:
        """客户端支持的具体 API 协议格式。"""
        ...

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
        """发送一次 LLM 请求并返回 JSON 响应。"""
        ...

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
        """调用远端协议精确计数端点；协议不支持时返回 None。"""
        ...


class OpenAIResponsesProtocolClient:
    """OpenAI Responses API 请求客户端。"""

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
        if "input" in request_params or "prompt_cache_breakpoint" in request_params:
            raise ValueError("Responses input 和 prompt_cache_breakpoint 必须由消息渲染层提供。")
        if "tools" in request_params or "instructions" in request_params:
            raise ValueError("Responses instructions/tools have exactly one resolved source")
        body: dict[str, Any] = {
            "model": resolved_model.model_alias,
            "input": copy.deepcopy(rendered_messages.input),
            "max_output_tokens": resolved_model.max_output_tokens,
            "include": list(rendered_messages.include),
            **copy.deepcopy(request_params),
        }
        if system_prompt is not None:
            body["instructions"] = system_prompt
        if tools:
            body["tools"] = copy.deepcopy(list(tools))
        body["store"] = False
        body["include"] = _ensure_include_item(body.get("include"), "reasoning.encrypted_content")
        body.pop("previous_response_id", None)
        if rendered_messages.prompt_cache_key:
            body["prompt_cache_key"] = rendered_messages.prompt_cache_key
        cache_options = copy.deepcopy(rendered_messages.prompt_cache_options)
        if "prompt_cache_options" in request_params:
            requested_cache_options = request_params["prompt_cache_options"]
            if requested_cache_options is None:
                cache_options = None
            elif isinstance(requested_cache_options, dict):
                cache_options = {
                    **(cache_options or {}),
                    **copy.deepcopy(requested_cache_options),
                }
            else:
                raise TypeError("prompt_cache_options 必须是对象或 None。")
        if cache_options is None:
            body.pop("prompt_cache_options", None)
        else:
            body["prompt_cache_options"] = cache_options
        if tools:
            # parallel_tool_calls 仍是合法的请求级执行策略，不重复声明 tools。
            body.setdefault("parallel_tool_calls", True)
        url = _join_url(resolved_model.api_base_url, "responses")
        headers = _json_headers(resolved_model.custom_headers)
        if api_key:
            headers.setdefault("Authorization", f"Bearer {api_key}")
        return await _post_json(
            url,
            headers,
            body,
            sse_aggregator=_aggregate_openai_responses_sse,
            stream_event_handler=stream_event_handler,
            http_trace_service=http_trace_service,
            http_trace_context=http_trace_context,
            cancellation_checker=cancellation_checker,
        )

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


class OpenAIChatCompletionsProtocolClient:
    """OpenAI Chat Completions API 请求客户端。"""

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
        body: dict[str, Any] = {
            "model": resolved_model.model_alias,
            "messages": messages,
            "max_tokens": resolved_model.max_output_tokens,
            **request_params,
        }
        if tools:
            body.setdefault("tools", list(tools))
            # 应用层默认启用并发工具调用；provider 通过 request_params.parallel_tool_calls=False 可显式关闭。
            body.setdefault("parallel_tool_calls", True)
        url = _join_url(resolved_model.api_base_url, "chat/completions")
        headers = _json_headers(resolved_model.custom_headers)
        if api_key:
            headers.setdefault("Authorization", f"Bearer {api_key}")
        return await _post_json(
            url,
            headers,
            body,
            sse_aggregator=_aggregate_chat_completions_sse,
            stream_event_handler=stream_event_handler,
            http_trace_service=http_trace_service,
            http_trace_context=http_trace_context,
            cancellation_checker=cancellation_checker,
        )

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


class AnthropicMessagesProtocolClient:
    """Anthropic Messages API 请求客户端。"""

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
        body: dict[str, Any] = {
            "model": resolved_model.model_alias,
            "messages": rendered_messages.messages,
            "max_tokens": resolved_model.max_output_tokens,
            **request_params,
        }
        if system_prompt:
            body.setdefault("system", _build_claude_cached_system(system_prompt))
        if tools:
            body.setdefault("tools", _build_claude_cached_tools(tools))
            # Anthropic Messages 协议默认开启并发工具调用，无需主动写字段；如需关闭，
            # provider 在 request_params 中设置 tool_choice = {"type": "auto", "disable_parallel_tool_use": True}。
        url = _join_url(resolved_model.api_base_url, "v1/messages")
        headers = _json_headers(resolved_model.custom_headers)
        if api_key:
            headers.setdefault("x-api-key", api_key)
        headers.setdefault("anthropic-version", "2023-06-01")
        return await _post_json(
            url,
            headers,
            body,
            sse_aggregator=_aggregate_anthropic_messages_sse,
            stream_event_handler=stream_event_handler,
            http_trace_service=http_trace_service,
            http_trace_context=http_trace_context,
            cancellation_checker=cancellation_checker,
        )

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


class GeminiGenerateContentProtocolClient:
    """Gemini generateContent API 请求客户端。"""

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
        if {"tools", "contents", "systemInstruction", "cachedContent"}.intersection(request_params):
            raise ValueError("Gemini configuration has exactly one resolved source")
        body: dict[str, Any] = {
            "contents": rendered_messages.contents,
            **request_params,
        }
        stream_requested = body.pop("stream", False) is True
        if system_prompt:
            body.setdefault("systemInstruction", {"parts": [{"text": system_prompt}]})
        if rendered_messages.cached_content:
            body.setdefault("cachedContent", rendered_messages.cached_content)
        if tools:
            body["tools"] = ([{"function_declarations": [copy.deepcopy(t) for t in tools if "name" in t]}] if any("name" in t for t in tools) else []) + [copy.deepcopy(t) for t in tools if "name" not in t]
            # Gemini generateContent 默认支持并发 functionCall（响应里多个 functionCall part 会平铺到 candidates[0].content.parts），
            # 协议未提供并发开关，无字段可设；如需限制为单工具调用需在 system prompt 中要求模型每轮只输出一个 functionCall。
        method_name = "streamGenerateContent" if stream_requested else "generateContent"
        url = _join_url(
            resolved_model.api_base_url,
            f"v1beta/models/{urllib.parse.quote(resolved_model.model_alias, safe='')}:{method_name}",
        )
        if stream_requested and "alt=" not in url:
            separator = "&" if "?" in url else "?"
            url = f"{url}{separator}alt=sse"
        if api_key and "key=" not in url:
            separator = "&" if "?" in url else "?"
            url = f"{url}{separator}key={urllib.parse.quote(api_key)}"
        headers = _json_headers(resolved_model.custom_headers)
        if api_key:
            headers.setdefault("x-goog-api-key", api_key)
        return await _post_json(
            url,
            headers,
            body,
            sse_aggregator=_aggregate_gemini_generate_content_sse,
            stream_event_handler=stream_event_handler,
            expect_stream=stream_requested,
            http_trace_service=http_trace_service,
            http_trace_context=http_trace_context,
            cancellation_checker=cancellation_checker,
        )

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


class ZhipuChatCompletionsProtocolClient:
    """智谱 GLM Chat Completions API 请求客户端。"""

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
        from agent_runtime.conversation_message.message.zhipu_protocol import (
            ZhipuChatRenderResult,
        )

        if not isinstance(rendered_messages, ZhipuChatRenderResult):
            raise TypeError("zhipu_chat_completions 渲染结果类型不正确。")
        messages = list(rendered_messages.messages)
        if system_prompt:
            messages.insert(0, {"role": "system", "content": system_prompt})
        body: dict[str, Any] = {
            "model": resolved_model.model_alias,
            "messages": messages,
            "max_tokens": resolved_model.max_output_tokens,
            **request_params,
        }
        body.setdefault("thinking", {"type": "enabled", "clear_thinking": False})
        if tools:
            body.setdefault("tools", list(tools))
            # 智谱 GLM 兼容 OpenAI Chat Completions 字段，应用层默认启用并发工具调用；
            # provider 通过 request_params.parallel_tool_calls=False 可显式关闭。
            body.setdefault("parallel_tool_calls", True)
            body.setdefault("tool_stream", True)
        url = _join_url(resolved_model.api_base_url, "chat/completions")
        headers = _json_headers(resolved_model.custom_headers)
        if api_key:
            headers.setdefault("Authorization", f"Bearer {api_key}")
        return await _post_json(
            url,
            headers,
            body,
            sse_aggregator=_aggregate_chat_completions_sse,
            stream_event_handler=stream_event_handler,
            http_trace_service=http_trace_service,
            http_trace_context=http_trace_context,
            cancellation_checker=cancellation_checker,
        )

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


def serialize_render_result(value: Any) -> dict[str, Any]:
    """把协议渲染结果转换为普通字典，用于调试和 Trace 事件记录。"""
    if is_dataclass(value):
        return asdict(value)
    if isinstance(value, dict):
        return value
    return {"value": str(value)}


def _ensure_include_item(value: Any, required_item: str) -> list[Any]:
    """确保 OpenAI Responses include 参数包含 stateless reasoning 回灌必需项。"""
    if value is None:
        return [required_item]
    if isinstance(value, str):
        items = [value]
    elif isinstance(value, list):
        items = list(value)
    elif isinstance(value, tuple):
        items = list(value)
    else:
        items = [value]
    if required_item not in items:
        items.append(required_item)
    return items


def _build_claude_cached_system(system_prompt: str) -> list[dict[str, Any]]:
    """构建带静态缓存断点的 Claude system 内容块。"""
    return [{
        "type": "text",
        "text": system_prompt,
        "cache_control": {"type": "ephemeral"},
    }]


def _build_claude_cached_tools(tools: tuple[dict[str, Any], ...]) -> list[dict[str, Any]]:
    """构建带静态缓存断点的 Claude tools 列表。"""
    cached_tools = [copy.deepcopy(tool) for tool in tools]
    if cached_tools:
        cached_tools[-1]["cache_control"] = {"type": "ephemeral"}
    return cached_tools


def _json_headers(custom_headers: dict[str, str]) -> dict[str, str]:
    """构建 JSON 请求头，保留用户自定义 header。"""
    headers = dict(custom_headers)
    _setdefault_header(headers, "Content-Type", "application/json")
    _setdefault_header(headers, "User-Agent", _DEFAULT_USER_AGENT)
    return headers


def _setdefault_header(headers: dict[str, str], name: str, value: str) -> None:
    if not any(key.lower() == name.lower() for key in headers):
        headers[name] = value


def _has_header(headers: dict[str, str], name: str) -> bool:
    return any(key.lower() == name.lower() for key in headers)


def _header_value(headers: dict[str, str], name: str) -> str | None:
    for key, value in headers.items():
        if key.lower() == name.lower():
            return value
    return None


def _join_url(base_url: str, path: str) -> str:
    """拼接 API base URL 和相对路径。"""
    return base_url.rstrip("/") + "/" + path.lstrip("/")


async def _post_json(
    url: str,
    headers: dict[str, str],
    body: dict[str, Any],
    *,
    sse_aggregator: Callable[[str], Any] | None = None,
    stream_event_handler: StreamEventHandler | None = None,
    expect_stream: bool = False,
    http_trace_service: LlmHttpTraceService | None = None,
    http_trace_context: LlmHttpTraceContext | None = None,
    cancellation_checker: CancellationChecker | None = None,
) -> Any:
    """Send a JSON POST request and allow asyncio cancellation to abort HTTP I/O."""
    payload = json.dumps(body, ensure_ascii=False).encode("utf-8")
    request_headers = dict(headers)
    is_stream_request = body.get("stream") is True or expect_stream
    if is_stream_request:
        request_headers.setdefault("Accept", "text/event-stream")
    trace_started_at = time.perf_counter()
    trace_record = None
    trace_enabled = http_trace_service is not None and http_trace_context is not None
    if trace_enabled:
        trace_record = http_trace_service.record_started(
            context=http_trace_context,
            method="POST",
            url=url,
            request_headers=request_headers,
            request_body_bytes=payload,
            is_stream=is_stream_request,
        )
    try:
        _raise_if_cancelled(cancellation_checker)
        timeout = httpx.Timeout(
            await _resolve_llm_http_read_timeout_seconds(),
            connect=_DEFAULT_LLM_HTTP_CONNECT_TIMEOUT_SECONDS,
        )
        _raise_if_cancelled(cancellation_checker)
        ssl_context = await get_shared_httpx_ssl_context(caller="llm_client.post_json")
        _raise_if_cancelled(cancellation_checker)
        async with httpx.AsyncClient(timeout=timeout, verify=ssl_context) as client:
            async with client.stream("POST", url, content=payload, headers=request_headers) as response:
                _raise_if_cancelled(cancellation_checker)
                status_code = response.status_code
                response_headers = dict(response.headers.items())
                content_type = response.headers.get("Content-Type", "")
                if status_code >= 400:
                    error_bytes = await response.aread()
                    if trace_enabled:
                        http_trace_service.record_failed(
                            started_record=trace_record,
                            context=http_trace_context,
                            error_type="HTTPStatusError",
                            error_message=response.reason_phrase,
                            duration_ms=int((time.perf_counter() - trace_started_at) * 1000),
                            status_code=status_code,
                            response_headers=response_headers,
                            response_body_bytes=error_bytes,
                            response_content_type=content_type,
                        )
                    error_text = error_bytes.decode("utf-8", errors="replace")
                    from agent_runtime.llm_client.provider_admission import parse_retry_after_seconds
                    raise LlmHttpRequestError(
                        status_code,
                        error_text,
                        retry_after_seconds=parse_retry_after_seconds(response.headers.get("retry-after")),
                    )
                if "text/event-stream" in content_type or expect_stream:
                    if sse_aggregator is None:
                        raise RuntimeError("LLM response is text/event-stream but no SSE aggregator was provided.")
                    text = await _read_sse_response_text(response, content_type, stream_event_handler, cancellation_checker)
                    response_bytes = text.encode("utf-8")
                    if trace_enabled:
                        http_trace_service.record_completed(
                            started_record=trace_record,
                            context=http_trace_context,
                            status_code=status_code,
                            response_headers=response_headers,
                            response_body_bytes=response_bytes,
                            response_content_type=content_type,
                            duration_ms=int((time.perf_counter() - trace_started_at) * 1000),
                            sse_event_count=_count_sse_events(text),
                        )
                    try:
                        return sse_aggregator(text)
                    except LlmProviderResponseError:
                        raise
                    except Exception as exc:
                        raise LlmProviderResponseError(
                            f"LLM streaming response was not aggregated into a complete reply: {exc.__class__.__name__}: {exc}"
                        ) from exc
                _raise_if_cancelled(cancellation_checker)
                response_bytes = await response.aread()
                if trace_enabled:
                    http_trace_service.record_completed(
                        started_record=trace_record,
                        context=http_trace_context,
                        status_code=status_code,
                        response_headers=response_headers,
                        response_body_bytes=response_bytes,
                        response_content_type=content_type,
                        duration_ms=int((time.perf_counter() - trace_started_at) * 1000),
                    )
                text = response_bytes.decode("utf-8")
                try:
                    return json.loads(text) if text else {}
                except json.JSONDecodeError as exc:
                    raise LlmProviderResponseError(
                        f"LLM JSON response was not parsed into a complete reply: {exc}"
                    ) from exc
    except asyncio.CancelledError:
        if cancellation_checker is not None and cancellation_checker():
            if trace_enabled:
                http_trace_service.record_failed(
                    started_record=trace_record,
                    context=http_trace_context,
                    error_type="LlmRequestCancelled",
                    error_message="LLM request cancelled.",
                    duration_ms=int((time.perf_counter() - trace_started_at) * 1000),
                )
            raise LlmRequestCancelled("LLM request cancelled.") from None
        raise
    except LlmRequestCancelled:
        if trace_enabled:
            http_trace_service.record_failed(
                started_record=trace_record,
                context=http_trace_context,
                error_type="LlmRequestCancelled",
                error_message="LLM request cancelled.",
                duration_ms=int((time.perf_counter() - trace_started_at) * 1000),
            )
        raise
    except LlmHttpRequestError:
        raise
    except Exception as exc:
        if trace_enabled:
            http_trace_service.record_failed(
                started_record=trace_record,
                context=http_trace_context,
                error_type=exc.__class__.__name__,
                error_message=str(exc),
                duration_ms=int((time.perf_counter() - trace_started_at) * 1000),
            )
        raise


async def _read_sse_response_text(
    response: httpx.Response,
    content_type: str,
    handler: StreamEventHandler | None,
    cancellation_checker: CancellationChecker | None,
) -> str:
    event_count = 0
    lines: list[str] = []
    event_lines: list[str] = []
    try:
        await _emit_stream_event(handler, "llm.response.stream.started", {"content_type": content_type})
        async for line in response.aiter_lines():
            _raise_if_cancelled(cancellation_checker)
            if line == "":
                lines.append("\n")
                event_count += await _emit_sse_block_event(handler, event_lines)
                event_lines = []
            else:
                line_with_break = f"{line}\n"
                lines.append(line_with_break)
                event_lines.append(line_with_break)
        if event_lines:
            event_count += await _emit_sse_block_event(handler, event_lines)
        await _emit_stream_event(handler, "llm.response.stream.completed", {"event_count": event_count})
        return "".join(lines)
    except asyncio.CancelledError as exc:
        await _emit_stream_event(
            handler,
            "llm.response.stream.failed",
            {"event_count": event_count, "error_type": exc.__class__.__name__, "error_message": str(exc)},
        )
        raise
    except Exception as exc:
        await _emit_stream_event(
            handler,
            "llm.response.stream.failed",
            {"event_count": event_count, "error_type": exc.__class__.__name__, "error_message": str(exc)},
        )
        raise

def _aggregate_openai_responses_sse(text: str) -> dict[str, Any]:
    response_body: dict[str, Any] | None = None
    output_items: list[dict[str, Any]] = []
    for event_type, data_text in _iter_sse_events(text):
        if data_text == "[DONE]":
            continue
        data = json.loads(data_text)
        if not isinstance(data, dict):
            continue
        if isinstance(data.get("response"), dict):
            response_body = copy.deepcopy(data["response"])
        data_type = data.get("type") or event_type
        if data_type == "response.output_item.done" and isinstance(data.get("item"), dict):
            _upsert_output_item(output_items, copy.deepcopy(data["item"]))
        elif data_type == "response.completed":
            if response_body is None:
                response_body = {}
            if not response_body.get("output") and output_items:
                response_body["output"] = output_items
            return response_body
        elif data_type in {"response.failed", "response.incomplete", "error"}:
            raise LlmProviderResponseError(f"OpenAI Responses 流式响应失败: {data_text[:500]}")
    raise LlmProviderResponseError("OpenAI Responses 流式响应未完整完成。")


def _raise_if_cancelled(cancellation_checker: CancellationChecker | None) -> None:
    if cancellation_checker is not None and cancellation_checker():
        raise LlmRequestCancelled("LLM request cancelled.")


async def _emit_sse_block_event(handler: StreamEventHandler | None, event_lines: list[str]) -> int:
    block = "".join(event_lines)
    parsed = list(_iter_sse_events(block + "\n\n"))
    emitted = 0
    for event_name, data_text in parsed:
        payload: dict[str, Any] = {
            "event": event_name,
            "data_preview": data_text[:500],
        }
        if data_text == "[DONE]":
            payload["done"] = True
        else:
            try:
                data = json.loads(data_text)
            except json.JSONDecodeError:
                data = None
            if isinstance(data, dict):
                payload["data_type"] = data.get("type")
                payload["data"] = data
        await _emit_stream_event(handler, "llm.response.stream.event", payload)
        emitted += 1
    return emitted


async def _emit_stream_event(
    handler: StreamEventHandler | None,
    event_type: str,
    payload: dict[str, Any],
) -> None:
    if handler is None:
        return
    result = handler({"event_type": event_type, "payload": payload})
    if inspect.isawaitable(result):
        await result


def _count_sse_events(text: str) -> int:
    return sum(1 for _event_type, _data_text in _iter_sse_events(text))


def _aggregate_chat_completions_sse(text: str) -> dict[str, Any]:
    response: dict[str, Any] = {"choices": [{"index": 0, "message": {"role": "assistant"}}]}
    message = response["choices"][0]["message"]
    content_parts: list[str] = []
    reasoning_parts: list[str] = []
    tool_calls_by_index: dict[int, dict[str, Any]] = {}
    finish_reason: Any = None
    done_received = False
    for _, data_text in _iter_sse_events(text):
        if data_text == "[DONE]":
            done_received = True
            continue
        data = json.loads(data_text)
        if not isinstance(data, dict):
            continue
        if data.get("error") is not None:
            raise LlmProviderResponseError(f"Chat Completions 流式响应失败: {data_text[:500]}")
        for key in ("id", "object", "created", "model", "system_fingerprint"):
            if key in data:
                response[key] = data[key]
        if data.get("usage") is not None:
            response["usage"] = data["usage"]
        choices = data.get("choices") or []
        if not choices:
            continue
        choice = choices[0]
        if choice.get("finish_reason") is not None:
            finish_reason = choice.get("finish_reason")
        delta = choice.get("delta") or {}
        if delta.get("role"):
            message["role"] = delta["role"]
        if isinstance(delta.get("content"), str):
            content_parts.append(delta["content"])
        if isinstance(delta.get("reasoning_content"), str):
            reasoning_parts.append(delta["reasoning_content"])
        for tool_call_delta in delta.get("tool_calls") or []:
            index = int(tool_call_delta.get("index", len(tool_calls_by_index)))
            tool_call = tool_calls_by_index.setdefault(index, {"function": {}})
            if tool_call_delta.get("id"):
                tool_call["id"] = tool_call_delta["id"]
            if tool_call_delta.get("type"):
                tool_call["type"] = tool_call_delta["type"]
            function_delta = tool_call_delta.get("function") or {}
            function = tool_call.setdefault("function", {})
            if function_delta.get("name"):
                function["name"] = function_delta["name"]
            if isinstance(function_delta.get("arguments"), str):
                function["arguments"] = function.get("arguments", "") + function_delta["arguments"]
    message["content"] = "".join(content_parts)
    if reasoning_parts:
        message["reasoning_content"] = "".join(reasoning_parts)
    if tool_calls_by_index:
        message["tool_calls"] = [tool_calls_by_index[index] for index in sorted(tool_calls_by_index)]
    response["choices"][0]["finish_reason"] = finish_reason
    if not done_received or finish_reason is None:
        raise LlmProviderResponseError("Chat Completions 流式响应未完整完成。")
    return response


def _aggregate_anthropic_messages_sse(text: str) -> dict[str, Any]:
    response: dict[str, Any] = {}
    content_blocks: dict[int, dict[str, Any]] = {}
    input_json_parts: dict[int, list[str]] = {}
    message_stopped = False
    for _, data_text in _iter_sse_events(text):
        if data_text == "[DONE]":
            continue
        data = json.loads(data_text)
        if not isinstance(data, dict):
            continue
        data_type = data.get("type")
        if data_type == "error":
            raise LlmProviderResponseError(f"Anthropic Messages 流式响应失败: {data_text[:500]}")
        if data_type == "message_start" and isinstance(data.get("message"), dict):
            response = copy.deepcopy(data["message"])
        elif data_type == "content_block_start" and isinstance(data.get("content_block"), dict):
            content_blocks[int(data.get("index", 0))] = copy.deepcopy(data["content_block"])
        elif data_type == "content_block_delta" and isinstance(data.get("delta"), dict):
            index = int(data.get("index", 0))
            block = content_blocks.setdefault(index, {"type": "text", "text": ""})
            delta = data["delta"]
            delta_type = delta.get("type")
            if delta_type == "text_delta":
                block["text"] = block.get("text", "") + delta.get("text", "")
            elif delta_type == "thinking_delta":
                block["thinking"] = block.get("thinking", "") + delta.get("thinking", "")
            elif delta_type == "signature_delta":
                block["signature"] = block.get("signature", "") + delta.get("signature", "")
            elif delta_type == "input_json_delta":
                input_json_parts.setdefault(index, []).append(delta.get("partial_json", ""))
        elif data_type == "message_delta":
            response.update(data.get("delta") or {})
            if data.get("usage") is not None:
                response["usage"] = data["usage"]
        elif data_type == "message_stop":
            message_stopped = True
    for index, parts in input_json_parts.items():
        block = content_blocks.setdefault(index, {"type": "tool_use"})
        partial_json = "".join(parts)
        try:
            block["input"] = json.loads(partial_json) if partial_json else {}
        except json.JSONDecodeError:
            block["input"] = partial_json
    response["content"] = [content_blocks[index] for index in sorted(content_blocks)]
    if not message_stopped:
        raise LlmProviderResponseError("Anthropic Messages 流式响应未完整完成。")
    return response


def _aggregate_gemini_generate_content_sse(text: str) -> dict[str, Any]:
    response: dict[str, Any] = {"candidates": [{"content": {"role": "model", "parts": []}}]}
    output_candidate = response["candidates"][0]
    output_content = output_candidate["content"]
    output_parts = output_content["parts"]
    finish_reason: Any = None
    for _, data_text in _iter_sse_events(text):
        if data_text == "[DONE]":
            continue
        data = json.loads(data_text)
        if not isinstance(data, dict):
            continue
        if data.get("error") is not None:
            raise LlmProviderResponseError(f"Gemini generateContent 流式响应失败: {data_text[:500]}")
        if data.get("usageMetadata") is not None:
            response["usageMetadata"] = data["usageMetadata"]
        candidates = data.get("candidates") or []
        if not candidates:
            continue
        candidate = candidates[0]
        if candidate.get("finishReason") is not None:
            finish_reason = candidate.get("finishReason")
        for key, value in candidate.items():
            if key != "content":
                output_candidate[key] = value
        content = candidate.get("content") or {}
        if content.get("role"):
            output_content["role"] = content["role"]
        for part in content.get("parts") or []:
            _append_gemini_part(output_parts, part)
    if finish_reason is None:
        raise LlmProviderResponseError("Gemini generateContent 流式响应未完整完成。")
    return response


def _append_gemini_part(output_parts: list[dict[str, Any]], part: dict[str, Any]) -> None:
    if "text" in part and not any(key in part for key in ("functionCall", "functionResponse", "inlineData", "fileData")):
        thought = part.get("thought") is True
        if output_parts and "text" in output_parts[-1] and (output_parts[-1].get("thought") is True) is thought:
            output_parts[-1]["text"] = output_parts[-1].get("text", "") + part.get("text", "")
            if part.get("thoughtSignature"):
                output_parts[-1]["thoughtSignature"] = part["thoughtSignature"]
            return
    output_parts.append(copy.deepcopy(part))


def _iter_sse_events(text: str):
    normalized = text.replace("\r\n", "\n").replace("\r", "\n")
    for block in normalized.split("\n\n"):
        event_type = "message"
        data_lines: list[str] = []
        for raw_line in block.split("\n"):
            if not raw_line or raw_line.startswith(":"):
                continue
            field, separator, value = raw_line.partition(":")
            if not separator:
                continue
            if value.startswith(" "):
                value = value[1:]
            if field == "event":
                event_type = value
            elif field == "data":
                data_lines.append(value)
        if data_lines:
            yield event_type, "\n".join(data_lines)


def _upsert_output_item(output_items: list[dict[str, Any]], item: dict[str, Any]) -> None:
    item_id = item.get("id")
    if item_id is not None:
        for index, current in enumerate(output_items):
            if current.get("id") == item_id:
                output_items[index] = item
                return
    output_items.append(item)


class LlmHttpRequestError(RuntimeError):
    """LLM HTTP 请求失败。"""

    def __init__(self, status_code: int, response_text: str, *, retry_after_seconds: float | None = None) -> None:
        self.status_code = status_code
        self.response_text = response_text
        self.retry_after_seconds = retry_after_seconds
        super().__init__(f"LLM HTTP 请求失败: status={status_code}, body={response_text[:500]}")


class LlmProviderResponseError(RuntimeError):
    pass


async def _post_count_tokens_json(
    url: str,
    headers: dict[str, str],
    body: dict[str, Any],
    *,
    cancellation_checker: CancellationChecker | None = None,
) -> dict[str, Any]:
    """Send a short-timeout JSON POST request to a provider's count-tokens endpoint."""
    _raise_if_cancelled(cancellation_checker)
    payload = json.dumps(body, ensure_ascii=False).encode("utf-8")
    timeout = httpx.Timeout(30.0, connect=10.0)
    try:
        _raise_if_cancelled(cancellation_checker)
        ssl_context = await get_shared_httpx_ssl_context(caller="llm_client.count_tokens")
        _raise_if_cancelled(cancellation_checker)
        async with httpx.AsyncClient(timeout=timeout, verify=ssl_context) as client:
            response = await client.post(url, content=payload, headers=headers)
            _raise_if_cancelled(cancellation_checker)
            if response.status_code >= 400:
                from agent_runtime.llm_client.provider_admission import parse_retry_after_seconds

                raise LlmHttpRequestError(
                    response.status_code,
                    response.text,
                    retry_after_seconds=parse_retry_after_seconds(response.headers.get("retry-after")),
                )
            data = response.json()
            if not isinstance(data, dict):
                raise LlmProviderResponseError("count_tokens response is not a JSON object.")
            return data
    except asyncio.CancelledError:
        if cancellation_checker is not None and cancellation_checker():
            raise LlmRequestCancelled("LLM request cancelled.") from None
        raise


def _parse_non_negative_int(value: Any, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise LlmProviderResponseError(f"count_tokens missing valid integer field: {field_name}={value!r}")
    return value


async def _count_openai_responses_tokens(
    *,
    resolved_model: ResolvedLlmProviderModel,
    rendered_messages: Any,
    system_prompt: str | None,
    tools: tuple[dict[str, Any], ...],
    request_params: dict[str, Any],
    api_key: str | None,
    cancellation_checker: CancellationChecker | None = None,
) -> int:
    if not isinstance(rendered_messages, OpenAIRenderResult):
        raise TypeError("openai_responses 渲染结果类型不正确。")
    body: dict[str, Any] = {
        "model": resolved_model.model_alias,
        "input": copy.deepcopy(rendered_messages.input),
    }
    if system_prompt is not None:
        body["instructions"] = system_prompt
    if tools:
        body["tools"] = copy.deepcopy(list(tools))
        if "parallel_tool_calls" in request_params:
            body["parallel_tool_calls"] = request_params["parallel_tool_calls"]
    for passthrough_key in ("reasoning", "text", "tool_choice", "truncation"):
        if passthrough_key in request_params:
            body[passthrough_key] = copy.deepcopy(request_params[passthrough_key])
    base_url = (resolved_model.api_base_url or "").rstrip("/")
    if base_url.endswith("/responses"):
        base_url = base_url[:-len("/responses")].rstrip("/")
    url = _join_url(base_url, "responses/input_tokens")
    headers = _json_headers(resolved_model.custom_headers)
    if api_key:
        headers.setdefault("Authorization", f"Bearer {api_key}")
    data = await _post_count_tokens_json(
        url, headers, body, cancellation_checker=cancellation_checker,
    )
    return _parse_non_negative_int(data.get("input_tokens"), "input_tokens")


async def _count_anthropic_messages_tokens(
    *,
    resolved_model: ResolvedLlmProviderModel,
    rendered_messages: Any,
    system_prompt: str | None,
    tools: tuple[dict[str, Any], ...],
    request_params: dict[str, Any],
    api_key: str | None,
    cancellation_checker: CancellationChecker | None = None,
) -> int:
    if not isinstance(rendered_messages, ClaudeRenderResult):
        raise TypeError("anthropic_messages 渲染结果类型不正确。")
    body: dict[str, Any] = {
        "model": resolved_model.model_alias,
        "messages": copy.deepcopy(rendered_messages.messages),
    }
    if system_prompt:
        body["system"] = _build_claude_cached_system(system_prompt)
    if tools:
        body["tools"] = _build_claude_cached_tools(tools)
    for passthrough_key in ("thinking", "tool_choice", "output_config"):
        if passthrough_key in request_params:
            body[passthrough_key] = copy.deepcopy(request_params[passthrough_key])
    base_url = (resolved_model.api_base_url or "").rstrip("/")
    if base_url.endswith("/messages"):
        base_url = base_url[:-len("/messages")].rstrip("/")
    if base_url and not base_url.endswith("/v1"):
        base_url = f"{base_url}/v1"
    url = _join_url(base_url, "messages/count_tokens") if base_url else _join_url("", "v1/messages/count_tokens")
    headers = _json_headers(resolved_model.custom_headers)
    if api_key:
        headers.setdefault("x-api-key", api_key)
    headers.setdefault("anthropic-version", "2023-06-01")
    data = await _post_count_tokens_json(
        url, headers, body, cancellation_checker=cancellation_checker,
    )
    return _parse_non_negative_int(data.get("input_tokens"), "input_tokens")


async def _count_gemini_tokens(
    *,
    resolved_model: ResolvedLlmProviderModel,
    rendered_messages: Any,
    system_prompt: str | None,
    tools: tuple[dict[str, Any], ...],
    request_params: dict[str, Any],
    api_key: str | None,
    cancellation_checker: CancellationChecker | None = None,
) -> int:
    if not isinstance(rendered_messages, GeminiRenderResult):
        raise TypeError("gemini_generate_content 渲染结果类型不正确。")
    del request_params
    gen_req: dict[str, Any] = {
        "model": f"models/{resolved_model.model_alias}",
        "contents": copy.deepcopy(rendered_messages.contents),
    }
    if system_prompt:
        gen_req["systemInstruction"] = {"parts": [{"text": system_prompt}]}
    if tools:
        fn_decls = [copy.deepcopy(t) for t in tools if "name" in t]
        gemini_tools: list[dict[str, Any]] = []
        if fn_decls:
            gemini_tools.append({"functionDeclarations": fn_decls})
        gemini_tools.extend([copy.deepcopy(t) for t in tools if "name" not in t])
        gen_req["tools"] = gemini_tools
    body = {"generateContentRequest": gen_req}
    base_url = (resolved_model.api_base_url or "").rstrip("/")
    if base_url:
        for method in (":streamGenerateContent", ":generateContent", ":countTokens"):
            if base_url.endswith(method):
                base_url = base_url[:-len(method)].rstrip("/")
        if base_url.endswith("/models"):
            base_url = base_url[:-len("/models")].rstrip("/")
        if not (base_url.endswith("/v1beta") or base_url.endswith("/v1")):
            base_url = f"{base_url}/v1beta"
    url = _join_url(
        base_url or "v1beta",
        f"models/{urllib.parse.quote(resolved_model.model_alias, safe='')}:countTokens",
    )
    if api_key and "key=" not in url:
        separator = "&" if "?" in url else "?"
        url = f"{url}{separator}key={urllib.parse.quote(api_key)}"
    headers = _json_headers(resolved_model.custom_headers)
    if api_key:
        headers.setdefault("x-goog-api-key", api_key)
    data = await _post_count_tokens_json(
        url, headers, body, cancellation_checker=cancellation_checker,
    )
    return _parse_non_negative_int(data.get("totalTokens"), "totalTokens")
