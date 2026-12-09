# -*- coding: utf-8 -*-
"""通用 LLM 请求领域服务。"""
from __future__ import annotations

import asyncio
import copy
import json
import logging
import os
import random
import re
import time
import uuid
from collections.abc import Mapping
from contextlib import suppress
from dataclasses import replace
from typing import Any, Awaitable, Callable

from agent_runtime.conversation_message.message.media_transport_policy import InlineMediaBudgetTracker
from agent_runtime.conversation_message.message.normalization import NormalizeContext, ResponseNormalizationError

import httpx

from agent_runtime.conversation_message.message.operations import (
    normalize_response,
    adopt_response,
    render_messages,
)
from agent_runtime.conversation_message.message.models import (
    AudioPart,
    Conversation,
    ImagePart,
    PdfPart,
    ThinkingPart,
    ToolResultPart,
    ToolUsePart,
    AssistantMessage,
    VideoPart,
)
from agent_runtime.conversation_message.message.openai_protocol import (
    OpenAIAdapter,
    OpenAIRenderResult,
)
from agent_runtime.communication.runtime_event_publisher import (
    NoopRuntimeEventPublisher,
    RuntimeEventPublisher,
)
from agent_runtime.llm_api_protocol import (
    API_FORMAT_ANTHROPIC_MESSAGES,
    API_FORMAT_GEMINI_GENERATE_CONTENT,
    API_FORMAT_OPENAI_CHAT_COMPLETIONS,
    API_FORMAT_OPENAI_RESPONSES,
    API_FORMAT_ZHIPU_CHAT_COMPLETIONS,
)
from agent_runtime.llm_client.llm_cost_calculator import calculate_llm_request_cost
from agent_runtime.llm_client.llm_protocol_clients import (
    LlmHttpRequestError,
    LlmProviderResponseError,
    LlmProtocolClient,
    LlmRequestCancelled,
)
from agent_runtime.llm_client.llm_request_models import (
    LlmPromptRequest,
    LlmPromptResponse,
    LlmTokenCountRequest,
    LlmTokenCountResult,
)
from agent_runtime.llm_client.llm_runtime_event_publish_queue import LlmRuntimeEventPublishQueue
from agent_runtime.llm_client.llm_stream_events import LlmSemanticStreamParser
from agent_runtime.llm_client.provider_admission import (
    ProviderAdmissionController,
    ProviderAdmissionOverloadedError,
    ProviderAdmissionScope,
)
from agent_runtime.llm_http_trace.models import LlmHttpTraceContext
from agent_runtime.llm_http_trace.service import LlmHttpTraceService

_ENV_VAR_PATTERN = re.compile(r"^\$\{([^}:]+)(?::-([^}]*))?\}$")
_SUPPRESSED_FRONTEND_SEMANTIC_EVENTS = {
    # llm.response.completed 需要发给前端更新 token/context 与已有 execution bubble。
    # 普通文本在流式阶段只通过 llm.content.started / llm.content.completed 通知右侧存在正文，
    # 最终普通文本内容由 agent.assistant.message.received 推送给左侧独立渲染。
    "llm.response.failed",
    "llm.thinking.delta",
    "llm.content.delta",
    "llm.tool_call.arguments.delta",
    "llm.tool_call.arguments.completed",
}
_PROJECTED_OUTPUT_SEMANTIC_EVENTS = {
    "llm.thinking.started",
    "llm.thinking.delta",
    "llm.thinking.completed",
    "llm.content.started",
    "llm.content.delta",
    "llm.content.completed",
    "llm.tool_call.started",
    "llm.tool_call.arguments.delta",
    "llm.tool_call.arguments.completed",
    "llm.tool_call.completed",
}
logger = logging.getLogger(__name__)
_DEFAULT_LLM_REQUEST_ATTEMPT_TIMEOUT_SECONDS = 60 * 60


def _resolve_default_llm_request_attempt_timeout_seconds() -> float:
    raw = os.environ.get("SPREAD_AI_LLM_REQUEST_ATTEMPT_TIMEOUT_SECONDS")
    if raw is not None and raw.strip():
        try:
            val = float(raw.strip())
            if val > 0:
                return val
        except ValueError:
            logger.warning(
                "无效的 SPREAD_AI_LLM_REQUEST_ATTEMPT_TIMEOUT_SECONDS 环境变量: %s，回退默认值 %s 秒",
                raw,
                _DEFAULT_LLM_REQUEST_ATTEMPT_TIMEOUT_SECONDS,
            )
    return float(_DEFAULT_LLM_REQUEST_ATTEMPT_TIMEOUT_SECONDS)


class LlmRequestService:
    """通用 LLM 请求服务。

    该服务负责一次 LLM 调用的公共编排：
    - 使用 conversation_message 渲染目标 api_format 的消息体；
    - 合并 LLM 注册模块中的 custom_request_params / thinking / tool_choice；
    - 按 provider/binding 的 API Key 列表轮换请求；
    - 按 retry 策略处理临时 HTTP 错误；
    - 将成功响应通过 ingest_response 写回统一 Conversation。
    """

    def __init__(
        self,
        protocol_clients: tuple[LlmProtocolClient, ...],
        resource_resolver: Any,
        event_publisher: RuntimeEventPublisher | None = None,
        http_trace_service: LlmHttpTraceService | None = None,
        definition_resolver: Any = None,
        media_ingestion: Any = None,
        provider_admission: ProviderAdmissionController | None = None,
        object_storage_settings_accessor: Callable[[], Any] | None = None,
    ) -> None:
        # 具体 API 协议客户端表。key 是 api_format，如 openai_responses。
        self._protocol_clients = {client.api_format: client for client in protocol_clients}

        # 多模态资源解析器。文本对话不会触发资源读取；图片/PDF 渲染时才会使用。
        self._resource_resolver = resource_resolver

        # 运行时事件发布器。用于把 LLM 请求关键节点推送到通用通信流。
        self._event_publisher = event_publisher or NoopRuntimeEventPublisher()

        self._http_trace_service = http_trace_service
        self._definition_resolver = definition_resolver
        self._media_ingestion = media_ingestion
        self._provider_admission = provider_admission or ProviderAdmissionController.from_environment()
        self._object_storage_settings_accessor = object_storage_settings_accessor

    async def _resolve_replace_base64_with_url(
        self,
        conversation: Conversation,
        request_render_options: Mapping[str, Any],
    ) -> bool:
        if "replace_base64_with_url" in request_render_options and request_render_options["replace_base64_with_url"] is not None:
            return bool(request_render_options["replace_base64_with_url"])
        if not _conversation_has_media(conversation):
            return True
        accessor = self._object_storage_settings_accessor
        if accessor is not None:
            repo = accessor()
            if repo is not None:
                from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
                settings = await monitored_to_thread(
                    repo.get_settings,
                    caller="llm_client",
                    operation="llm.object_storage_settings",
                    pool=BlockingPool.DB_CORE,
                )
                return bool(getattr(settings, "replace_base64_with_url", True))
        return True

    async def _call_with_provider_admission(
        self,
        *,
        scope: ProviderAdmissionScope,
        call_factory: Callable[[], Awaitable[Any]],
        request: LlmPromptRequest | None = None,
    ) -> Any:
        cancellation_checker = request.cancellation_checker if request is not None else None
        try:
            lease = await self._provider_admission.acquire(
                scope,
                deadline_at_epoch=(
                    time.time() + _resolve_default_llm_request_attempt_timeout_seconds()
                    if request is not None
                    else None
                ),
                cancellation_checker=cancellation_checker,
                register_canceller=request.request_canceller_observer if request is not None else None,
            )
        except asyncio.CancelledError:
            if cancellation_checker is not None and cancellation_checker():
                raise LlmRequestCancelled("LLM request cancelled.") from None
            raise
        try:
            return await call_factory()
        finally:
            # lease 只覆盖真实上游流式请求；响应归一化和消息采纳不占在途名额。
            await asyncio.shield(lease.release())

    def set_definition_resolver(self, resolver) -> None:
        self._definition_resolver = resolver
    async def resolve_request_definitions(self, request, resolved):
        if self._definition_resolver is None:
            raise ValueError("A current-definition resolver is required")
        return await self._definition_resolver.resolve(request, resolved)
    async def refresh_conversation_statistics(self, conversation) -> None:
        from agent_runtime.conversation_message.message.conversation_state import recompute_state
        conversation.state = await recompute_state(conversation.messages, self._resource_resolver, conversation.state)

    async def estimate_fixed_tokens(self, request: LlmPromptRequest) -> int | None:
        """按当前请求定义的系统提示词与工具 Schema 估算固定输入开销。"""
        from agent_runtime.conversation_message.message.context_token_estimator import estimate_fixed_overhead_tokens
        from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread

        if self._definition_resolver is None:
            return None
        resolved = request.resolved_model
        definitions = await self.resolve_request_definitions(request, resolved)
        return await monitored_to_thread(
            estimate_fixed_overhead_tokens,
            definitions.instructions,
            definitions.tools,
            caller="llm_client",
            operation="llm.estimate_fixed_tokens",
            pool=BlockingPool.CPU_RENDER,
        )

    async def count_tokens(self, request: LlmTokenCountRequest) -> LlmTokenCountResult:
        """按统一会话投影到目标协议并调用远端精确计数端点；不支持或失败时降级到校准估算。"""
        from agent_runtime.conversation_message.message.context_token_estimator import (
            estimate_fixed_overhead_tokens,
            estimate_message_tokens,
        )
        from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread

        resolved = request.resolved_model

        definitions: Any = None

        async def _fallback(reason: str) -> LlmTokenCountResult:
            if request.cancellation_checker is not None and request.cancellation_checker():
                raise LlmRequestCancelled("LLM request cancelled.")
            msg_tokens = await monitored_to_thread(
                lambda msgs: sum(estimate_message_tokens(m) for m in msgs),
                tuple(request.conversation.messages),
                caller="llm_client",
                operation="llm.count_tokens.fallback",
                pool=BlockingPool.CPU_RENDER,
            )
            if request.fallback_fixed_tokens is not None and request.fallback_message_scale is not None:
                total = max(
                    0,
                    int(request.fallback_fixed_tokens)
                    + round(int(msg_tokens) * float(request.fallback_message_scale)),
                )
            elif definitions is not None and int(request.fallback_overhead_tokens) == 0:
                fixed_tokens = await monitored_to_thread(
                    estimate_fixed_overhead_tokens,
                    definitions.instructions,
                    definitions.tools,
                    caller="llm_client",
                    operation="llm.count_tokens.fallback_fixed",
                    pool=BlockingPool.CPU_RENDER,
                )
                total = max(0, int(fixed_tokens) + int(msg_tokens))
            elif (
                int(request.fallback_overhead_tokens) == 0
                and request.fallback_fixed_tokens is None
                and self._definition_resolver is not None
            ):
                try:
                    resolved_defs = await self.resolve_request_definitions(
                        LlmPromptRequest(
                            conversation=request.conversation,
                            resolved_model=resolved,
                            render_options=dict(request.render_options),
                            request_overrides=dict(request.request_overrides),
                            cancellation_checker=request.cancellation_checker,
                        ),
                        resolved,
                    )
                    fixed_tokens = await monitored_to_thread(
                        estimate_fixed_overhead_tokens,
                        resolved_defs.instructions,
                        resolved_defs.tools,
                        caller="llm_client",
                        operation="llm.count_tokens.fallback_fixed",
                        pool=BlockingPool.CPU_RENDER,
                    )
                    total = max(0, int(fixed_tokens) + int(msg_tokens))
                except Exception:
                    total = max(0, int(msg_tokens))
            else:
                total = max(0, int(msg_tokens) + max(0, int(request.fallback_overhead_tokens)))
            return LlmTokenCountResult(
                input_tokens=total,
                measurement_source="calibrated_local_estimate",
                api_format=resolved.api_format,
                fallback_reason=reason,
            )

        client = self._protocol_clients.get(resolved.api_format)
        count_fn = getattr(client, "count_tokens", None) if client is not None else None
        if client is None or not callable(count_fn):
            return await _fallback(f"unsupported_api_format:{resolved.api_format}")

        owns_credentials = bool(getattr(client, "owns_credentials_and_retries", False))
        if not owns_credentials:
            headers = dict(resolved.custom_headers)
            if not any(key.lower() == "x-relay-session-id" for key in headers):
                headers["x-relay-session-id"] = request.conversation.id
            resolved = replace(resolved, custom_headers=headers)

        if self._definition_resolver is None:
            return await _fallback("missing_definition_resolver")

        prompt_like_request = LlmPromptRequest(
            conversation=request.conversation,
            resolved_model=resolved,
            render_options=dict(request.render_options),
            request_overrides=dict(request.request_overrides),
            cancellation_checker=request.cancellation_checker,
        )
        request_params = _merge_request_params(prompt_like_request)
        request_params.pop("stream", None)
        reserved = {"instructions", "system", "systemInstruction", "tools", "messages", "input", "contents", "cachedContent"}
        if reserved.intersection(request_params):
            return await _fallback("reserved_request_override_conflict")

        try:
            definitions = await self.resolve_request_definitions(prompt_like_request, resolved)
            replace_base64_with_url = await self._resolve_replace_base64_with_url(
                request.conversation,
                request.render_options,
            )
            render_options = {
                **request.render_options,
                "request_params": request_params,
                "supported_input_modalities": resolved.supported_input_modalities,
                "agent_definitions": definitions.agent_definitions,
                "definition_fingerprint": definitions.fingerprint,
                "replace_base64_with_url": replace_base64_with_url,
                "_inline_media_tracker": InlineMediaBudgetTracker(resolved.api_format),
            }
            if "prompt_cache_breakpoint" in request_params:
                render_options["prompt_cache_breakpoint"] = request_params.pop("prompt_cache_breakpoint")
            rendered_messages = await render_messages(
                request.conversation,
                resolved.api_format,
                self._resource_resolver,
                render_options,
            )
        except asyncio.CancelledError:
            raise
        except LlmRequestCancelled:
            raise
        except Exception as exc:
            logger.warning("count_tokens 渲染阶段失败，降级本地校准估算: api_format=%s err=%s", resolved.api_format, exc)
            return await _fallback(f"render_error:{exc.__class__.__name__}")

        api_key_items = [] if owns_credentials else list(resolved.api_keys)
        api_keys: list[str | None] = [item.key for item in api_key_items]
        if owns_credentials or not api_keys:
            api_keys = [None]

        last_reason = f"endpoint_unsupported:{resolved.api_format}"
        for raw_api_key in api_keys:
            if request.cancellation_checker is not None and request.cancellation_checker():
                raise LlmRequestCancelled("LLM request cancelled.")
            try:
                api_key = None if owns_credentials else (
                    _resolve_api_key(raw_api_key) if raw_api_key is not None else None
                )
            except Exception as exc:
                last_reason = f"api_key_error:{exc.__class__.__name__}"
                continue
            try:
                counted = await count_fn(
                    resolved_model=resolved,
                    rendered_messages=rendered_messages,
                    system_prompt=definitions.instructions,
                    tools=definitions.tools,
                    request_params=dict(request_params),
                    api_key=api_key,
                    cancellation_checker=request.cancellation_checker,
                )
            except LlmRequestCancelled:
                raise
            except asyncio.CancelledError:
                if request.cancellation_checker is not None and request.cancellation_checker():
                    raise LlmRequestCancelled("LLM request cancelled.") from None
                raise
            except Exception as exc:
                status_code = getattr(exc, "status_code", None)
                last_reason = f"http_{status_code}" if status_code is not None else f"remote_error:{exc.__class__.__name__}"
                logger.info(
                    "远端 count_tokens 不可用，尝试下一把 Key 或降级估算: api_format=%s reason=%s",
                    resolved.api_format,
                    last_reason,
                )
                continue
            if counted is None:
                return await _fallback(f"endpoint_unsupported:{resolved.api_format}")
            return LlmTokenCountResult(
                input_tokens=int(counted),
                measurement_source="provider_api",
                api_format=resolved.api_format,
            )

        return await _fallback(last_reason)
    async def request_standard_responses(
        self,
        *,
        resolved_model: Any,
        conversation_id: str,
        input_items: list[Any],
        system_prompt: str | None,
        tools: tuple[dict[str, Any], ...],
        request_params: dict[str, Any],
        api_key: str | None,
        api_key_index: int = 0,
        prompt_cache_key: str | None = None,
    ) -> Any:
        """Dispatch using the caller's configured key position (zero for a single/default key)."""
        resolved = resolved_model
        if resolved.api_format != API_FORMAT_OPENAI_RESPONSES:
            raise ValueError(
                f"Standard Responses dispatch only supports {API_FORMAT_OPENAI_RESPONSES}; "
                f"received {resolved.api_format}."
            )
        client = self._protocol_clients.get(resolved.api_format)
        if client is None:
            raise ValueError(
                f"当前 LLM 请求客户端不支持 api_format={resolved.api_format}。"
            )
        owns_credentials_and_retries = bool(
            getattr(client, "owns_credentials_and_retries", False)
        )
        if not owns_credentials_and_retries:
            headers = dict(resolved.custom_headers)
            if not any(key.lower() == "x-relay-session-id" for key in headers):
                headers["x-relay-session-id"] = conversation_id
            resolved = replace(resolved, custom_headers=headers)
        request_params = dict(request_params)
        client_system_prompt = system_prompt
        client_tools = tools
        rendered_messages = OpenAIRenderResult(
            input=copy.deepcopy(input_items), prompt_cache_key=prompt_cache_key or conversation_id,
        )
        client_request_kwargs: dict[str, Any] = {
            "resolved_model": resolved,
            "rendered_messages": rendered_messages,
            "system_prompt": client_system_prompt,
            "tools": client_tools,
            "request_params": dict(request_params),
            "api_key": None if owns_credentials_and_retries else api_key,
            "http_trace_service": self._http_trace_service,
        }
        if owns_credentials_and_retries:
            client_request_kwargs["conversation_id"] = conversation_id
        return await self._call_with_provider_admission(
            scope=_provider_admission_scope(
                resolved, key_index=api_key_index, owns_credentials_and_retries=owns_credentials_and_retries,
            ),
            call_factory=lambda: client.request(**client_request_kwargs),
        )

    async def send_prompt(self, request: LlmPromptRequest) -> LlmPromptResponse:
        """发送请求并返回未采纳响应；调用方负责显式追加和保存。"""
        resolved = request.resolved_model
        client = self._protocol_clients.get(resolved.api_format)
        if client is None:
            raise ValueError(
                f"当前 LLM 请求客户端不支持 api_format={resolved.api_format}。"
            )
        owns_credentials_and_retries = bool(
            getattr(client, "owns_credentials_and_retries", False)
        )
        if not owns_credentials_and_retries:
            resolved = _with_default_relay_session_header(request)

        request_params = _merge_request_params(request)
        if self._definition_resolver is None:
            raise ValueError("A current-definition resolver is required")
        reserved = {"instructions", "system", "systemInstruction", "tools", "messages", "input", "contents", "cachedContent"}
        conflicts = reserved.intersection(request_params)
        if conflicts:
            raise ValueError(f"Message/configuration fields must be resolved by ID, not request overrides: {sorted(conflicts)}")
        definitions = await self.resolve_request_definitions(request, resolved)
        client_system_prompt = definitions.instructions
        client_tools = definitions.tools
        replace_base64_with_url = await self._resolve_replace_base64_with_url(
            request.conversation,
            request.render_options,
        )
        tracker = InlineMediaBudgetTracker(resolved.api_format)
        render_options = {
            **request.render_options,
            "request_params": request_params,
            "supported_input_modalities": resolved.supported_input_modalities,
            "agent_definitions": definitions.agent_definitions,
            "definition_fingerprint": definitions.fingerprint,
            "replace_base64_with_url": replace_base64_with_url,
            "_inline_media_tracker": tracker,
        }
        if "prompt_cache_breakpoint" in request_params:
            render_options["prompt_cache_breakpoint"] = request_params.pop("prompt_cache_breakpoint")
        rendered_messages = await render_messages(
            request.conversation,
            resolved.api_format,
            self._resource_resolver,
            render_options,
        )
        if tracker.decisions:
            logger.info(
                "多模态传输投影决策: conversation_id=%s api_format=%s replace_switch=%s total_inline_bytes=%d summary=%s",
                request.conversation.id,
                resolved.api_format,
                replace_base64_with_url,
                tracker.total_inline_bytes,
                tracker.summary(),
            )
        api_key_items = [] if owns_credentials_and_retries else list(resolved.api_keys)
        api_keys: list[str | None] = [item.key for item in api_key_items]
        if owns_credentials_and_retries or not api_keys:
            api_keys = [None]

        llm_call_id = request.llm_call_id or f"llm-call-{uuid.uuid4().hex}"
        call_started_at = time.perf_counter()
        attempt_count = 0
        last_error: Exception | None = None
        last_service_call_error: Exception | None = None
        for key_index, raw_api_key in enumerate(api_keys):
            api_key_name = api_key_items[key_index].name if key_index < len(api_key_items) else None
            request_attempt_started_at = time.perf_counter()
            attempt_count += 1
            retry_index = 0
            llm_request_id = _build_llm_request_id(
                llm_call_id=llm_call_id,
                candidate_index=request.candidate_index,
                api_key_index=key_index,
                retry_index=retry_index,
            )
            api_key_label = None if owns_credentials_and_retries else _api_key_label(raw_api_key, api_key_name)
            try:
                api_key = None if owns_credentials_and_retries else (
                    _resolve_api_key(raw_api_key) if raw_api_key is not None else None
                )
                api_key_label = None if owns_credentials_and_retries else _api_key_label(api_key, api_key_name)
            except Exception as exc:
                last_error = exc
                request_payload = _build_request_attempt_payload(
                    llm_call_id=llm_call_id,
                    llm_request_id=llm_request_id,
                    resolved=resolved,
                    candidate_index=request.candidate_index,
                    api_key_index=key_index,
                    api_key_label=api_key_label,
                    retry_index=retry_index,
                    attempt_count=attempt_count,
                    tool_count=len(client_tools),
                    api_key_count=len(api_keys),
                    purpose=request.purpose,
                )
                await self._event_publisher.publish(
                    request.communication_context,
                    "llm.request.started",
                    request_payload,
                    source="llm_client",
                    metadata={"conversation_id": request.conversation.id},
                )
                _notify_request_event(request, "llm.request.started", request_payload)
                if request.request_attempt_observer is not None:
                    request.request_attempt_observer(dict(request_payload))
                retry_target = _build_retry_target_payload(
                    resolved=resolved,
                    candidate_index=request.candidate_index,
                    api_key_index=key_index,
                    retry_index=retry_index,
                    max_retries=0,
                    api_key_count=len(api_keys),
                    next_resolved_model=request.next_resolved_model,
                    retryable=False,
                )
                failed_payload = {
                    **request_payload,
                    "attempt_count": attempt_count,
                    "error_type": exc.__class__.__name__,
                    "error_message": str(exc),
                    "failed_stage": "api_key_resolution",
                    "partial_response": False,
                    "duration_ms": int((time.perf_counter() - request_attempt_started_at) * 1000),
                    **retry_target,
                }
                await self._event_publisher.publish(
                    request.communication_context,
                    "llm.request.failed",
                    failed_payload,
                    source="llm_client",
                    metadata={"conversation_id": request.conversation.id},
                )
                _notify_request_event(request, "llm.request.failed", failed_payload)
                continue
            request_payload = _build_request_attempt_payload(
                llm_call_id=llm_call_id,
                llm_request_id=llm_request_id,
                resolved=resolved,
                candidate_index=request.candidate_index,
                api_key_index=key_index,
                api_key_label=api_key_label,
                retry_index=retry_index,
                attempt_count=attempt_count,
                tool_count=len(client_tools),
                api_key_count=len(api_keys),
                purpose=request.purpose,
            )
            await self._event_publisher.publish(
                request.communication_context,
                "llm.request.started",
                request_payload,
                source="llm_client",
                metadata={"conversation_id": request.conversation.id},
            )
            _notify_request_event(request, "llm.request.started", request_payload)
            if request.request_attempt_observer is not None:
                request.request_attempt_observer(dict(request_payload))
            max_retries = 0 if owns_credentials_and_retries else resolved.retry.max_retries_per_key
            for retry_index in range(max_retries + 1):
                if retry_index > 0:
                    request_attempt_started_at = time.perf_counter()
                    attempt_count += 1
                    llm_request_id = _build_llm_request_id(
                        llm_call_id=llm_call_id,
                        candidate_index=request.candidate_index,
                        api_key_index=key_index,
                        retry_index=retry_index,
                    )
                    request_payload = _build_request_attempt_payload(
                        llm_call_id=llm_call_id,
                        llm_request_id=llm_request_id,
                        resolved=resolved,
                        candidate_index=request.candidate_index,
                        api_key_index=key_index,
                        api_key_label=api_key_label,
                        retry_index=retry_index,
                        attempt_count=attempt_count,
                        tool_count=len(client_tools),
                        api_key_count=len(api_keys),
                        purpose=request.purpose,
                    )
                    await self._event_publisher.publish(
                        request.communication_context,
                        "llm.request.started",
                        request_payload,
                        source="llm_client",
                        metadata={"conversation_id": request.conversation.id},
                    )
                    _notify_request_event(request, "llm.request.started", request_payload)
                    if request.request_attempt_observer is not None:
                        request.request_attempt_observer(dict(request_payload))
                stream_state: dict[str, bool] = {
                    "response_started": False,
                    "response_failed": False,
                    "output_projected": False,
                }
                api_response_received = False
                if key_index > 0 or retry_index > 0:
                    definitions = await self.resolve_request_definitions(request, resolved)
                    client_system_prompt = definitions.instructions
                    client_tools = definitions.tools
                    render_options = {
                        **render_options,
                        "agent_definitions": definitions.agent_definitions,
                        "definition_fingerprint": definitions.fingerprint,
                        "_inline_media_tracker": InlineMediaBudgetTracker(resolved.api_format),
                    }
                    rendered_messages = await render_messages(
                        request.conversation, resolved.api_format, self._resource_resolver, render_options,
                    )
                request_payload["definition_fingerprint"] = definitions.fingerprint
                request_payload["tool_count"] = len(client_tools)
                try:
                    stream_event_handler = _build_stream_event_handler(
                        publisher=self._event_publisher,
                        context=request.communication_context,
                        conversation_id=request.conversation.id,
                        request_event_observer=request.request_event_observer,
                        llm_call_id=llm_call_id,
                        llm_request_id=llm_request_id,
                        provider_id=resolved.provider_id,
                        binding_id=resolved.binding_id,
                        model_id=resolved.model_id,
                        model_alias=resolved.model_alias,
                        api_format=resolved.api_format,
                        candidate_index=request.candidate_index,
                        api_key_index=key_index,
                        api_key_label=api_key_label,
                        retry_index=retry_index,
                        attempt_count=attempt_count,
                        stream_state=stream_state,
                    )
                    client_request_kwargs: dict[str, Any] = {
                        "resolved_model": resolved,
                        "rendered_messages": rendered_messages,
                        "system_prompt": client_system_prompt,
                        "tools": client_tools,
                        "request_params": request_params,
                        "api_key": api_key,
                        "stream_event_handler": stream_event_handler,
                        "http_trace_service": self._http_trace_service,
                        "http_trace_context": _build_http_trace_context(
                            request=request,
                            resolved=resolved,
                            llm_call_id=llm_call_id,
                            llm_request_id=llm_request_id,
                            api_key_index=key_index,
                            retry_index=retry_index,
                            attempt_count=attempt_count,
                        ),
                        "cancellation_checker": request.cancellation_checker,
                    }
                    if owns_credentials_and_retries:
                        client_request_kwargs["conversation_id"] = request.conversation.id
                    try:
                        raw_response = await self._call_with_provider_admission(
                            scope=_provider_admission_scope(
                                resolved,
                                key_index=key_index,
                                owns_credentials_and_retries=owns_credentials_and_retries,
                            ),
                            call_factory=lambda: _await_client_request(
                                client.request(**client_request_kwargs),
                                request,
                            ),
                            request=request,
                        )
                        await stream_event_handler.close()
                    except BaseException:
                        await stream_event_handler.abort()
                        raise
                    if request.cancellation_checker is not None and request.cancellation_checker():
                        raise LlmRequestCancelled("LLM request cancelled.")
                    api_response_received = True
                    if not stream_state.get("response_started"):
                        stream_state["response_started"] = True
                        response_started_payload = {**request_payload, "content_type": None}
                        await self._event_publisher.publish(
                            request.communication_context,
                            "llm.response.started",
                            response_started_payload,
                            source="llm_client",
                            metadata={"conversation_id": request.conversation.id},
                        )
                        _notify_request_event(request, "llm.response.started", response_started_payload)
                    normalization_result = await normalize_response(
                        resolved.api_format, raw_response,
                        NormalizeContext(vendor=resolved.provider_id, request_id=llm_request_id,
                                         media_ingestion=self._media_ingestion),
                    )
                    if request.cancellation_checker is not None and request.cancellation_checker():
                        raise LlmRequestCancelled("LLM request cancelled.")
                    assistant_message = normalization_result.message
                    _ensure_complete_assistant_message(assistant_message)
                    token_usage = _extract_token_usage(resolved.api_format, raw_response)
                    request_cost = calculate_llm_request_cost(resolved, token_usage)
                except LlmRequestCancelled as exc:
                    cancelled_payload = {
                        **request_payload,
                        "attempt_count": attempt_count,
                        "cancelled_by": "user",
                        "cancelled_stage": "response_stream" if stream_state.get("response_started") else "before_response",
                        "partial_response": stream_state.get("output_projected") is True,
                        "duration_ms": int((time.perf_counter() - request_attempt_started_at) * 1000),
                        "reason": str(exc) or "LLM request cancelled.",
                    }
                    await self._event_publisher.publish(
                        request.communication_context,
                        "llm.request.cancelled",
                        cancelled_payload,
                        source="llm_client",
                        metadata={"conversation_id": request.conversation.id},
                    )
                    _notify_request_event(request, "llm.request.cancelled", cancelled_payload)
                    raise
                except ResponseNormalizationError as exc:
                    failed_payload = {
                        **request_payload,
                        "attempt_count": attempt_count,
                        "error_type": type(exc.cause).__name__,
                        "error_message": str(exc),
                        "failed_stage": "response_normalization",
                        "retryable": False,
                        "response_available": True,
                    }
                    await self._event_publisher.publish(
                        request.communication_context, "llm.request.failed", failed_payload,
                        source="llm_client", metadata={"conversation_id": request.conversation.id},
                    )
                    _notify_request_event(request, "llm.request.failed", failed_payload)
                    raise
                except Exception as exc:  # noqa: BLE001 - 需要统一处理不同 SDK/HTTP 异常
                    service_failure = (
                        api_response_received
                        or stream_state.get("response_started") is True
                        or _is_llm_service_call_failure(exc)
                    )
                    if not service_failure:
                        raise
                    service_error = _as_llm_service_failure(exc)
                    last_error = service_error
                    last_service_call_error = service_error
                    partial_output = bool(getattr(service_error, "partial_output", False) or stream_state["output_projected"])
                    if partial_output and not bool(getattr(service_error, "partial_output", False)):
                        setattr(service_error, "partial_output", True)
                    retry_target = _build_retry_target_payload(
                        resolved=resolved,
                        candidate_index=request.candidate_index,
                        api_key_index=key_index,
                        retry_index=retry_index,
                        max_retries=max_retries,
                        api_key_count=len(api_keys),
                        next_resolved_model=request.next_resolved_model,
                        retryable=not owns_credentials_and_retries and _should_retry(
                            service_error, resolved.retry.retryable_status_codes,
                        ),
                        partial_output=partial_output,
                    )
                    failed_payload = {
                        **request_payload,
                        "attempt_count": attempt_count,
                        "error_type": service_error.__class__.__name__,
                        "error_message": str(service_error),
                        "failed_stage": "response_stream" if stream_state.get("response_started") else "before_response",
                        "partial_response": partial_output,
                        "duration_ms": int((time.perf_counter() - request_attempt_started_at) * 1000),
                        **retry_target,
                    }
                    diagnostic = _explicit_error_diagnostic(
                        service_error,
                        provider_id=resolved.provider_id,
                        api_format=resolved.api_format,
                    )
                    if diagnostic is not None:
                        failed_payload["diagnostic"] = diagnostic
                    await self._event_publisher.publish(
                        request.communication_context,
                        "llm.request.failed",
                        failed_payload,
                        source="llm_client",
                        metadata={"conversation_id": request.conversation.id},
                    )
                    _notify_request_event(request, "llm.request.failed", failed_payload)
                    if partial_output or not _should_retry(service_error, resolved.retry.retryable_status_codes):
                        break
                    if retry_index >= max_retries:
                        break
                    await asyncio.sleep(_retry_delay(resolved.retry.initial_delay_seconds, resolved.retry.max_delay_seconds, retry_index))
                else:
                    active_tracker = render_options.get("_inline_media_tracker")
                    degradation_notices = (
                        active_tracker.degraded_notices(reasons={"user_switch_off", "oss_url_missing"})
                        if active_tracker is not None
                        else ()
                    )
                    completed_payload = {
                        **request_payload,
                        "definition_fingerprint": definitions.fingerprint,
                        "assistant_part_count": len(assistant_message.content),
                        "thinking_part_count": _count_parts(assistant_message.content, ThinkingPart),
                        "tool_use_part_count": _count_parts(assistant_message.content, ToolUsePart),
                        "duration_ms": int((time.perf_counter() - request_attempt_started_at) * 1000),
                        "call_duration_ms": int((time.perf_counter() - call_started_at) * 1000),
                        "token_usage": token_usage,
                        "cost": request_cost,
                        "context_window_max": resolved.context_window,
                    }
                    if degradation_notices:
                        completed_payload["media_degradation_notices"] = list(degradation_notices)
                    await self._event_publisher.publish(
                        request.communication_context,
                        "llm.response.completed",
                        completed_payload,
                        source="llm_client",
                        metadata={"conversation_id": request.conversation.id},
                    )
                    _notify_request_event(request, "llm.response.completed", completed_payload)
                    return LlmPromptResponse(
                        raw_response=raw_response,
                        assistant_message=assistant_message,
                        normalization_result=normalization_result,
                        render_state={
                            "provider": resolved.api_format,
                            "options": {k: v for k, v in render_options.items() if k != "_inline_media_tracker"},
                            "media_transport": active_tracker.summary() if active_tracker is not None else {},
                            "cache_breakpoint_indexes": getattr(rendered_messages, "applied_cache_breakpoint_indexes", None),
                        },
                        definition_fingerprint=definitions.fingerprint,
                        api_key_index=key_index,
                        attempt_count=attempt_count,
                        token_usage=token_usage,
                        context_window_max=resolved.context_window,
                        provider_id=resolved.provider_id,
                        binding_id=resolved.binding_id,
                        model_id=resolved.model_id,
                        model_alias=resolved.model_alias,
                        llm_call_id=llm_call_id,
                        llm_request_id=llm_request_id,
                        cost=request_cost,
                        media_degradation_notices=degradation_notices,
                    )
            # A key change would replay the same prompt just as a same-key retry would.
            if getattr(last_error, "partial_output", False):
                break
        if last_error is not None:
            partial_output_error = bool(getattr(last_error, "partial_output", False))
            if request.next_resolved_model is None or partial_output_error:
                call_failed_payload = {
                    "llm_call_id": llm_call_id,
                    "llm_request_id": llm_request_id,
                    "candidate_index": request.candidate_index,
                    "attempt_count": attempt_count,
                    "error_type": last_error.__class__.__name__,
                    "error_message": str(last_error),
                    "duration_ms": int((time.perf_counter() - call_started_at) * 1000),
                }
                diagnostic = _explicit_error_diagnostic(
                    last_error,
                    provider_id=resolved.provider_id,
                    api_format=resolved.api_format,
                )
                if diagnostic is not None:
                    call_failed_payload["diagnostic"] = diagnostic
                await self._event_publisher.publish(
                    request.communication_context,
                    "llm.call.failed",
                    call_failed_payload,
                    source="llm_client",
                    metadata={"conversation_id": request.conversation.id},
                )
            if partial_output_error:
                raise last_error
            if last_service_call_error is not None or request.next_resolved_model is not None:
                cause = last_service_call_error or last_error
                raise LlmProviderModelServiceUnavailable(
                    provider_id=resolved.provider_id,
                    binding_id=resolved.binding_id,
                    attempt_count=attempt_count,
                    cause=cause,
                ) from cause
            raise last_error
        raise RuntimeError("LLM 请求未执行。")


class LlmProviderModelServiceUnavailable(RuntimeError):
    def __init__(self, *, provider_id: str, binding_id: str, attempt_count: int, cause: Exception) -> None:
        self.provider_id = provider_id
        self.binding_id = binding_id
        self.attempt_count = attempt_count
        self.cause = cause
        diagnostic = _explicit_error_diagnostic(
            cause,
            provider_id=provider_id,
        )
        if diagnostic is not None:
            self.diagnostic = diagnostic
        cause_text = str(cause).strip()
        cause_detail = f"{cause.__class__.__name__}: {cause_text}" if cause_text else cause.__class__.__name__
        super().__init__(
            f"LLM 服务商模型调用未成功响应: provider={provider_id}, binding={binding_id}, "
            f"attempt_count={attempt_count}, cause={cause_detail}"
        )


class LlmRequestTimeoutError(TimeoutError):
    """单次 LLM 请求 attempt 超过业务级总耗时上限。"""

    def __init__(self, *, timeout_seconds: float) -> None:
        self.timeout_seconds = timeout_seconds
        super().__init__(f"LLM 请求单次 attempt 超过业务级总超时 {timeout_seconds:g} 秒。")


def _merge_request_params(request: LlmPromptRequest) -> dict[str, Any]:
    """合并 registry 自定义 JSON 字段和本轮覆盖参数。"""
    resolved = request.resolved_model
    merged: dict[str, Any] = {}
    _merge_json_field(merged, resolved.custom_request_params, "custom_request_params")
    _merge_json_field(merged, resolved.thinking, "thinking")
    _merge_json_field(merged, resolved.tool_choice, "tool_choice")
    merged.update(request.request_overrides)
    merged["stream"] = True
    return merged


def _notify_request_event(request: LlmPromptRequest, event_type: str, payload: dict[str, Any]) -> None:
    if request.request_event_observer is None:
        return
    try:
        request.request_event_observer(event_type, dict(payload))
    except Exception:
        return


def _notify_request_observer(
    observer: Callable[[str, dict[str, Any]], None] | None,
    event_type: str,
    payload: dict[str, Any],
) -> None:
    if observer is None:
        return
    try:
        observer(event_type, dict(payload))
    except Exception:
        return


def _response_payload_projects_output(response: Any) -> bool:
    if not isinstance(response, dict):
        return False
    if isinstance(response.get("output_text"), str) and response["output_text"]:
        return True
    output = response.get("output")
    if not isinstance(output, list):
        return False
    return any(
        isinstance(item, dict)
        and item.get("type") in {"message", "reasoning", "function_call", "custom_tool_call"}
        for item in output
    )


def _provider_event_projects_output(
    api_format: str,
    event_name: str,
    data: dict[str, Any] | None,
) -> bool:
    if api_format != API_FORMAT_OPENAI_RESPONSES:
        return False
    if not isinstance(data, dict):
        return False
    event_type = str(data.get("type") or event_name)
    if _response_payload_projects_output(data.get("response")):
        return True
    if event_type in {
        "response.output_text.delta",
        "response.reasoning_summary_text.delta",
        "response.reasoning_text.delta",
        "response.refusal.delta",
        "response.function_call_arguments.delta",
        "response.custom_tool_call_input.delta",
    }:
        return bool(data.get("delta"))
    if event_type in {"response.function_call_arguments.done", "response.custom_tool_call_input.done"}:
        return bool(data.get("arguments") or data.get("input"))
    if event_type in {
        "response.output_text.done",
        "response.reasoning_summary_text.done",
        "response.reasoning_text.done",
    }:
        return bool(data.get("text"))
    if event_type == "response.refusal.done":
        return bool(data.get("refusal"))
    if event_type in {"response.output_item.added", "response.output_item.done"}:
        item = data.get("item")
        return isinstance(item, dict) and item.get("type") in {
            "message",
            "reasoning",
            "function_call",
            "custom_tool_call",
        }
    return False


def _with_default_relay_session_header(request: LlmPromptRequest):
    headers = dict(request.resolved_model.custom_headers)
    if not any(key.lower() == "x-relay-session-id" for key in headers):
        headers["x-relay-session-id"] = request.conversation.id
    return replace(request.resolved_model, custom_headers=headers)


def _build_llm_request_id(
    *,
    llm_call_id: str,
    candidate_index: int,
    api_key_index: int,
    retry_index: int,
) -> str:
    return f"{llm_call_id}:candidate-{candidate_index}:key-{api_key_index}:retry-{retry_index}"


def _build_request_attempt_payload(
    *,
    llm_call_id: str,
    llm_request_id: str,
    resolved: Any,
    candidate_index: int,
    api_key_index: int,
    api_key_label: str | None,
    retry_index: int,
    attempt_count: int,
    tool_count: int,
    api_key_count: int,
    purpose: str | None = None,
) -> dict[str, Any]:
    payload = {
        "llm_call_id": llm_call_id,
        "llm_request_id": llm_request_id,
        "candidate_index": candidate_index,
        "provider_id": resolved.provider_id,
        "binding_id": resolved.binding_id,
        "model_id": resolved.model_id,
        "model_alias": resolved.model_alias,
        "api_format": resolved.api_format,
        "api_key_index": api_key_index,
        "api_key_label": api_key_label,
        "retry_index": retry_index,
        "attempt_count": attempt_count,
        "tool_count": tool_count,
        "api_key_count": api_key_count,
    }
    if purpose:
        payload["purpose"] = purpose
    return payload


def _build_retry_target_payload(
    *,
    resolved: Any,
    candidate_index: int,
    api_key_index: int,
    retry_index: int,
    max_retries: int,
    api_key_count: int,
    next_resolved_model: Any | None,
    retryable: bool,
    partial_output: bool = False,
) -> dict[str, Any]:
    if partial_output:
        return {"retryable": False, "will_retry": False, "final": True}
    retry_same_key = retryable and retry_index < max_retries
    retry_next_key = not retry_same_key and api_key_index < api_key_count - 1
    retry_next_candidate = not retry_same_key and not retry_next_key and next_resolved_model is not None
    payload: dict[str, Any] = {
        "retryable": retryable,
        "will_retry": retry_same_key or retry_next_key or retry_next_candidate,
    }
    payload["final"] = not payload["will_retry"]
    if retry_same_key:
        payload.update({
            "next_candidate_index": candidate_index,
            "next_provider_id": resolved.provider_id,
            "next_binding_id": resolved.binding_id,
            "next_model_id": resolved.model_id,
            "next_model_alias": resolved.model_alias,
            "next_api_format": resolved.api_format,
            "next_api_key_index": api_key_index,
            "next_retry_index": retry_index + 1,
        })
    elif retry_next_key:
        payload.update({
            "next_candidate_index": candidate_index,
            "next_provider_id": resolved.provider_id,
            "next_binding_id": resolved.binding_id,
            "next_model_id": resolved.model_id,
            "next_model_alias": resolved.model_alias,
            "next_api_format": resolved.api_format,
            "next_api_key_index": api_key_index + 1,
            "next_retry_index": 0,
        })
    elif retry_next_candidate:
        payload.update({
            "next_candidate_index": candidate_index + 1,
            "next_provider_id": next_resolved_model.provider_id,
            "next_binding_id": next_resolved_model.binding_id,
            "next_model_id": next_resolved_model.model_id,
            "next_model_alias": next_resolved_model.model_alias,
            "next_api_format": next_resolved_model.api_format,
            "next_api_key_index": 0,
            "next_retry_index": 0,
        })
    return payload


def _build_http_trace_context(
    *,
    request: LlmPromptRequest,
    resolved: Any,
    llm_call_id: str,
    llm_request_id: str,
    api_key_index: int,
    retry_index: int,
    attempt_count: int,
) -> LlmHttpTraceContext:
    communication_context = request.communication_context
    metadata = communication_context.metadata if communication_context is not None else {}
    return LlmHttpTraceContext(
        llm_request_id=llm_request_id,
        llm_call_id=llm_call_id,
        conversation_id=request.conversation.id,
        task_id=_text_or_none(metadata.get("task_id")),
        instance_id=_text_or_none(metadata.get("agent_instance_id")),
        trace_id=communication_context.trace_id if communication_context is not None else None,
        provider_id=resolved.provider_id,
        binding_id=resolved.binding_id,
        model_id=resolved.model_id,
        model_alias=resolved.model_alias,
        api_format=resolved.api_format,
        candidate_index=request.candidate_index,
        api_key_index=api_key_index,
        retry_index=retry_index,
        attempt_count=attempt_count,
    )


def _text_or_none(value: Any) -> str | None:
    if isinstance(value, str) and value.strip():
        return value
    return None


def _merge_json_field(target: dict[str, Any], json_text: str | None, fallback_key: str) -> None:
    """把用户自定义 JSON 字符串合并到请求参数。"""
    if json_text is None:
        return
    value = json.loads(json_text)
    if isinstance(value, dict):
        target.update(value)
    else:
        target[fallback_key] = value


class _AttemptStreamEvents:
    """A callback is shared across copies of request options; its queue belongs to one attempt."""

    def __init__(self, handle: Callable[[dict[str, Any]], Awaitable[None]], queue: LlmRuntimeEventPublishQueue) -> None:
        self._handle = handle
        self._queue = queue

    def __copy__(self) -> _AttemptStreamEvents:
        return self

    def __deepcopy__(self, memo: dict[int, Any]) -> _AttemptStreamEvents:
        return self

    async def __call__(self, event: dict[str, Any]) -> None:
        try:
            await self._handle(event)
            if event.get("event_type") in {"llm.response.stream.completed", "llm.response.stream.failed"}:
                await self.close()
        except asyncio.CancelledError:
            await self.abort()
            raise

    async def close(self) -> None:
        await self._queue.close()

    async def abort(self) -> None:
        await self._queue.abort()


def _build_stream_event_handler(
    *,
    publisher: RuntimeEventPublisher,
    context: Any,
    conversation_id: str,
    request_event_observer: Callable[[str, dict[str, Any]], None] | None,
    llm_call_id: str,
    llm_request_id: str,
    provider_id: str,
    binding_id: str,
    model_id: str,
    model_alias: str,
    api_format: str,
    candidate_index: int,
    api_key_index: int,
    api_key_label: str | None,
    retry_index: int,
    attempt_count: int,
    stream_state: dict[str, bool],
) -> _AttemptStreamEvents:
    semantic_parser = LlmSemanticStreamParser(api_format)

    async def publish_semantic_event(event_type: str, payload: dict[str, Any]) -> None:
        await publisher.publish(
            context,
            event_type,
            payload,
            source="llm_client",
            metadata={"conversation_id": conversation_id},
        )

    publish_queue = LlmRuntimeEventPublishQueue(
        publish=publish_semantic_event,
        conversation_id=conversation_id,
        llm_request_id=llm_request_id,
    )

    async def handle(event: dict[str, Any]) -> None:
        event_type = str(event.get("event_type") or "llm.response.stream.event")
        event_payload = dict(event.get("payload") or {})
        base_payload = {
            "llm_call_id": llm_call_id,
            "llm_request_id": llm_request_id,
            "candidate_index": candidate_index,
            "provider_id": provider_id,
            "binding_id": binding_id,
            "model_id": model_id,
            "model_alias": model_alias,
            "api_format": api_format,
            "api_key_index": api_key_index,
            "api_key_label": api_key_label,
            "retry_index": retry_index,
            "attempt_count": attempt_count,
        }
        events_to_publish: list[tuple[str, dict[str, Any]]] = []
        if event_type == "llm.response.stream.started":
            if not stream_state.get("response_started"):
                stream_state["response_started"] = True
                events_to_publish.append(("llm.response.started", {**base_payload, "content_type": event_payload.get("content_type")}))
        elif event_type == "llm.response.stream.event":
            provider_event_name = str(event_payload.get("event") or "message")
            provider_event_data = event_payload.get("data") if isinstance(event_payload.get("data"), dict) else None
            if _provider_event_projects_output(api_format, provider_event_name, provider_event_data):
                stream_state["output_projected"] = True
            semantic_events = semantic_parser.parse_provider_event(
                event_name=provider_event_name,
                data=provider_event_data,
                done=event_payload.get("done") is True,
            )
            if any(semantic.event_type in _PROJECTED_OUTPUT_SEMANTIC_EVENTS for semantic in semantic_events):
                stream_state["output_projected"] = True
            events_to_publish.extend(
                (semantic.event_type, {**base_payload, **semantic.payload})
                for semantic in semantic_events
                if semantic.event_type not in _SUPPRESSED_FRONTEND_SEMANTIC_EVENTS
            )
        elif event_type == "llm.response.stream.failed":
            stream_state["response_failed"] = True
        elif event_type == "llm.response.stream.completed":
            semantic_events = semantic_parser.parse_provider_event(
                event_name="stream.completed",
                data=None,
                done=True,
            )
            events_to_publish.extend(
                (semantic.event_type, {**base_payload, **semantic.payload})
                for semantic in semantic_events
                if semantic.event_type not in _SUPPRESSED_FRONTEND_SEMANTIC_EVENTS
            )
        elif event_type in _PROJECTED_OUTPUT_SEMANTIC_EVENTS or event_type.startswith("llm."):
            if event_type in _PROJECTED_OUTPUT_SEMANTIC_EVENTS:
                stream_state["output_projected"] = True
            if event_type not in _SUPPRESSED_FRONTEND_SEMANTIC_EVENTS:
                events_to_publish.append((event_type, {**base_payload, **event_payload}))
        for publish_event_type, publish_payload in events_to_publish:
            _notify_request_observer(request_event_observer, publish_event_type, publish_payload)
            await publish_queue.submit(publish_event_type, publish_payload)

    return _AttemptStreamEvents(handle, publish_queue)


def accept_prompt_response(conversation, response: LlmPromptResponse) -> None:
    """Caller-controlled commit after success; diagnostics are durable with provider state."""
    from agent_runtime.conversation_message.message.normalization import NormalizationResult
    result = response.normalization_result or NormalizationResult(response.assistant_message)
    options = response.render_state.get("options", {})
    adopt_response(conversation, result, response.raw_response, options)
    applied = response.render_state.get("cache_breakpoint_indexes")
    if applied is not None:
        conversation.provider_state.setdefault(response.assistant_message.source_provider, {})["cache_breakpoint_indexes"] = list(applied)
def _ensure_complete_assistant_message(assistant_message: Any) -> None:
    if not isinstance(assistant_message, AssistantMessage):
        raise LlmProviderResponseError("LLM 响应未生成 assistant 消息。")
    content = getattr(assistant_message, "content", None)
    if not isinstance(content, (tuple, list)) or not content:
        raise LlmProviderResponseError("LLM 响应未生成有效 assistant 内容。")
    from agent_runtime.conversation_message.message.models import is_empty_assistant_message
    if is_empty_assistant_message(assistant_message):
        raise LlmProviderResponseError("LLM 响应内容为空（无有效文本且无工具调用），判定为无效响应。")


def _should_retry(exc: Exception, retryable_status_codes: tuple[int, ...]) -> bool:
    """判断异常是否应该按重试策略重试。

    带 HTTP 状态码的失败（LlmHttpRequestError 等）按 retryable_status_codes 判定，
    状态码不在列表内时不重试（如 400/401/403 直接换候选）；
    无状态码的连接/超时/响应异常仍按异常类型判定为可重试。
    """
    if isinstance(exc, ProviderAdmissionOverloadedError):
        return False
    if not _is_llm_service_call_failure(exc):
        return False
    status_code = _extract_http_status_code(exc)
    if status_code is None:
        return True
    return status_code in tuple(retryable_status_codes or ())


def _extract_http_status_code(exc: Exception) -> int | None:
    """提取异常携带的 HTTP 状态码（LlmHttpRequestError / httpx 状态异常等），无则返回 None。"""
    status_code = getattr(exc, "status_code", None)
    if isinstance(status_code, int):
        return status_code
    response = getattr(exc, "response", None)
    status_code = getattr(response, "status_code", None)
    if isinstance(status_code, int):
        return status_code
    return None


def _is_llm_service_call_failure(exc: Exception) -> bool:
    return isinstance(
        exc,
        (
            LlmHttpRequestError,
            LlmProviderResponseError,
            ProviderAdmissionOverloadedError,
            TimeoutError,
            ConnectionError,
            OSError,
            httpx.HTTPError,
        ),
    )


def _as_llm_service_failure(exc: Exception) -> Exception:
    if _is_llm_service_call_failure(exc):
        return exc
    service_error = LlmProviderResponseError(
        f"LLM API 响应未成功生成完整 assistant 回复: {exc.__class__.__name__}: {exc}"
    )
    service_error.__cause__ = exc
    return service_error


def _explicit_error_diagnostic(
    exc: BaseException,
    *,
    provider_id: str,
    api_format: str | None = None,
) -> dict[str, Any] | None:
    return None


async def _await_client_request(
    awaitable: Any,
    request: LlmPromptRequest,
    *,
    attempt_timeout_seconds: float | None = None,
) -> Any:
    effective_timeout = (
        attempt_timeout_seconds
        if attempt_timeout_seconds is not None
        else _resolve_default_llm_request_attempt_timeout_seconds()
    )
    task = asyncio.create_task(awaitable)
    observer = request.request_canceller_observer
    unregister: Callable[[], None] | None = None
    if observer is not None:
        event_loop = asyncio.get_running_loop()

        def cancel_request() -> None:
            event_loop.call_soon_threadsafe(task.cancel)

        unregister = observer(cancel_request)
    try:
        if effective_timeout <= 0:
            return await task
        done, _pending = await asyncio.wait({task}, timeout=effective_timeout)
        if task in done:
            return await task
        task.cancel()
        try:
            await task
        except LlmRequestCancelled:
            if request.cancellation_checker is not None and request.cancellation_checker():
                raise
        except asyncio.CancelledError:
            pass
        raise LlmRequestTimeoutError(timeout_seconds=effective_timeout)
    except asyncio.CancelledError:
        task.cancel()
        with suppress(Exception, asyncio.CancelledError):
            await task
        if request.cancellation_checker is not None and request.cancellation_checker():
            raise LlmRequestCancelled("LLM request cancelled.") from None
        raise
    finally:
        if unregister is not None:
            unregister()


def _retry_delay(initial: float, maximum: float, retry_index: int, *, jitter_ratio: float = 0.2) -> float:
    """计算指数退避并加入向下抖动；jitter_ratio=0 可用于确定性测试。"""
    delay = initial * (2 ** retry_index)
    if maximum > 0:
        delay = min(delay, maximum)
    if delay <= 0 or jitter_ratio <= 0:
        return delay
    ratio = min(1.0, jitter_ratio)
    return delay * (1.0 - ratio + random.random() * ratio)


def _provider_admission_scope(resolved: Any, *, key_index: int, owns_credentials_and_retries: bool) -> ProviderAdmissionScope:
    return ProviderAdmissionScope(
        provider_id=str(resolved.provider_id),
        binding_id=str(resolved.binding_id),
        key_slot="managed" if owns_credentials_and_retries else str(key_index),
    )


def _resolve_api_key(key: str) -> str:
    """解析 API Key 中的 ${ENV_VAR} 或 ${ENV_VAR:-default} 占位符。"""
    match = _ENV_VAR_PATTERN.match(key.strip())
    if match is None:
        return key
    env_key = match.group(1)
    default = match.group(2)
    env_value = os.environ.get(env_key)
    if env_value is not None:
        return env_value
    if default is not None:
        return default
    raise ValueError(f"LLM API Key 环境变量未设置: {env_key}")


def _api_key_label(key: str | None, name: str | None = None) -> str | None:
    if name is not None and name.strip():
        return name.strip()
    if key is None:
        return None
    normalized = key.strip()
    if not normalized:
        return None
    if _ENV_VAR_PATTERN.match(normalized):
        return normalized
    if len(normalized) <= 8:
        return f"{normalized[:2]}****{normalized[-1:]}"
    return f"{normalized[:3]}****{normalized[-4:]}"


def _count_parts(parts: Any, part_type: type) -> int:
    """统计 assistant 响应中指定类型内容片段数量。"""
    return sum(1 for part in parts if isinstance(part, part_type))


def _extract_token_usage(api_format: str, raw_response: Any) -> dict[str, int]:
    """按协议归一化抽取 token 用量。

    各协议字段差异：
    - OpenAI Responses：usage.input_tokens / output_tokens / total_tokens；
      input_tokens_details.cached_tokens、output_tokens_details.reasoning_tokens。
    - OpenAI Chat Completions：usage.prompt_tokens / completion_tokens / total_tokens；
      prompt_tokens_details.cached_tokens。
    - Anthropic Messages：usage.input_tokens / output_tokens；
      cache_read_input_tokens（命中缓存）、cache_creation_input_tokens（写入缓存）。
    - Gemini generateContent：usageMetadata.promptTokenCount / candidatesTokenCount /
      totalTokenCount / cachedContentTokenCount / thoughtsTokenCount。
    - 智谱 GLM：兼容 OpenAI Chat Completions 字段，部分版本含 prompt_cache_hit_tokens。

    统一返回：input_tokens / output_tokens / total_tokens / cached_tokens（缺失为 0），
    可选 reasoning_tokens、cache_creation_tokens 用于补充展示，缺失时省略。
    """
    if not isinstance(raw_response, dict):
        return {}
    if api_format in (API_FORMAT_OPENAI_CHAT_COMPLETIONS, API_FORMAT_ZHIPU_CHAT_COMPLETIONS):
        usage = raw_response.get("usage")
        if not isinstance(usage, dict):
            return {}
        prompt_tokens = int(usage.get("prompt_tokens") or 0)
        completion_tokens = int(usage.get("completion_tokens") or 0)
        total_tokens = int(usage.get("total_tokens") or (prompt_tokens + completion_tokens))
        cached_tokens = 0
        details = usage.get("prompt_tokens_details")
        if isinstance(details, dict):
            cached_tokens = int(details.get("cached_tokens") or 0)
        if cached_tokens == 0:
            cached_tokens = int(usage.get("prompt_cache_hit_tokens") or 0)
        return {
            "input_tokens": prompt_tokens,
            "output_tokens": completion_tokens,
            "total_tokens": total_tokens,
            "cached_tokens": cached_tokens,
        }
    if api_format == API_FORMAT_OPENAI_RESPONSES:
        usage = raw_response.get("usage")
        if not isinstance(usage, dict):
            return {}
        input_tokens = int(usage.get("input_tokens") or 0)
        output_tokens = int(usage.get("output_tokens") or 0)
        total_tokens = int(usage.get("total_tokens") or (input_tokens + output_tokens))
        cached_tokens = 0
        input_details = usage.get("input_tokens_details")
        if isinstance(input_details, dict):
            cached_tokens = int(input_details.get("cached_tokens") or 0)
        reasoning_tokens = 0
        output_details = usage.get("output_tokens_details")
        if isinstance(output_details, dict):
            reasoning_tokens = int(output_details.get("reasoning_tokens") or 0)
        result = {
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "total_tokens": total_tokens,
            "cached_tokens": cached_tokens,
        }
        if reasoning_tokens:
            result["reasoning_tokens"] = reasoning_tokens
        return result
    if api_format == API_FORMAT_ANTHROPIC_MESSAGES:
        usage = raw_response.get("usage")
        if not isinstance(usage, dict):
            return {}
        base_input = int(usage.get("input_tokens") or 0)
        cache_creation = int(usage.get("cache_creation_input_tokens") or 0)
        cache_read = int(usage.get("cache_read_input_tokens") or 0)
        output_tokens = int(usage.get("output_tokens") or 0)
        input_tokens_total = base_input + cache_creation + cache_read
        result = {
            "input_tokens": input_tokens_total,
            "output_tokens": output_tokens,
            "total_tokens": input_tokens_total + output_tokens,
            "cached_tokens": cache_read,
        }
        if cache_creation:
            result["cache_creation_tokens"] = cache_creation
        return result
    if api_format == API_FORMAT_GEMINI_GENERATE_CONTENT:
        usage = raw_response.get("usageMetadata")
        if not isinstance(usage, dict):
            return {}
        prompt_tokens = int(usage.get("promptTokenCount") or 0)
        candidates_tokens = int(usage.get("candidatesTokenCount") or 0)
        total_tokens = int(usage.get("totalTokenCount") or (prompt_tokens + candidates_tokens))
        cached_tokens = int(usage.get("cachedContentTokenCount") or 0)
        thoughts_tokens = int(usage.get("thoughtsTokenCount") or 0)
        result = {
            "input_tokens": prompt_tokens,
            "output_tokens": candidates_tokens,
            "total_tokens": total_tokens,
            "cached_tokens": cached_tokens,
        }
        if thoughts_tokens:
            result["reasoning_tokens"] = thoughts_tokens
        return result
    return {}


def _conversation_has_media(conversation: Conversation) -> bool:
    """Return True if any message in the conversation contains a multimodal media part."""
    media_types = (ImagePart, PdfPart, AudioPart, VideoPart)
    for message in getattr(conversation, "messages", ()):
        parts = getattr(message, "content", None)
        if parts:
            for part in parts:
                if isinstance(part, media_types):
                    return True
        results = getattr(message, "results", None)
        if results:
            for result in results:
                if isinstance(result, ToolResultPart):
                    for part in getattr(result, "content", ()):
                        if isinstance(part, media_types):
                            return True
    return False
