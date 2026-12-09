# -*- coding: utf-8 -*-
"""LLM 执行策略组轻量连通性探测服务。"""
from __future__ import annotations

import asyncio
import re
import time
from typing import Any

from agent_runtime.conversation_message.message.models import TextPart, TextPartMeta, ThinkingPart
from agent_runtime.conversation_message.message.operations import create_conversation
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.llm_client.llm_client_factory import LlmClientFactory
from agent_runtime.llm_client.llm_request_models import LlmPromptRequest
from agent_runtime.llm_client.llm_request_service import LlmRequestService
from agent_runtime.llm_client.request_definitions import ResolvedRequestDefinitions
from agent_runtime.llm_model_registry.north_gateway.llm_model_registry_contracts import (
    LlmModelRegistryGateway,
)

_SECRET_PATTERN = re.compile(
    r"(sk-[A-Za-z0-9_-]{8,}|Bearer\s+[A-Za-z0-9._-]{8,}|(?:api[_-]?key|token|secret)\s*[=:]\s*[^\s,;]+)",
    re.IGNORECASE,
)


class _ProbeDefinitionResolver:
    """轻量探活专用定义解析器，不依赖 Prompt/Tool/Agent 仓库。"""

    async def resolve(self, request: Any, resolved_model: Any) -> ResolvedRequestDefinitions:
        return ResolvedRequestDefinitions(
            instructions="You are a connectivity probe. Reply briefly with OK.",
            tools=(),
            agent_definitions={},
            fingerprint="config-probe",
        )


def sanitize_probe_error(exc: BaseException, *, max_length: int = 400) -> str:
    """脱敏并截断探活错误信息，严禁回显密钥。"""
    text = f"{exc}".strip() or type(exc).__name__
    sanitized = _SECRET_PATTERN.sub("[REDACTED]", text)
    if len(sanitized) > max_length:
        return sanitized[:max_length] + "..."
    return sanitized


def _extract_reply_preview(parts: list[Any], *, max_length: int = 120) -> str:
    texts: list[str] = []
    thinking: list[str] = []
    for part in parts:
        value = getattr(part, "text", None)
        if not isinstance(value, str) or not value.strip():
            continue
        if isinstance(part, ThinkingPart):
            thinking.append(value.strip())
        elif isinstance(part, TextPart):
            texts.append(value.strip())
        else:
            texts.append(value.strip())
    combined = " ".join(texts or thinking).strip()
    if len(combined) > max_length:
        return combined[:max_length] + "..."
    return combined


async def test_execution_policy(
    policy_group_id: str,
    *,
    registry_gateway: LlmModelRegistryGateway,
    llm_request_service: LlmRequestService | None = None,
    timeout_seconds: float = 45.0,
) -> dict[str, Any]:
    """按候选顺序对指定 LLM 执行策略组执行一次极简文本连通性探活。"""
    started_at = time.perf_counter()
    policy = await monitored_to_thread(
        registry_gateway.resolve_execution_policy,
        policy_group_id,
        pool=BlockingPool.DB_CORE,
        operation="llm_probe.resolve_policy",
        caller="policy_probe",
    )
    if not policy.candidates:
        return {
            "success": False,
            "policy_group_id": policy.policy_group_id,
            "provider_id": None,
            "model_binding_id": None,
            "model_id": None,
            "model_alias": None,
            "api_format": None,
            "candidate_index": None,
            "latency_ms": int((time.perf_counter() - started_at) * 1000),
            "reply_preview": None,
            "error_type": "configuration_error",
            "error_message": "LLM 执行策略组没有可用的启用候选项。",
        }

    request_service = llm_request_service or LlmClientFactory.create(
        definition_resolver=_ProbeDefinitionResolver(),
    )
    last_error: Exception | None = None
    last_candidate_index: int | None = None
    last_resolved: Any = None

    for idx, candidate in enumerate(policy.candidates):
        resolved = candidate.resolved_model
        last_candidate_index = idx
        last_resolved = resolved
        conv = create_conversation("runtime.general")
        conv.add_user_message([TextPart(text="ping")], [TextPartMeta()])
        try:
            response = await asyncio.wait_for(
                request_service.send_prompt(
                    LlmPromptRequest(
                        conversation=conv,
                        resolved_model=resolved,
                        communication_context=None,
                        purpose="config_probe",
                        candidate_index=idx,
                    )
                ),
                timeout=timeout_seconds,
            )
            preview = _extract_reply_preview(list(response.assistant_message.content))
            return {
                "success": True,
                "policy_group_id": policy.policy_group_id,
                "provider_id": resolved.provider_id,
                "model_binding_id": resolved.binding_id,
                "model_id": resolved.model_id,
                "model_alias": resolved.model_alias,
                "api_format": resolved.api_format,
                "candidate_index": idx,
                "latency_ms": int((time.perf_counter() - started_at) * 1000),
                "reply_preview": preview or "OK",
                "error_type": None,
                "error_message": None,
            }
        except Exception as exc:  # noqa: BLE001 - 探活需回传受控错误诊断并继续尝试下一候选
            last_error = exc
            continue

    return {
        "success": False,
        "policy_group_id": policy.policy_group_id,
        "provider_id": last_resolved.provider_id if last_resolved is not None else None,
        "model_binding_id": last_resolved.binding_id if last_resolved is not None else None,
        "model_id": last_resolved.model_id if last_resolved is not None else None,
        "model_alias": last_resolved.model_alias if last_resolved is not None else None,
        "api_format": last_resolved.api_format if last_resolved is not None else None,
        "candidate_index": last_candidate_index,
        "latency_ms": int((time.perf_counter() - started_at) * 1000),
        "reply_preview": None,
        "error_type": type(last_error).__name__ if last_error is not None else "probe_failed",
        "error_message": sanitize_probe_error(last_error) if last_error is not None else "探活未返回响应。",
    }
