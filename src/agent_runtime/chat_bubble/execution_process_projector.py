# -*- coding: utf-8 -*-
"""Pure event-to-ChatBubble projection helpers for backend bubble persistence."""
from __future__ import annotations

import copy
import hashlib
import json
from datetime import datetime, timezone
from typing import Any

from agent_runtime.chat_bubble.chat_bubble_message import (
    CHAT_BUBBLE_INTERACTION_STATE_NONE,
    CHAT_BUBBLE_INTERACTION_STATE_PENDING,
    CHAT_BUBBLE_ROLE_AGENT,
    CHAT_BUBBLE_ROLE_LOCAL_AGENT,
    CHAT_BUBBLE_ROLE_REMOTE_AGENT,
    CHAT_BUBBLE_ROLE_SYSTEM,
    CHAT_BUBBLE_ROLE_USER,
    CHAT_BUBBLE_STATUS_ACCEPTED,
    CHAT_BUBBLE_STATUS_COMPLETED,
    CHAT_BUBBLE_STATUS_FAILED,
    CHAT_BUBBLE_TEXT_FORMATS,
    ChatBubbleInteractionOption,
    ChatBubbleMessage,
)
from agent_runtime.communication.communication_message import CommunicationMessage

EXECUTION_PROCESS_EVENT_TYPES: frozenset[str] = frozenset({
    "llm.request.started",
    "llm.request.cancelled",
    "llm.request.failed",
    "llm.call.failed",
    "llm.response.started",
    "llm.response.completed",
    "llm.thinking.started",
    "llm.thinking.delta",
    "llm.thinking.completed",
    "llm.content.started",
    "llm.content.delta",
    "llm.content.completed",
    "llm.tool_call.started",
    "llm.tool_call.arguments.delta",
    "llm.tool_call.completed",
    "tool.call.started",
    "tool.call.progress",
    "tool.call.completed",
    "tool.call.cancelled",
    "tool.call.failed",
})

MILESTONE_EXECUTION_EVENT_TYPES: frozenset[str] = frozenset({
    "llm.request.started",
    "llm.response.completed",
    "llm.request.failed",
    "llm.request.cancelled",
    "llm.call.failed",
    "tool.call.started",
    "tool.call.completed",
    "tool.call.failed",
    "tool.call.cancelled",
})

TASK_BOUNDARY_EVENT_TYPES: frozenset[str] = frozenset({
    "agent.task.completed",
    "agent.task.failed",
    "agent.task.cancelled",
})

_COMPRESSION_LLM_LABELS: dict[str, dict[str, str]] = {
    "cloud": {
        "running": "OpenAI 云端压缩中...",
        "completed": "OpenAI 云端压缩完成",
        "failed": "OpenAI 云端压缩失败",
        "cancelled": "OpenAI 云端压缩已取消",
    },
    "t2": {
        "running": "T2 全局压缩中...",
        "completed": "T2 全局压缩完成",
        "failed": "T2 全局压缩失败",
        "cancelled": "T2 全局压缩已取消",
    },
}

_IMAGE_REQUEST_FIELD_LABELS: dict[str, str] = {
    "image_urls": "图片 URL",
    "image_paths": "图片路径",
    "mask_url": "Mask URL",
    "mask_path": "Mask 路径",
}


def _record(value: Any) -> dict[str, Any]:
    return dict(value) if isinstance(value, dict) else {}


def _text(value: Any) -> str | None:
    return value if isinstance(value, str) and len(value) > 0 else None


def _text_format(value: Any, fallback: str = "markdown") -> str:
    return value if isinstance(value, str) and value in CHAT_BUBBLE_TEXT_FORMATS else fallback


def _number(value: Any) -> int | float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return value


def _int_or_none(value: Any) -> int | None:
    num = _number(value)
    return int(num) if num is not None else None


def _preview_record(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if value is None:
        return {}
    return {"input": value}


def _arguments_preview_from_payload(payload: dict[str, Any]) -> dict[str, Any] | None:
    if payload.get("arguments_preview") is not None:
        raw = payload["arguments_preview"]
        return raw if isinstance(raw, dict) else {"arguments": raw}
    arguments_text = payload.get("arguments") or payload.get("arguments_partial")
    if not isinstance(arguments_text, str) or not arguments_text:
        return None
    try:
        parsed = json.loads(arguments_text)
        return parsed if isinstance(parsed, dict) else {"arguments": parsed}
    except (ValueError, TypeError):
        return {"arguments": arguments_text}


def _resolve_compression_kind(purpose: str | None) -> str | None:
    if purpose == "t2_context_compaction":
        return "t2"
    if purpose == "context_compression":
        return "cloud"
    return None


def _compression_llm_label(kind: str, status: str, explicit_label: str | None = None) -> str:
    labels = _COMPRESSION_LLM_LABELS[kind]
    if status == "completed":
        return explicit_label or labels["completed"]
    if status == "failed":
        return labels["failed"]
    if status == "cancelled":
        return labels["cancelled"]
    return labels["running"]


def _default_llm_label(status: str) -> str:
    if status == "cancelled":
        return "LLM 请求已取消"
    if status == "failed":
        return "LLM 请求失败"
    if status == "completed":
        return "LLM 响应完成"
    if status == "thinking":
        return "LLM 响应中..."
    return "等待 LLM 响应..."


def _reasoning_token_count(token_usage: Any) -> int | None:
    if not isinstance(token_usage, dict):
        return None
    return _int_or_none(token_usage.get("reasoning_tokens"))


def _llm_label_from_state(
    *,
    status: str,
    response_started: bool,
    thinking_started: bool,
    thinking_completed: bool,
    content_started: bool,
    content_completed: bool,
    latest_output_kind: str | None,
    token_usage: Any,
) -> str:
    if status == "cancelled":
        return "LLM 请求已取消"
    if status == "failed":
        return "LLM 请求失败"
    tokens = _reasoning_token_count(token_usage)
    has_thinking_phase = thinking_started or tokens is not None
    thinking_done_label = f"思考结束 {tokens} tokens" if tokens is not None else "思考结束"
    final_thinking_label = (
        f"思考 {tokens} tokens" if tokens is not None else ("思考" if has_thinking_phase else None)
    )
    if status == "completed":
        return f"{final_thinking_label} · 响应结束" if final_thinking_label else "响应结束"
    if latest_output_kind == "tool":
        return f"{thinking_done_label} · 回复中..." if has_thinking_phase else "回复中..."
    if latest_output_kind == "text" and content_started:
        if content_completed:
            return (
                f"{thinking_done_label} · 普通回复完成，等待响应结束..."
                if has_thinking_phase
                else "普通回复完成，等待响应结束..."
            )
        return f"{thinking_done_label} · 回复中..." if has_thinking_phase else "回复中..."
    if thinking_started and not thinking_completed:
        return "思考中..."
    if thinking_started and thinking_completed:
        return f"{thinking_done_label} · 等待后续输出..."
    if response_started:
        return "LLM开始响应..."
    return "开始请求LLM等待响应..."


def _normalize_llm_request_cost(raw_cost: Any) -> dict[str, Any] | None:
    if not isinstance(raw_cost, dict):
        return None
    normalized: dict[str, Any] = {}
    for key in ("currency", "total", "input", "output", "cache_creation", "cache_read"):
        if key in raw_cost and raw_cost[key] is not None:
            normalized[key] = raw_cost[key]
    return normalized or None


def is_execution_process_event(event_type: str) -> bool:
    return event_type in EXECUTION_PROCESS_EVENT_TYPES


def is_task_boundary_event(event_type: str) -> bool:
    return event_type in TASK_BOUNDARY_EVENT_TYPES


def execution_process_event_llm_id(message: CommunicationMessage) -> str | None:
    if not (message.type.startswith("llm.") or message.type.startswith("tool.call.")):
        return None
    payload = _record(message.payload)
    llm_call_id = _text(payload.get("llm_call_id"))
    llm_request_id = _text(payload.get("llm_request_id"))
    if not llm_call_id and not llm_request_id and not message.type.startswith("llm."):
        return None
    return f"llm-{llm_call_id or llm_request_id or message.message_id}"


def _llm_id_from_payload(message: CommunicationMessage, payload: dict[str, Any]) -> str:
    return f"llm-{_text(payload.get('llm_call_id')) or _text(payload.get('llm_request_id')) or message.message_id}"


def execution_process_has_llm(metadata: dict[str, Any], llm_id: str) -> bool:
    for iteration in metadata.get("iterations") or ():
        if isinstance(iteration, dict) and isinstance(iteration.get("llm"), dict):
            if iteration["llm"].get("id") == llm_id:
                return True
    return False


def is_superseded_execution_process(metadata: dict[str, Any], incoming_llm_id: str | None) -> bool:
    iterations = metadata.get("iterations") or ()
    if not incoming_llm_id or len(iterations) == 0:
        return False
    if execution_process_has_llm(metadata, incoming_llm_id):
        return False
    for iteration in iterations:
        if not isinstance(iteration, dict):
            continue
        llm = iteration.get("llm")
        if (
            isinstance(llm, dict)
            and llm.get("status") in {"waiting", "thinking"}
            and not llm.get("llm_request_id")
            and not llm.get("llm_call_id")
        ):
            return False
    return True


def execution_process_status(metadata: dict[str, Any]) -> str:
    iterations = metadata.get("iterations") or ()
    failed = False
    for iteration in reversed(iterations):
        if not isinstance(iteration, dict):
            continue
        llm = iteration.get('llm')
        if isinstance(llm, dict):
            status = llm.get('status')
            if status in {'waiting', 'thinking'}:
                return 'streaming'
            failed |= status in {'failed', 'cancelled'}
        for tool in reversed(iteration.get('tools') or ()):
            if not isinstance(tool, dict):
                continue
            status = tool.get('status')
            if status == 'running':
                return 'streaming'
            failed |= status in {'failed', 'cancelled'}
    return 'failed' if failed else 'completed'


def execution_process_text(metadata: dict[str, Any]) -> str:
    iterations = metadata.get("iterations") or ()
    iteration_count = len(iterations)
    tool_count = sum(
        len(iteration.get("tools") or ())
        for iteration in iterations
        if isinstance(iteration, dict)
    )
    if iteration_count > 0 and tool_count > 0:
        return f"Agent 执行过程：{iteration_count} 轮 LLM 响应，{tool_count} 个工具调用"
    if iteration_count > 0:
        return f"Agent 执行过程：{iteration_count} 轮 LLM 响应"
    return "Agent 执行过程"


def finalize_superseded_execution_process(metadata: dict[str, Any], completed_at: str) -> dict[str, Any]:
    result = copy.deepcopy(metadata)
    iterations = result.get("iterations") or []
    for iteration in iterations:
        if not isinstance(iteration, dict):
            continue
        llm = iteration.get("llm")
        if isinstance(llm, dict) and llm.get("status") in {"waiting", "thinking"}:
            purpose = _text(llm.get("purpose"))
            compression_kind = _resolve_compression_kind(purpose)
            thinking_started = bool(llm.get("thinking_started"))
            content_started = bool(llm.get("content_started"))
            label = (
                _compression_llm_label(compression_kind, "completed")
                if compression_kind
                else _llm_label_from_state(
                    status="completed",
                    response_started=True,
                    thinking_started=thinking_started,
                    thinking_completed=thinking_started or bool(llm.get("thinking_completed")),
                    content_started=content_started,
                    content_completed=content_started or bool(llm.get("content_completed")),
                    latest_output_kind=_text(llm.get("latest_output_kind")),
                    token_usage=llm.get("token_usage"),
                )
            )
            llm.update({
                "status": "completed",
                "label": label,
                "response_started": True,
                "thinking_completed": thinking_started or llm.get("thinking_completed"),
                "content_completed": content_started or llm.get("content_completed"),
                "completed_at": llm.get("completed_at") or completed_at,
            })
        next_tools: list[dict[str, Any]] = []
        for tool in iteration.get("tools") or []:
            if not isinstance(tool, dict):
                continue
            if tool.get("status") != "running":
                next_tools.append(tool)
                continue
            if tool.get("source") == "llm_generated":
                continue
            updated_tool = dict(tool)
            updated_tool["status"] = "completed"
            updated_tool["completed_at"] = updated_tool.get("completed_at") or completed_at
            next_tools.append(updated_tool)
        iteration["tools"] = next_tools

    result["bubble_kind"] = "execution_process"
    result["process_status"] = execution_process_status(result)
    result["updated_at"] = completed_at
    return result


def recover_streaming_execution_process_metadata(metadata: dict[str, Any], recovered_at: str) -> dict[str, Any]:
    """Close abandoned streaming execution_process iterations on runtime restart recovery."""
    result = copy.deepcopy(metadata)
    reason = "Runtime 重启，执行已中断"
    for iteration in result.get("iterations") or []:
        if not isinstance(iteration, dict):
            continue
        llm = iteration.get("llm")
        if isinstance(llm, dict) and llm.get("status") in {"waiting", "thinking"}:
            purpose = _text(llm.get("purpose"))
            compression_kind = _resolve_compression_kind(purpose)
            llm["status"] = "cancelled"
            llm["label"] = _compression_llm_label(compression_kind, "cancelled") if compression_kind else "LLM 请求已取消"
            llm["completed_at"] = llm.get("completed_at") or recovered_at
            llm["error_message"] = llm.get("error_message") or reason
        next_tools: list[dict[str, Any]] = []
        for tool in iteration.get("tools") or []:
            if not isinstance(tool, dict):
                continue
            if tool.get("status") == "running":
                updated = dict(tool)
                updated["status"] = "cancelled"
                updated["completed_at"] = updated.get("completed_at") or recovered_at
                updated["error_message"] = updated.get("error_message") or reason
                next_tools.append(updated)
            else:
                next_tools.append(tool)
        iteration["tools"] = next_tools

    result["bubble_kind"] = "execution_process"
    result["process_status"] = execution_process_status(result)
    result["updated_at"] = recovered_at
    return result


def _iteration_matches_llm_id(iteration: dict[str, Any], llm_id: str) -> bool:
    llm = iteration.get("llm") if isinstance(iteration.get("llm"), dict) else {}
    return (
        llm.get("id") == llm_id
        or iteration.get("id") == f"iteration-{llm_id}"
        or llm.get("llm_call_id") == llm_id
        or (llm_id.startswith("llm-") and llm.get("id") == f"llm-{llm_id}")
    )


def _is_new_llm_attempt(current: dict[str, Any] | None, patch: dict[str, Any]) -> bool:
    return bool(
        current
        and patch.get("status") == "waiting"
        and patch.get("llm_request_id")
        and patch.get("llm_request_id") != current.get("llm_request_id")
    )


def _merge_monotonic_attempt_number(current: Any, patch: Any) -> Any:
    c_num = _int_or_none(current)
    p_num = _int_or_none(patch)
    if c_num is not None and p_num is not None:
        return max(c_num, p_num)
    if p_num is not None:
        return p_num
    return current if current is not None else patch


def _merge_execution_process_llm(current: dict[str, Any] | None, patch: dict[str, Any]) -> dict[str, Any]:
    if not current:
        return {k: v for k, v in patch.items() if v is not None or k in {"api_key_index", "api_key_label", "retry_index", "cost"}}
    starts_new_attempt = _is_new_llm_attempt(current, patch)
    merged = dict(current)
    for k, v in patch.items():
        if v is not None or k in {"api_key_index", "api_key_label", "retry_index"}:
            merged[k] = v
    merged["id"] = current["id"]
    merged["model_alias"] = patch.get("model_alias") if patch.get("model_alias") is not None else current.get("model_alias")
    merged["started_at"] = current.get("started_at") or patch.get("started_at")
    merged["completed_at"] = patch.get("completed_at") if starts_new_attempt else (patch.get("completed_at") or current.get("completed_at"))
    merged["duration_ms"] = patch.get("duration_ms") if starts_new_attempt else (patch.get("duration_ms") if patch.get("duration_ms") is not None else current.get("duration_ms"))
    merged["api_format"] = patch.get("api_format") if starts_new_attempt else (patch.get("api_format") or current.get("api_format"))
    merged["tool_use_count"] = patch.get("tool_use_count") if patch.get("tool_use_count") is not None else current.get("tool_use_count")
    merged["token_usage"] = patch.get("token_usage") if patch.get("token_usage") is not None else current.get("token_usage")
    if starts_new_attempt:
        merged.pop("cost", None)
    elif "cost" in patch:
        merged["cost"] = _normalize_llm_request_cost(patch["cost"])
    else:
        merged["cost"] = current.get("cost")
    merged["context_window_max"] = patch.get("context_window_max") if patch.get("context_window_max") is not None else current.get("context_window_max")
    merged["response_started"] = bool(current.get("response_started") or patch.get("response_started"))
    merged["thinking_started"] = bool(current.get("thinking_started") or patch.get("thinking_started"))
    merged["thinking_completed"] = bool(current.get("thinking_completed") or patch.get("thinking_completed"))
    merged["content_started"] = bool(current.get("content_started") or patch.get("content_started"))
    merged["content_completed"] = bool(current.get("content_completed") or patch.get("content_completed"))
    merged["latest_output_kind"] = patch.get("latest_output_kind") or current.get("latest_output_kind")
    merged["generated_tool_call_count"] = patch.get("generated_tool_call_count") if patch.get("generated_tool_call_count") is not None else current.get("generated_tool_call_count")
    merged["error_message"] = patch.get("error_message") if starts_new_attempt else (patch.get("error_message") or current.get("error_message"))
    merged["llm_call_id"] = patch.get("llm_call_id") or current.get("llm_call_id")
    merged["llm_request_id"] = patch.get("llm_request_id") or current.get("llm_request_id")
    merged["candidate_index"] = patch.get("candidate_index") if patch.get("candidate_index") is not None else current.get("candidate_index")
    merged["api_key_index"] = patch.get("api_key_index") if patch.get("api_key_index") is not None else current.get("api_key_index")
    merged["api_key_label"] = patch.get("api_key_label") if patch.get("api_key_label") is not None else current.get("api_key_label")
    merged["retry_index"] = _merge_monotonic_attempt_number(current.get("retry_index"), patch.get("retry_index"))
    attempt_count = _merge_monotonic_attempt_number(current.get("attempt_count"), patch.get("attempt_count"))
    if attempt_count is not None:
        merged["attempt_count"] = attempt_count
    merged["communication_message_id"] = patch["communication_message_id"]
    merged["communication_seq"] = patch["communication_seq"]
    return {k: v for k, v in merged.items() if v is not None or k in {"api_key_index", "api_key_label", "retry_index", "cost"}}


def _upsert_execution_process_llm(metadata: dict[str, Any], llm_patch: dict[str, Any]) -> dict[str, Any]:
    iterations = list(metadata.get("iterations") or [])
    for idx, iteration in enumerate(iterations):
        current_llm = iteration.get("llm") if isinstance(iteration, dict) else None
        if isinstance(current_llm, dict) and current_llm.get("id") == llm_patch["id"]:
            tools = list(iteration.get("tools") or [])
            if _is_new_llm_attempt(current_llm, llm_patch):
                tools = [t for t in tools if not (isinstance(t, dict) and t.get("source") == "llm_generated" and t.get("status") == "running")]
            iterations[idx] = {
                **iteration,
                "llm": _merge_execution_process_llm(current_llm, llm_patch),
                "tools": tools,
            }
            return {**metadata, "iterations": iterations}

    for idx, iteration in enumerate(iterations):
        current_llm = iteration.get("llm") if isinstance(iteration, dict) else None
        if (
            isinstance(current_llm, dict)
            and current_llm.get("status") in {"waiting", "thinking"}
            and not current_llm.get("llm_request_id")
            and not current_llm.get("llm_call_id")
        ):
            iterations[idx] = {**iteration, "llm": _merge_execution_process_llm(current_llm, llm_patch)}
            return {**metadata, "iterations": iterations}

    if iterations and isinstance(iterations[-1], dict) and not iterations[-1].get("llm"):
        iterations[-1] = {**iterations[-1], "llm": _merge_execution_process_llm(None, llm_patch)}
        return {**metadata, "iterations": iterations}

    iterations.append({
        "id": f"iteration-{llm_patch['id']}",
        "index": len(iterations) + 1,
        "llm": _merge_execution_process_llm(None, llm_patch),
        "tools": [],
    })
    return {**metadata, "iterations": iterations}


def _find_execution_process_llm(metadata: dict[str, Any], llm_id: str) -> dict[str, Any] | None:
    for iteration in metadata.get("iterations") or ():
        if isinstance(iteration, dict):
            llm = iteration.get("llm")
            if isinstance(llm, dict) and llm.get("id") == llm_id:
                return llm
    return None


def _prune_abandoned_llm_generated_tools(metadata: dict[str, Any], llm_id: str) -> dict[str, Any]:
    changed = False
    iterations = []
    for iteration in metadata.get("iterations") or []:
        if not isinstance(iteration, dict) or not _iteration_matches_llm_id(iteration, llm_id):
            iterations.append(iteration)
            continue
        tools = iteration.get("tools") or []
        next_tools = [
            t for t in tools
            if not (isinstance(t, dict) and t.get("source") == "llm_generated" and t.get("status") == "running")
        ]
        if len(next_tools) != len(tools):
            changed = True
            iterations.append({**iteration, "tools": next_tools})
        else:
            iterations.append(iteration)
    return {**metadata, "iterations": iterations} if changed else metadata


def _cascade_terminate_running_tools(
    metadata: dict[str, Any],
    llm_id: str,
    target_status: str,
    completed_at: str,
    reason: str,
) -> dict[str, Any]:
    changed = False
    iterations = []
    for iteration in metadata.get("iterations") or []:
        if not isinstance(iteration, dict) or not _iteration_matches_llm_id(iteration, llm_id):
            iterations.append(iteration)
            continue
        tools = iteration.get("tools") or []
        if not any(isinstance(t, dict) and t.get("status") == "running" for t in tools):
            iterations.append(iteration)
            continue
        changed = True
        next_tools = []
        for tool in tools:
            if isinstance(tool, dict) and tool.get("status") == "running":
                next_tools.append({
                    **tool,
                    "status": target_status,
                    "completed_at": completed_at,
                    "error_message": tool.get("error_message") or reason,
                })
            else:
                next_tools.append(tool)
        iterations.append({**iteration, "tools": next_tools})
    return {**metadata, "iterations": iterations} if changed else metadata


def _upsert_execution_process_tool(
    metadata: dict[str, Any],
    patch: dict[str, Any],
    owner_llm_id: str | None = None,
) -> dict[str, Any]:
    iterations = list(metadata.get("iterations") or [])
    tool_call_id = patch["tool_call_id"]
    for idx in range(len(iterations) - 1, -1, -1):
        iteration = iterations[idx]
        if not isinstance(iteration, dict):
            continue
        existing = iteration.get("tools") or ()
        tool_index = next((
            i for i in range(len(existing) - 1, -1, -1)
            if isinstance(existing[i], dict) and existing[i].get('tool_call_id') == tool_call_id
        ), -1)
        if tool_index >= 0:
            current = existing[tool_index]
            if current.get('status') in {'completed', 'failed', 'cancelled'}:
                return metadata
            tools = list(existing)
            merged = {**current, **patch}
            if patch.get("tool_name") == tool_call_id:
                merged["tool_name"] = current.get("tool_name", tool_call_id)
            if patch.get("title") == tool_call_id:
                merged["title"] = current.get("title", tool_call_id)
            merged["started_at"] = patch.get("started_at") or current.get("started_at")
            merged["arguments_preview"] = (
                patch["arguments_preview"] if patch.get("arguments_preview") is not None else current.get("arguments_preview")
            )
            merged["result_preview"] = (
                patch["result_preview"] if patch.get("result_preview") is not None else current.get("result_preview")
            )
            merged["ui_preview"] = (
                patch["ui_preview"] if patch.get("ui_preview") is not None else current.get("ui_preview")
            )
            merged["terminal_session_id"] = (
                patch["terminal_session_id"] if patch.get("terminal_session_id") is not None else current.get("terminal_session_id")
            )
            merged["source"] = patch["source"] if patch.get("source") is not None else current.get("source")
            tools[tool_index] = merged
            iterations[idx] = {**iteration, "tools": tools}
            return {**metadata, "iterations": iterations}

    if not patch.get('started_at') and patch.get('status') not in {'completed', 'failed', 'cancelled'}:
        return metadata
    if not iterations:
        return {**metadata, 'iterations': [{
            'id': f'iteration-tool-{tool_call_id}', 'index': 1, 'tools': [patch],
        }]}
    if not owner_llm_id:
        if iterations and isinstance(iterations[-1], dict):
            iterations[-1] = {**iterations[-1], "tools": [*(iterations[-1].get("tools") or []), patch]}
            return {**metadata, "iterations": iterations}
        return metadata

    raw_id = owner_llm_id[4:] if owner_llm_id.startswith("llm-") else owner_llm_id
    owner_index = -1
    for idx, iteration in enumerate(iterations):
        if not isinstance(iteration, dict):
            continue
        llm = iteration.get("llm") if isinstance(iteration.get("llm"), dict) else {}
        if (
            llm.get("id") == owner_llm_id
            or llm.get("llm_call_id") == owner_llm_id
            or llm.get("llm_call_id") == raw_id
            or iteration.get("id") == f"iteration-{owner_llm_id}"
            or iteration.get("id") == f"iteration-{raw_id}"
        ):
            owner_index = idx
            break

    target_index = owner_index if owner_index >= 0 else (len(iterations) - 1)
    if target_index >= 0 and isinstance(iterations[target_index], dict):
        iterations[target_index] = {
            **iterations[target_index],
            "tools": [*(iterations[target_index].get("tools") or []), patch],
        }
        return {**metadata, "iterations": iterations}
    return metadata


def reduce_execution_process_metadata(
    metadata: dict[str, Any],
    message: CommunicationMessage,
) -> dict[str, Any]:
    """Fold one llm.* or tool.call.* CommunicationMessage into execution_process metadata."""
    event_type = message.type
    payload = _record(message.payload)
    created_at = message.created_at.isoformat()
    meta = dict(metadata)
    if "bubble_kind" not in meta:
        meta["bubble_kind"] = "execution_process"
    if "iterations" not in meta:
        meta["iterations"] = []

    if event_type == "llm.request.started":
        llm_id = _llm_id_from_payload(message, payload)
        purpose = _text(payload.get("purpose")) or ("context_compression" if "compact" in llm_id else None)
        compression_kind = _resolve_compression_kind(purpose)
        default_label = _COMPRESSION_LLM_LABELS[compression_kind]["running"] if compression_kind else "开始请求LLM等待响应..."
        return _upsert_execution_process_llm(meta, {
            "id": llm_id,
            "status": "waiting",
            "label": _text(payload.get("label")) or default_label,
            "model_alias": payload.get("model_alias"),
            "api_format": payload.get("api_format"),
            "response_started": False,
            "started_at": created_at,
            "llm_call_id": payload.get("llm_call_id"),
            "llm_request_id": payload.get("llm_request_id"),
            "candidate_index": payload.get("candidate_index"),
            "api_key_index": payload.get("api_key_index"),
            "api_key_label": payload.get("api_key_label"),
            "retry_index": payload.get("retry_index"),
            "attempt_count": payload.get("attempt_count"),
            "communication_message_id": message.message_id,
            "communication_seq": message.seq,
            "purpose": purpose,
        })

    if event_type == "llm.response.started":
        llm_id = _llm_id_from_payload(message, payload)
        return _upsert_execution_process_llm(meta, {
            "id": llm_id,
            "status": "thinking",
            "label": "LLM开始响应...",
            "model_alias": payload.get("model_alias"),
            "api_format": payload.get("api_format"),
            "response_started": True,
            "llm_call_id": payload.get("llm_call_id"),
            "llm_request_id": payload.get("llm_request_id"),
            "candidate_index": payload.get("candidate_index"),
            "api_key_index": payload.get("api_key_index"),
            "api_key_label": payload.get("api_key_label"),
            "retry_index": payload.get("retry_index"),
            "attempt_count": payload.get("attempt_count"),
            "communication_message_id": message.message_id,
            "communication_seq": message.seq,
        })

    if event_type in {"llm.thinking.started", "llm.thinking.delta"}:
        llm_id = _llm_id_from_payload(message, payload)
        return _upsert_execution_process_llm(meta, {
            "id": llm_id,
            "status": "thinking",
            "label": "思考中...",
            "model_alias": payload.get("model_alias"),
            "response_started": True,
            "thinking_started": True,
            "llm_call_id": payload.get("llm_call_id"),
            "llm_request_id": payload.get("llm_request_id"),
            "candidate_index": payload.get("candidate_index"),
            "api_key_index": payload.get("api_key_index"),
            "api_key_label": payload.get("api_key_label"),
            "retry_index": payload.get("retry_index"),
            "attempt_count": payload.get("attempt_count"),
            "communication_message_id": message.message_id,
            "communication_seq": message.seq,
        })

    if event_type == "llm.thinking.completed":
        llm_id = _llm_id_from_payload(message, payload)
        return _upsert_execution_process_llm(meta, {
            "id": llm_id,
            "status": "thinking",
            "label": "思考结束，等待后续输出...",
            "model_alias": payload.get("model_alias"),
            "response_started": True,
            "thinking_started": True,
            "thinking_completed": True,
            "llm_call_id": payload.get("llm_call_id"),
            "llm_request_id": payload.get("llm_request_id"),
            "candidate_index": payload.get("candidate_index"),
            "api_key_index": payload.get("api_key_index"),
            "api_key_label": payload.get("api_key_label"),
            "retry_index": payload.get("retry_index"),
            "attempt_count": payload.get("attempt_count"),
            "communication_message_id": message.message_id,
            "communication_seq": message.seq,
        })

    if event_type in {"llm.content.started", "llm.content.delta"}:
        llm_id = _llm_id_from_payload(message, payload)
        return _upsert_execution_process_llm(meta, {
            "id": llm_id,
            "status": "thinking",
            "label": "LLM开始普通回复...",
            "model_alias": payload.get("model_alias"),
            "response_started": True,
            "thinking_completed": True,
            "content_started": True,
            "latest_output_kind": "text",
            "llm_call_id": payload.get("llm_call_id"),
            "llm_request_id": payload.get("llm_request_id"),
            "candidate_index": payload.get("candidate_index"),
            "api_key_index": payload.get("api_key_index"),
            "api_key_label": payload.get("api_key_label"),
            "retry_index": payload.get("retry_index"),
            "attempt_count": payload.get("attempt_count"),
            "communication_message_id": message.message_id,
            "communication_seq": message.seq,
        })

    if event_type == "llm.content.completed":
        llm_id = _llm_id_from_payload(message, payload)
        return _upsert_execution_process_llm(meta, {
            "id": llm_id,
            "status": "thinking",
            "label": "普通回复完成，等待响应结束...",
            "model_alias": payload.get("model_alias"),
            "response_started": True,
            "thinking_completed": True,
            "content_started": True,
            "content_completed": True,
            "latest_output_kind": "text",
            "llm_call_id": payload.get("llm_call_id"),
            "llm_request_id": payload.get("llm_request_id"),
            "candidate_index": payload.get("candidate_index"),
            "api_key_index": payload.get("api_key_index"),
            "api_key_label": payload.get("api_key_label"),
            "retry_index": payload.get("retry_index"),
            "attempt_count": payload.get("attempt_count"),
            "communication_message_id": message.message_id,
            "communication_seq": message.seq,
        })

    if event_type in {"llm.tool_call.started", "llm.tool_call.arguments.delta", "llm.tool_call.completed"}:
        llm_id = _llm_id_from_payload(message, payload)
        current_llm = _find_execution_process_llm(meta, llm_id)
        with_llm = _upsert_execution_process_llm(meta, {
            "id": llm_id,
            "status": "thinking",
            "label": "LLM开始回复工具调用...",
            "model_alias": payload.get("model_alias"),
            "response_started": True,
            "thinking_completed": bool(current_llm and current_llm.get("thinking_started")) or None,
            "latest_output_kind": "tool",
            "llm_call_id": payload.get("llm_call_id"),
            "llm_request_id": payload.get("llm_request_id"),
            "candidate_index": payload.get("candidate_index"),
            "api_key_index": payload.get("api_key_index"),
            "api_key_label": payload.get("api_key_label"),
            "retry_index": payload.get("retry_index"),
            "attempt_count": payload.get("attempt_count"),
            "communication_message_id": message.message_id,
            "communication_seq": message.seq,
        })
        # A model fragment is not a dispatched tool. Only tool.call.started owns its arguments.
        return with_llm

    if event_type == "llm.response.completed":
        llm_id = _llm_id_from_payload(message, payload)
        current_llm = _find_execution_process_llm(meta, llm_id)
        purpose = (
            _text(payload.get("purpose"))
            or _text((current_llm or {}).get("purpose"))
            or ("context_compression" if "compact" in llm_id else None)
        )
        compression_kind = _resolve_compression_kind(purpose)
        default_label = _compression_llm_label(compression_kind, "completed") if compression_kind else "响应结束"
        thinking_part_count = _int_or_none(payload.get("thinking_part_count")) or 0
        tool_use_part_count = _int_or_none(payload.get("tool_use_part_count"))
        next_meta = _upsert_execution_process_llm(meta, {
            "id": llm_id,
            "status": "completed",
            "label": _text(payload.get("label")) or default_label,
            "model_alias": payload.get("model_alias"),
            "response_started": True,
            "completed_at": created_at,
            "duration_ms": payload.get("duration_ms"),
            "api_format": payload.get("api_format"),
            "tool_use_count": payload.get("tool_use_part_count"),
            "token_usage": payload.get("token_usage"),
            **({"cost": _normalize_llm_request_cost(payload.get("cost"))} if "cost" in payload else {}),
            "context_window_max": payload.get("context_window_max"),
            "thinking_started": bool((current_llm or {}).get("thinking_started") or thinking_part_count > 0),
            "thinking_completed": bool((current_llm or {}).get("thinking_started") or thinking_part_count > 0),
            "content_completed": (current_llm or {}).get("content_started"),
            "llm_call_id": payload.get("llm_call_id"),
            "llm_request_id": payload.get("llm_request_id"),
            "candidate_index": payload.get("candidate_index"),
            "api_key_index": payload.get("api_key_index"),
            "api_key_label": payload.get("api_key_label"),
            "retry_index": payload.get("retry_index"),
            "attempt_count": payload.get("attempt_count"),
            "communication_message_id": message.message_id,
            "communication_seq": message.seq,
            "purpose": purpose,
        })
        return _prune_abandoned_llm_generated_tools(next_meta, llm_id) if tool_use_part_count == 0 else next_meta

    if event_type == "llm.request.failed":
        llm_id = _llm_id_from_payload(message, payload)
        will_retry = bool(payload.get("will_retry"))
        next_meta = _upsert_execution_process_llm(meta, {
            "id": llm_id,
            "status": "waiting" if will_retry else "failed",
            "label": "LLM 请求失败，准备重试..." if will_retry else "LLM 请求失败",
            "model_alias": payload.get("model_alias"),
            "completed_at": created_at,
            "error_message": payload.get("error_message"),
            "llm_call_id": payload.get("llm_call_id"),
            "llm_request_id": payload.get("llm_request_id"),
            "candidate_index": payload.get("candidate_index"),
            "api_key_index": payload.get("api_key_index"),
            "api_key_label": payload.get("api_key_label"),
            "retry_index": payload.get("retry_index"),
            "attempt_count": payload.get("attempt_count"),
            "communication_message_id": message.message_id,
            "communication_seq": message.seq,
        })
        if not will_retry:
            return _cascade_terminate_running_tools(
                next_meta, llm_id, "failed", created_at, _text(payload.get("error_message")) or "LLM 请求失败",
            )
        return _prune_abandoned_llm_generated_tools(next_meta, llm_id)

    if event_type == "llm.request.cancelled":
        llm_id = _llm_id_from_payload(message, payload)
        reason = _text(payload.get("reason"))
        next_meta = _upsert_execution_process_llm(meta, {
            "id": llm_id,
            "status": "cancelled",
            "label": "LLM 请求已取消",
            "model_alias": payload.get("model_alias"),
            "completed_at": created_at,
            "duration_ms": payload.get("duration_ms"),
            "error_message": reason or "用户已取消本次 LLM 请求。",
            "llm_call_id": payload.get("llm_call_id"),
            "llm_request_id": payload.get("llm_request_id"),
            "candidate_index": payload.get("candidate_index"),
            "api_key_index": payload.get("api_key_index"),
            "api_key_label": payload.get("api_key_label"),
            "retry_index": payload.get("retry_index"),
            "attempt_count": payload.get("attempt_count"),
            "communication_message_id": message.message_id,
            "communication_seq": message.seq,
        })
        return _cascade_terminate_running_tools(
            next_meta, llm_id, "cancelled", created_at, reason or "LLM 请求已取消",
        )

    if event_type == "llm.call.failed":
        llm_id = _llm_id_from_payload(message, payload)
        error_msg = _text(payload.get("error_message"))
        next_meta = _upsert_execution_process_llm(meta, {
            "id": llm_id,
            "status": "failed",
            "label": "LLM 调用失败",
            "completed_at": created_at,
            "duration_ms": payload.get("duration_ms"),
            "error_message": error_msg,
            "llm_call_id": payload.get("llm_call_id"),
            "candidate_index": payload.get("candidate_index"),
            "attempt_count": payload.get("attempt_count"),
            "communication_message_id": message.message_id,
            "communication_seq": message.seq,
        })
        return _cascade_terminate_running_tools(
            next_meta, llm_id, "failed", created_at, error_msg or "LLM 调用失败",
        )

    if event_type == "tool.call.started":
        owner_llm_id = f"llm-{payload['llm_call_id']}" if _text(payload.get("llm_call_id")) else None
        tool_call_id = _text(payload.get("tool_call_id")) or message.message_id
        tool_name = _text(payload.get("tool_name")) or tool_call_id
        args_preview = payload.get("arguments_preview")
        if not isinstance(args_preview, dict):
            args_preview = _preview_record(payload.get("input"))
        return _upsert_execution_process_tool(meta, {
            "tool_call_id": tool_call_id,
            "tool_name": tool_name,
            "title": _text(payload.get("title")) or tool_name,
            "status": "running",
            "started_at": created_at,
            "arguments_preview": args_preview,
            "terminal_session_id": payload.get("terminal_session_id"),
            "source": payload.get("source") or payload.get("tool_source"),
            "communication_message_id": message.message_id,
            "communication_seq": message.seq,
        }, owner_llm_id)

    if event_type == "tool.call.progress":
        tool_call_id = _text(payload.get("tool_call_id")) or message.message_id
        return _upsert_execution_process_tool(meta, {
            "tool_call_id": tool_call_id,
            "tool_name": tool_call_id,
            "title": _text(payload.get("message")) or tool_call_id,
            "status": "running",
            "communication_message_id": message.message_id,
            "communication_seq": message.seq,
        })

    if event_type == "tool.call.completed":
        owner_llm_id = f"llm-{payload['llm_call_id']}" if _text(payload.get("llm_call_id")) else None
        tool_call_id = _text(payload.get("tool_call_id")) or message.message_id
        tool_name = _text(payload.get("tool_name")) or tool_call_id
        return _upsert_execution_process_tool(meta, {
            "tool_call_id": tool_call_id,
            "tool_name": tool_name,
            "title": tool_name,
            "status": "completed" if payload.get("success") else "failed",
            "completed_at": created_at,
            "duration_ms": payload.get("duration_ms"),
            "result_preview": payload.get("result_preview"),
            "ui_preview": payload.get("ui_preview"),
            "error_message": payload.get("error_message"),
            "source": payload.get("source") or payload.get("tool_source"),
            "communication_message_id": message.message_id,
            "communication_seq": message.seq,
        }, owner_llm_id)

    if event_type == "tool.call.cancelled":
        owner_llm_id = f"llm-{payload['llm_call_id']}" if _text(payload.get("llm_call_id")) else None
        tool_call_id = _text(payload.get("tool_call_id")) or message.message_id
        tool_name = _text(payload.get("tool_name")) or tool_call_id
        return _upsert_execution_process_tool(meta, {
            "tool_call_id": tool_call_id,
            "tool_name": tool_name,
            "title": tool_name,
            "status": "cancelled",
            "completed_at": created_at,
            "error_message": _text(payload.get("reason")) or "用户已取消工具执行。",
            "result_preview": payload.get("result_preview"),
            "source": payload.get("source") or payload.get("tool_source"),
            "communication_message_id": message.message_id,
            "communication_seq": message.seq,
        }, owner_llm_id)

    if event_type == "tool.call.failed":
        owner_llm_id = f"llm-{payload['llm_call_id']}" if _text(payload.get("llm_call_id")) else None
        tool_call_id = _text(payload.get("tool_call_id")) or message.message_id
        tool_name = _text(payload.get("tool_name")) or tool_call_id
        result_preview = payload.get("result_preview")
        if result_preview is None:
            result_preview = {
                "error_type": payload.get("error_type"),
                "error_message": payload.get("error_message"),
            }
        return _upsert_execution_process_tool(meta, {
            "tool_call_id": tool_call_id,
            "tool_name": tool_name,
            "title": tool_name,
            "status": "failed",
            "completed_at": created_at,
            "duration_ms": payload.get("duration_ms"),
            "error_message": payload.get("error_message"),
            "result_preview": result_preview,
            "source": payload.get("source") or payload.get("tool_source"),
            "communication_message_id": message.message_id,
            "communication_seq": message.seq,
        }, owner_llm_id)

    return meta


# ── User-visible tool result & conversation bubble builders ─────────────────


def _parse_generated_image_resources(ui_preview: dict[str, Any] | None) -> list[dict[str, Any]]:
    if not isinstance(ui_preview, dict):
        return []
    output = ui_preview.get("output") if isinstance(ui_preview.get("output"), dict) else ui_preview
    ui_kind = _text(ui_preview.get("ui_kind")) or _text(output.get("ui_kind"))
    if ui_kind != "image_generation":
        return []
    resources = output.get("resources") if isinstance(output.get("resources"), list) else []
    parsed: list[dict[str, Any]] = []
    for item in resources:
        if not isinstance(item, dict):
            continue
        resource_id = _text(item.get("resource_id")) or _text(item.get("resourceId"))
        if not resource_id:
            continue
        parsed.append({"resourceId": resource_id})
    return parsed


def _user_visible_tool_html_content(ui_preview: dict[str, Any] | None, result_preview: Any) -> str | None:
    if isinstance(ui_preview, dict):
        html = _text(ui_preview.get("html_content"))
        if html:
            return html
    if isinstance(result_preview, str) and result_preview.strip().startswith("<"):
        return result_preview.strip()
    return None


def user_visible_tool_result_kind_from_preview(
    ui_preview: dict[str, Any] | None,
    result_preview: Any,
    tool_name: str | None = None,
) -> str | None:
    normalized_name = (tool_name or "").lower() or None
    ui_kind = _text(ui_preview.get("ui_kind")) if isinstance(ui_preview, dict) else None
    if normalized_name == "generate_image":
        if ui_kind in {"image_generation", None} and _parse_generated_image_resources(ui_preview):
            return "image_generation"
        return None
    if normalized_name in {"web_search", "read_url_context"}:
        if ui_kind in {"web_tools", None} and _user_visible_tool_html_content(ui_preview, result_preview):
            return "web_document"
        return None
    return None


def strip_user_visible_tool_previews_from_metadata(metadata: dict[str, Any]) -> dict[str, Any]:
    """Strip heavy previews from user-visible tools inside right-hand execution_process metadata."""
    result = dict(metadata)
    iterations = metadata.get('iterations') or ()
    for index, iteration in enumerate(iterations):
        if not isinstance(iteration, dict):
            continue
        tools = iteration.get('tools') or ()
        updated = None
        for idx, tool in enumerate(tools):
            if not isinstance(tool, dict) or tool.get('tool_name') not in {'web_search', 'read_url_context', 'generate_image'}:
                continue
            if not user_visible_tool_result_kind_from_preview(tool.get('ui_preview'), tool.get('result_preview'), tool.get('tool_name')):
                continue
            if updated is None:
                updated = list(tools)
            updated[idx] = {k: v for k, v in tool.items() if k not in {'result_preview', 'ui_preview'}}
        if updated is not None:
            if result['iterations'] is iterations:
                result['iterations'] = list(iterations)
            result['iterations'][index] = {**iteration, 'tools': updated}
    return result


def build_image_generation_request_preview(arguments: Any) -> dict[str, Any] | None:
    if not isinstance(arguments, dict):
        return None
    prompt = _text(arguments.get("prompt"))
    resources: list[dict[str, Any]] = []
    for field_name in ("image_urls", "image_paths", "mask_url", "mask_path"):
        raw = arguments.get(field_name)
        if isinstance(raw, str) and raw.strip():
            values = [raw.strip()]
        elif isinstance(raw, list):
            values = [item for item in raw if isinstance(item, str) and item]
        else:
            values = []
        field_label = _IMAGE_REQUEST_FIELD_LABELS.get(field_name, field_name)
        for index, val in enumerate(values):
            resources.append({
                "field": field_name,
                "label": f"{field_label} {index + 1}" if len(values) > 1 else field_label,
                "value": val,
            })
    if not prompt and not resources:
        return None
    return {"prompt": prompt, "resources": resources}


def _scope_ids(message: CommunicationMessage) -> tuple[str | None, str | None, str | None]:
    payload = _record(message.payload)
    meta = _record(message.metadata)
    agent_instance_id = _text(payload.get("agent_instance_id")) or _text(meta.get("agent_instance_id"))
    task_id = _text(meta.get("task_id")) or _text(payload.get("task_id"))
    conversation_id = _text(meta.get("conversation_id")) or _text(payload.get("conversation_id"))
    return (
        agent_instance_id.strip() if agent_instance_id else None,
        task_id.strip() if task_id else None,
        conversation_id.strip() if conversation_id else None,
    )


def _fact_id(kind: str, scene: str, owner: str, task: str | None, key: str) -> str:
    identity = json.dumps([scene, owner, task, key], separators=(',', ':')).encode()
    return f'{kind}-{hashlib.sha256(identity).hexdigest()}'


def build_accepted_user_bubble(scene_id: str, message: CommunicationMessage) -> dict[str, Any] | None:
    agent_instance_id, task_id, conversation_id = _scope_ids(message)
    if not agent_instance_id:
        return None
    payload = _record(message.payload)
    payload_meta = _record(payload.get("metadata"))
    merged_meta = {**_record(message.metadata), **payload_meta}
    channel = _text(payload.get("channel")) or _text(merged_meta.get("channel")) or "web"

    role = CHAT_BUBBLE_ROLE_USER
    source_type = _text(merged_meta.get("source_type"))
    if source_type == 'local_agent':
        role = CHAT_BUBBLE_ROLE_LOCAL_AGENT
    elif source_type == 'remote_agent':
        role = CHAT_BUBBLE_ROLE_REMOTE_AGENT
    elif source_type == 'system':
        role = CHAT_BUBBLE_ROLE_SYSTEM

    raw_format = _text(merged_meta.get("text_format")) or _text(payload.get("text_format"))
    text_format = _text_format(raw_format, "plain_text" if role == CHAT_BUBBLE_ROLE_USER else "markdown")
    display_text = _text(merged_meta.get("display_text")) or _text(payload.get("text")) or ""
    pending_message_id = _text(payload.get("pending_message_id"))
    client_message_id = _text(payload.get("client_message_id"))
    user_message_id = _text(payload.get("user_message_id"))
    interaction_message_id = _text(merged_meta.get("interaction_message_id"))
    interaction_option_id = _text(merged_meta.get("interaction_option_id"))

    bubble_meta: dict[str, Any] = {
        **merged_meta,
        "agent_instance_id": agent_instance_id,
        "communication_message_id": message.message_id,
        "communication_seq": message.seq,
    }
    attachments = payload.get("attachments")
    if isinstance(attachments, list) and attachments:
        bubble_meta["attachments"] = attachments
    if pending_message_id:
        bubble_meta["chat_bubble_pending_message_id"] = pending_message_id
    if interaction_message_id:
        bubble_meta["interaction_message_id"] = interaction_message_id
        if interaction_option_id:
            bubble_meta["interaction_option_id"] = interaction_option_id

    return {
        "bubble_id": _fact_id('accepted', scene_id, agent_instance_id, task_id,
                              pending_message_id or user_message_id or message.message_id),
        "scene_id": scene_id,
        "agent_instance_id": agent_instance_id,
        "task_id": task_id,
        "conversation_id": conversation_id,
        "role": role,
        "status": CHAT_BUBBLE_STATUS_ACCEPTED,
        "text": display_text,
        "text_format": text_format,
        "channel": channel,
        "client_message_id": client_message_id,
        "backend_message_id": user_message_id or message.message_id,
        "pending_message_id": pending_message_id,
        "interaction_options": (),
        "interaction_state": CHAT_BUBBLE_INTERACTION_STATE_NONE,
        "selected_option_id": None,
        "metadata": bubble_meta,
    }


def build_assistant_conversation_bubble(scene_id: str, message: CommunicationMessage) -> dict[str, Any] | None:
    agent_instance_id, task_id, conversation_id = _scope_ids(message)
    if not agent_instance_id:
        return None
    payload = _record(message.payload)
    frontend = _record(payload.get("frontend_message"))
    body = _text(frontend.get("text")) or _text(payload.get("text")) or _text(payload.get("message"))
    if not body:
        return None
    source_id = _text(payload.get("assistant_message_id")) or _text(payload.get("message_id"))
    bubble_id = source_id or message.message_id
    bubble_meta: dict[str, Any] = {
        **_record(message.metadata),
        **_record(payload.get("metadata")),
        **_record(frontend.get("metadata")),
        "agent_instance_id": agent_instance_id,
        "communication_message_id": message.message_id,
        "communication_seq": message.seq,
    }
    return {
        "bubble_id": bubble_id,
        "scene_id": scene_id,
        "agent_instance_id": agent_instance_id,
        "task_id": task_id,
        "conversation_id": conversation_id,
        "role": CHAT_BUBBLE_ROLE_AGENT,
        "status": CHAT_BUBBLE_STATUS_COMPLETED,
        "text": body,
        "text_format": _text_format(frontend.get("text_format") or payload.get("text_format"), "markdown"),
        "channel": _text(frontend.get("channel")) or _text(payload.get("channel")) or "web",
        "client_message_id": None,
        "backend_message_id": source_id or message.message_id,
        "pending_message_id": None,
        "interaction_options": (),
        "interaction_state": CHAT_BUBBLE_INTERACTION_STATE_NONE,
        "selected_option_id": None,
        "metadata": bubble_meta,
    }


def build_lifecycle_conversation_bubble(scene_id: str, message: CommunicationMessage) -> dict[str, Any] | None:
    agent_instance_id, task_id, conversation_id = _scope_ids(message)
    if not agent_instance_id:
        return None
    payload = _record(message.payload)
    frontend = _record(payload.get("frontend_message"))
    raw_text = frontend.get("text")
    if not isinstance(raw_text, str):
        return None
    interaction_state = (
        "answered"
        if payload.get("interaction_state") == "answered"
        else (
            CHAT_BUBBLE_INTERACTION_STATE_PENDING
            if payload.get("interaction_state") == CHAT_BUBBLE_INTERACTION_STATE_PENDING
            or payload.get("requires_user_response") is True
            else CHAT_BUBBLE_INTERACTION_STATE_NONE
        )
    )
    decision = _record(payload.get("loop_control")).get("decision")
    bubble_meta: dict[str, Any] = {
        **_record(message.metadata),
        **_record(frontend.get("metadata")),
        "agent_instance_id": agent_instance_id,
        "lifecycle_action": payload.get("lifecycle_action"),
        "requires_user_response": bool(payload.get("requires_user_response", False)),
        "interaction_state": interaction_state,
        "loop_decision": decision,
        "communication_message_id": message.message_id,
        "communication_seq": message.seq,
    }
    return {
        "bubble_id": _fact_id('lifecycle', scene_id, agent_instance_id, task_id,
                              json.dumps([conversation_id, payload.get('tool_call_id') or message.message_id])),
        "scene_id": scene_id,
        "agent_instance_id": agent_instance_id,
        "task_id": task_id,
        "conversation_id": conversation_id,
        "role": CHAT_BUBBLE_ROLE_AGENT,
        "status": CHAT_BUBBLE_STATUS_FAILED if decision == "fail" else CHAT_BUBBLE_STATUS_COMPLETED,
        "text": raw_text,
        "text_format": _text_format(frontend.get("text_format"), "markdown"),
        "channel": _text(frontend.get("channel")) or "web",
        "client_message_id": None,
        "backend_message_id": message.message_id,
        "pending_message_id": None,
        "interaction_options": (),
        "interaction_state": interaction_state,
        "selected_option_id": None,
        "metadata": bubble_meta,
    }


def build_interaction_requested_bubble(scene_id: str, message: CommunicationMessage) -> dict[str, Any] | None:
    agent_instance_id, task_id, conversation_id = _scope_ids(message)
    if not agent_instance_id:
        return None
    payload = _record(message.payload)
    bubble_id = _text(payload.get("bubble_id"))
    interaction_id = _text(payload.get("interaction_id"))
    question = payload.get("question")
    if not bubble_id or not interaction_id or not isinstance(question, dict) or not isinstance(question.get("text"), str):
        return None
    raw_options = payload.get("options") if isinstance(payload.get("options"), list) else []
    options = tuple(
        ChatBubbleInteractionOption.from_json(opt)
        for opt in raw_options
        if isinstance(opt, dict) and _text(opt.get("id") or opt.get("option_id")) and _text(opt.get("label"))
    )
    interaction_state = _text(payload.get("interaction_state")) or CHAT_BUBBLE_INTERACTION_STATE_PENDING
    bubble_meta: dict[str, Any] = {
        **_record(message.metadata),
        "agent_instance_id": agent_instance_id,
        "interaction_id": interaction_id,
        "status_version": payload.get("status_version"),
        "allow_free_text": bool(payload.get("allow_free_text", True)),
        "requires_user_response": bool(payload.get("requires_user_response", True)),
        "interaction_state": interaction_state,
        "communication_message_id": message.message_id,
        "communication_seq": message.seq,
    }
    return {
        "bubble_id": bubble_id,
        "scene_id": scene_id,
        "agent_instance_id": agent_instance_id,
        "task_id": task_id,
        "conversation_id": conversation_id,
        "role": CHAT_BUBBLE_ROLE_AGENT,
        "status": CHAT_BUBBLE_STATUS_COMPLETED,
        "text": question["text"],
        "text_format": _text_format(question.get("text_format"), "markdown"),
        "channel": "web",
        "client_message_id": None,
        "backend_message_id": message.message_id,
        "pending_message_id": None,
        "interaction_options": options,
        "interaction_state": interaction_state,
        "selected_option_id": None,
        "metadata": bubble_meta,
    }


def build_execution_interrupted_bubble(scene_id: str, message: CommunicationMessage) -> dict[str, Any] | None:
    agent_instance_id, task_id, conversation_id = _scope_ids(message)
    if not agent_instance_id:
        return None
    payload = _record(message.payload)
    error_message = _text(payload.get("error_message")) or "未知错误"
    bubble_meta: dict[str, Any] = {
        **_record(message.metadata),
        "agent_instance_id": agent_instance_id,
        "error_type": payload.get("error_type"),
        "resumable": payload.get("resumable"),
        "retryable": payload.get("retryable"),
        "communication_message_id": message.message_id,
        "communication_seq": message.seq,
    }
    return {
        "bubble_id": message.message_id,
        "scene_id": scene_id,
        "agent_instance_id": agent_instance_id,
        "task_id": task_id,
        "conversation_id": conversation_id,
        "role": CHAT_BUBBLE_ROLE_AGENT,
        "status": CHAT_BUBBLE_STATUS_FAILED,
        "text": f"Agent 执行中断：{error_message}",
        "text_format": "markdown",
        "channel": "web",
        "client_message_id": None,
        "backend_message_id": message.message_id,
        "pending_message_id": None,
        "interaction_options": (),
        "interaction_state": CHAT_BUBBLE_INTERACTION_STATE_NONE,
        "selected_option_id": None,
        "metadata": bubble_meta,
    }


def build_user_visible_tool_conversation_bubble(
    scene_id: str,
    message: CommunicationMessage,
    *,
    tool_arguments: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    if message.type != "tool.call.completed":
        return None
    agent_instance_id, task_id, conversation_id = _scope_ids(message)
    if not agent_instance_id:
        return None
    payload = _record(message.payload)
    tool_call_id = _text(payload.get("tool_call_id"))
    tool_name = _text(payload.get("tool_name"))
    if not tool_call_id or not tool_name:
        return None
    ui_preview = payload.get("ui_preview") if isinstance(payload.get("ui_preview"), dict) else None
    result_preview = payload.get("result_preview")
    result_kind = user_visible_tool_result_kind_from_preview(ui_preview, result_preview, tool_name)
    if not result_kind:
        return None

    bubble_meta: dict[str, Any] = {
        **_record(message.metadata),
        "agent_instance_id": agent_instance_id,
        "bubble_kind": "user_visible_tool_result",
        "result_kind": result_kind,
        "tool_call_id": tool_call_id,
        "tool_name": tool_name,
        "title": tool_name,
        "communication_message_id": message.message_id,
        "communication_seq": message.seq,
        "created_at": message.created_at.isoformat(),
        "ui_preview": ui_preview,
        "result_preview": result_preview,
    }
    if result_kind == "image_generation":
        bubble_meta["image_request"] = build_image_generation_request_preview(tool_arguments)

    text = f"{tool_name} 图片生成结果" if result_kind == "image_generation" else f"{tool_name} 网页结果"
    return {
        "bubble_id": _fact_id('user-visible-tool-result', scene_id, agent_instance_id, task_id,
                              json.dumps([conversation_id, payload.get('llm_call_id'), tool_call_id])),
        "scene_id": scene_id,
        "agent_instance_id": agent_instance_id,
        "task_id": task_id,
        "conversation_id": conversation_id,
        "role": CHAT_BUBBLE_ROLE_AGENT,
        "status": CHAT_BUBBLE_STATUS_COMPLETED,
        "text": text,
        "text_format": "plain_text",
        "channel": "web",
        "client_message_id": None,
        "backend_message_id": None,
        "pending_message_id": None,
        "interaction_options": (),
        "interaction_state": CHAT_BUBBLE_INTERACTION_STATE_NONE,
        "selected_option_id": None,
        "metadata": bubble_meta,
    }


def _task_boundary_label(status: str) -> str:
    if status == "cancelled":
        return "任务已取消"
    if status == "failed":
        return "任务失败"
    return "任务完成"


def build_task_boundary_bubble(scene_id: str, message: CommunicationMessage) -> dict[str, Any] | None:
    if message.type == "agent.task.completed":
        boundary_status = "completed"
    elif message.type == "agent.task.failed":
        boundary_status = "failed"
    elif message.type == "agent.task.cancelled":
        boundary_status = "cancelled"
    else:
        return None
    agent_instance_id, task_id, conversation_id = _scope_ids(message)
    if not agent_instance_id:
        return None
    payload = _record(message.payload)
    label = _task_boundary_label(boundary_status)
    failure_message = (
        _text(payload.get("failure_message")) or _text(payload.get("error_message")) or _text(payload.get("reason"))
        if boundary_status == "failed"
        else None
    )
    boundary_meta: dict[str, Any] = {
        "bubble_kind": "task_boundary",
        "boundary_kind": "task_terminal",
        "task_status": boundary_status,
        "label": label,
        "completed_at": message.created_at.isoformat(),
        "task_id": task_id,
        "agent_instance_id": agent_instance_id,
        "conversation_id": conversation_id,
        "failure_message": failure_message,
        "communication_message_id": message.message_id,
        "communication_seq": message.seq,
    }
    text = f"{label}：{failure_message}" if failure_message else label
    return {
        "bubble_id": _fact_id('task-boundary', scene_id, agent_instance_id, task_id, task_id or message.message_id),
        "scene_id": scene_id,
        "agent_instance_id": agent_instance_id,
        "task_id": task_id,
        "conversation_id": conversation_id,
        "role": CHAT_BUBBLE_ROLE_AGENT,
        "status": boundary_status,
        "text": text,
        "text_format": "plain_text",
        "channel": "web",
        "client_message_id": None,
        "backend_message_id": message.message_id,
        "pending_message_id": None,
        "interaction_options": (),
        "interaction_state": CHAT_BUBBLE_INTERACTION_STATE_NONE,
        "selected_option_id": None,
        "metadata": boundary_meta,
    }


def serialize_chat_bubble_dto(message: ChatBubbleMessage) -> dict[str, Any]:
    """Serialize ChatBubbleMessage to exact ChatBubbleMessageDto JSON shape."""
    return {
        "bubble_id": message.bubble_id,
        "scene_id": message.scene_id,
        "agent_instance_id": message.agent_instance_id,
        "task_id": message.task_id,
        "conversation_id": message.conversation_id,
        "role": message.role,
        "status": message.status,
        "text": message.text,
        "text_format": message.text_format,
        "channel": message.channel,
        "client_message_id": message.client_message_id,
        "backend_message_id": message.backend_message_id,
        "pending_message_id": message.pending_message_id,
        "interaction_options": [opt.to_json() for opt in message.interaction_options],
        "interaction_state": message.interaction_state,
        "selected_option_id": message.selected_option_id,
        "sort_order": message.sort_order,
        "created_at": message.created_at.isoformat(),
        "updated_at": message.updated_at.isoformat(),
        "metadata": dict(message.metadata),
    }


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()
