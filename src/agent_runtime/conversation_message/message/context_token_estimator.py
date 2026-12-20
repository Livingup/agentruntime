"""Context usage estimates using tiktoken o200k_base with heuristic fallback."""
from __future__ import annotations
import json
from collections.abc import Sequence
from dataclasses import asdict, is_dataclass
from typing import Any
from .models import (
    Conversation, Message, TextPart, ThinkingPart, ImagePart, PdfPart,
    AudioPart, VideoPart, ToolUsePart, ToolResultPart, HostedToolPart, message_parts,
)
import math

from agent_runtime.infrastructure.runtime_resource_stages import ResourceStage, observe_stage

# Display and compaction token heuristics;
_AUDIO_TOKENS_PER_SECOND = 25
_VIDEO_TOKENS_PER_SECOND = 200
from .json_value import thaw_json
_CHARS_PER_TOKEN = 4
_MESSAGE_OVERHEAD_TOKENS = 4
_PART_OVERHEAD_TOKENS = 2
_RESOURCE_REFERENCE_TOKENS = 16

try:
    import tiktoken
    try:
        _TIKTOKEN_ENCODING = tiktoken.get_encoding("o200k_base")
    except Exception:
        from tiktoken_ext import openai_public as _tiktoken_openai_public
        _TIKTOKEN_ENCODING = tiktoken.Encoding(**_tiktoken_openai_public.o200k_base())
except Exception:
    _TIKTOKEN_ENCODING = None


def estimate_fixed_overhead_tokens(
    system_prompt: str | None = None,
    tools: Any = None,
) -> int:
    """估算固定请求头（系统提示词 + 工具 Schema）的 Token 开销。"""
    total = _estimate_text_tokens(str(system_prompt)) if system_prompt is not None else 0
    for tool in tools or ():
        schema = getattr(tool, "schema", tool)
        total += _estimate_value_tokens(schema)
    return total


def estimate_full_context_tokens(
    conversation: Conversation,
    *,
    system_prompt: str | None = None,
    tools: Any = None,
) -> int:
    """全量估算上下文用量：系统提示词 + 工具 Schema + 全部消息。

    用于替换后重置 usage 基线（K2），以及响应不带 usage 时的基线（R3）。
    """
    return estimate_fixed_overhead_tokens(system_prompt=system_prompt, tools=tools) + estimate_history_tokens(
        conversation.messages, conversation.state.audio_duration_seconds, conversation.state.video_duration_seconds,
    )


def estimate_history_tokens(messages: Sequence[Message], audio_seconds: float, video_seconds: float) -> int:
    """Count message content and the corresponding media durations, without reading a live conversation."""
    with observe_stage(ResourceStage.AGENT_CONTEXT_ESTIMATE):
        return (
            sum(_estimate_message_tokens(message) for message in messages)
            + math.ceil(audio_seconds * _AUDIO_TOKENS_PER_SECOND)
            + math.ceil(video_seconds * _VIDEO_TOKENS_PER_SECOND)
        )


def _estimate_message_tokens(message: Message) -> int:
    total = _MESSAGE_OVERHEAD_TOKENS + _estimate_text_tokens(str(message.TYPE))
    for part in message_parts(message):
        total += _estimate_part_tokens(part)
    return max(1, total)


def _estimate_part_tokens(part: object) -> int:
    if isinstance(part, TextPart):
        return _PART_OVERHEAD_TOKENS + _estimate_text_tokens(part.text)
    if isinstance(part, (AudioPart, VideoPart)):
        return _PART_OVERHEAD_TOKENS + _RESOURCE_REFERENCE_TOKENS
    if isinstance(part, ImagePart | PdfPart):
        return _PART_OVERHEAD_TOKENS + _RESOURCE_REFERENCE_TOKENS + _estimate_text_tokens(part.resource_id)
    if isinstance(part, ToolUsePart):
        return (
            _PART_OVERHEAD_TOKENS
            + _estimate_text_tokens(part.name)
            + _estimate_value_tokens(part.input)
            + _estimate_text_tokens(part.tool_use_id or "")
        )
    if isinstance(part, ToolResultPart):
        return (
            _PART_OVERHEAD_TOKENS
            + _estimate_text_tokens(part.tool_use_id)
            + (1 if part.is_error else 0)
            + _estimate_tool_result_output_tokens(part.output)
        )
    if isinstance(part, HostedToolPart):
        return _estimate_value_tokens(part.input) + _estimate_text_tokens(part.name) + sum(_estimate_part_tokens(p) for p in part.output)
    if isinstance(part, ThinkingPart):
        return _PART_OVERHEAD_TOKENS + _estimate_value_tokens(part)
    return _PART_OVERHEAD_TOKENS + _estimate_value_tokens(part)


def _estimate_tool_result_output_tokens(output: Any) -> int:
    return sum(_estimate_part_tokens(part) for part in output)


def _estimate_value_tokens(value: Any) -> int:
    if value is None:
        return 0
    if isinstance(value, str):
        return _estimate_text_tokens(value)
    if isinstance(value, bool | int | float):
        return _estimate_text_tokens(str(value))
    if isinstance(value, list | tuple):
        return sum(_estimate_value_tokens(item) for item in value)
    return _estimate_text_tokens(_stable_json_text(value))


def _estimate_text_tokens(text: str) -> int:
    if not text:
        return 0
    if _TIKTOKEN_ENCODING is not None:
        try:
            chunk_size = 4096
            if len(text) <= chunk_size:
                return max(1, len(_TIKTOKEN_ENCODING.encode(text, disallowed_special=())))
            total = 0
            for i in range(0, len(text), chunk_size):
                total += len(_TIKTOKEN_ENCODING.encode(text[i:i + chunk_size], disallowed_special=()))
            return max(1, total)
        except Exception:
            pass
    ascii_count = sum(1 for ch in text if ord(ch) < 128)
    non_ascii_count = len(text) - ascii_count
    return max(1, math.ceil(ascii_count / _CHARS_PER_TOKEN + non_ascii_count / 1.2))


def _stable_json_text(value: Any) -> str:
    try:
        return json.dumps(
            thaw_json(value),
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
            default=_json_default,
        )
    except (TypeError, ValueError):
        return str(value)


def _json_default(value: Any) -> Any:
    if is_dataclass(value):
        return asdict(value)
    return str(value)


estimate_message_tokens = _estimate_message_tokens
