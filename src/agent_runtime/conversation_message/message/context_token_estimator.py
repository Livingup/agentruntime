"""Context usage estimates for display (not a compression trigger)."""
from __future__ import annotations
import json
from dataclasses import asdict, is_dataclass
from typing import Any
from .models import Conversation, UniMessage, TextPart, ThinkingPart, ImagePart, PdfPart, ToolUsePart, ToolResultPart
from .tool_result_output import normalize_tool_result_output
_CHARS_PER_TOKEN = 4
_MESSAGE_OVERHEAD_TOKENS = 4
_PART_OVERHEAD_TOKENS = 2
_RESOURCE_REFERENCE_TOKENS = 16

def estimate_full_context_tokens(
    conversation: Conversation,
    *,
    system_prompt: str | None = None,
    tools: Any = None,
) -> int:
    """全量估算上下文用量：系统提示词 + 工具 Schema + 全部消息。

    用于替换后重置 usage 基线（K2），以及响应不带 usage 时的基线（R3）。
    """
    prompt = system_prompt if system_prompt is not None else getattr(conversation, "system_prompt", None)
    tool_schemas = tools if tools is not None else getattr(conversation, "tools", None)
    total = _estimate_text_tokens(str(prompt or ""))
    for tool in tool_schemas or ():
        schema = getattr(tool, "schema", tool)
        total += _estimate_value_tokens(schema)
    for message in conversation.messages:
        total += _estimate_message_tokens(message)
    return total


def _estimate_message_tokens(message: UniMessage) -> int:
    total = _MESSAGE_OVERHEAD_TOKENS + _estimate_text_tokens(str(message.role))
    for part in message.content:
        total += _estimate_part_tokens(part)
    return max(1, total)


def _estimate_part_tokens(part: object) -> int:
    if isinstance(part, TextPart):
        return _PART_OVERHEAD_TOKENS + _estimate_text_tokens(part.text)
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
            + _estimate_text_tokens(part.tool_use_ref)
            + (1 if part.is_error else 0)
            + _estimate_tool_result_output_tokens(part.output)
        )
    if isinstance(part, ThinkingPart):
        return _PART_OVERHEAD_TOKENS + _estimate_value_tokens(part)
    return _PART_OVERHEAD_TOKENS + _estimate_value_tokens(part)


def _estimate_tool_result_output_tokens(output: Any) -> int:
    total = 0
    for item in normalize_tool_result_output(output):
        total += _estimate_tool_result_item_tokens(item)
    return total


def _estimate_tool_result_item_tokens(item: dict[str, Any]) -> int:
    kind = item.get("kind")
    if kind == "text":
        return _PART_OVERHEAD_TOKENS + _estimate_text_tokens(str(item.get("text") or ""))
    if kind in {"image", "pdf"}:
        return (
            _PART_OVERHEAD_TOKENS
            + _RESOURCE_REFERENCE_TOKENS
            + _estimate_text_tokens(str(item.get("resource_id") or ""))
            + _estimate_text_tokens(str(item.get("url") or ""))
            + _estimate_text_tokens(str(item.get("path") or ""))
        )
    return _PART_OVERHEAD_TOKENS + _estimate_value_tokens(item)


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
    return max(1, (len(text) + _CHARS_PER_TOKEN - 1) // _CHARS_PER_TOKEN)


def _stable_json_text(value: Any) -> str:
    try:
        return json.dumps(
            value,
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
