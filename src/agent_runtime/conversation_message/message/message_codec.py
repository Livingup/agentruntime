"""Canonical message codec shared by persistence and focus-context patches."""
from __future__ import annotations
import json
import uuid
from typing import Any
from .models import ImagePart, PdfPart, TextPart, ThinkingPart, ToolResultPart, ToolUsePart, UniMessage, UniPart
from .tool_result_output import normalize_tool_output_for_json

def part_to_dict(part: UniPart) -> dict[str, Any]:
    """将统一消息内容片段序列化为字典，用于 JSONL 持久化。"""
    if isinstance(part, TextPart):
        return {"kind": "text", "text": part.text}
    if isinstance(part, ImagePart):
        return {"kind": "image", "resource_id": part.resource_id}
    if isinstance(part, PdfPart):
        return {"kind": "pdf", "resource_id": part.resource_id}
    if isinstance(part, ThinkingPart):
        return {"kind": "thinking", "text": part.text}
    if isinstance(part, ToolUsePart):
        data = {"kind": "tool_use", "name": part.name, "input": part.input}
        if part.tool_use_id is not None:
            data["tool_use_id"] = part.tool_use_id
        return data
    if isinstance(part, ToolResultPart):
        return {
            "kind": "tool_result",
            "tool_use_ref": part.tool_use_ref,
            "is_error": part.is_error,
            "output": _tool_result_output_to_json(part.output),
        }
    raise TypeError(f"Unknown part type: {type(part)}")


def part_from_dict(d: dict[str, Any]) -> UniPart:
    """将字典反序列化为统一消息内容片段，用于从 JSONL 文件还原消息。"""
    kind = d["kind"]
    if kind == "text":
        return TextPart(text=d["text"])
    if kind == "image":
        return ImagePart(resource_id=d["resource_id"])
    if kind == "pdf":
        return PdfPart(resource_id=d["resource_id"])
    if kind == "thinking":
        return ThinkingPart(text=d.get("text"))
    if kind == "tool_use":
        return ToolUsePart(
            name=d["name"],
            input=d["input"],
            tool_use_id=d.get("tool_use_id"),
        )
    if kind == "tool_result":
        return ToolResultPart(
            tool_use_ref=d["tool_use_ref"],
            is_error=bool(d.get("is_error", False)),
            output=_tool_result_output_from_json(d["output"]),
        )
    raise ValueError(f"Unknown part kind: {kind}")


def _tool_result_output_to_json(output: Any) -> Any:
    return normalize_tool_output_for_json(output)


def _tool_result_output_from_json(output: Any) -> Any:
    return normalize_tool_output_for_json(output)


def message_to_dict(msg: UniMessage) -> dict[str, Any]:
    """将统一消息序列化为单行 JSON 字符串，用于 JSONL 文件追加写入。"""
    d = {
        "message_id": msg.message_id,
        "role": msg.role,
        "content": [part_to_dict(p) for p in msg.content],
    }
    if msg.source_provider is not None:
        d["source_provider"] = msg.source_provider
    if msg.source_vendor is not None:
        d["source_vendor"] = msg.source_vendor
    if msg.provider_extras is not None:
        d["provider_extras"] = msg.provider_extras
    return d


def message_from_dict(
    d: dict[str, Any],
    *,
    legacy_message_id: str | None = None,
) -> UniMessage:
    """将单行 JSON 字符串反序列化为统一消息对象，用于从 JSONL 文件还原消息。"""
    return UniMessage(
        role=d["role"],
        content=[part_from_dict(p) for p in d["content"]],
        message_id=d.get("message_id") or legacy_message_id or f"msg_{uuid.uuid4().hex}",
        source_provider=d.get("source_provider"),
        source_vendor=d.get("source_vendor"),
        provider_extras=d.get("provider_extras"),
    )


def message_to_json_line(msg: UniMessage) -> str:
    return json.dumps(message_to_dict(msg), ensure_ascii=False)

def json_line_to_message(line: str, *, legacy_message_id: str | None = None) -> UniMessage:
    return message_from_dict(json.loads(line), legacy_message_id=legacy_message_id)
