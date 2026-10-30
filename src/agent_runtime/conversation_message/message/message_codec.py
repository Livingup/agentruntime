"""Canonical codec for the current message contract. No historical decoder."""
from __future__ import annotations

import json
from dataclasses import fields
from typing import Any

from .json_value import thaw_json
from .models import (
    AgentDefinitionMessage, AssistantMessage, AudioPart, CompactionMessage, HostedToolPart,
    ImagePart, LocalAgentMessage, Message, PdfPart, RemoteAgentMessage, SystemMessage,
    TextPart, ThinkingPart, ToolMessage, ToolResultPart, ToolUsePart, UserMessage, VideoPart,
    MESSAGE_TYPES,
 )

PART_TYPES = {p.kind: p for p in (TextPart, ImagePart, PdfPart, AudioPart, VideoPart,
                                  ThinkingPart, ToolUsePart, ToolResultPart, HostedToolPart)}
MESSAGE_BY_TYPE = {m.TYPE: m for m in MESSAGE_TYPES}


def part_to_dict(part) -> dict[str, Any]:
    result = {"kind": part.kind}
    for item in fields(part):
        value = getattr(part, item.name)
        result[item.name] = ([part_to_dict(p) for p in value]
                             if item.name == "output" else thaw_json(value))
    return result


def part_from_dict(data: dict[str, Any]):
    cls = PART_TYPES[data["kind"]]
    values = {key: value for key, value in data.items() if key != "kind"}
    if cls in (ToolResultPart, HostedToolPart):
        values["output"] = tuple(part_from_dict(p) for p in data["output"])
    return cls(**values)


def message_to_dict(message: Message) -> dict[str, Any]:
    data = {"type": message.TYPE}
    for item in fields(message):
        value = getattr(message, item.name)
        data[item.name] = ([part_to_dict(p) for p in value]
                           if item.name in ("content", "results") else thaw_json(value))
    return data


def message_from_dict(data: dict[str, Any]) -> Message:
    cls = MESSAGE_BY_TYPE[data["type"]]
    # Required metadata is read explicitly: decoding must never create identity or time.
    values = {key: value for key, value in data.items() if key != "type"}
    values["message_id"] = data["message_id"]
    values["created_at"] = data["created_at"]
    values["content"] = tuple(part_from_dict(p) for p in data["content"])
    if cls is ToolMessage:
        values["results"] = tuple(part_from_dict(p) for p in data["results"])
    return cls(**values)


def message_to_json_line(message: Message) -> str:
    return json.dumps(message_to_dict(message), ensure_ascii=False, allow_nan=False)


def json_line_to_message(line: str) -> Message:
    return message_from_dict(json.loads(line))
