"""Normalize business outputs at the boundary; stored results contain MediaPart only."""
from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import asdict, is_dataclass
from typing import Any

from .json_value import thaw_json
from .models import AudioPart, ImagePart, MediaPart, PdfPart, TextPart, VideoPart, MEDIA_TYPES
from .message_codec import part_to_dict
from .projection import media_reference, render_media

_MEDIA = {"image": ImagePart, "pdf": PdfPart, "audio": AudioPart, "video": VideoPart}


def _json_value(value):
    if type(value) in MEDIA_TYPES:
        return part_to_dict(value)
    if isinstance(value, Mapping):
        return {key: _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    if hasattr(value, "model_dump"):
        return value.model_dump(mode="json")
    if is_dataclass(value) and not isinstance(value, type):
        return _json_value(asdict(value))
    return value


def normalize_tool_output_for_json(value: Any) -> list[dict[str, Any]]:
    """Transport DTO conversion. URL/path media must still be ingested before storage."""
    if type(value) in MEDIA_TYPES:
        return [part_to_dict(value)]
    if isinstance(value, str):
        return [{"kind": "text", "text": value}]
    if isinstance(value, (list, tuple)) and all(
        type(item) in MEDIA_TYPES or isinstance(item, Mapping) and item.get("kind") in {"text", *_MEDIA}
        for item in value
    ):
        return [_json_value(item) for item in value]
    return [{"kind": "text", "text": json.dumps(_json_value(value), ensure_ascii=False, sort_keys=True, allow_nan=False)}]


def normalize_tool_result_output(value: Any) -> tuple[MediaPart, ...]:
    parts = []
    for item in normalize_tool_output_for_json(value):
        if item["kind"] == "text":
            parts.append(TextPart(item["text"]))
        else:
            if not item.get("resource_id"):
                raise ValueError("Media output must be ingested into the resource service before storage")
            parts.append(_MEDIA[item["kind"]](item["resource_id"]))
    return tuple(parts)


async def ingest_tool_result_output(value, media_ingestion) -> tuple[MediaPart, ...]:
    parts = []
    for index, item in enumerate(normalize_tool_output_for_json(value)):
        if item["kind"] == "text" or item.get("resource_id"):
            parts.extend(normalize_tool_result_output([item]))
            continue
        if media_ingestion is None:
            raise ValueError("Media output requires a resource ingestion gateway")
        mime = item.get("mime_type") or {"image": "image/png", "pdf": "application/pdf", "audio": "audio/wav", "video": "video/mp4"}[item["kind"]]
        if item.get("path"):
            resource_id = await media_ingestion.ingest_local(path=item["path"], mime_type=mime)
        elif item.get("url"):
            resource_id = await media_ingestion.ingest(content=item["url"], mime_type=mime, is_url=True, key="tool-output")
        else:
            raise ValueError("Media output has no resource ID, URL or path")
        parts.append(_MEDIA[item["kind"]](resource_id))
    return tuple(parts)


def is_tool_result_output(value) -> bool:
    return isinstance(value, (list, tuple)) and all(type(p) in MEDIA_TYPES for p in value)


async def tool_result_output_to_text(value, resolver) -> str:
    return "\n".join([p.text if isinstance(p, TextPart) else await media_reference(p, resolver)
                      for p in normalize_tool_result_output(value)])


async def tool_result_output_to_openai_responses_output(value, resolver):
    return await render_media(normalize_tool_result_output(value), "openai_responses", resolver, {})


async def tool_result_output_to_claude_content(value, resolver):
    return await render_media(normalize_tool_result_output(value), "anthropic_messages", resolver, {})


async def tool_result_output_to_gemini_response_parts(value, resolver):
    blocks = await render_media(normalize_tool_result_output(value), "gemini_generate_content", resolver, {})
    return "\n".join(p["text"] for p in blocks if "text" in p), [p for p in blocks if "text" not in p]


def prefix_tool_result_error_output(value):
    return (TextPart("[ERROR]"), *normalize_tool_result_output(value))
