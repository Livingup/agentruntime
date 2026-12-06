"""Async provider normalization; no conversation mutation or tool execution."""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Protocol
from uuid import uuid4

from agent_runtime.infrastructure.json_validation import (
    validate_json_object,
    validate_json_text,
)
from .json_value import FrozenJsonObject, freeze_json


class ResponseNormalizationError(ValueError):
    """The response exists; retry normalization, never regenerate automatically."""

    def __init__(self, provider: str, raw_response: Any, cause: Exception):
        super().__init__(f"Response normalization failed for {provider}: {cause}")
        self.provider = provider
        try:
            self.raw_response = freeze_json(raw_response)
        except (TypeError, ValueError):
            from copy import deepcopy
            self.raw_response = deepcopy(raw_response)
        self.cause = cause


class UnsupportedSemanticBlock(ValueError):
    """A meaningful provider block has no implemented public projection."""


def _reject_nonfinite(value):
    raise ValueError(f"Nonfinite JSON number: {value}")
from .models import (AssistantMessage, AudioPart, HostedToolPart, ImagePart, PdfPart,
                     TextPart, ThinkingPart, ToolUsePart, VideoPart)


class MediaIngestionGateway(Protocol):
    async def ingest(self, *, content: str, mime_type: str, is_url: bool, key: str) -> str: ...


@dataclass(frozen=True, slots=True)
class NormalizeContext:
    vendor: str | None = None
    request_id: str = ""
    media_ingestion: MediaIngestionGateway | None = None


@dataclass(frozen=True, slots=True)
class NormalizationResult:
    message: AssistantMessage
    invalid_tool_calls: FrozenJsonObject = field(default_factory=lambda: FrozenJsonObject({}))


async def normalize_provider_response(provider: str, response: dict, context: NormalizeContext) -> NormalizationResult:
    content = []
    invalid = {}
    request_id = context.request_id or str(response.get("id") or uuid4().hex)

    def tool(name, args, call_id, *, parse=False):
        ref = call_id or f"call_{uuid4().hex}"
        original = args
        try:
            if parse:
                checked = validate_json_text(
                    args,
                    subject=f"工具 {name} 的参数",
                    require_object=True,
                    reject_nonfinite=True,
                )
            else:
                checked = validate_json_object(
                    args,
                    subject=f"工具 {name} 的参数",
                    require_object=True,
                )
            if not checked.ok:
                invalid[ref] = checked.message
                args = {"_raw_arguments": original}
            else:
                args = checked.value
                freeze_json(args)
        except (ValueError, TypeError) as exc:
            invalid[ref] = str(exc)
            args = {"_raw_arguments": original}
        return ToolUsePart(tool_use_id=ref, name=name, input=args)

    async def media(data, mime, index, *, url=False):
        if context.media_ingestion is None:
            raise ValueError("Generated media requires a MediaIngestionGateway")
        resource_id = await context.media_ingestion.ingest(
            content=data, mime_type=mime, is_url=url, key=f"{provider}:{request_id}:{index}",
        )
        cls = (PdfPart if mime == "application/pdf" else ImagePart if mime.startswith("image/")
               else AudioPart if mime.startswith("audio/") else VideoPart if mime.startswith("video/") else None)
        if cls is None:
            raise ValueError(f"Unsupported generated media MIME type: {mime}")
        return cls(resource_id=resource_id)

    def hosted(name, item):
        return HostedToolPart(name=name, input=item.get("input") or item.get("action") or {},
                              output=(TextPart(json.dumps(item, ensure_ascii=False)),),
                              call_id=str(item.get("call_id") or item.get("id") or "").strip() or f"hosted_{uuid4().hex[:12]}")

    if provider in {"openai_responses", "codex_responses"}:
        raw = response.get("output") or []
        for index, item in enumerate(raw):
            kind = item.get("type")
            if kind == "message":
                for block in item.get("content") or []:
                    if block.get("type") == "output_text":
                        content.append(TextPart(block["text"]))
                        if block.get("annotations"):
                            content.append(TextPart(json.dumps(block["annotations"], ensure_ascii=False)))
                    elif block.get("type") == "refusal":
                        content.append(TextPart(block["refusal"]))
                    else:
                        raise UnsupportedSemanticBlock(f"UnsupportedSemanticBlock: {block.get('type')}")
            elif kind == "reasoning":
                content.append(ThinkingPart("\n".join(p.get("text", "") for p in item.get("summary") or []) or None))
            elif kind == "function_call":
                content.append(tool(item["name"], item.get("arguments", "{}"), item.get("call_id") or item.get("id"), parse=True))
            elif kind == "image_generation_call":
                content.append(await media(item["result"], "image/" + item.get("output_format", "png"), index))
            elif kind in {"audio", "output_audio"}:
                content.append(await media(item["data"], "audio/" + item.get("format", "wav"), index))
                if item.get("transcript"):
                    content.append(TextPart(item["transcript"]))
            elif kind in {"web_search_call", "file_search_call", "computer_call", "code_interpreter_call",
                          "mcp_call", "mcp_list_tools", "mcp_approval_request", "local_shell_call", "shell_call"}:
                content.append(hosted(str(kind), item))
            else:
                raise UnsupportedSemanticBlock(f"UnsupportedSemanticBlock: {kind}")
    elif provider == "anthropic_messages":
        raw = response.get("content") or []
        server_results = {item.get("tool_use_id"): item for item in raw if item.get("tool_use_id") and item.get("type", "").endswith("tool_result")}
        for index, item in enumerate(raw):
            kind = item.get("type")
            if kind == "text":
                content.append(TextPart(item["text"]))
                if item.get("citations"):
                    content.append(TextPart(json.dumps(item["citations"], ensure_ascii=False)))
            elif kind in {"thinking", "redacted_thinking"}:
                content.append(ThinkingPart(item.get("thinking")))
            elif kind == "tool_use":
                content.append(tool(item["name"], item.get("input", {}), item.get("id")))
            elif kind == "server_tool_use":
                result = server_results.get(item.get("id"), {})
                content.append(HostedToolPart(name=item["name"], input=item.get("input", {}),
                                              output=(TextPart(json.dumps(result, ensure_ascii=False)),),
                                              call_id=str(item.get("id") or "").strip() or f"hosted_{uuid4().hex[:12]}"))
            elif kind and kind.endswith("tool_result"):
                if not any(p.get("type") == "server_tool_use" and p.get("id") == item.get("tool_use_id") for p in raw):
                    raise ValueError("Unpaired hosted tool result")
            else:
                raise UnsupportedSemanticBlock(f"UnsupportedSemanticBlock: {kind}")
    elif provider == "gemini_generate_content":
        candidates = response.get("candidates") or []
        candidate = candidates[0] if candidates else {}
        raw = (candidate.get("content") or {}).get("parts") or []
        for index, item in enumerate(raw):
            if item.get("thought") is True:
                content.append(ThinkingPart(item.get("text")))
            elif "text" in item:
                content.append(TextPart(item["text"]))
            elif "functionCall" in item:
                call = item["functionCall"]
                content.append(tool(call["name"], call.get("args", {}), call.get("id")))
            elif "inlineData" in item:
                data = item["inlineData"]
                content.append(await media(data["data"], data["mimeType"], index))
            elif "fileData" in item:
                data = item["fileData"]
                content.append(await media(data["fileUri"], data["mimeType"], index, url=True))
            elif "executableCode" in item or "codeExecutionResult" in item:
                content.append(hosted("code_execution", item))
            else:
                raise UnsupportedSemanticBlock(f"UnsupportedSemanticBlock: {tuple(item)}")
        if candidate.get("groundingMetadata"):
            content.append(hosted("grounding", candidate["groundingMetadata"]))
    elif provider in {"openai_chat_completions", "zhipu_chat_completions"}:
        choices = response.get("choices") or []
        raw = (choices[0] if choices else {}).get("message") or {}
        if raw.get("reasoning_content"):
            content.append(ThinkingPart(raw["reasoning_content"]))
        blocks = raw.get("content")
        if isinstance(blocks, str):
            content.append(TextPart(blocks))
        elif blocks:
            for block in blocks:
                if block.get("type") in {"text", "refusal"}:
                    content.append(TextPart(block.get("text") or block.get("refusal", "")))
                else:
                    raise UnsupportedSemanticBlock(f"UnsupportedSemanticBlock: {block.get('type')}")
        if raw.get("refusal"):
            content.append(TextPart(raw["refusal"]))
        for call in raw.get("tool_calls") or []:
            function = call["function"]
            content.append(tool(function["name"], function.get("arguments", "{}"), call.get("id"), parse=True))
        if raw.get("audio"):
            audio = raw["audio"]
            content.append(await media(audio["data"], "audio/" + audio.get("format", "wav"), "audio"))
            if audio.get("transcript"):
                content.append(TextPart(audio["transcript"]))
    else:
        raise ValueError(f"Unsupported provider: {provider}")
    return NormalizationResult(
        message=AssistantMessage(content=tuple(content), source_provider=provider, source_vendor=context.vendor, raw=raw),
        invalid_tool_calls=FrozenJsonObject(invalid),
    )
