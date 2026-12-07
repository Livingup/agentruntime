"""Deterministic message projection shared by the six protocol adapters."""
from __future__ import annotations

import json
from typing import Any
from urllib.parse import urlparse

from .json_value import thaw_json
from .models import (
    AgentDefinitionMessage, AssistantMessage, CompactionMessage, HostedToolPart,
    LocalAgentMessage, RemoteAgentMessage, SystemMessage, TextPart, ThinkingPart,
    ToolMessage, ToolUsePart, UserMessage,
 )
from .multimodal_url_markers import multimodal_file_close_marker, multimodal_file_open_marker
from .tool_pairing import ToolIdMapper, ToolPairIndex
from ..south_gateway.resource_resolver.contracts import resolve_resource_access

RESPONSES = {"openai_responses", "codex_responses"}
CHAT = {"openai_chat_completions", "zhipu_chat_completions"}


def supports_developer(target: str, options: dict) -> bool:
    return bool(options.get("supports_developer", target in RESPONSES or target == "openai_chat_completions"))


def _label(text: str) -> str:
    return str(text).replace("\n", " ").replace("\r", " ").replace("【", "[").replace("】", "]")


def message_header(message) -> str:
    if isinstance(message, RemoteAgentMessage):
        return f"【@{_label(message.sender_name)} {_label(message.sender_instance_id)} 发送给 目标{_label(message.target_instance_id)} message_id={_label(message.message_id)}】"
    if isinstance(message, LocalAgentMessage):
        return f"【@本地Agent {_label(message.sender_name)} {_label(message.sender_instance_id)} 发送给 目标{_label(message.target_instance_id)} message_id={_label(message.message_id)}】"
    if isinstance(message, SystemMessage):
        return f"【@系统 message_id={_label(message.message_id)}】"
    if type(message) is UserMessage:
        return f"【@用户 message_id={_label(message.message_id)}】"
    if isinstance(message, CompactionMessage):
        return f"【@上下文压缩 message_id={_label(message.message_id)}】"
    raise TypeError(type(message))


def _text(target: str, text: str, *, assistant=False) -> dict:
    if target in RESPONSES:
        return {"type": "output_text" if assistant else "input_text", "text": text}
    if target == "gemini_generate_content":
        return {"text": text}
    return {"type": "text", "text": text}


async def media_reference(part, resolver) -> str:
    resource = await resolve_resource_access(resolver, part.resource_id)
    label = {"image": "图片", "pdf": "PDF", "audio": "音频", "video": "视频"}[part.kind]
    location = f" url={resource.object_storage_url}" if resource.object_storage_url else " 无可直接访问URL"
    return f"[{label} resource_id={part.resource_id}{location}]"


def native_input_modalities(conversation, target: str) -> set[str]:
    """Media that can be sent natively, not all media mentioned in history."""
    required = set()
    for message in conversation.messages:
        if isinstance(message, AssistantMessage) and target != "gemini_generate_content":
            continue
        if isinstance(message, CompactionMessage) and message.raw is not None and message.source_provider == target:
            continue
        if isinstance(message, ToolMessage):
            if target in CHAT:
                continue
            parts = (part for result in message.results for part in result.output)
        else:
            parts = message.content
        for part in parts:
            if part.kind == "text":
                required.add("text")
            elif part.kind in {"image", "pdf"} or (
                part.kind in {"audio", "video"} and (target == "gemini_generate_content"
                or target == "openai_chat_completions" and part.kind == "audio")
            ):
                required.add(part.kind)
    return required


def _is_gemini_native_file_uri(url: str | None) -> bool:
    """Return True only for URIs natively accepted by Gemini generateContent fileData."""
    if not isinstance(url, str):
        return False
    raw = url.strip()
    if not raw:
        return False
    parsed = urlparse(raw)
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    if scheme == "gs" and bool(parsed.netloc):
        return True
    if scheme == "https" and host == "generativelanguage.googleapis.com" and "/files/" in parsed.path:
        return True
    if scheme in {"http", "https"} and host in {"youtu.be", "youtube.com", "www.youtube.com", "m.youtube.com"} and bool(parsed.path.strip("/")):
        return True
    return False


async def _native_media_block(part, resource, target: str, resolver) -> dict | None:
    """Build the provider-native payload block for a media part, or None when text fallback is needed."""
    url, data, mime = resource.object_storage_url, resource.base64_content, resource.mime_type
    if not url and not data:
        raise ValueError(f"Resource has neither URL nor content: {part.resource_id}")
    if target in RESPONSES:
        if part.kind == "image":
            return {"type": "input_image", "image_url": url or f"data:{mime};base64,{data}"}
        return {"type": "input_file", **({"file_url": url} if url else {"file_data": f"data:{mime};base64,{data}"})}
    if target == "anthropic_messages":
        source = {"type": "url", "url": url} if url else {"type": "base64", "media_type": mime, "data": data}
        return {"type": "image" if part.kind == "image" else "document", "source": source}
    if target == "gemini_generate_content":
        if _is_gemini_native_file_uri(url):
            return {"fileData": {"mimeType": mime, "fileUri": url.strip()}}
        inline_data = data
        if not inline_data:
            get_base64 = getattr(resolver, "get_base64", None)
            if get_base64 is not None:
                inline_data = await get_base64(part.resource_id)
        if not inline_data:
            raise ValueError(f"Resource has no inline base64 content for Gemini: {part.resource_id}")
        return {"inlineData": {"mimeType": mime, "data": inline_data}}
    if part.kind == "image":
        return {"type": "image_url", "image_url": {"url": url or f"data:{mime};base64,{data}"}}
    if part.kind == "pdf":
        if target == "zhipu_chat_completions":
            return {"type": "file_url", "file_url": {"url": url or f"data:{mime};base64,{data}"}}
        file_ref = (
            {"file_id": url}
            if url and url.startswith("file-")
            else {"file_data": f"data:{mime};base64,{data or await resolver.get_base64(part.resource_id)}"}
        )
        return {"type": "file", "file": file_ref}
    if part.kind == "audio":
        data = data or await resolver.get_base64(part.resource_id)
        fmt = "mp3" if mime in {"audio/mpeg", "audio/mp3"} else "wav" if mime in {"audio/wav", "audio/x-wav"} else None
        if fmt is None:
            return None
        return {"type": "input_audio", "input_audio": {"data": data, "format": fmt}}
    return None


async def render_media(parts, target: str, resolver, options: dict, *, assistant=False) -> list[dict]:
    blocks = []
    modalities = set(options.get("supported_input_modalities", ("text", "image", "pdf")))
    for part in parts:
        if isinstance(part, TextPart):
            if assistant and target in RESPONSES and not (part.text and part.text.strip()):
                continue
            blocks.append(_text(target, part.text, assistant=assistant))
            continue
        if part.kind not in modalities or (assistant and target != "gemini_generate_content"):
            blocks.append(_text(target, await media_reference(part, resolver), assistant=assistant))
            continue
        native = (part.kind in {"image", "pdf"} or target == "gemini_generate_content"
                  or (target == "openai_chat_completions" and part.kind == "audio"))
        if not native:
            blocks.append(_text(target, await media_reference(part, resolver), assistant=assistant))
            continue
        resource = await resolve_resource_access(resolver, part.resource_id)
        native_block = await _native_media_block(part, resource, target, resolver)
        if native_block is None:
            blocks.append(_text(target, await media_reference(part, resolver), assistant=assistant))
            continue
        raw_url = resource.object_storage_url.strip() if isinstance(resource.object_storage_url, str) else ""
        raw_path = resource.local_storage_path.strip() if isinstance(resource.local_storage_path, str) else ""
        marker = multimodal_file_open_marker(part.kind, raw_url or None, path=raw_path or None)
        if marker is not None:
            blocks.append(_text(target, marker, assistant=assistant))
        blocks.append(native_block)
        if marker is not None:
            blocks.append(_text(target, multimodal_file_close_marker(), assistant=assistant))
    return blocks


def _message(target: str, role: str, blocks: list[dict]) -> dict:
    if target in RESPONSES:
        return {"type": "message", "role": role, "content": blocks}
    if target == "gemini_generate_content":
        return {"role": "model" if role == "assistant" else role, "parts": blocks}
    if target in CHAT and all(block.get("type") == "text" for block in blocks):
        return {"role": role, "content": "\n".join(block["text"] for block in blocks)}
    return {"role": role, "content": blocks}


async def _assistant(message: AssistantMessage, target: str, resolver, options: dict, mapper: ToolIdMapper) -> list[dict]:
    if message.source_provider == target and message.raw is not None:
        raw = thaw_json(message.raw)
        if target in RESPONSES:
            if not isinstance(raw, list):
                raise TypeError("Responses raw must be an output array")
            filtered_raw = []
            for item in raw:
                if isinstance(item, dict) and item.get("type") == "message" and item.get("role") == "assistant":
                    content = item.get("content")
                    if isinstance(content, list):
                        valid_parts = [
                            c for c in content
                            if isinstance(c, dict) and not (c.get("type") == "output_text" and not bool(str(c.get("text", "")).strip()))
                        ]
                        if not valid_parts:
                            continue
                        item = dict(item)
                        item["content"] = valid_parts
                filtered_raw.append(item)
            return filtered_raw
        if target == "anthropic_messages":
            return [{"role": "assistant", "content": raw}] if raw else []
        if target == "gemini_generate_content":
            return [{"role": "model", "parts": raw}] if raw else []
        if target == "zhipu_chat_completions":
            thinking = options.get("request_params", {}).get("thinking") or {}
            if thinking.get("type") == "disabled" or thinking.get("clear_thinking") is True:
                raw.pop("reasoning_content", None)
        return [raw] if raw else []
    blocks, items, calls = [], [], []
    for part in message.content:
        if isinstance(part, ThinkingPart):
            if options.get("include_cross_protocol_thinking_text") and part.text:
                blocks.append(_text(target, part.text, assistant=True))
            else:
                continue
        elif isinstance(part, ToolUsePart):
            call_id = mapper.get(message, part)
            arguments = thaw_json(part.input)
            if target in RESPONSES:
                if blocks:
                    items.append(_message(target, "assistant", blocks))
                    blocks = []
                items.append({"type": "function_call", "call_id": call_id, "name": part.name,
                              "arguments": json.dumps(arguments, ensure_ascii=False, separators=(",", ":"))})
            elif target == "anthropic_messages":
                blocks.append({"type": "tool_use", "id": call_id, "name": part.name, "input": arguments})
            elif target == "gemini_generate_content":
                blocks.append({"functionCall": {"id": call_id, "name": part.name, "args": arguments}})
            else:
                calls.append({"id": call_id, "type": "function", "function": {"name": part.name,
                              "arguments": json.dumps(arguments, ensure_ascii=False, separators=(",", ":"))}})
        elif isinstance(part, HostedToolPart):
            result = []
            for value in part.output:
                result.append(value.text if isinstance(value, TextPart) else await media_reference(value, resolver))
            text = f"【平台工具 call_id={_label(part.call_id)} name={_label(part.name)}】输入：{json.dumps(thaw_json(part.input), ensure_ascii=False)} 结果：{' '.join(result)}"
            blocks.append(_text(target, text, assistant=True))
        else:
            blocks.extend(await render_media((part,), target, resolver, options, assistant=True))
        if target in RESPONSES and blocks:
            items.extend(_message(target, "assistant", [block]) for block in blocks)
            blocks = []
    if blocks or calls:
        result = _message(target, "assistant", blocks)
        if calls:
            result["tool_calls"] = calls
        items.append(result)
    return items


def _gemini_native_call_id(binding) -> str | None:
    calls = [p for p in binding.owner.content if isinstance(p, ToolUsePart)]
    position = calls.index(binding.call)
    native = [p["functionCall"] for p in thaw_json(binding.owner.raw) if "functionCall" in p]
    return native[position].get("id")


async def _tool(message: ToolMessage, target: str, resolver, options: dict, index: ToolPairIndex, mapper: ToolIdMapper) -> list[dict]:
    blocks, items = [], []
    for result in message.results:
        binding = index.results[(message.message_id, result.tool_use_id)]
        call_id = mapper.get(binding.owner, binding.call)
        call_input = thaw_json(binding.call.input)
        visible_call_id = (
            str(call_input.get("call_id")).strip()
            if isinstance(call_input, dict) and str(call_input.get("call_id") or "").strip()
            else binding.call.tool_use_id
        )
        result_header = f"【工具结果 message_id={_label(message.message_id)} call_id={_label(visible_call_id)}】"
        output = list(result.output)
        if output and isinstance(output[0], TextPart):
            output[0] = TextPart(result_header + "\n" + output[0].text)
        else:
            output.insert(0, TextPart(result_header))
        if target in CHAT:
            pieces = [p.text if isinstance(p, TextPart) else await media_reference(p, resolver) for p in output]
            text = ("[ERROR] " if result.is_error else "") + "\n".join(pieces)
            items.append({"role": "tool", "tool_call_id": call_id, "content": text})
        elif target == "anthropic_messages":
            rendered = await render_media(output, target, resolver, options)
            blocks.append({"type": "tool_result", "tool_use_id": call_id, "is_error": result.is_error, "content": rendered})
        elif target in RESPONSES:
            rendered = await render_media(output, target, resolver, options)
            if result.is_error:
                rendered.insert(0, _text(target, "[ERROR]"))
            text_only = all(p.get("type") == "input_text" for p in rendered)
            items.append({"type": "function_call_output", "call_id": call_id,
                          "output": "\n".join(p["text"] for p in rendered) if text_only else rendered})
        else:
            rendered = await render_media(output, target, resolver, options)
            text = "\n".join(p["text"] for p in rendered if "text" in p)
            response = {"name": binding.call.name, "response": {"error" if result.is_error else "output": text}}
            if binding.owner.source_provider == target and binding.owner.raw is not None:
                call_id = _gemini_native_call_id(binding)
            if call_id:
                response["id"] = call_id
            media = [p for p in rendered if "text" not in p]
            if media:
                response["parts"] = media
            blocks.append({"functionResponse": response})
    if blocks:
        items.append(_message(target, "user", blocks))
    return items


def _wrap_developer_tag_parts(parts: list[Any]) -> list[Any]:
    wrapped = list(parts)
    if wrapped and isinstance(wrapped[0], TextPart):
        wrapped[0] = TextPart(f"<developer>\n{wrapped[0].text}")
    else:
        wrapped.insert(0, TextPart("<developer>"))
    if wrapped and isinstance(wrapped[-1], TextPart):
        wrapped[-1] = TextPart(f"{wrapped[-1].text}\n</developer>")
    else:
        wrapped.append(TextPart("</developer>"))
    return wrapped


async def project_messages(conversation, target: str, resolver, options: dict | None = None) -> list[dict]:
    options = options or {}
    bound = conversation.get_bound_provider()
    if bound and bound != target:
        raise ValueError(f"Conversation bound to native compaction protocol: {bound}")
    index = ToolPairIndex(conversation.messages)
    mapper = ToolIdMapper(target)
    for message in conversation.messages:
        if isinstance(message, AssistantMessage) and message.source_provider == target and message.raw is not None:
            for part in message.content:
                if isinstance(part, ToolUsePart):
                    mapper.get(message, part)
    developer_system_ids = set(options.get("developer_system_message_ids") or ())
    system_as_developer = bool(options.get("system_messages_as_developer"))
    items = []
    for message in conversation.messages:
        if isinstance(message, AssistantMessage):
            items.extend(await _assistant(message, target, resolver, options, mapper))
        elif isinstance(message, ToolMessage):
            items.extend(await _tool(message, target, resolver, options, index, mapper))
        elif isinstance(message, AgentDefinitionMessage):
            text = options["agent_definitions"][message.agent_definition_id]
            role = "developer" if supports_developer(target, options) else "user"
            if role == "user":
                text = f"【@Agent定义 message_id={_label(message.message_id)}】\n" + text
            items.append(_message(target, role, [_text(target, text)]))
        elif isinstance(message, CompactionMessage) and message.raw is not None and message.source_provider == target:
            if target not in RESPONSES:
                raise ValueError(f"Native compaction projection unsupported for {target}")
            items.append(thaw_json(message.raw))
        elif isinstance(message, SystemMessage) and (
            system_as_developer or message.message_id in developer_system_ids
        ):
            parts = list(message.content)
            if supports_developer(target, options):
                blocks = await render_media(parts, target, resolver, options)
                items.append(_message(target, "developer", blocks))
            else:
                blocks = await render_media(_wrap_developer_tag_parts(parts), target, resolver, options)
                items.append(_message(target, "user", blocks))
        else:
            if isinstance(message, CompactionMessage) and not message.content:
                raise ValueError("Native-only compaction cannot be projected across protocols")
            parts = list(message.content)
            header = message_header(message)
            if parts and isinstance(parts[0], TextPart):
                parts[0] = TextPart(header + "\n" + parts[0].text)
            else:
                parts.insert(0, TextPart(header))
            blocks = await render_media(parts, target, resolver, options)
            items.append(_message(target, "user", blocks))
    if target in {"anthropic_messages", "gemini_generate_content"}:
        key = "parts" if target == "gemini_generate_content" else "content"
        merged = []
        for item in items:
            if merged and item["role"] == merged[-1]["role"]:
                merged[-1][key].extend(item[key])
            else:
                merged.append(item)
        items = merged
        if items and items[0]["role"] != "user":
            items.insert(0, _message(target, "user", [_text(target, "【@系统】历史上下文如下。")]))
        if target == "gemini_generate_content" and items and items[-1]["role"] == "model":
            items.append(_message(target, "user", [_text(target, "【@系统】请继续。")]))
    return items
