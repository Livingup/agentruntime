from __future__ import annotations
from dataclasses import dataclass
from typing import Any
from .openai_protocol import OpenAIAdapter
from .projection import project_messages

from .models import AssistantMessage, media_parts
@dataclass(frozen=True, slots=True)
class ClaudeRenderResult:
    messages: list[dict[str, Any]]
    applied_cache_breakpoint_indexes: list[int]
    last_claude_assistant_message_index: int | None = None
class ClaudeAdapter(OpenAIAdapter):
    provider = "anthropic_messages"
    async def render(self, conv, resolver, options=None):
        messages = await project_messages(conv, self.provider, resolver, options)
        modalities = set((options or {}).get("supported_input_modalities", ("text", "image", "pdf")))
        images, pages = 0, 0
        for message in conv.messages:
            if isinstance(message, AssistantMessage):
                continue
            for part in media_parts(message):
                if part.kind == "image" and "image" in modalities:
                    images += 1
                elif part.kind == "pdf" and "pdf" in modalities:
                    meta = await resolver.get_resource_meta(part.resource_id)
                    if meta.pdf_page_count is None:
                        raise ValueError("PDF page count is required for Anthropic quota validation")
                    pages += meta.pdf_page_count
        if images > 100 or pages > 100:
            raise ValueError(f"Anthropic native media quota exceeded: {images} images, {pages} PDF pages")
        applied = _attach_cache_breakpoints(messages)
        last = next((i for i in range(len(conv.messages)-1, -1, -1)
                     if isinstance(conv.messages[i], AssistantMessage) and conv.messages[i].source_provider == self.provider), None)
        return ClaudeRenderResult(messages, applied, last)
    def update_state(self, conv, raw_response, options=None):
        conv.provider_state[self.provider] = {
            **conv.provider_state.get(self.provider, {}),
            "last_claude_assistant_message_index": len(conv.messages)-1,
        }
def _attach_cache_breakpoints(messages):
    if messages and messages[-1].get("content"):
        last = messages[-1]["content"][-1]
        if last.get("type") not in {"thinking", "redacted_thinking"}:
            last["cache_control"] = {"type": "ephemeral"}
            return [len(messages)-1]
    return []
