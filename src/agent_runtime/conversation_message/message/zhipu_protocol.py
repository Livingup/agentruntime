from __future__ import annotations
from dataclasses import dataclass
from typing import Any
from .openai_protocol import OpenAIAdapter
from .projection import project_messages

@dataclass(frozen=True, slots=True)
class ZhipuChatRenderResult:
    messages: list[dict[str, Any]]
class ZhipuChatAdapter(OpenAIAdapter):
    provider = "zhipu_chat_completions"
    async def render(self, conv, resolver, options=None):
        options = {"supported_input_modalities": ("text",), **(options or {})}
        return ZhipuChatRenderResult(await project_messages(conv, self.provider, resolver, options))
    def update_state(self, conv, raw_response, options=None):
        preserve = _should_preserve_reasoning_content(options)
        conv.provider_state[self.provider] = {
            "preserved_thinking": preserve, "clear_thinking": not preserve,
            "cached_tokens": ((raw_response.get("usage") or {}).get("prompt_tokens_details") or {}).get("cached_tokens"),
        }
def _should_preserve_reasoning_content(options):
    thinking = ((options or {}).get("request_params") or {}).get("thinking") or {}
    return thinking.get("type") != "disabled" and thinking.get("clear_thinking") is not True
