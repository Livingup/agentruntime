from __future__ import annotations
from dataclasses import dataclass
from typing import Any
from .openai_protocol import OpenAIAdapter
from .projection import project_messages

@dataclass(frozen=True, slots=True)
class OpenAIChatRenderResult:
    messages: list[dict[str, Any]]
class OpenAIChatAdapter(OpenAIAdapter):
    provider = "openai_chat_completions"
    async def render(self, conv, resolver, options=None):
        return OpenAIChatRenderResult(await project_messages(conv, self.provider, resolver, options))
    def update_state(self, conv, raw_response, options=None):
        pass
