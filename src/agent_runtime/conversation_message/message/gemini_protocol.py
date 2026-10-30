from __future__ import annotations
from dataclasses import dataclass
from typing import Any
from .openai_protocol import OpenAIAdapter
from .projection import project_messages

@dataclass(frozen=True, slots=True)
class GeminiRenderResult:
    contents: list[dict[str, Any]]
    cached_content: str | None = None
class GeminiAdapter(OpenAIAdapter):
    provider = "gemini_generate_content"
    async def render(self, conv, resolver, options=None):
        options = options or {}
        cache = options.get("cached_content")
        if cache and (not options.get("definition_fingerprint")
                      or options.get("cached_content_definition_fingerprint") != options["definition_fingerprint"]):
            cache = None
        return GeminiRenderResult(await project_messages(conv, self.provider, resolver, options), cache)
    def update_state(self, conv, raw_response, options=None):
        pass
