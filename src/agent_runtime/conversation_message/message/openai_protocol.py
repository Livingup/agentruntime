"""OpenAI Responses adapter: messages only, no configuration timeline."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any
from .normalization import NormalizeContext, normalize_provider_response
from .projection import project_messages

OPENAI_HOSTED_TOOL_TYPES = frozenset({"web_search", "web_search_preview", "file_search", "computer",
    "computer_use_preview", "code_interpreter", "image_generation", "mcp", "shell", "local_shell"})


def is_openai_hosted_tool(tool: Any) -> bool:
    return isinstance(tool, dict) and tool.get("type") not in {None, "function"} and "function" not in tool


@dataclass(frozen=True, slots=True)
class OpenAIRenderResult:
    input: list[Any]
    previous_response_id: str | None = None
    prompt_cache_key: str | None = None
    include: list[str] = field(default_factory=lambda: ["reasoning.encrypted_content"])
    prompt_cache_options: dict[str, Any] | None = None


def _prompt_cache_key(conv, options=None) -> str:
    return (options or {}).get("prompt_cache_key") or conv.provider_state.get("openai_responses", {}).get("prompt_cache_key") or conv.id


class OpenAIAdapter:
    provider = "openai_responses"

    async def normalize_response(self, raw_response, context: NormalizeContext | None = None):
        return await normalize_provider_response(self.provider, raw_response, context or NormalizeContext())

    async def render(self, conv, resolver, options=None) -> OpenAIRenderResult:
        import copy
        opts = options or {}
        items = await project_messages(conv, self.provider, resolver, opts)
        marker = opts.get("prompt_cache_breakpoint")
        if marker is not None:
            if not isinstance(marker, dict):
                raise TypeError("prompt_cache_breakpoint must be an object")
            for item in reversed(items):
                blocks = item.get("content")
                if isinstance(blocks, list) and blocks and blocks[-1].get("type") == "input_text":
                    blocks[-1]["prompt_cache_breakpoint"] = copy.deepcopy(marker)
                    break
        return OpenAIRenderResult(input=items, prompt_cache_key=_prompt_cache_key(conv, opts),
                                  prompt_cache_options=copy.deepcopy(opts.get("prompt_cache_options")))

    def preflight(self, conv) -> None:
        bound = conv.get_bound_provider()
        if bound and bound != self.provider:
            raise ValueError(f"Conversation is bound to {bound}")

    def update_state(self, conv, raw_response, options=None) -> None:
        conv.provider_state[self.provider] = {"prompt_cache_key": _prompt_cache_key(conv, options), "stateless": True}
