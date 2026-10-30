from __future__ import annotations
from dataclasses import replace
from typing import Any
from .openai_protocol import OpenAIAdapter
class CodexAdapter(OpenAIAdapter):
    provider = "codex_responses"
    async def render(self, conv, resolver, options=None):
        options = dict(options or {})
        options.pop("prompt_cache_breakpoint", None)
        options.pop("prompt_cache_options", None)
        rendered = await super().render(conv, resolver, options)
        return replace(rendered, input=_normalize_codex_input(rendered.input))
def _normalize_codex_input(input_items: list[Any]) -> list[Any]:
    """Normalize only Codex-bound message items to the public InputItem schema.

    Complete same-source Codex output items and all tool-loop items remain untouched.
    """
    return [_normalize_codex_input_item(item) for item in input_items]


def _normalize_codex_input_item(item: Any) -> Any:
    if not isinstance(item, dict) or item.get("type") != "message":
        return item
    role = item.get("role")
    content = item.get("content")
    if role == "user" and _is_synthetic_text_message(
        item,
        role="user",
        expected_type="input_text",
    ):
        return {"role": "user", "content": _join_text_content(content)}
    if (
        role == "assistant"
        and not _is_complete_output_message(item)
        and _is_synthetic_assistant_fallback(item)
    ):
        return {"role": "assistant", "content": _join_text_content(content)}
    return item


def _is_complete_output_message(item: dict[str, Any]) -> bool:
    return (
        isinstance(item.get("id"), str)
        and bool(item["id"])
        and item.get("type") == "message"
        and item.get("role") == "assistant"
        and item.get("status") in {"in_progress", "completed", "incomplete"}
        and isinstance(item.get("content"), list)
    )


def _is_synthetic_assistant_fallback(item: dict[str, Any]) -> bool:
    return _is_synthetic_text_message(
        item,
        role="assistant",
        expected_type="output_text",
    )


def _is_synthetic_text_message(
    item: dict[str, Any],
    *,
    role: str,
    expected_type: str,
) -> bool:
    content = item.get("content")
    return (
        set(item) == {"type", "role", "content"}
        and item.get("type") == "message"
        and item.get("role") == role
        and _is_text_content_list(content, expected_type)
        and all(set(part) == {"type", "text"} for part in content)
    )


def _is_text_content_list(value: Any, expected_type: str) -> bool:
    return (
        isinstance(value, list)
        and all(
            isinstance(part, dict)
            and part.get("type") == expected_type
            and isinstance(part.get("text"), str)
            for part in value
        )
    )


def _join_text_content(value: list[dict[str, Any]]) -> str:
    return "\n".join(str(part["text"]) for part in value)
