"""Conversation creation, pure rendering/normalization and explicit response adoption."""
from __future__ import annotations
import uuid
from .claude_protocol import ClaudeAdapter
from .codex_protocol import CodexAdapter
from .gemini_protocol import GeminiAdapter
from .openai_chat_protocol import OpenAIChatAdapter
from .openai_protocol import OpenAIAdapter
from .zhipu_protocol import ZhipuChatAdapter
from .models import Conversation
from .normalization import NormalizeContext, NormalizationResult, ResponseNormalizationError
from .json_value import thaw_json
_adapter_registry = {a.provider: a for a in (ClaudeAdapter(), GeminiAdapter(), OpenAIChatAdapter(),
                                            OpenAIAdapter(), CodexAdapter(), ZhipuChatAdapter())}
def get_supported_providers():
    return list(_adapter_registry)
def _get_adapter(provider):
    try:
        return _adapter_registry[provider]
    except KeyError as exc:
        raise ValueError(f"Unsupported provider: {provider}") from exc
def create_conversation(general_system_prompt_template_id: str, tool_ids=()) -> Conversation:
    return Conversation(id=str(uuid.uuid4()), general_system_prompt_template_id=general_system_prompt_template_id,
                        tool_ids=tuple(tool_ids))
def add_user_message(conv, parts, parts_meta):
    conv.add_user_message(parts, parts_meta)
async def render_messages(conv, target, resolver, options=None):
    adapter = _get_adapter(target)
    adapter.preflight(conv)
    return await adapter.render(conv, resolver, options)
async def normalize_response(provider, raw_response, context: NormalizeContext) -> NormalizationResult:
    try:
        return await _get_adapter(provider).normalize_response(raw_response, context)
    except Exception as exc:
        raise ResponseNormalizationError(provider, raw_response, exc) from exc
def adopt_response(conv, result: NormalizationResult, raw_response, options=None):
    conv.append_message(result.message)
    _get_adapter(result.message.source_provider).update_state(conv, raw_response, options)
    if result.invalid_tool_calls:
        conv.provider_state.setdefault("normalization_diagnostics", {})[result.message.message_id] = thaw_json(result.invalid_tool_calls)
