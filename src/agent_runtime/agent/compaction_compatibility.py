"""Replay checks shared by live policy switches and local child creation."""
from __future__ import annotations

from collections.abc import Iterable
from typing import TYPE_CHECKING

from agent_runtime.conversation_message.message.models import (
    PROVIDER_OPENAI_RESPONSES,
    CompactionMessage,
    Message,
)

if TYPE_CHECKING:
    from agent_runtime.llm_model_registry.llm_model_registry_service import (
        ResolvedLlmExecutionPolicy,
        ResolvedLlmProviderModel,
    )


def has_openai_compaction(messages: Iterable[Message]) -> bool:
    # CompactionMessage validates the native item and its ciphertext at construction.
    # A plaintext fallback does not remove the native item from Responses replay.
    return any(
        isinstance(message, CompactionMessage) and message.source_provider == PROVIDER_OPENAI_RESPONSES
        for message in messages
    )


def model_supports_openai_compaction(model: ResolvedLlmProviderModel) -> bool:
    return model.api_format == PROVIDER_OPENAI_RESPONSES and model.support_openai_responses_compact


def policy_supports_openai_compaction(policy: ResolvedLlmExecutionPolicy) -> bool:
    # The execution loop can fail over to any enabled candidate.
    return bool(
        policy.enable_openai_responses_compact
        and policy.candidates
        and all(model_supports_openai_compaction(c.resolved_model) for c in policy.candidates)
    )
