"""Rebuild media statistics from immutable message facts after edits or ingestion."""
from __future__ import annotations

from copy import deepcopy
from .models import ConversationState, Message, media_parts


async def recompute_state(msgs: list[Message], resolver, previous: ConversationState | None = None) -> ConversationState:
    state = ConversationState(
        last_context_usage=deepcopy(previous.last_context_usage) if previous else None,
        focus_state=deepcopy(previous.focus_state) if previous else None,
    )
    metadata = {}
    for message in msgs:
        for field, value in (("providers", getattr(message, "source_provider", None)),
                             ("vendors", getattr(message, "source_vendor", None))):
            values = getattr(state, field)
            if value and value not in values:
                values.append(value)
        for part in media_parts(message):
            if part.kind not in state.modalities:
                state.modalities.append(part.kind)
            if part.kind == "image":
                state.image_count += 1
            elif part.kind in {"pdf", "audio", "video"}:
                if part.resource_id not in metadata:
                    metadata[part.resource_id] = await resolver.get_resource_meta(part.resource_id)
                meta = metadata[part.resource_id]
                if part.kind == "pdf":
                    if meta.pdf_page_count is None:
                        raise ValueError(f"Missing PDF page count: {part.resource_id}")
                    state.pdf_page_count += meta.pdf_page_count
                else:
                    if meta.duration_seconds is None:
                        raise ValueError(f"Missing media duration: {part.resource_id}")
                    if part.kind == "audio":
                        state.audio_duration_seconds += meta.duration_seconds
                    else:
                        state.video_duration_seconds += meta.duration_seconds
    return state
