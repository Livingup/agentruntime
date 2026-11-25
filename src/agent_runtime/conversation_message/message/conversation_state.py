"""Rebuild media statistics from immutable message facts after edits or ingestion."""
from __future__ import annotations

from copy import deepcopy
from .models import ConversationState, Message, MessageHistory, media_parts


def _copy_counts(state):
    return ConversationState(providers=list(state.providers), vendors=list(state.vendors),
                             modalities=list(state.modalities), image_count=state.image_count,
                             pdf_page_count=state.pdf_page_count, audio_duration_seconds=state.audio_duration_seconds,
                             video_duration_seconds=state.video_duration_seconds)


async def recompute_state(msgs: list[Message], resolver, previous: ConversationState | None = None) -> ConversationState:
    history = msgs if isinstance(msgs, MessageHistory) else None
    token = history.prefix_token if history is not None else None
    checkpoint = history.media_checkpoint if history is not None else None
    if checkpoint is not None and checkpoint[0] is resolver:
        _, start, counts = checkpoint
        state = _copy_counts(counts)
    else:
        start, state = 0, ConversationState()
    stop = len(msgs)
    metadata = {}
    for message in msgs[start:stop]:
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
    if history is not None and history.prefix_token is token:
        history.media_checkpoint = resolver, stop, _copy_counts(state)
    state.last_context_usage = deepcopy(previous.last_context_usage) if previous else None
    state.focus_state = deepcopy(previous.focus_state) if previous else None
    return state
