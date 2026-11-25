"""Protocol-neutral immutable messages and a conversation of definition references."""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Any, ClassVar, Protocol, TypeAlias, runtime_checkable
from uuid import uuid4

from .json_value import FrozenJsonObject, freeze_json

Provider: TypeAlias = str
Vendor: TypeAlias = str
Modality: TypeAlias = str
PROVIDER_ANTHROPIC_MESSAGES = PROVIDER_CLAUDE = "anthropic_messages"
PROVIDER_GEMINI_GENERATE_CONTENT = PROVIDER_GEMINI = "gemini_generate_content"
PROVIDER_OPENAI_RESPONSES = PROVIDER_OPENAI = "openai_responses"
PROVIDER_OPENAI_CHAT_COMPLETIONS = "openai_chat_completions"
PROVIDER_ZHIPU_CHAT_COMPLETIONS = "zhipu_chat_completions"
ROLE_USER, ROLE_ASSISTANT, ROLE_TOOL = "user", "assistant", "tool"
MODALITY_TEXT, MODALITY_IMAGE, MODALITY_PDF = "text", "image", "pdf"
MODALITY_AUDIO, MODALITY_VIDEO = "audio", "video"


def require_text(value: str, name: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a nonempty string")


@dataclass(frozen=True, slots=True)
class TextPart:
    text: str
    kind: ClassVar[str] = "text"

    def __post_init__(self) -> None:
        if not isinstance(self.text, str):
            raise TypeError("text must be a string")


@dataclass(frozen=True, slots=True)
class ImagePart:
    resource_id: str
    kind: ClassVar[str] = "image"

    def __post_init__(self) -> None:
        require_text(self.resource_id, "resource_id")


@dataclass(frozen=True, slots=True)
class PdfPart(ImagePart):
    kind: ClassVar[str] = "pdf"


@dataclass(frozen=True, slots=True)
class AudioPart(ImagePart):
    kind: ClassVar[str] = "audio"


@dataclass(frozen=True, slots=True)
class VideoPart(ImagePart):
    kind: ClassVar[str] = "video"


MediaPart: TypeAlias = TextPart | ImagePart | PdfPart | AudioPart | VideoPart
MEDIA_TYPES = (TextPart, ImagePart, PdfPart, AudioPart, VideoPart)


def _parts(value: Sequence[Any], allowed: tuple[type, ...]) -> tuple:
    if not isinstance(value, (list, tuple)) or any(type(p) not in allowed for p in value):
        raise TypeError("Invalid message content parts")
    return tuple(value)


@dataclass(frozen=True, slots=True)
class ThinkingPart:
    text: str | None = None
    kind: ClassVar[str] = "thinking"

    def __post_init__(self) -> None:
        if self.text is not None and not isinstance(self.text, str):
            raise TypeError("thinking text must be a string or None")


@dataclass(frozen=True, slots=True)
class ToolUsePart:
    tool_use_id: str
    name: str
    input: Mapping[str, Any]
    kind: ClassVar[str] = "tool_use"

    def __post_init__(self) -> None:
        require_text(self.tool_use_id, "tool_use_id")
        require_text(self.name, "tool name")
        object.__setattr__(self, "input", FrozenJsonObject(self.input))


@dataclass(frozen=True, slots=True)
class HostedToolPart:
    name: str
    input: Mapping[str, Any]
    output: tuple[MediaPart, ...]
    call_id: str = field(default_factory=lambda: f"hosted_{uuid4().hex[:12]}")
    kind: ClassVar[str] = "hosted_tool"

    def __post_init__(self) -> None:
        require_text(self.name, "hosted tool name")
        call_id_val = str(self.call_id or "").strip() or f"hosted_{uuid4().hex[:12]}"
        object.__setattr__(self, "call_id", call_id_val)
        object.__setattr__(self, "input", FrozenJsonObject(self.input))
        object.__setattr__(self, "output", _parts(self.output, MEDIA_TYPES))


@dataclass(frozen=True, slots=True)
class ToolResultPart:
    tool_use_id: str
    is_error: bool
    output: tuple[MediaPart, ...]
    kind: ClassVar[str] = "tool_result"

    def __post_init__(self) -> None:
        require_text(self.tool_use_id, "tool_use_id")
        if not isinstance(self.is_error, bool):
            raise TypeError("is_error must be boolean")
        object.__setattr__(self, "output", _parts(self.output, MEDIA_TYPES))


AssistantPart: TypeAlias = MediaPart | ThinkingPart | ToolUsePart | HostedToolPart
Part: TypeAlias = AssistantPart | ToolResultPart
ASSISTANT_TYPES = (*MEDIA_TYPES, ThinkingPart, ToolUsePart, HostedToolPart)


def new_message_id() -> str:
    return f"msg_{uuid4().hex}"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass(frozen=True, slots=True, kw_only=True)
class MessageMetadata:
    message_id: str = field(default_factory=new_message_id)
    created_at: str = field(default_factory=utc_now)

    def __post_init__(self) -> None:
        require_text(self.message_id, "message_id")
        require_text(self.created_at, "created_at")
        stamp = datetime.fromisoformat(self.created_at.replace("Z", "+00:00"))
        if stamp.tzinfo is None or stamp.utcoffset().total_seconds() != 0:
            raise ValueError("created_at must be UTC ISO-8601")


@dataclass(frozen=True, slots=True, kw_only=True)
class UserMessage(MessageMetadata):
    content: tuple[MediaPart, ...]
    TYPE: ClassVar[str] = "user"

    def __post_init__(self) -> None:
        MessageMetadata.__post_init__(self)
        object.__setattr__(self, "content", _parts(self.content, MEDIA_TYPES))
        if not any(not isinstance(p, TextPart) or p.text for p in self.content):
            raise ValueError("Message must contain text or media")


@dataclass(frozen=True, slots=True, kw_only=True)
class SystemMessage(UserMessage):
    TYPE: ClassVar[str] = "system"


@dataclass(frozen=True, slots=True, kw_only=True)
class LocalAgentMessage(UserMessage):
    sender_name: str
    sender_instance_id: str
    target_instance_id: str
    TYPE: ClassVar[str] = "local_agent"

    def __post_init__(self) -> None:
        UserMessage.__post_init__(self)
        for name in ("sender_name", "sender_instance_id", "target_instance_id"):
            require_text(getattr(self, name), name)


@dataclass(frozen=True, slots=True, kw_only=True)
class RemoteAgentMessage(LocalAgentMessage):
    TYPE: ClassVar[str] = "remote_agent"


@dataclass(frozen=True, slots=True, kw_only=True)
class AgentDefinitionMessage(MessageMetadata):
    agent_definition_id: str
    content: tuple[MediaPart, ...] = ()
    TYPE: ClassVar[str] = "agent_definition"

    def __post_init__(self) -> None:
        MessageMetadata.__post_init__(self)
        require_text(self.agent_definition_id, "agent_definition_id")
        object.__setattr__(self, "content", _parts(self.content, MEDIA_TYPES))
        if self.content:
            raise ValueError("AgentDefinitionMessage content is reserved")


@dataclass(frozen=True, slots=True, kw_only=True)
class AssistantMessage(MessageMetadata):
    content: tuple[AssistantPart, ...]
    source_provider: str
    source_vendor: str | None = None
    raw: Any = None
    TYPE: ClassVar[str] = "assistant"

    def __post_init__(self) -> None:
        MessageMetadata.__post_init__(self)
        require_text(self.source_provider, "source_provider")
        if self.source_vendor is not None:
            require_text(self.source_vendor, "source_vendor")
        object.__setattr__(self, "content", _parts(self.content, ASSISTANT_TYPES))
        object.__setattr__(self, "raw", freeze_json(self.raw))
        ids = [p.tool_use_id for p in self.content if isinstance(p, ToolUsePart)]
        if len(ids) != len(set(ids)):
            raise ValueError("Duplicate tool_use_id in assistant message")


@dataclass(frozen=True, slots=True, kw_only=True)
class ToolMessage(MessageMetadata):
    results: tuple[ToolResultPart, ...]
    content: tuple[MediaPart, ...] = ()
    TYPE: ClassVar[str] = "tool"

    def __post_init__(self) -> None:
        MessageMetadata.__post_init__(self)
        object.__setattr__(self, "results", _parts(self.results, (ToolResultPart,)))
        object.__setattr__(self, "content", _parts(self.content, MEDIA_TYPES))
        if self.content:
            raise ValueError("ToolMessage content is reserved")
        if not self.results:
            raise ValueError("ToolMessage requires results")
        ids = [p.tool_use_id for p in self.results]
        if len(ids) != len(set(ids)):
            raise ValueError("Duplicate tool result")


@dataclass(frozen=True, slots=True, kw_only=True)
class CompactionMessage(MessageMetadata):
    content: tuple[MediaPart, ...]
    source_provider: str | None = None
    raw: Any = None
    archive_ref: str | None = None
    TYPE: ClassVar[str] = "compaction"

    def __post_init__(self) -> None:
        MessageMetadata.__post_init__(self)
        object.__setattr__(self, "content", _parts(self.content, MEDIA_TYPES))
        object.__setattr__(self, "raw", freeze_json(self.raw))
        if (self.source_provider is None) != (self.raw is None):
            raise ValueError("Compaction source_provider and raw must coexist")
        if self.source_provider is not None:
            require_text(self.source_provider, "source_provider")
            if self.source_provider not in {"openai_responses", "codex_responses"}:
                raise ValueError("Unsupported native compaction protocol")
            if not isinstance(self.raw, Mapping) or self.raw.get("type") != "compaction":
                raise ValueError("Compaction raw must be a native compaction item")
            require_text(self.raw.get("encrypted_content"), "encrypted_content")
        if not any(not isinstance(p, TextPart) or p.text for p in self.content) and not self.raw:
            raise ValueError("Compaction requires plaintext or native content")


Message: TypeAlias = (UserMessage | SystemMessage | AgentDefinitionMessage | LocalAgentMessage
                      | RemoteAgentMessage | AssistantMessage | ToolMessage | CompactionMessage)
MESSAGE_TYPES = (UserMessage, SystemMessage, AgentDefinitionMessage, LocalAgentMessage,
                 RemoteAgentMessage, AssistantMessage, ToolMessage, CompactionMessage)


def message_parts(message: Message) -> tuple[Part, ...]:
    return (*message.content, *message.results) if isinstance(message, ToolMessage) else message.content


def media_parts(message: Message):
    for part in message_parts(message):
        if isinstance(part, (ToolResultPart, HostedToolPart)):
            yield from part.output
        elif type(part) in MEDIA_TYPES:
            yield part


def message_resource_ids(message: Message) -> list[str]:
    resource_ids: list[str] = []
    seen: set[str] = set()
    for part in media_parts(message):
        resource_id = getattr(part, "resource_id", None)
        if isinstance(resource_id, str) and resource_id.strip():
            normalized = resource_id.strip()
            if normalized not in seen:
                seen.add(normalized)
                resource_ids.append(normalized)
    return resource_ids


def conversation_resource_ids(conversation: Conversation) -> list[str]:
    if isinstance(conversation.messages, MessageHistory):
        return list(conversation.messages.indexed_values(message_resource_ids))
    resource_ids: list[str] = []
    seen: set[str] = set()
    for message in conversation.messages:
        for resource_id in message_resource_ids(message):
            if resource_id not in seen:
                seen.add(resource_id)
                resource_ids.append(resource_id)
    return resource_ids


def replace_message(message: Message, **changes: Any) -> Message:
    changes["message_id"] = new_message_id()
    changes["created_at"] = message.created_at
    if isinstance(message, AssistantMessage):
        changes["raw"] = None
    return replace(message, **changes)


@dataclass(frozen=True, slots=True)
class TextPartMeta:
    kind: ClassVar[str] = "text"


@dataclass(frozen=True, slots=True)
class ImagePartMeta:
    kind: ClassVar[str] = "image"


@dataclass(frozen=True, slots=True)
class PdfPartMeta:
    page_count: int
    kind: ClassVar[str] = "pdf"


@dataclass(frozen=True, slots=True)
class AudioPartMeta:
    duration_seconds: float
    kind: ClassVar[str] = "audio"


@dataclass(frozen=True, slots=True)
class VideoPartMeta:
    duration_seconds: float
    kind: ClassVar[str] = "video"


PartMeta: TypeAlias = TextPartMeta | ImagePartMeta | PdfPartMeta | AudioPartMeta | VideoPartMeta


@dataclass(slots=True)
class ConversationState:
    providers: list[str] = field(default_factory=list)
    vendors: list[str] = field(default_factory=list)
    modalities: list[str] = field(default_factory=list)
    image_count: int = 0
    pdf_page_count: int = 0
    audio_duration_seconds: float = 0
    video_duration_seconds: float = 0
    last_context_usage: dict[str, Any] | None = None
    focus_state: dict[str, Any] | None = None


class MessageHistory(list[Message]):
    """Mutable membership, immutable message bodies. A prefix token survives only tail growth."""

    __slots__ = ('prefix_token', '_indexes', 'media_checkpoint', 'bloat_checkpoint', 'storage_base')

    def __init__(self, messages=()):
        self._invalidate()
        super().__init__(messages)

    def _invalidate(self):
        self.prefix_token = object()
        self._indexes = {}
        self.media_checkpoint = None
        self.bloat_checkpoint = None
        self.storage_base = None

    def __copy__(self):
        return MessageHistory(self)

    def __deepcopy__(self, memo):
        # Messages and their nested JSON/parts are frozen. Never copy resolver/cursor state.
        return MessageHistory(self)

    def indexed_values(self, extractor):
        """Read-only by convention: ordered key → first message position, extended by suffix."""
        count, values = self._indexes.get(extractor, (0, {}))
        stop = len(self)
        if count != stop:
            for i in range(count, stop):
                for key in extractor(self[i]):
                    values.setdefault(key, i)
            self._indexes[extractor] = stop, values
        return values

    def __setitem__(self, key, value):
        self._invalidate()
        super().__setitem__(key, value)

    def __delitem__(self, key):
        self._invalidate()
        super().__delitem__(key)

    def insert(self, index, value):
        self._invalidate()
        super().insert(index, value)

    def pop(self, index=-1):
        self._invalidate()
        return super().pop(index)

    def remove(self, value):
        self._invalidate()
        super().remove(value)

    def clear(self):
        self._invalidate()
        super().clear()

    def reverse(self):
        self._invalidate()
        super().reverse()

    def sort(self, *, key=None, reverse=False):
        self._invalidate()
        super().sort(key=key, reverse=reverse)

    def __imul__(self, count):
        self._invalidate()
        return super().__imul__(count)


def _message_key(message):
    return (message.message_id,)


def _bound_provider(message):
    return (message.source_provider,) if isinstance(message, CompactionMessage) and not message.content else ()


@dataclass(slots=True)
class Conversation:
    id: str
    general_system_prompt_template_id: str
    tool_ids: tuple[str, ...] = ()
    messages: list[Message] = field(default_factory=list)
    state: ConversationState = field(default_factory=ConversationState)
    provider_state: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        require_text(self.id, "conversation id")
        require_text(self.general_system_prompt_template_id, "general_system_prompt_template_id")
        self.tool_ids = tuple(self.tool_ids)
        for tool_id in self.tool_ids:
            require_text(tool_id, "tool_id")
        if len(set(self.tool_ids)) != len(self.tool_ids):
            raise ValueError("Duplicate tool definition reference")
        if any(type(message) not in MESSAGE_TYPES for message in self.messages):
            raise TypeError("Invalid message type")
        if len(self.messages.indexed_values(_message_key)) != len(self.messages):
            raise ValueError("Duplicate message_id")

    def __setattr__(self, name, value):
        if name == 'messages' and (not isinstance(value, MessageHistory) or not hasattr(self, 'state')):
            value = MessageHistory(value)
        object.__setattr__(self, name, value)

    def message_position(self, message_id: str) -> int:
        return self.messages.indexed_values(_message_key).get(message_id, -1)

    def get_bound_provider(self) -> str | None:
        providers = self.messages.indexed_values(_bound_provider)
        if len(providers) > 1:
            raise ValueError("Conflicting native compaction providers")
        return next(iter(providers), None)

    def append_message(self, message: Message, parts_meta: Sequence[PartMeta] | None = None) -> None:
        if type(message) not in MESSAGE_TYPES:
            raise TypeError("Invalid message type")
        if self.message_position(message.message_id) != -1:
            raise ValueError(f"Duplicate message_id: {message.message_id}")
        self.messages.append(message)
        provider = getattr(message, "source_provider", None)
        vendor = getattr(message, "source_vendor", None)
        if provider and provider not in self.state.providers:
            self.state.providers.append(provider)
        if vendor and vendor not in self.state.vendors:
            self.state.vendors.append(vendor)
        for part in media_parts(message):
            if part.kind not in self.state.modalities:
                self.state.modalities.append(part.kind)
            if type(part) is ImagePart:
                self.state.image_count += 1
        for meta in parts_meta or ():
            if isinstance(meta, PdfPartMeta):
                self.state.pdf_page_count += meta.page_count
            elif isinstance(meta, AudioPartMeta):
                self.state.audio_duration_seconds += meta.duration_seconds
            elif isinstance(meta, VideoPartMeta):
                self.state.video_duration_seconds += meta.duration_seconds

    def add_user_message(self, parts: Sequence[MediaPart], parts_meta: Sequence[PartMeta]) -> None:
        self.append_message(UserMessage(content=tuple(parts)), parts_meta)


@runtime_checkable
class ProviderAdapter(Protocol):
    @property
    def provider(self) -> str: ...

    async def normalize_response(self, raw_response: Any, context: Any) -> Any: ...

    async def render(self, conv: Conversation, resolver: Any, options: dict[str, Any] | None = None) -> Any: ...

    def update_state(self, conv: Conversation, raw_response: Any, options: dict[str, Any] | None = None) -> None: ...

    def preflight(self, conv: Conversation) -> None: ...


def is_empty_assistant_message(message: Any) -> bool:
    """判定 assistant 消息是否为完全空的无效响应（无有效文本、无工具调用、无思考或媒体内容）。"""
    if not isinstance(message, AssistantMessage):
        return True
    if not message.content:
        return True
    for part in message.content:
        if isinstance(part, ToolUsePart):
            return False
        if isinstance(part, TextPart) and bool(part.text and part.text.strip()):
            return False
        if isinstance(part, ThinkingPart) and bool(part.text and part.text.strip()):
            return False
        if isinstance(part, HostedToolPart) and bool(part.output):
            return False
        if isinstance(part, (ImagePart, PdfPart, AudioPart, VideoPart)):
            return False
    return True

