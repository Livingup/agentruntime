"""Immutable messages, explicit normalization/adoption and protocol rendering."""
from .models import (
    Conversation, ConversationState, Message, MediaPart, Part, PartMeta,
    UserMessage, SystemMessage, AgentDefinitionMessage, LocalAgentMessage, RemoteAgentMessage,
    AssistantMessage, ToolMessage, CompactionMessage,
    TextPart, ImagePart, PdfPart, AudioPart, VideoPart, ThinkingPart, ToolUsePart, ToolResultPart, HostedToolPart,
    TextPartMeta, ImagePartMeta, PdfPartMeta, AudioPartMeta, VideoPartMeta, ProviderAdapter,
    PROVIDER_ANTHROPIC_MESSAGES, PROVIDER_CLAUDE, PROVIDER_GEMINI, PROVIDER_GEMINI_GENERATE_CONTENT,
    PROVIDER_OPENAI, PROVIDER_OPENAI_RESPONSES, PROVIDER_OPENAI_CHAT_COMPLETIONS, PROVIDER_ZHIPU_CHAT_COMPLETIONS,
    ROLE_USER, ROLE_ASSISTANT, ROLE_TOOL, MODALITY_TEXT, MODALITY_IMAGE, MODALITY_PDF, MODALITY_AUDIO, MODALITY_VIDEO,
)
from .media_transport_policy import (
    InlineMediaBudgetTracker,
    InlineMediaSizeLimitError,
    MediaTransportDecision,
    PROTOCOL_INLINE_LIMITS,
    PROTOCOL_MEDIA_CAPABILITY_MATRIX,
    evaluate_media_transport,
)
from .normalization import NormalizeContext, NormalizationResult
from .operations import (create_conversation, add_user_message, render_messages, normalize_response,
                         adopt_response, get_supported_providers)
