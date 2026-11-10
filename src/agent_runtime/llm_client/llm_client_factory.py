# -*- coding: utf-8 -*-
"""通用 LLM 请求客户端工厂。"""
from __future__ import annotations

from typing import Any

from agent_runtime.conversation_message.south_gateway.resource_resolver.contracts import (
    ResolvedResource,
    ResourceMeta,
)
from agent_runtime.communication.runtime_event_publisher import RuntimeEventPublisher
from agent_runtime.codex_oauth.factory import CodexOAuthFactory
from agent_runtime.llm_client.codex_sdk_protocol_client import CodexResponsesProtocolClient
from agent_runtime.llm_client.llm_protocol_clients import (
    AnthropicMessagesProtocolClient,
    GeminiGenerateContentProtocolClient,
    OpenAIChatCompletionsProtocolClient,
    OpenAIResponsesProtocolClient,
    ZhipuChatCompletionsProtocolClient,
)
from agent_runtime.llm_client.llm_request_service import LlmRequestService
from agent_runtime.llm_client.provider_admission import ProviderAdmissionController
from agent_runtime.llm_http_trace.llm_http_trace_factory import LlmHttpTraceFactory


class _TextOnlyResourceResolver:
    """文本执行场景兜底资源解析器。

    当执行循环只处理文本消息时不会触发该解析器。若会话包含图片/PDF，调用方应显式注入
    FileResourceResolverAdapter，以便从统一文件资源服务读取资源内容。
    """

    async def get_base64(self, resource_id: str) -> str:
        raise RuntimeError(f"未配置文件资源解析器，无法读取资源: {resource_id}")

    async def get_public_url(self, resource_id: str) -> str | None:
        raise RuntimeError(f"未配置文件资源解析器，无法读取资源: {resource_id}")

    async def get_resource_meta(self, resource_id: str) -> ResourceMeta:
        raise RuntimeError(f"未配置文件资源解析器，无法读取资源元数据: {resource_id}")

    async def resolve_resource(self, resource_id: str) -> ResolvedResource:
        raise RuntimeError(f"未配置文件资源解析器，无法读取资源: {resource_id}")


class LlmClientFactory:
    """通用 LLM 请求客户端工厂。

    工厂装配当前已支持的 API 协议客户端：OpenAI Responses、OpenAI Chat Completions、
    louyi-codex Responses、Anthropic Messages、Gemini generateContent、智谱 Chat Completions。
    """

    _provider_admission: ProviderAdmissionController | None = None

    @classmethod
    def _provider_admission_controller(cls) -> ProviderAdmissionController:
        if cls._provider_admission is None:
            cls._provider_admission = ProviderAdmissionController.from_environment()
        return cls._provider_admission

    @classmethod
    def provider_admission_snapshot(cls) -> dict[str, Any]:
        return cls._provider_admission_controller().snapshot()

    @classmethod
    def create(
        cls,
        resource_resolver: Any | None = None,
        event_publisher: RuntimeEventPublisher | None = None,
        definition_resolver: Any = None,
        media_ingestion: Any = None,
        force_pythonsdk: bool = False,
    ) -> LlmRequestService:
        """创建通用 LLM 请求服务；force_pythonsdk=True 时禁止回滚到项目自研 HTTP 协议客户端。"""
        resolver = resource_resolver or _TextOnlyResourceResolver()
        from agent_runtime.conversation_message.south_gateway.resource_resolver.media_ingestion import FileResourceMediaIngestion
        from agent_runtime.file_resource.shared_service import get_file_resource_service
        from .request_definitions import LazyRequestDefinitionResolver
        definition_resolver = definition_resolver or LazyRequestDefinitionResolver()
        media_ingestion = media_ingestion or FileResourceMediaIngestion(get_file_resource_service)
        import os
        use_pythonsdk = force_pythonsdk or os.environ.get("SPREAD_AI_USE_PYTHONSDK_CLIENTS", "true").strip().lower() in ("1", "true", "yes", "on")
        if use_pythonsdk:
            from agent_runtime.llm_client.pythonsdk_bridge import (
                PythonSdkClaudeMessagesClient,
                PythonSdkGeminiStreamClient,
                PythonSdkOpenAIChatCompletionsClient,
                PythonSdkOpenAIResponsesClient,
                PythonSdkZhipuChatCompletionsClient,
            )
            protocol_clients = (
                PythonSdkOpenAIResponsesClient(),
                CodexResponsesProtocolClient(CodexOAuthFactory.create_service()),
                PythonSdkOpenAIChatCompletionsClient(),
                PythonSdkClaudeMessagesClient(),
                PythonSdkGeminiStreamClient(),
                PythonSdkZhipuChatCompletionsClient(),
            )
        else:
            protocol_clients = (
                OpenAIResponsesProtocolClient(),
                CodexResponsesProtocolClient(CodexOAuthFactory.create_service()),
                OpenAIChatCompletionsProtocolClient(),
                AnthropicMessagesProtocolClient(),
                GeminiGenerateContentProtocolClient(),
                ZhipuChatCompletionsProtocolClient(),
            )

        return LlmRequestService(
            protocol_clients=protocol_clients,
            resource_resolver=resolver,
            definition_resolver=definition_resolver,
            media_ingestion=media_ingestion,
            event_publisher=event_publisher,
            http_trace_service=LlmHttpTraceFactory.create(),
            provider_admission=cls._provider_admission_controller(),
        )
