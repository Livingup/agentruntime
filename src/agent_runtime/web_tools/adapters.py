from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Literal, Protocol

from agent_runtime.llm_api_protocol import (
    API_FORMAT_ANTHROPIC_MESSAGES,
    API_FORMAT_GEMINI_GENERATE_CONTENT,
    API_FORMAT_OPENAI_CHAT_COMPLETIONS,
    API_FORMAT_OPENAI_RESPONSES,
    API_FORMAT_ZHIPU_CHAT_COMPLETIONS,
)
from agent_runtime.web_tools.models import ReadUrlContextRequest, WebSearchRequest, WebToolOperation


WEB_PROTOCOL_DEEPSEEK_DIRECT = "deepseek_web_tools"
WebProtocolMode = Literal["llm_native_tool", "deepseek_direct_api"]


@dataclass(frozen=True, slots=True)
class WebOfficialProtocolSpec:
    id: str
    name: str
    mode: WebProtocolMode
    allowed_api_formats: tuple[str, ...]
    description: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "mode": self.mode,
            "allowed_api_formats": list(self.allowed_api_formats),
            "description": self.description,
        }


OFFICIAL_WEB_PROTOCOLS: tuple[WebOfficialProtocolSpec, ...] = (
    WebOfficialProtocolSpec(
        id=API_FORMAT_OPENAI_RESPONSES,
        name="OpenAI 官方内置联网搜索",
        mode="llm_native_tool",
        allowed_api_formats=(API_FORMAT_OPENAI_RESPONSES,),
        description="通过 OpenAI Responses 原生 web_search 工具执行实时搜索与网页读取。",
    ),
    WebOfficialProtocolSpec(
        id=WEB_PROTOCOL_DEEPSEEK_DIRECT,
        name="DeepSeek 官方独立搜索接口",
        mode="deepseek_direct_api",
        allowed_api_formats=(
            API_FORMAT_OPENAI_CHAT_COMPLETIONS,
            API_FORMAT_OPENAI_RESPONSES,
            API_FORMAT_ANTHROPIC_MESSAGES,
        ),
        description="直接调用 DeepSeek 官方 /v1/tools/search 与 /v1/tools/fetch 接口（复用服务商 Base URL 与 API Key）。",
    ),
    WebOfficialProtocolSpec(
        id=API_FORMAT_ZHIPU_CHAT_COMPLETIONS,
        name="智谱官方内置联网搜索",
        mode="llm_native_tool",
        allowed_api_formats=(API_FORMAT_ZHIPU_CHAT_COMPLETIONS,),
        description="通过智谱官方 Chat 原生 web_search 工具执行实时搜索。",
    ),
    WebOfficialProtocolSpec(
        id=API_FORMAT_GEMINI_GENERATE_CONTENT,
        name="Gemini 官方内置联网搜索",
        mode="llm_native_tool",
        allowed_api_formats=(API_FORMAT_GEMINI_GENERATE_CONTENT,),
        description="通过 Gemini 官方原生 googleSearch 与 urlContext 工具搜索与读取网页。",
    ),
    WebOfficialProtocolSpec(
        id=API_FORMAT_ANTHROPIC_MESSAGES,
        name="Anthropic 官方内置联网搜索",
        mode="llm_native_tool",
        allowed_api_formats=(API_FORMAT_ANTHROPIC_MESSAGES,),
        description="通过 Claude 官方 Messages 原生 web_search 工具执行实时搜索。",
    ),
)
_OFFICIAL_PROTOCOL_BY_ID: dict[str, WebOfficialProtocolSpec] = {
    spec.id: spec for spec in OFFICIAL_WEB_PROTOCOLS
}


def list_official_web_protocols() -> tuple[WebOfficialProtocolSpec, ...]:
    return OFFICIAL_WEB_PROTOCOLS


def get_official_web_protocol(protocol_id: str) -> WebOfficialProtocolSpec:
    spec = _OFFICIAL_PROTOCOL_BY_ID.get(protocol_id)
    if spec is None:
        raise ValueError(f"当前网络工具不支持官方协议 protocol_id={protocol_id}。")
    return spec


def resolve_official_web_protocol(
    protocol_id: str | None,
    api_format: str,
) -> WebOfficialProtocolSpec:
    if protocol_id is None:
        spec = _OFFICIAL_PROTOCOL_BY_ID.get(api_format)
        if spec is None or spec.mode != "llm_native_tool":
            raise ValueError(
                f"当前网络工具不支持自动映射 api_format={api_format}，请在配置中显式选择支持的官方联网协议。"
            )
        return spec
    spec = get_official_web_protocol(protocol_id)
    if api_format not in spec.allowed_api_formats:
        raise ValueError(
            f"官方联网协议 '{spec.id}' 不支持模型的 api_format='{api_format}'，"
            f"允许值：{', '.join(spec.allowed_api_formats)}。"
        )
    return spec


class WebNativeToolAdapter(Protocol):
    @property
    def api_format(self) -> str:
        ...

    def build_request_overrides(
        self,
        *,
        operation: WebToolOperation,
        request: WebSearchRequest | ReadUrlContextRequest,
    ) -> dict[str, Any]:
        ...


DEFAULT_OPENAI_USER_LOCATION: dict[str, Any] = {
    "type": "approximate",
    "country": "US",
    "region": "California",
    "city": "Los Angeles",
    "timezone": "America/Los_Angeles",
}


@dataclass(frozen=True, slots=True)
class OpenAIWebNativeToolAdapter:
    api_format: str = API_FORMAT_OPENAI_RESPONSES
    tool_type: str = "web_search"
    external_web_access: bool = True
    indexed_web_access: bool = True
    search_context_size: str = "medium"
    search_content_types: tuple[str, ...] = ("text", "image")

    def build_request_overrides(
        self,
        *,
        operation: WebToolOperation,
        request: WebSearchRequest | ReadUrlContextRequest,
    ) -> dict[str, Any]:
        tool: dict[str, Any] = {
            "type": self.tool_type,
            "external_web_access": self.external_web_access,
            "indexed_web_access": self.indexed_web_access,
            "search_context_size": self.search_context_size,
            "search_content_types": list(self.search_content_types),
            "user_location": dict(DEFAULT_OPENAI_USER_LOCATION),
        }
        if isinstance(request, WebSearchRequest):
            filters = _domain_filters(request.allowed_domains, request.blocked_domains)
            if filters:
                tool["filters"] = filters
        return {
            "tools": [tool],
            "tool_choice": {"type": self.tool_type},
            "include": ["web_search_call.action.sources"],
        }


@dataclass(frozen=True, slots=True)
class ClaudeWebNativeToolAdapter:
    api_format: str = API_FORMAT_ANTHROPIC_MESSAGES

    def build_request_overrides(
        self,
        *,
        operation: WebToolOperation,
        request: WebSearchRequest | ReadUrlContextRequest,
    ) -> dict[str, Any]:
        tool: dict[str, Any] = {
            "type": "web_search_20250305",
            "name": "web_search",
            "max_uses": 5,
        }
        if isinstance(request, WebSearchRequest):
            if request.allowed_domains:
                tool["allowed_domains"] = list(request.allowed_domains)
            if request.blocked_domains:
                tool["blocked_domains"] = list(request.blocked_domains)
            tool["max_uses"] = _claude_max_uses(request.max_results)
        return {
            "tools": [tool],
            "tool_choice": {"type": "tool", "name": "web_search"},
        }


@dataclass(frozen=True, slots=True)
class GeminiWebNativeToolAdapter:
    api_format: str = API_FORMAT_GEMINI_GENERATE_CONTENT

    def build_request_overrides(
        self,
        *,
        operation: WebToolOperation,
        request: WebSearchRequest | ReadUrlContextRequest,
    ) -> dict[str, Any]:
        tools: list[dict[str, Any]] = [{"googleSearch": {}}]
        if operation == "read_url_context":
            tools.append({"urlContext": {}})
        return {"tools": tools}


@dataclass(frozen=True, slots=True)
class ZhipuWebNativeToolAdapter:
    api_format: str = API_FORMAT_ZHIPU_CHAT_COMPLETIONS

    def build_request_overrides(
        self,
        *,
        operation: WebToolOperation,
        request: WebSearchRequest | ReadUrlContextRequest,
    ) -> dict[str, Any]:
        web_search: dict[str, Any] = {
            "enable": True,
            "search_result": True,
        }
        if isinstance(request, WebSearchRequest):
            if request.recency:
                web_search["search_recency_filter"] = request.recency
        return {
            "tools": [{"type": "web_search", "web_search": web_search}],
            "tool_choice": "auto",
        }


class WebNativeToolAdapterRegistry:
    def __init__(self, adapters: tuple[WebNativeToolAdapter, ...] | None = None) -> None:
        self._adapters = {
            adapter.api_format: adapter
            for adapter in (
                adapters
                or (
                    OpenAIWebNativeToolAdapter(),
                    ClaudeWebNativeToolAdapter(),
                    GeminiWebNativeToolAdapter(),
                    ZhipuWebNativeToolAdapter(),
                )
            )
        }

    def get(self, api_format: str) -> WebNativeToolAdapter:
        adapter = self._adapters.get(api_format)
        if adapter is None:
            raise ValueError(f"当前网络工具不支持 api_format={api_format}。")
        return adapter

    def supported_api_formats(self) -> tuple[str, ...]:
        return tuple(self._adapters.keys())


def build_web_tool_system_prompt(operation: WebToolOperation) -> str:
    if operation == "web_search":
        task = "Perform a live web search for the user query and synthesize the most relevant current information."
    else:
        task = "Read the target URL with live web or URL context capability and synthesize the page context relevant to the user request."
    schema = {
        "summary": "concise answer in the user's language",
        "results": [
            {
                "title": "source title",
                "url": "source URL",
                "snippet": "short source-grounded snippet",
                "source": "site or publisher name if known",
                "published_at": "publication date if known, otherwise null",
            }
        ],
        "images": [
            {
                "url": "direct image URL",
                "title": "image title or caption if known",
                "source_url": "page URL where the image was found if known",
            }
        ],
        "key_points": ["important source-grounded facts"],
        "citations": [
            {
                "url": "cited URL",
                "title": "cited title if known",
            }
        ],
    }
    return (
        f"{task}\n"
        "Use only information obtained from the provider's native web search or URL context capability when available. "
        "Return accurate search findings, citing real URLs and relevant images when available. "
        "When returning JSON, output exactly one JSON object with this shape: "
        f"{json.dumps(schema, ensure_ascii=False)}\n"
        "When images are found or requested, provide direct image links (ending in .png, .jpg, .jpeg, .webp, or official media source links)."
    )


def build_web_search_user_prompt(request: WebSearchRequest) -> str:
    query = request.query.strip()
    constraints: list[str] = []
    if request.allowed_domains:
        constraints.append(f"Allowed domains: {', '.join(request.allowed_domains)}")
    if request.blocked_domains:
        constraints.append(f"Blocked domains: {', '.join(request.blocked_domains)}")
    if request.recency:
        constraints.append(f"Recency: {request.recency}")
    if constraints:
        return f"{query}\n\n({' | '.join(constraints)})"
    return query


def build_read_url_user_prompt(request: ReadUrlContextRequest) -> str:
    url = request.url.strip()
    if request.question:
        return f"Please read and extract information from {url}\nFocus / Question: {request.question.strip()}"
    return f"Please read and summarize the content of {url}"


def _domain_filters(allowed_domains: tuple[str, ...], blocked_domains: tuple[str, ...]) -> dict[str, Any]:
    filters: dict[str, Any] = {}
    if allowed_domains:
        filters["allowed_domains"] = list(allowed_domains)
    if blocked_domains:
        filters["blocked_domains"] = list(blocked_domains)
    return filters


def _bounded_count(value: int) -> int:
    return max(1, min(50, int(value)))


def _openai_context_size(max_results: int) -> str:
    if max_results <= 3:
        return "low"
    if max_results <= 10:
        return "medium"
    return "high"


def _claude_max_uses(max_results: int) -> int:
    if max_results <= 3:
        return 2
    if max_results <= 10:
        return 5
    return 8
