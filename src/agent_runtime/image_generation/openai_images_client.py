from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

from pythonsdk import (
    ClientConfig,
    LLMClientError,
    OpenAIImagesClient,
    RequestOptions,
    RetryPolicy,
    TransportTimeouts,
)

from agent_runtime.llm_model_registry.llm_model_registry_service import ResolvedLlmProviderModel


_OPENAI_IMAGES_CONNECT_TIMEOUT_MS = 30000
_OPENAI_IMAGES_READ_TIMEOUT_MS = 300000
_SDK_SINGLE_ATTEMPT = RetryPolicy(max_attempts=1, retry_on_mid_stream_error=False)


class OpenAIImagesGenerationError(RuntimeError):
    pass


class OpenAIImagesGenerationClient:
    """OpenAI Images 的 SDK 防腐适配器；真实网络请求全部由 pythonsdk 执行。"""

    def __init__(self, client_factory: Callable[[ClientConfig], OpenAIImagesClient] = OpenAIImagesClient) -> None:
        self._client_factory = client_factory

    async def generate(
        self,
        *,
        resolved_model: ResolvedLlmProviderModel,
        api_key: str | None,
        body: dict[str, Any],
    ) -> dict[str, Any]:
        return await self._request("generate_image", resolved_model=resolved_model, api_key=api_key, body=body)

    async def edit(
        self,
        *,
        resolved_model: ResolvedLlmProviderModel,
        api_key: str | None,
        body: dict[str, Any],
    ) -> dict[str, Any]:
        return await self._request("edit_image", resolved_model=resolved_model, api_key=api_key, body=body)

    async def _request(
        self,
        operation: str,
        *,
        resolved_model: ResolvedLlmProviderModel,
        api_key: str | None,
        body: dict[str, Any],
    ) -> dict[str, Any]:
        request_body = dict(body)
        request_body.pop("response_format", None)
        request_body["model"] = resolved_model.model_alias
        request_body["stream"] = False
        config = ClientConfig(
            api_key=api_key or "",
            base_url=resolved_model.api_base_url or None,
            custom_headers=_sdk_headers(resolved_model.custom_headers),
            timeouts=TransportTimeouts(
                connect_timeout_ms=_OPENAI_IMAGES_CONNECT_TIMEOUT_MS,
                response_header_timeout_ms=_OPENAI_IMAGES_READ_TIMEOUT_MS,
                stream_idle_timeout_ms=_OPENAI_IMAGES_READ_TIMEOUT_MS,
            ),
            retry_policy=_SDK_SINGLE_ATTEMPT,
        )
        client = self._client_factory(config)
        try:
            response = await getattr(client, operation)(
                request_body,
                RequestOptions(retry_policy=_SDK_SINGLE_ATTEMPT),
            )
            return dict(response)
        except asyncio.CancelledError:
            raise
        except LLMClientError as exc:
            raise OpenAIImagesGenerationError(f"OpenAI Images SDK request failed: {exc}") from exc
        except Exception as exc:
            raise OpenAIImagesGenerationError(
                f"OpenAI Images SDK request failed: {exc.__class__.__name__}: {exc}"
            ) from exc


def _sdk_headers(custom_headers: dict[str, str]) -> dict[str, str]:
    headers = dict(custom_headers)
    headers.setdefault("Accept", "application/json")
    headers.setdefault("User-Agent", "mindloop.ai")
    return headers
