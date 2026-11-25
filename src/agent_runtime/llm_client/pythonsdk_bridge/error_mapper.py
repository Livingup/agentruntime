# -*- coding: utf-8 -*-
"""pythonsdk 异常到 agentruntime 运行时异常体系的映射转换器。"""
from __future__ import annotations

from pythonsdk import LLMClientError

from agent_runtime.llm_client.llm_protocol_clients import (
    LlmHttpRequestError,
    LlmProviderResponseError,
    LlmRequestCancelled,
)


def map_sdk_error_to_runtime_error(exc: Exception, *, retry_after_seconds: float | None = None) -> Exception:
    """将 pythonsdk 抛出的 LLMClientError 映射为 agentruntime 体系的标准异常。"""
    if isinstance(exc, LLMClientError):
        # 1. 主动取消
        if exc.kind == "ABORTED":
            runtime_exc = LlmRequestCancelled("LLM request cancelled.")
            runtime_exc.__cause__ = exc
            return runtime_exc

        # 2. HTTP 状态码错误 (4xx, 5xx)
        if exc.status_code is not None and exc.status_code >= 400:
            error_body = exc.raw_body or str(exc)
            runtime_exc = LlmHttpRequestError(
                status_code=exc.status_code,
                response_text=error_body,
                retry_after_seconds=retry_after_seconds,
            )
            runtime_exc.__cause__ = exc
            return runtime_exc

        # 3. 其它网络、超时或协议解析异常
        runtime_exc = LlmProviderResponseError(f"LLM SDK error ({exc.kind}): {exc}")
        runtime_exc.__cause__ = exc
        return runtime_exc

    return exc
