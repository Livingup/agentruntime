# -*- coding: utf-8 -*-
"""pythonsdk HttpInspector 到 agentruntime LlmHttpTraceService 的适配桥接器。"""
from __future__ import annotations

import logging
from typing import Any, Mapping

from pythonsdk import (
    ExchangeCompleteWireContext,
    HttpInspector,
    RequestWireContext,
    ResponseHeadersWireContext,
)

from agent_runtime.llm_http_trace.models import (
    LlmHttpTraceContext,
    LlmHttpTraceRecord,
)
from agent_runtime.llm_http_trace.service import LlmHttpTraceService

logger = logging.getLogger(__name__)


class RuntimeHttpTraceInspector(HttpInspector):
    """桥接 pythonsdk 报文观测事件至 LlmHttpTraceService 持久化审计。"""

    def __init__(
        self,
        trace_service: LlmHttpTraceService | None,
        trace_context: LlmHttpTraceContext | None,
        is_stream: bool = True,
    ) -> None:
        self._trace_service = trace_service
        self._trace_context = trace_context
        self._is_stream = is_stream
        self._started_record: LlmHttpTraceRecord | None = None
        self._last_status_code: int | None = None
        self._last_response_headers: dict[str, str] = {}
        self._content_type: str | None = None

    @property
    def enabled(self) -> bool:
        return (
            self._trace_service is not None
            and self._trace_context is not None
            and self._trace_service.enabled
        )

    def on_request(self, ctx: RequestWireContext) -> Any:
        if not self.enabled:
            return
        assert self._trace_service is not None
        assert self._trace_context is not None
        try:
            body_bytes = ctx.raw_body.encode("utf-8") if ctx.raw_body else b""
            headers_dict = dict(ctx.headers) if isinstance(ctx.headers, Mapping) else {}
            self._started_record = self._trace_service.record_started(
                context=self._trace_context,
                method=ctx.method,
                url=ctx.url,
                request_headers=headers_dict,
                request_body_bytes=body_bytes,
                is_stream=self._is_stream,
            )
        except Exception:
            logger.exception("RuntimeHttpTraceInspector.on_request 记录失败")

    def on_response_headers(self, ctx: ResponseHeadersWireContext) -> Any:
        self._last_status_code = ctx.status
        self._last_response_headers = dict(ctx.headers) if isinstance(ctx.headers, Mapping) else {}
        self._content_type = self._last_response_headers.get("content-type") or self._last_response_headers.get("Content-Type")

    def on_exchange_complete(self, ctx: ExchangeCompleteWireContext) -> Any:
        if not self.enabled:
            return
        assert self._trace_service is not None
        assert self._trace_context is not None
        try:
            body_bytes = ctx.raw_response_body.encode("utf-8") if ctx.raw_response_body else b""
            status_code = self._last_status_code or (ctx.error.status_code if ctx.error else 200)

            if ctx.outcome == "completed":
                self._trace_service.record_completed(
                    started_record=self._started_record,
                    context=self._trace_context,
                    status_code=status_code,
                    response_headers=self._last_response_headers,
                    response_body_bytes=body_bytes,
                    response_content_type=self._content_type or "text/event-stream",
                    duration_ms=ctx.duration_ms,
                )
            else:
                error_type = ctx.error.kind if ctx.error else ctx.outcome
                error_msg = str(ctx.error) if ctx.error else f"Exchange ended with outcome: {ctx.outcome}"
                self._trace_service.record_failed(
                    started_record=self._started_record,
                    context=self._trace_context,
                    error_type=error_type,
                    error_message=error_msg,
                    duration_ms=ctx.duration_ms,
                    status_code=status_code,
                    response_headers=self._last_response_headers,
                    response_body_bytes=body_bytes,
                    response_content_type=self._content_type,
                )
        except Exception:
            logger.exception("RuntimeHttpTraceInspector.on_exchange_complete 记录失败")
