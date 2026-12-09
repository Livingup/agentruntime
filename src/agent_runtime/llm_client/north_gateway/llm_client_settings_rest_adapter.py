# -*- coding: utf-8 -*-
"""LLM 客户端运行时设置 North Gateway REST 适配器。"""
from __future__ import annotations

from typing import Any
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from agent_runtime.cloud_user_config.postgres_store import CloudUserConfigWriteUnavailableError
from agent_runtime.llm_client.settings_repository import MAX_STREAM_IDLE_TIMEOUT_MINUTES


class LlmClientSettingsResponse(BaseModel):
    """LLM 客户端设置响应模型。"""

    response_header_timeout_minutes: int
    stream_idle_timeout_minutes: int
    updated_at: str | None = None


class LlmClientSettingsUpdateBody(BaseModel):
    """LLM 客户端设置更新请求体。"""

    response_header_timeout_minutes: int = Field(
        ...,
        gt=0,
        le=1440,
        description="LLM 响应首包/响应头等待超时时间（分钟），范围 1~1440 分钟",
    )
    stream_idle_timeout_minutes: int | None = Field(
        default=None,
        gt=0,
        le=MAX_STREAM_IDLE_TIMEOUT_MINUTES,
        description=(
            "LLM 流式块间空闲超时时间（分钟），范围 1~"
            f"{MAX_STREAM_IDLE_TIMEOUT_MINUTES} 分钟（须小于 1 小时请求总超时 watchdog）；"
            "未传时保留当前值"
        ),
    )


def create_llm_client_settings_router(
    repository_or_accessor: Any,
) -> APIRouter:
    """创建 LLM 客户端设置 REST API 路由。"""
    router = APIRouter()

    def _resolve_repo() -> Any:
        if callable(repository_or_accessor):
            return repository_or_accessor()
        return repository_or_accessor

    @router.get("/settings", response_model=LlmClientSettingsResponse)
    def get_settings() -> LlmClientSettingsResponse:
        repo = _resolve_repo()
        settings = repo.get_settings()
        return LlmClientSettingsResponse(
            response_header_timeout_minutes=settings.response_header_timeout_minutes,
            stream_idle_timeout_minutes=settings.stream_idle_timeout_minutes,
            updated_at=settings.updated_at,
        )

    @router.put("/settings", response_model=LlmClientSettingsResponse)
    def update_settings(body: LlmClientSettingsUpdateBody) -> LlmClientSettingsResponse:
        repo = _resolve_repo()
        try:
            settings = repo.save_settings(
                response_header_timeout_minutes=body.response_header_timeout_minutes,
                stream_idle_timeout_minutes=body.stream_idle_timeout_minutes,
            )
        except CloudUserConfigWriteUnavailableError:
            raise HTTPException(
                status_code=503, detail="暂时无法确认 LLM 客户端设置的保存结果，请在共享配置恢复后重新读取。",
            ) from None
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return LlmClientSettingsResponse(
            response_header_timeout_minutes=settings.response_header_timeout_minutes,
            stream_idle_timeout_minutes=settings.stream_idle_timeout_minutes,
            updated_at=settings.updated_at,
        )

    return router
