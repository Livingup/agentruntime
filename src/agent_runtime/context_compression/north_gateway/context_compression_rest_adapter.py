# -*- coding: utf-8 -*-
"""上下文压缩与内脑 REST API 适配器 (Context Compression REST Adapter)."""
from __future__ import annotations

import logging
from collections.abc import Callable
from pathlib import Path
from typing import Any

from fastapi import APIRouter
from pydantic import BaseModel

from agent_runtime.context_compression.settings_repository import (
    ContextCompressionSettingsRepository,
)

logger = logging.getLogger(__name__)


class ContextCompressionSettingsResponse(BaseModel):
    """上下文压缩设置响应。"""

    enabled: bool = True
    llm_policy_group_id: str | None = None
    updated_at: str | None = None


class ContextCompressionSettingsUpdateBody(BaseModel):
    """上下文压缩设置更新请求体。"""

    llm_policy_group_id: str | None = None


class InnerBrainPromptResponse(BaseModel):
    """上下文内脑系统提示词响应。"""

    prompt_text: str
    prompt_version: str




def create_context_compression_router(
    conversation_repository: Any = None,
    *,
    prompt_repository: Any = None,
    settings_repository: ContextCompressionSettingsRepository | None = None,
    llm_registry_gateway: Any = None,
    archive_repository: Any = None,
) -> APIRouter:
    """创建上下文压缩与内脑 REST API 路由器。"""
    del conversation_repository, prompt_repository, llm_registry_gateway, archive_repository
    router = APIRouter()

    @router.get("/settings", response_model=ContextCompressionSettingsResponse)
    async def get_settings() -> ContextCompressionSettingsResponse:
        """获取当前内脑 LLM 驱动策略设置。"""
        enabled = True

        policy_id = None
        updated_at = None
        if settings_repository is not None:
            settings = settings_repository.get_settings()
            policy_id = settings.llm_policy_group_id
            updated_at = settings.updated_at

        return ContextCompressionSettingsResponse(
            enabled=enabled,
            llm_policy_group_id=policy_id,
            updated_at=updated_at,
        )

    @router.put("/settings", response_model=ContextCompressionSettingsResponse)
    async def update_settings(
        body: ContextCompressionSettingsUpdateBody,
    ) -> ContextCompressionSettingsResponse:
        """更新内脑绑定的 LLM 执行策略组。"""
        policy_id = body.llm_policy_group_id.strip() if body.llm_policy_group_id else None
        enabled = True

        updated_at = None
        if settings_repository is not None:
            saved = settings_repository.set_llm_policy_group_id(policy_id)
            policy_id = saved.llm_policy_group_id
            updated_at = saved.updated_at

        return ContextCompressionSettingsResponse(
            enabled=enabled,
            llm_policy_group_id=policy_id,
            updated_at=updated_at,
        )

    @router.get("/inner-brain-prompt", response_model=InnerBrainPromptResponse)
    async def get_inner_brain_prompt() -> InnerBrainPromptResponse:
        """获取 内脑系统提示词全文。"""
        from agent_runtime.focus_context.inner_brain_prompt import INNER_BRAIN_PROMPT, PROMPT_VERSION
        return InnerBrainPromptResponse(prompt_text=INNER_BRAIN_PROMPT, prompt_version=PROMPT_VERSION)

    return router
