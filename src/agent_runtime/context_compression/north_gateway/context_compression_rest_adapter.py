# -*- coding: utf-8 -*-
"""上下文压缩与内脑 REST API 适配器 (Context Compression REST Adapter)."""
from __future__ import annotations

import logging
from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal

from fastapi import APIRouter
from pydantic import BaseModel

from agent_runtime.context_compression.settings_repository import (
    ContextCompressionSettingsRepository,
)
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread

logger = logging.getLogger(__name__)


class ContextCompressionSettingsResponse(BaseModel):
    """上下文压缩设置响应。"""

    enabled: bool = True
    llm_policy_group_id: str | None = None
    openai_responses_compaction_policy_group_id: str | None = None
    updated_at: str | None = None


class ContextCompressionSettingsUpdateBody(BaseModel):
    """上下文压缩设置更新请求体。"""

    llm_policy_group_id: str | None = None
    openai_responses_compaction_policy_group_id: str | None = None


class InnerBrainPromptSection(BaseModel):
    """一份独立的内脑模板；同一层级可有协议适配版本。"""

    tier: Literal["t0", "t1", "t2"]
    variant: Literal["default", "developer", "special_user"]
    prompt_text: str


class InnerBrainPromptResponse(BaseModel):
    """只读模板目录；版本号仍标识全部模板合计内容。"""

    prompt_text: str
    prompt_version: str
    sections: list[InnerBrainPromptSection]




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
        openai_compact_policy_id = None
        updated_at = None
        if settings_repository is not None:
            settings = await monitored_to_thread(
                settings_repository.get_settings,
                operation="context_compression.get_settings",
                caller="context_compression_rest_adapter.get_settings",
                pool=BlockingPool.DB_CORE,
            )
            policy_id = settings.llm_policy_group_id
            openai_compact_policy_id = settings.openai_responses_compaction_policy_group_id
            updated_at = settings.updated_at

        return ContextCompressionSettingsResponse(
            enabled=enabled,
            llm_policy_group_id=policy_id,
            openai_responses_compaction_policy_group_id=openai_compact_policy_id,
            updated_at=updated_at,
        )

    @router.put("/settings", response_model=ContextCompressionSettingsResponse)
    async def update_settings(
        body: ContextCompressionSettingsUpdateBody,
    ) -> ContextCompressionSettingsResponse:
        """更新内脑绑定的 LLM 执行策略组。"""
        fields_set = body.model_fields_set
        update_kwargs: dict[str, Any] = {}
        if "llm_policy_group_id" in fields_set:
            update_kwargs["llm_policy_group_id"] = body.llm_policy_group_id.strip() if body.llm_policy_group_id else None
        if "openai_responses_compaction_policy_group_id" in fields_set:
            update_kwargs["openai_responses_compaction_policy_group_id"] = (
                body.openai_responses_compaction_policy_group_id.strip()
                if body.openai_responses_compaction_policy_group_id
                else None
            )

        enabled = True
        policy_id = None
        openai_compact_policy_id = None
        updated_at = None
        if settings_repository is not None:
            saved = await monitored_to_thread(
                lambda: settings_repository.update_settings(**update_kwargs),
                operation="context_compression.update_settings",
                caller="context_compression_rest_adapter.update_settings",
                pool=BlockingPool.DB_CORE,
            )
            policy_id = saved.llm_policy_group_id
            openai_compact_policy_id = saved.openai_responses_compaction_policy_group_id
            updated_at = saved.updated_at

        return ContextCompressionSettingsResponse(
            enabled=enabled,
            llm_policy_group_id=policy_id,
            openai_responses_compaction_policy_group_id=openai_compact_policy_id,
            updated_at=updated_at,
        )

    @router.get("/inner-brain-prompt", response_model=InnerBrainPromptResponse)
    async def get_inner_brain_prompt() -> InnerBrainPromptResponse:
        """获取兼容全文及可独立展示的内脑模板。"""
        from agent_runtime.focus_context.inner_brain_prompt import (
            CONTEXT_COMPACTOR_DEVELOPER_PROMPT,
            CONTEXT_COMPACTOR_SPECIAL_USER_PROMPT,
            CONTEXT_EXTRACTOR_PROMPT,
            CONTEXT_READ_EXTRACTOR_PROMPT,
            INNER_BRAIN_PROMPT,
            PROMPT_VERSION,
        )
        return InnerBrainPromptResponse(
            prompt_text=INNER_BRAIN_PROMPT,
            prompt_version=PROMPT_VERSION,
            sections=[
                InnerBrainPromptSection(tier="t0", variant="default", prompt_text=CONTEXT_EXTRACTOR_PROMPT),
                InnerBrainPromptSection(tier="t1", variant="default", prompt_text=CONTEXT_READ_EXTRACTOR_PROMPT),
                InnerBrainPromptSection(tier="t2", variant="developer", prompt_text=CONTEXT_COMPACTOR_DEVELOPER_PROMPT),
                InnerBrainPromptSection(tier="t2", variant="special_user", prompt_text=CONTEXT_COMPACTOR_SPECIAL_USER_PROMPT),
            ],
        )

    return router
