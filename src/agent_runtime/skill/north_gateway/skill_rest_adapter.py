# -*- coding: utf-8 -*-
"""Skill REST 接入适配。

挂在 /api/skills 路由下。
"""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from agent_runtime.skill.north_gateway.skill_contracts import SkillGateway


# ── 响应模型 ──────────────────────────────────────────────────


class SkillSummaryResponse(BaseModel):
    """Skill 摘要响应，不包含目录路径或正文。"""

    skill_id: str
    name: str
    description: str
    group: str = "default"
    metadata: dict[str, str] = {}


class SkillInfoResponse(BaseModel):
    """Skill 信息响应。"""

    skill_id: str
    name: str
    description: str
    directory_path: str
    license: str | None = None
    compatibility: str | None = None
    metadata: dict[str, str] = {}
    allowed_tools: str | None = None
    group: str = "default"


class RefreshResponse(BaseModel):
    """刷新响应。"""

    message: str
    count: int


class SkillInstallationResponse(BaseModel):
    """内置 Skill 安装/跳过诊断响应。"""

    skill_id: str
    target_path: str
    status: str
    message: str
    version: str | None = None
    source_hash: str | None = None
    changed: bool = False


class SetGroupBody(BaseModel):
    """设置分组请求体。"""

    group: str


class SkillSettingsResponse(BaseModel):
    skills_dir: str
    db_path: str
    updated_at: str | None = None


class SkillSettingsUpdateBody(BaseModel):
    skills_dir: str


class StatusResponse(BaseModel):
    """通用状态响应。"""

    status: str
    message: str


class SkillContentResponse(BaseModel):
    """Skill 内容响应。"""

    skill_id: str
    content: str


# ── 路由工厂 ──────────────────────────────────────────────────


def create_skill_router(gateway: SkillGateway) -> APIRouter:
    """创建 Skill REST 路由。

    Args:
        gateway: Skill 北向网关实例。

    Returns:
        FastAPI APIRouter。
    """
    router = APIRouter()

    @router.get("", response_model=list[dict[str, Any]])
    async def list_skills(summary: bool = False) -> list[dict[str, Any]]:
        """列出所有已发现的 Skill；summary=true 时仅返回摘要元数据。"""
        skills = (await gateway.acatalog_snapshot(include_skills=True)).skills
        if summary:
            return [
                {
                    "skill_id": s.skill_id,
                    "name": s.name,
                    "description": s.description,
                    "group": s.group,
                    "metadata": s.metadata,
                }
                for s in skills
            ]
        return [
            {
                "skill_id": s.skill_id,
                "name": s.name,
                "description": s.description,
                "directory_path": s.directory_path,
                "license": s.license,
                "compatibility": s.compatibility,
                "metadata": s.metadata,
                "allowed_tools": s.allowed_tools,
                "group": s.group,
            }
            for s in skills
        ]

    @router.get("/settings", response_model=SkillSettingsResponse)
    async def get_settings() -> SkillSettingsResponse:
        settings = await gateway.aget_settings()
        return SkillSettingsResponse(
            skills_dir=settings.skills_dir,
            db_path=str(settings.db_path),
            updated_at=settings.updated_at,
        )

    @router.put("/settings", response_model=SkillSettingsResponse)
    async def update_settings(body: SkillSettingsUpdateBody) -> SkillSettingsResponse:
        try:
            settings = await gateway.asave_settings(skills_dir=body.skills_dir)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e)) from e
        return SkillSettingsResponse(
            skills_dir=settings.skills_dir,
            db_path=str(settings.db_path),
            updated_at=settings.updated_at,
        )

    @router.get("/builtin-installation", response_model=list[SkillInstallationResponse])
    async def get_builtin_skill_installation() -> list[dict[str, Any]]:
        """诊断内置 Skill 在当前用户 Skill 仓库中的安装/跳过状态。"""
        return [result.to_dict() for result in await gateway.aensure_builtin_skills()]

    @router.get("/{skill_id}", response_model=SkillInfoResponse)
    async def get_skill(skill_id: str) -> dict[str, Any]:
        """读取指定 Skill 的元数据详情。"""
        try:
            skill = await gateway.aget_skill(skill_id)
        except KeyError as e:
            raise HTTPException(status_code=404, detail=str(e)) from e
        return {
            "skill_id": skill.skill_id,
            "name": skill.name,
            "description": skill.description,
            "directory_path": skill.directory_path,
            "license": skill.license,
            "compatibility": skill.compatibility,
            "metadata": skill.metadata,
            "allowed_tools": skill.allowed_tools,
            "group": skill.group,
        }

    @router.patch("/{skill_id}/group", response_model=StatusResponse)
    async def set_skill_group(skill_id: str, body: SetGroupBody) -> dict[str, Any]:
        """设置指定 Skill 的应用层分组。"""
        await gateway.aset_skill_group(skill_id, body.group)
        return {"status": "success", "message": f"已设置 Skill '{skill_id}' 分组为 '{body.group}'"}

    @router.get("/{skill_id}/content", response_model=SkillContentResponse)
    async def get_skill_content(skill_id: str) -> dict[str, Any]:
        """读取指定 Skill 的 SKILL.md 正文内容（去除 frontmatter）。"""
        try:
            content = await gateway.aget_skill_content(skill_id)
        except KeyError as e:
            raise HTTPException(status_code=404, detail=str(e))
        except FileNotFoundError as e:
            raise HTTPException(status_code=404, detail=str(e))
        return {"skill_id": skill_id, "content": content}

    @router.post("/refresh", response_model=RefreshResponse)
    async def refresh_skills() -> dict[str, Any]:
        """内部/诊断兜底：强制重新扫描 Skill 仓库目录。公共 CLI 不依赖该接口。"""
        await gateway.arefresh()
        skills = (await gateway.acatalog_snapshot(include_skills=True)).skills
        return {"message": "Skill 仓库已重新扫描", "count": len(skills)}

    return router
