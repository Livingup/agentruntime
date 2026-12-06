# -*- coding: utf-8 -*-
"""Skill 北向网关契约 — Protocol + DTO。

定义 skill 模块对外暴露的接口形状和数据模型。
外部调用方（Agent 定义模块、CLI adapter、REST adapter）只依赖此契约。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

from agent_runtime.skill.builtin_skill_installer import BuiltinSkillInstallResult

if TYPE_CHECKING:
    from agent_runtime.skill.settings_repository import SkillRuntimeSettings


# ══════════════════════════════════════════
# DTO — 北向网关数据传输对象
# ══════════════════════════════════════════


@dataclass(frozen=True)
class SkillInfo:
    """Skill 信息 DTO — 完整元数据 + 目录路径 + 应用层分组。"""

    skill_id: str
    name: str
    description: str
    directory_path: str
    license: str | None = None
    compatibility: str | None = None
    metadata: dict[str, str] = field(default_factory=dict)
    allowed_tools: str | None = None
    group: str = "default"
    """应用层分组标签（非 Skill 标准协议字段）。"""


@dataclass(frozen=True, slots=True)
class SkillCatalogSnapshot:
    """The selected root and optional metadata from that same root (never Skill bodies)."""

    skills_dir: str
    skills: tuple[SkillInfo, ...] = ()


# ══════════════════════════════════════════
# Gateway Protocol — 北向网关契约
# ══════════════════════════════════════════


class SkillGateway(Protocol):
    """Skill 模块北向网关契约。

    所有外部调用方通过此 Protocol 使用 Skill 模块能力。
    """

    async def aget_settings(self) -> SkillRuntimeSettings: ...

    async def asave_settings(self, *, skills_dir: str) -> SkillRuntimeSettings: ...

    async def acatalog_snapshot(self, *, include_skills: bool) -> SkillCatalogSnapshot: ...

    async def aget_skill(self, skill_id: str) -> SkillInfo: ...

    async def aset_skill_group(self, skill_id: str, group: str) -> None: ...

    async def aget_skill_content(self, skill_id: str) -> str: ...

    async def aensure_builtin_skills(self) -> list[BuiltinSkillInstallResult]: ...

    async def arefresh(self) -> None: ...

    async def aclose(self) -> None: ...

    def close(self) -> None: ...

    def list_skills(self) -> list[SkillInfo]:
        """列出所有已发现的 Skill（完整元数据 + 目录路径 + 应用层分组）。"""
        ...

    def get_skill(self, skill_id: str) -> SkillInfo:
        """根据 skill_id 获取 Skill 元数据详情。"""
        ...

    def refresh(self) -> None:
        """内部/诊断用途：强制重新扫描 Skill 仓库目录。公共 CLI 不依赖该能力。"""
        ...

    def get_settings(self):
        """读取 Skill 用户设置。"""
        ...

    def save_settings(self, *, skills_dir: str):
        """保存 Skill 用户设置。"""
        ...

    def settings_db_path(self) -> Path:
        """读取 Skill 用户设置数据库路径。"""
        ...

    def ensure_builtin_skills(self, skills_dir: str | None = None) -> list[BuiltinSkillInstallResult]:
        """幂等安装/跳过 Runtime 随包内置 Skill，并返回诊断信息。"""
        ...

    def set_skill_group(self, skill_id: str, group: str) -> None:
        """设置指定 Skill 的应用层分组。

        Args:
            skill_id: Skill 唯一标识。
            group: 分组名称，传入 'default' 恢复默认分组。
        """
        ...

    def get_skill_content(self, skill_id: str) -> str:
        """读取指定 Skill 的 SKILL.md 正文内容（去除 frontmatter）。

        Args:
            skill_id: Skill 唯一标识。

        Returns:
            SKILL.md 的 Markdown 正文部分。

        Raises:
            KeyError: Skill 不存在。
            FileNotFoundError: SKILL.md 文件不存在。
        """
        ...
