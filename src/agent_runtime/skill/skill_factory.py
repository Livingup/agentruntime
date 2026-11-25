# -*- coding: utf-8 -*-
"""Skill 模块依赖装配。"""
from __future__ import annotations

from agent_runtime.file_io import FileIoService
from agent_runtime.skill.builtin_skill_installer import BuiltinSkillInstaller
from agent_runtime.skill.infrastructure.filesystem_skill_repository import (
    FilesystemSkillRepository,
)
from agent_runtime.skill.infrastructure.skill_group_store import SkillGroupStore
from agent_runtime.skill.north_gateway.skill_gateway_impl import SkillGatewayImpl
from agent_runtime.skill.settings_repository import SkillSettingsRepository
from agent_runtime.skill.skill_service import SkillService
from agent_runtime.sqlite_engine import SqliteEngineService


class SkillFactory:
    """Skill 模块工厂。"""

    @staticmethod
    def create(
        *, sqlite_engine: SqliteEngineService | None = None, file_io_service: FileIoService | None = None,
    ) -> SkillGatewayImpl:
        """创建 Skill 北向网关实例。

        配置通过访问器从 ConfigRegistry 实时读取，不存储配置副本。
        装配链路：文件系统仓储 → 领域服务 → 北向网关（+ 分组存储）。
        """
        from agent_runtime.config import ConfigRegistry

        def service_at(root: str) -> SkillService:
            return SkillService(FilesystemSkillRepository(
                skills_dir_accessor=lambda: root,
                file_io_service=file_io_service,
                auto_refresh_enabled_accessor=lambda: ConfigRegistry.instance().skill_service.auto_refresh_enabled,
                snapshot_check_interval_seconds_accessor=lambda: ConfigRegistry.instance().skill_service.snapshot_check_interval_seconds,
            ))

        gateway = SkillGatewayImpl(
            service_at,
            SkillGroupStore(lambda: ConfigRegistry.instance().skill_service.skill_groups_file,
                            file_io_service=file_io_service),
            settings_repository=SkillSettingsRepository(lambda: ConfigRegistry.instance().skill_service.settings_dir,
                                                        sqlite_engine=sqlite_engine),
            default_skills_dir_accessor=lambda: ConfigRegistry.instance().skill_service.skills_dir,
            builtin_skill_installer=BuiltinSkillInstaller(),
            file_io_service=file_io_service,
        )
        if sqlite_engine is None and file_io_service is None:
            gateway.open()
        return gateway
