# -*- coding: utf-8 -*-
"""Skill 北向网关实现。"""
from __future__ import annotations

import time
from collections.abc import Callable
from pathlib import Path
from threading import RLock
from typing import TypeVar

from agent_runtime.file_io import CallContext, FileIoService
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread

from agent_runtime.skill.builtin_skill_installer import (
    BUILTIN_CONFIG_MANAGEMENT_SKILL_ID,
    BuiltinSkillInstaller,
    BuiltinSkillInstallResult,
)
from agent_runtime.skill.infrastructure.skill_group_store import SkillGroupStore
from agent_runtime.skill.north_gateway.skill_contracts import SkillCatalogSnapshot, SkillInfo
from agent_runtime.skill.settings_repository import SkillRuntimeSettings, SkillSettingsRepository
from agent_runtime.skill.skill_service import SkillService


_T = TypeVar('_T')


async def _assets(operation: str, fn: Callable[..., _T], /, *args, **kwargs) -> _T:
    return await monitored_to_thread(fn, *args, **kwargs, operation=operation, caller='skill_catalog',
                                     pool=BlockingPool.FILE_RESOURCE)


class SkillGatewayImpl:
    """Skill 北向网关实现。

    将领域服务的返回值转换为北向网关 DTO，
    并合并应用层分组信息（来自 SkillGroupStore）。
    """

    def __init__(
        self,
        service_for_directory: Callable[[str], SkillService],
        group_store: SkillGroupStore,
        *,
        settings_repository: SkillSettingsRepository,
        default_skills_dir_accessor: Callable[[], str],
        builtin_skill_installer: BuiltinSkillInstaller,
        file_io_service: FileIoService | None = None,
    ) -> None:
        self._file_io = file_io_service
        self._build_index = service_for_directory
        self._index: tuple[str, SkillService] | None = None
        self._index_lock = RLock()
        self._group_store = group_store
        self._settings_repository = settings_repository
        self._default_skills_dir_accessor = default_skills_dir_accessor
        self._builtin_skill_installer = builtin_skill_installer
        self._builtin_skill_ensure_lock = RLock()
        self._builtin_skill_last_ensured_at = 0.0
        self._builtin_skill_last_skills_dir: str | None = None

    def _service_at(self, root: str, *, rescan: bool = False) -> SkillService:
        # A worker gets an index bound to its captured root. A later PUT cannot
        # redirect its in-flight scan. Auto-refresh still applies within that root.
        stale_service: SkillService | None = None
        with self._index_lock:
            if self._index is None or self._index[0] != root:
                stale_service = self._index[1] if self._index is not None else None
                service = self._build_index(root)  # Host construction is memory-only.
                self._index = (root, service)
                if stale_service is None:
                    return service
            else:
                service = self._index[1]
        if stale_service is not None:
            stale_service.close()
            return service
        if rescan:
            service.refresh()
        return service

    def close(self) -> None:
        """关闭当前激活的 Skill 目录监听器。"""
        with self._index_lock:
            current = self._index
            self._index = None
        if current is not None:
            current[1].close()

    async def aclose(self) -> None:
        """异步释放当前激活的 Skill 目录监听器。"""
        with self._index_lock:
            current = self._index
            self._index = None
        if current is not None:
            await asyncio.to_thread(current[1].close)

    def get_settings(self) -> SkillRuntimeSettings:
        return self._settings_repository.get_settings(default_skills_dir=self._default_skills_dir_accessor())

    async def aget_settings(self) -> SkillRuntimeSettings:
        return await self._settings_repository.aget_settings(default_skills_dir=self._default_skills_dir_accessor())

    def open(self) -> None:
        self._install_at(self.get_settings().skills_dir, force=True, rescan=True)

    async def aopen(self) -> None:
        root = (await self.aget_settings()).skills_dir
        await self._ainstall_at(root, force=True, rescan=True)

    def save_settings(self, *, skills_dir: str) -> SkillRuntimeSettings:
        settings = self._settings_repository.save_settings(skills_dir=skills_dir)
        self._install_at(settings.skills_dir, force=True, rescan=True)
        return settings

    async def asave_settings(self, *, skills_dir: str) -> SkillRuntimeSettings:
        settings = await self._settings_repository.asave_settings(skills_dir=skills_dir)
        await self._ainstall_at(settings.skills_dir, force=True, rescan=True)
        return settings

    def settings_db_path(self) -> Path:
        return self._settings_repository.db_path()

    def list_skills(self) -> list[SkillInfo]:
        return self._list_at(self.get_settings().skills_dir, self._group_store.get_all())

    async def acatalog_snapshot(self, *, include_skills: bool) -> SkillCatalogSnapshot:
        root = (await self.aget_settings()).skills_dir
        if not include_skills:
            return SkillCatalogSnapshot(root)
        groups = await self._group_store.aget_all()
        if self._file_io is None:
            items = await _assets('skill.assets.list', self._list_at, root, groups)
        else:
            service = self._service_at(root)
            await self._ainstall_at(root, service=service)
            items = [self._to_skill_info(item, groups) for item in await service.alist_skills()]
        return SkillCatalogSnapshot(root, tuple(items))

    def _list_at(self, root: str, groups: dict[str, str]) -> list[SkillInfo]:
        self._install_at(root)
        return [self._to_skill_info(item, groups) for item in self._service_at(root).list_skills()]

    def get_skill(self, skill_id: str) -> SkillInfo:
        item = self._metadata_at(self.get_settings().skills_dir, skill_id)
        return self._to_skill_info(item, self._group_store.get_all())

    async def aget_skill(self, skill_id: str) -> SkillInfo:
        root = (await self.aget_settings()).skills_dir
        if self._file_io is None:
            item = await _assets('skill.assets.get', self._metadata_at, root, skill_id)
        else:
            service = self._service_at(root)
            await self._ainstall_at(root, service=service)
            item = await service.aget_skill(skill_id)
        return self._to_skill_info(item, await self._group_store.aget_all())

    def _metadata_at(self, root: str, skill_id: str) -> dict[str, object]:
        self._install_at(root)
        return self._service_at(root).get_skill(skill_id)

    def refresh(self) -> None:
        self._service_at(self.get_settings().skills_dir, rescan=True)

    async def arefresh(self) -> None:
        root = (await self.aget_settings()).skills_dir
        if self._file_io is None:
            await _assets('skill.assets.refresh', self._service_at, root, rescan=True)
        else:
            await self._service_at(root).arefresh()

    def ensure_builtin_skills(self, skills_dir: str | None = None, *, force: bool = False) -> list[BuiltinSkillInstallResult]:
        root = skills_dir if skills_dir is not None else self.get_settings().skills_dir
        return self._install_at(root, force=force)

    async def aensure_builtin_skills(self) -> list[BuiltinSkillInstallResult]:
        return await self._ainstall_at((await self.aget_settings()).skills_dir)

    async def _ainstall_at(self, root: str, *, service: SkillService | None = None,
                           force: bool = False, rescan: bool = False) -> list[BuiltinSkillInstallResult]:
        if self._file_io is None:
            return await _assets('skill.assets.ensure', self._install_at, root, force=force, rescan=rescan)
        if service is None:
            service = self._service_at(root)
        if (not force and self._builtin_skill_last_skills_dir == root
                and time.monotonic() - self._builtin_skill_last_ensured_at < 1.0):
            try:
                await service.aget_skill(BUILTIN_CONFIG_MANAGEMENT_SKILL_ID)
            except KeyError:
                pass
            else:
                return []
        # Installation is independent of the catalog; never scan from the installer worker.
        results = await _assets('skill.assets.install', self._builtin_skill_installer.install_all, root)
        if rescan or any(result.changed for result in results):
            await service.arefresh()
        self._builtin_skill_last_skills_dir = root
        self._builtin_skill_last_ensured_at = time.monotonic()
        return results

    def _install_at(self, root: str, *, force: bool = False, rescan: bool = False) -> list[BuiltinSkillInstallResult]:
        if self._file_io is not None:
            raise RuntimeError('Use the async catalog API with an injected file service.')
        with self._builtin_skill_ensure_lock:
            if (not force and self._builtin_skill_last_skills_dir == root
                    and time.monotonic() - self._builtin_skill_last_ensured_at < 1.0):
                try:
                    self._service_at(root).get_skill(BUILTIN_CONFIG_MANAGEMENT_SKILL_ID)
                except KeyError:
                    pass  # missing despite the throttle; try the installer
                else:
                    return []
            results = self._builtin_skill_installer.install_all(root)
            self._builtin_skill_last_skills_dir = root
            self._builtin_skill_last_ensured_at = time.monotonic()
            if rescan or any(result.changed for result in results):
                self._service_at(root, rescan=True)
            return results

    def set_skill_group(self, skill_id: str, group: str) -> None:
        """设置指定 Skill 的应用层分组。"""
        self._group_store.set_group(skill_id, group)

    async def aset_skill_group(self, skill_id: str, group: str) -> None:
        await self._group_store.aset_group(skill_id, group)

    def get_skill_content(self, skill_id: str) -> str:
        """独立装配的同步读；宿主调用异步入口。"""
        if self._file_io is not None:
            raise RuntimeError('Use aget_skill_content with an injected file service.')
        return self._content_at(self.get_settings().skills_dir, skill_id)

    async def aget_skill_content(self, skill_id: str) -> str:
        root = (await self.aget_settings()).skills_dir
        if self._file_io is None:
            return await _assets('skill.assets.content', self._content_at, root, skill_id)
        target = await self._service_at(root).aget_skill(skill_id)
        path = Path(target['directory_path']) / 'SKILL.md'
        try:
            return await self._file_io.read_decoded(path, _decode_skill_body, ctx=CallContext('skill_content'))
        except FileNotFoundError as exc:
            raise FileNotFoundError(f'SKILL.md 不存在: {path}') from exc

    def _content_path(self, root: str, skill_id: str) -> Path:
        target = self._service_at(root).get_skill(skill_id)
        return Path(target['directory_path']) / 'SKILL.md'

    def _content_at(self, root: str, skill_id: str) -> str:
        skill_md = self._content_path(root, skill_id)
        if not skill_md.exists():
            raise FileNotFoundError(f"SKILL.md 不存在: {skill_md}")

        content = skill_md.read_text(encoding="utf-8")
        return _strip_frontmatter(content)

    @staticmethod
    def _to_skill_info(item: dict[str, object], groups: dict[str, str]) -> SkillInfo:
        skill_id = str(item["skill_id"])
        return SkillInfo(
            skill_id=skill_id,
            name=str(item["name"]),
            description=str(item["description"]),
            directory_path=str(item["directory_path"]),
            license=item.get("license") if isinstance(item.get("license"), str) else None,
            compatibility=item.get("compatibility") if isinstance(item.get("compatibility"), str) else None,
            metadata=item.get("metadata", {}) if isinstance(item.get("metadata", {}), dict) else {},
            allowed_tools=item.get("allowed_tools") if isinstance(item.get("allowed_tools"), str) else None,
            group=groups.get(skill_id, SkillGroupStore.DEFAULT_GROUP),
        )


def _decode_skill_body(raw: bytes) -> str:
    # Match Path.read_text(encoding='utf-8', newline=None), including lone CR.
    return _strip_frontmatter(raw.decode('utf-8').replace('\r\n', '\n').replace('\r', '\n'))


def _strip_frontmatter(content: str) -> str:
    """去除 Markdown 文件开头的 YAML frontmatter，返回正文部分。"""
    stripped = content.lstrip()
    if not stripped.startswith("---"):
        return content

    after_first = stripped[3:]
    if after_first.startswith("\n"):
        after_first = after_first[1:]
    elif after_first.startswith("\r\n"):
        after_first = after_first[2:]
    else:
        return content

    end_idx = after_first.find("\n---")
    if end_idx == -1:
        return content

    # 跳过 '---' 行及其后的换行
    body = after_first[end_idx + 4:]
    if body.startswith("\n"):
        body = body[1:]
    elif body.startswith("\r\n"):
        body = body[2:]
    return body
