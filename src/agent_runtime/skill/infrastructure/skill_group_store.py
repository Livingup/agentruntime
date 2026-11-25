# -*- coding: utf-8 -*-
"""Skill 分组映射存储。

应用层扩展：Skill 标准协议（SKILL.md）不包含分组概念，
本文件负责在独立 YAML 文件中维护 skill_id → group 的映射关系。

存储格式（~/.spread-ai/skill-groups.yaml）：
    skill_id_1: "组名A"
    skill_id_2: "组名B"
"""

from __future__ import annotations

import logging
import os
from collections.abc import Callable
from pathlib import Path

import yaml

from agent_runtime.file_io import AtomicWriteOptions, CallContext, FileIoService, FileUpdatePlan, NotRegularFileError
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread

logger = logging.getLogger(__name__)
_CONTEXT = CallContext('skill_groups')
_WRITE_OPTIONS = AtomicWriteOptions(mode=0o600)


def _decode_groups(raw: bytes) -> dict[str, str]:
    data = yaml.safe_load(raw.decode('utf-8'))
    if data is None:
        return {}
    if not isinstance(data, dict):
        raise yaml.YAMLError('Skill 分组文件应为映射')
    return {str(k): str(v) for k, v in data.items()}


class SkillGroupStore:
    """Skill 分组映射的 YAML 文件存储。

    提供 skill_id → group 的读写能力。
    文件不存在时视为空映射，所有 Skill 默认分组为 'default'。
    """

    DEFAULT_GROUP = "default"

    def __init__(self, group_file_accessor: Callable[[], str], *, file_io_service: FileIoService | None = None) -> None:
        self._group_file_accessor = group_file_accessor
        self._file_io = file_io_service

    def _require_standalone(self) -> None:
        if self._file_io is not None:
            raise RuntimeError('Use the async Skill group API with an injected file service.')

    @property
    def _group_file(self) -> Path:
        """实时获取分组文件路径。"""
        return Path(self._group_file_accessor())

    @staticmethod
    def _load_standalone(path: Path) -> dict[str, str]:
        try:
            return _decode_groups(path.read_bytes())
        except FileNotFoundError:
            return {}

    def get_all(self) -> dict[str, str]:
        self._require_standalone()
        path = self._group_file
        try:
            return self._load_standalone(path)
        except (OSError, UnicodeError, yaml.YAMLError) as exc:
            logger.warning('读取 Skill 分组文件失败: %s (%s)', path, type(exc).__name__)
            return {}

    async def aget_all(self) -> dict[str, str]:
        if self._file_io is None:
            return await monitored_to_thread(self.get_all, operation='skill.groups.read', caller='skill',
                                             pool=BlockingPool.FILE_RESOURCE)
        path = self._group_file
        try:
            return await self._file_io.read_decoded(path, _decode_groups, ctx=_CONTEXT)
        except FileNotFoundError:
            return {}
        except (PermissionError, NotRegularFileError, UnicodeError, yaml.YAMLError) as exc:
            logger.warning('读取 Skill 分组文件失败: %s (%s)', path, type(exc).__name__)
            return {}

    def get_group(self, skill_id: str) -> str:
        """获取指定 Skill 的分组。"""
        return self.get_all().get(skill_id, self.DEFAULT_GROUP)

    @classmethod
    def _updated(cls, groups: dict[str, str], skill_id: str, group: str) -> bytes:
        if group == cls.DEFAULT_GROUP:
            groups.pop(skill_id, None)
        else:
            groups[skill_id] = group
        return yaml.safe_dump(groups, allow_unicode=True, default_flow_style=False, line_break=os.linesep).encode('utf-8')

    def set_group(self, skill_id: str, group: str) -> None:
        self._require_standalone()
        path = self._group_file
        data = self._updated(self._load_standalone(path), skill_id, group)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    async def aset_group(self, skill_id: str, group: str) -> None:
        if self._file_io is None:
            await monitored_to_thread(self.set_group, skill_id, group, operation='skill.groups.set',
                                      caller='skill', pool=BlockingPool.FILE_RESOURCE)
            return
        path = self._group_file

        def edit(raw: bytes | None) -> FileUpdatePlan[None]:
            groups = {} if raw is None else _decode_groups(raw)
            return FileUpdatePlan(None, self._updated(groups, skill_id, group))

        await self._file_io.atomic_update_bytes(path, edit, options=_WRITE_OPTIONS, ctx=_CONTEXT)
