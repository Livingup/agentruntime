# -*- coding: utf-8 -*-
"""文件系统实现的项目 manifest 仓储。

读写 ``<workspace>/.spread-ai/project.json``。
写入采用 tmp 文件 + ``os.replace`` 保证原子性，避免进程崩溃导致 manifest 损坏。
"""
from __future__ import annotations

import json
import logging
import os
import tempfile
from collections.abc import Callable
from datetime import datetime
from functools import partial
from pathlib import Path
from typing import Any

from agent_runtime.file_io import (
    AtomicWriteOptions, CallContext, CanonicalPathLockRegistry, FileIoService, FileUpdatePlan,
    canonical_path_key, open_shared_reader, replace_file,
)
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.scene.project import Project

logger = logging.getLogger(__name__)
_CONTEXT = CallContext(caller_id='scene.manifest')
_WRITE_OPTIONS = AtomicWriteOptions(mode=0o600)

# 项目隐藏目录名，与 ``.git`` / ``.vscode`` 等惯例一致，存储项目本地数据。
HIDDEN_DIR_NAME = ".spread-ai"

# 项目 manifest 文件名（位于隐藏目录内）。
MANIFEST_FILE_NAME = "project.json"


class FileProjectManifestRepository:
    """``<workspace>/.spread-ai/project.json`` 文件系统仓储实现。

    同一仓储内按实际清单路径保护写者。普通读不排队：它读取替换前或替换后的完整版本。
    """

    def __init__(self, file_io_service: FileIoService | None = None) -> None:
        self._file_io = file_io_service
        self._writers = CanonicalPathLockRegistry() if file_io_service is None else None

    def _standalone(self) -> CanonicalPathLockRegistry:
        if self._writers is None:
            raise RuntimeError('Hosted manifest access requires the async repository API')
        return self._writers

    def read(self, workspace_path: str) -> Project | None:
        self._standalone()
        path = self._manifest_path(workspace_path)
        return self._read_project(path, lambda: self._read_fields(path))

    async def aread(self, workspace_path: str) -> Project | None:
        if self._file_io is None:
            return await monitored_to_thread(self.read, workspace_path, caller='scene',
                                             operation='scene.manifest.read', pool=BlockingPool.FILE_RESOURCE)
        path = self._manifest_path(workspace_path)
        try:
            return await self._file_io.read_decoded(path, lambda data: self._read_project(
                path, lambda: self._decode_fields(path, data)), ctx=_CONTEXT)
        except FileNotFoundError:
            return None

    @staticmethod
    def _read_project(path: Path, load: Callable[[], dict[str, Any]]) -> Project | None:
        try:
            fields = load()
            return _dict_to_project(fields) if fields else None
        except (KeyError, ValueError, TypeError) as exc:
            logger.warning("读取 project manifest 失败 path=%s err=%s", path, exc)
            return None

    @staticmethod
    def _read_fields(path: Path) -> dict[str, Any]:
        try:
            source = open_shared_reader(path, regular_only=True)
        except FileNotFoundError:
            return {}
        with source:
            return FileProjectManifestRepository._decode_fields(path, source.read())

    @staticmethod
    def _decode_fields(path: Path, data: bytes) -> dict[str, Any]:
        try:
            text = data.decode('utf-8-sig')
            fields = json.loads(text) if text.strip() else {}
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(f'项目清单损坏，已保留原文件: {path}') from exc
        return fields if isinstance(fields, dict) else {}

    def open_or_create(self, workspace_path: str, *, default_name: str, new_id: Callable[[], str]) -> Project:
        path = self._manifest_path(workspace_path)
        with self._standalone().lease(canonical_path_key(path)):
            return self._open_owned(path, default_name, new_id)

    async def aopen_or_create(self, workspace_path: str, *, default_name: str, new_id: Callable[[], str]) -> Project:
        path = self._manifest_path(workspace_path)
        if self._file_io is not None:
            return await self._host_update(path, lambda fields: self._opened(fields, default_name, new_id))
        return await self._write_async(path, partial(self._open_owned, path, default_name, new_id))

    def _open_owned(self, path: Path, default_name: str, new_id: Callable[[], str]) -> Project:
        fields = self._read_fields(path)
        project = self._opened(fields, default_name, new_id)
        self._publish(path, project, fields)
        return project

    @staticmethod
    def _opened(fields: dict[str, Any], default_name: str, new_id: Callable[[], str]) -> Project:
        ident = fields.get('project_id')
        name = fields.get('name')
        return Project(
            project_id=ident if isinstance(ident, str) and ident.strip() else new_id(),
            name=name if isinstance(name, str) and name.strip() else default_name,
            created_at=_optional_timestamp(fields.get('created_at')),
            metadata=fields['metadata'] if isinstance(fields.get('metadata'), dict) else {},
        ).touch_opened()

    def mutate(self, workspace_path: str, transform: Callable[[Project | None], Project]) -> Project:
        path = self._manifest_path(workspace_path)
        with self._standalone().lease(canonical_path_key(path)):
            return self._mutate_owned(path, transform)

    async def amutate(self, workspace_path: str, transform: Callable[[Project | None], Project]) -> Project:
        path = self._manifest_path(workspace_path)
        if self._file_io is not None:
            return await self._host_update(path, lambda fields: transform(self._existing(path, fields)))
        return await self._write_async(path, partial(self._mutate_owned, path, transform))

    def _mutate_owned(self, path: Path, transform: Callable[[Project | None], Project]) -> Project:
        fields = self._read_fields(path)
        project = transform(self._existing(path, fields))
        self._publish(path, project, fields)
        return project

    @staticmethod
    def _existing(path: Path, fields: dict[str, Any]) -> Project | None:
        try:
            return _dict_to_project(fields) if fields else None
        except (KeyError, ValueError, TypeError) as exc:
            raise ValueError(f'项目清单损坏，已保留原文件: {path}') from exc

    async def _host_update(self, path: Path, change: Callable[[dict[str, Any]], Project]) -> Project:
        assert self._file_io is not None

        def plan(fields: dict[str, Any]) -> FileUpdatePlan[Project]:
            project = change(fields)
            return FileUpdatePlan(project, _project_bytes(project, fields))

        return await self._file_io.atomic_update(
            path, lambda p, src: plan(self._decode_fields(p, src.read())), on_missing=lambda _: plan({}),
            replace_entry=True, options=_WRITE_OPTIONS, ctx=_CONTEXT,
        )

    async def _write_async(self, path: Path, work: Callable[[], Project]) -> Project:
        # Resolving aliases can touch disk. The short lookup must not hold a worker while waiting to write.
        key = await monitored_to_thread(canonical_path_key, path, caller='scene',
                                        operation='scene.manifest.resolve', pool=BlockingPool.FILE_RESOURCE)
        submit = partial(monitored_to_thread, caller='scene', operation='scene.manifest.write',
                         pool=BlockingPool.FILE_RESOURCE)
        return await self._standalone().run_in_worker(key, submit, work)

    def write(self, workspace_path: str, project: Project) -> None:
        path = self._manifest_path(workspace_path)
        with self._standalone().lease(canonical_path_key(path)):
            self._publish(path, project)

    @staticmethod
    def _publish(path: Path, project: Project, previous: dict[str, Any] | None = None) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix='.project-', suffix='.json.tmp', dir=path.parent)
        try:
            with os.fdopen(fd, 'wb') as fh:
                fh.write(_project_bytes(project, previous))
                fh.flush()
                os.fsync(fh.fileno())
            replace_file(Path(tmp_name), path)
        finally:
            Path(tmp_name).unlink(missing_ok=True)

    def exists(self, workspace_path: str) -> bool:
        """判断 manifest 文件是否存在。"""
        self._standalone()
        return self._manifest_path(workspace_path).exists()

    def delete(self, workspace_path: str) -> bool:
        """删除 manifest 文件；幂等。"""
        path = self._manifest_path(workspace_path)
        with self._standalone().lease(canonical_path_key(path)):
            try:
                path.unlink()
            except FileNotFoundError:
                return False
            return True

    def _manifest_path(self, workspace_path: str) -> Path:
        """``<workspace>/.spread-ai/project.json`` 的绝对路径。"""
        return Path(workspace_path).expanduser() / HIDDEN_DIR_NAME / MANIFEST_FILE_NAME


def _optional_timestamp(value: Any) -> datetime | None:
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value)
        except ValueError:
            pass
    return None


def _project_bytes(project: Project, previous: dict[str, Any] | None) -> bytes:
    text = json.dumps({**(previous or {}), **_project_to_dict(project)}, ensure_ascii=False, indent=2)
    return text.replace('\n', os.linesep).encode('utf-8')


def _project_to_dict(project: Project) -> dict[str, Any]:
    """Project 实体 -> JSON 可序列化 dict。"""
    return {
        "version": 1,
        "project_id": project.project_id,
        "name": project.name,
        "created_at": project.created_at.isoformat(),
        "last_opened_at": project.last_opened_at.isoformat(),
        "metadata": dict(project.metadata),
    }


def _dict_to_project(data: dict[str, Any]) -> Project:
    """JSON dict -> Project 实体。"""
    return Project(
        project_id=data["project_id"],
        name=data["name"],
        created_at=datetime.fromisoformat(data["created_at"]),
        last_opened_at=datetime.fromisoformat(data["last_opened_at"]),
        metadata=dict(data.get("metadata") or {}),
    )
