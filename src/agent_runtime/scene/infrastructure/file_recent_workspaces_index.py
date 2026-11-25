# -*- coding: utf-8 -*-
"""文件系统实现的全局最近工作区索引。

索引文件 ``~/.spread-ai/recent-workspaces.json``，结构：

.. code-block:: json

    {
      "version": 1,
      "workspaces": [
        {
          "workspace_path": "...",
          "project_id": "...",
          "project_name": "...",
          "last_opened_at": "ISO 8601"
        }
      ]
    }

写入使用 tmp + rename 原子替换；读取损坏时降级为空列表（索引丢失不影响项目本身）。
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
from typing import Any, TypeVar

from agent_runtime.file_io import (
    AtomicWriteOptions, CallContext, CanonicalPathLockRegistry, FileIoService, FileUpdatePlan,
    NotRegularFileError, canonical_path_key, open_shared_reader, replace_file,
)
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.scene.recent_workspaces import RecentWorkspaceEntry

logger = logging.getLogger(__name__)
_T = TypeVar('_T')
_CONTEXT = CallContext(caller_id='scene.recent')
_WRITE_OPTIONS = AtomicWriteOptions(mode=0o600)


class FileRecentWorkspacesIndex:
    """``~/.spread-ai/recent-workspaces.json`` 文件系统实现。

    通过 accessor 函数注入索引文件路径，支持配置热更新。
    """

    def __init__(self, index_path_accessor: Callable[[], str], file_io_service: FileIoService | None = None) -> None:
        self._index_path_accessor = index_path_accessor
        self._file_io = file_io_service
        self._writers = CanonicalPathLockRegistry() if file_io_service is None else None

    def _standalone(self) -> CanonicalPathLockRegistry:
        if self._writers is None:
            raise RuntimeError('Hosted recent index access requires the async repository API')
        return self._writers

    def list(self) -> list[RecentWorkspaceEntry]:
        """读取已发布的一版并按最近打开倒序，不等尚未发布的写者。"""
        self._standalone()
        path: Path | None = None
        try:
            path = self._path()
            return _recent_first(self._load(path))
        except (OSError, NotRegularFileError, TypeError, ValueError) as exc:
            logger.warning("读取 recent-workspaces 索引失败 path=%s err=%s", path, exc)
            return []

    async def alist(self) -> list[RecentWorkspaceEntry]:
        if self._file_io is None:
            return await monitored_to_thread(self.list, caller='scene', operation='scene.recent.list',
                                             pool=BlockingPool.FILE_RESOURCE)
        path = None
        try:
            path = self._path()
            decode = partial(self._decode, path)
            return await self._file_io.read_decoded(path, lambda data: _recent_first(decode(data)), ctx=_CONTEXT)
        except FileNotFoundError:
            return []
        except (OSError, NotRegularFileError, TypeError, ValueError) as exc:
            # 只对展示降级；写者若未能读取旧版本，不能拿空列表覆盖它。
            logger.warning("读取 recent-workspaces 索引失败 path=%s err=%s", path, exc)
            return []

    def _write_target(self) -> tuple[Path, str]:
        # 配置可热更新。一次读改写只取一次路径；真实路径解析可能访问磁盘。
        self._standalone()
        path = self._path()
        return path, canonical_path_key(path)

    def put(self, entry: RecentWorkspaceEntry) -> None:
        path, key = self._write_target()
        with self._standalone().lease(key):
            self._put_owned(path, entry)

    async def aput(self, entry: RecentWorkspaceEntry) -> None:
        if self._file_io is not None:
            await self._host_update(lambda old: FileUpdatePlan(None, self._encode(_upsert(old, entry))))
            return
        path, key = await monitored_to_thread(
            self._write_target, caller='scene', operation='scene.recent.resolve', pool=BlockingPool.FILE_RESOURCE,
        )
        submit = partial(monitored_to_thread, caller='scene', operation='scene.recent.put',
                         pool=BlockingPool.FILE_RESOURCE)
        await self._standalone().run_in_worker(key, submit, partial(self._put_owned, path, entry))

    def _put_owned(self, path: Path, entry: RecentWorkspaceEntry) -> None:
        self._save(path, _upsert(self._load(path), entry))

    async def aremove(self, workspace_path: str) -> bool:
        if self._file_io is None:
            path, key = await monitored_to_thread(self._write_target, caller='scene', operation='scene.recent.resolve',
                                                 pool=BlockingPool.FILE_RESOURCE)
            submit = partial(monitored_to_thread, caller='scene', operation='scene.recent.remove',
                             pool=BlockingPool.FILE_RESOURCE)
            return await self._standalone().run_in_worker(key, submit, partial(self._remove_owned, path, workspace_path))

        def plan(entries: list[RecentWorkspaceEntry]) -> FileUpdatePlan[bool]:
            filtered = _without(entries, workspace_path)
            return FileUpdatePlan(False) if len(filtered) == len(entries) else FileUpdatePlan(True, self._encode(filtered))

        return await self._host_update(plan)

    async def _host_update(self, change: Callable[[list[RecentWorkspaceEntry]], FileUpdatePlan[_T]]) -> _T:
        assert self._file_io is not None
        path = self._path()
        return await self._file_io.atomic_update(
            path, lambda p, src: change(self._decode(p, src.read())), on_missing=lambda _: change([]),
            replace_entry=True, options=_WRITE_OPTIONS, ctx=_CONTEXT,
        )

    def remove(self, workspace_path: str) -> bool:
        """按 workspace_path 删除；幂等。"""
        path, key = self._write_target()
        with self._standalone().lease(key):
            return self._remove_owned(path, workspace_path)

    def _remove_owned(self, path: Path, workspace_path: str) -> bool:
        entries = self._load(path)
        filtered = _without(entries, workspace_path)
        if len(filtered) == len(entries):
            return False
        self._save(path, filtered)
        return True

    # ── 内部 ───────────────────────────────────────────────────────

    @staticmethod
    def _load(path: Path) -> list[RecentWorkspaceEntry]:
        try:
            source = open_shared_reader(path, regular_only=True)
        except FileNotFoundError:
            return []
        with source:
            return FileRecentWorkspacesIndex._decode(path, source.read())

    @staticmethod
    def _decode(path: Path, content: bytes) -> list[RecentWorkspaceEntry]:
        try:
            raw = content.decode('utf-8')
            data = json.loads(raw) if raw.strip() else {}
            if not isinstance(data, dict):
                raise TypeError('recent-workspaces index must be an object')
            items = data.get('workspaces') or []
            if not isinstance(items, list):
                raise TypeError('recent-workspaces entries must be a list')
            return [_dict_to_entry(item) for item in items]
        except (KeyError, ValueError) as exc:
            logger.warning("读取 recent-workspaces 索引失败 path=%s err=%s", path, exc)
            return []

    @staticmethod
    def _encode(entries: list[RecentWorkspaceEntry]) -> bytes:
        text = json.dumps({'version': 1, 'workspaces': [_entry_to_dict(e) for e in entries]}, ensure_ascii=False, indent=2)
        return text.replace('\n', os.linesep).encode('utf-8')

    @staticmethod
    def _save(path: Path, entries: list[RecentWorkspaceEntry]) -> None:
        """原子写入锁内读取的同一索引文件。"""
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(
            prefix=".recent-",
            suffix=".json.tmp",
            dir=str(path.parent),
        )
        try:
            with os.fdopen(fd, 'wb') as fh:
                fh.write(FileRecentWorkspacesIndex._encode(entries))
                fh.flush()
                os.fsync(fh.fileno())
            replace_file(Path(tmp_name), path)
        except Exception:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise

    def _path(self) -> Path:
        """索引文件绝对路径。"""
        return Path(self._index_path_accessor()).expanduser()


def _recent_first(entries: list[RecentWorkspaceEntry]) -> list[RecentWorkspaceEntry]:
    return sorted(entries, key=lambda e: e.last_opened_at, reverse=True)


def _without(entries: list[RecentWorkspaceEntry], workspace_path: str) -> list[RecentWorkspaceEntry]:
    return [e for e in entries if e.workspace_path != workspace_path]


def _upsert(entries: list[RecentWorkspaceEntry], entry: RecentWorkspaceEntry) -> list[RecentWorkspaceEntry]:
    return [*_without(entries, entry.workspace_path), entry]


def _entry_to_dict(entry: RecentWorkspaceEntry) -> dict[str, Any]:
    return {
        "workspace_path": entry.workspace_path,
        "project_id": entry.project_id,
        "project_name": entry.project_name,
        "last_opened_at": entry.last_opened_at.isoformat(),
    }


def _dict_to_entry(data: dict[str, Any]) -> RecentWorkspaceEntry:
    return RecentWorkspaceEntry(
        workspace_path=data["workspace_path"],
        project_id=data["project_id"],
        project_name=data["project_name"],
        last_opened_at=datetime.fromisoformat(data["last_opened_at"]),
    )
