"""进程内工作区路径锁：只串行同一 canonical path，不同路径保持并行。"""
from __future__ import annotations

import os
import threading
from dataclasses import dataclass
from pathlib import Path
from types import TracebackType
from typing import Iterable


def _canonical_path_key(path: Path) -> str:
    resolved = path.expanduser().resolve(strict=False)
    return os.path.normcase(os.path.abspath(os.fspath(resolved)))


@dataclass(slots=True)
class _PathLockEntry:
    key: str
    lock: threading.Lock
    references: int = 0


class WorkspacePathLease:
    """一组已注册路径锁的获取句柄；release 幂等，避免异常路径泄漏引用。"""

    def __init__(self, registry: WorkspacePathLockRegistry, paths: Iterable[Path]) -> None:
        self._registry = registry
        self._keys = sorted({_canonical_path_key(path) for path in paths})
        self._entries: list[_PathLockEntry] = []
        self._acquired: list[_PathLockEntry] = []
        self._visibility_epoch: int | None = None
        self._released = False

    def acquire(self) -> WorkspacePathLease:
        if self._released:
            raise RuntimeError("A released workspace path lease cannot be acquired again.")
        if self._acquired:
            return self
        self._entries, self._visibility_epoch = self._registry._register(self._keys)
        try:
            for entry in self._entries:
                entry.lock.acquire()
                self._acquired.append(entry)
        except BaseException:
            self.release()
            raise
        return self

    def release(self) -> None:
        if self._released:
            return
        self._released = True
        for entry in reversed(self._acquired):
            entry.lock.release()
        self._acquired.clear()
        self._registry._unregister(self._entries, self._visibility_epoch)
        self._entries.clear()
        self._visibility_epoch = None

    def __enter__(self) -> WorkspacePathLease:
        return self.acquire()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.release()


class WorkspacePathLockRegistry:
    """引用计数锁表；等待者与持有者均计数，空闲锁项立即移除。"""

    def __init__(self) -> None:
        self._entries: dict[str, _PathLockEntry] = {}
        self._guard = threading.RLock()
        self._visibility_condition = threading.Condition(self._guard)
        self._write_epoch = 0
        self._active_write_epochs: set[int] = set()

    def lease(self, *paths: Path) -> WorkspacePathLease:
        return WorkspacePathLease(self, paths)

    def _register(self, keys: list[str]) -> tuple[list[_PathLockEntry], int]:
        registered: list[_PathLockEntry] = []
        with self._visibility_condition:
            for key in keys:
                entry = self._entries.get(key)
                if entry is None:
                    entry = _PathLockEntry(key=key, lock=threading.Lock())
                    self._entries[key] = entry
                entry.references += 1
                registered.append(entry)
            self._write_epoch += 1
            self._active_write_epochs.add(self._write_epoch)
            return registered, self._write_epoch

    def _unregister(self, entries: list[_PathLockEntry], visibility_epoch: int | None) -> None:
        with self._visibility_condition:
            for entry in entries:
                entry.references -= 1
                if entry.references == 0 and self._entries.get(entry.key) is entry:
                    self._entries.pop(entry.key, None)
            if visibility_epoch is not None:
                self._active_write_epochs.discard(visibility_epoch)
            self._visibility_condition.notify_all()

    def visibility_snapshot(self) -> int | None:
        """返回需等待的 epoch；无活动写时返回 None。"""
        with self._guard:
            return self._write_epoch if self._active_write_epochs else None

    def wait_for_visibility(self, visibility_epoch: int) -> None:
        """只等待 snapshot 前已接受的写；更晚接受的写不阻塞屏障。"""
        with self._visibility_condition:
            self._visibility_condition.wait_for(
                lambda: not any(epoch <= visibility_epoch for epoch in self._active_write_epochs)
            )

    def snapshot(self) -> dict[str, int]:
        """仅用于诊断和测试，不在文件热路径调用。"""
        with self._guard:
            return {
                "tracked_paths": len(self._entries),
                "references": sum(entry.references for entry in self._entries.values()),
                "accepted_writes": self._write_epoch,
                "active_writes": len(self._active_write_epochs),
            }


_workspace_path_lock_registry = WorkspacePathLockRegistry()


def workspace_path_lease(*paths: Path) -> WorkspacePathLease:
    return _workspace_path_lock_registry.lease(*paths)


def workspace_path_locks(*paths: Path) -> WorkspacePathLease:
    return workspace_path_lease(*paths)


def workspace_write_visibility_snapshot() -> int | None:
    return _workspace_path_lock_registry.visibility_snapshot()


def wait_for_workspace_write_visibility(visibility_epoch: int) -> None:
    _workspace_path_lock_registry.wait_for_visibility(visibility_epoch)
