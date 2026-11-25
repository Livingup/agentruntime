"""进程内工作区路径锁：只串行同一 canonical path，不同路径保持并行。"""
from __future__ import annotations

import asyncio
import threading
from collections.abc import Awaitable, Callable, Iterable, Iterator
from concurrent.futures import Future
from contextlib import AbstractContextManager, contextmanager
from pathlib import Path
from types import TracebackType
from typing import TypeVar

from agent_runtime.file_io import canonical_path_key
from agent_runtime.infrastructure.runtime_resource_stages import ResourceStage, observe_stage

_T = TypeVar('_T')


def _canonical_path_key(path: Path) -> str:
    return canonical_path_key(path)


class WorkspacePathLease:
    """一组已注册路径锁的获取句柄；release 幂等，避免异常路径泄漏引用。"""

    def __init__(self, registry: WorkspacePathLockRegistry, paths: Iterable[Path]) -> None:
        self._registry = registry
        self._keys = tuple(sorted({_canonical_path_key(path) for path in paths}))
        self._ready: Future[None] = Future()
        self._epoch: int | None = None
        self._released = False

    def acquire(self) -> WorkspacePathLease:
        self._registry._register(self)
        try:
            if self._ready.done():
                self._ready.result()
            else:
                with observe_stage(ResourceStage.PATH_WAIT):
                    self._ready.result()
        except BaseException:
            self.release()
            raise
        return self

    async def acquire_async(self) -> WorkspacePathLease:
        self._registry._register(self)
        try:
            if not self._ready.done():
                with observe_stage(ResourceStage.PATH_WAIT):
                    await asyncio.shield(asyncio.wrap_future(self._ready))
        except BaseException:
            self.release()
            raise
        return self

    async def run_in_worker(
        self, submit: Callable[[Callable[[], _T]], Awaitable[_T]], work: Callable[[], _T],
        *, work_stage: ResourceStage = ResourceStage.WRITE_WORK,
    ) -> _T:
        async def submit_guarded(claim: Callable[[], AbstractContextManager[None]]) -> _T:
            def commit() -> _T:
                with claim():
                    return work()
            return await submit(commit)
        return await self.run_with_worker_claim(submit_guarded, work_stage=work_stage)

    async def run_with_worker_claim(
        self, submit: Callable[[Callable[[], AbstractContextManager[None]]], Awaitable[_T]],
        *, work_stage: ResourceStage,
    ) -> _T:
        """Register before queueing; a withdrawn worker may never mutate, a claimed one owns release."""
        await self.acquire_async()
        handoff: Future[None] = Future()

        @contextmanager
        def claim() -> Iterator[None]:
            if not handoff.set_running_or_notify_cancel():
                raise asyncio.CancelledError
            try:
                with observe_stage(work_stage):
                    yield
            finally:
                self.release()
                handoff.set_result(None)

        try:
            return await submit(claim)
        finally:
            if handoff.cancel():
                self.release()

    def release(self) -> None:
        self._registry._unregister(self)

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
        # Dicts preserve FIFO admission order and allow O(1) withdrawal anywhere.
        self._entries: dict[str, dict[WorkspacePathLease, None]] = {}
        self._visible_waiters: dict[Future[None], int] = {}
        self._guard = threading.RLock()
        self._visibility_condition = threading.Condition(self._guard)
        self._write_epoch = 0
        self._active_write_epochs: set[int] = set()

    def lease(self, *paths: Path) -> WorkspacePathLease:
        return WorkspacePathLease(self, paths)

    def _grant_if_head(self, lease: WorkspacePathLease) -> None:
        # Called under the guard. A multi-path request never holds a partial set.
        if not lease._ready.done() and all(next(iter(self._entries[k])) is lease for k in lease._keys):
            lease._ready.set_result(None)

    def _register(self, lease: WorkspacePathLease) -> None:
        with self._guard:
            if lease._released:
                raise RuntimeError('A released workspace path lease cannot be acquired again.')
            if lease._epoch is not None:
                return
            for key in lease._keys:
                self._entries.setdefault(key, {})[lease] = None
            self._write_epoch += 1
            lease._epoch = self._write_epoch
            self._active_write_epochs.add(lease._epoch)
            self._grant_if_head(lease)

    def _unregister(self, lease: WorkspacePathLease) -> None:
        visible = []
        with self._visibility_condition:
            if lease._released:
                return
            lease._released = True
            if lease._epoch is None:
                return
            heads = set()
            for key in lease._keys:
                queue = self._entries[key]
                del queue[lease]
                if queue:
                    heads.add(next(iter(queue)))
                else:
                    del self._entries[key]
            for head in heads:
                self._grant_if_head(head)
            self._active_write_epochs.remove(lease._epoch)
            lease._epoch = None
            if not lease._ready.done():
                lease._ready.cancel()  # cancelled before grant
            if self._visible_waiters:
                oldest = min(self._active_write_epochs, default=self._write_epoch + 1)
                visible = [f for f, epoch in self._visible_waiters.items() if epoch < oldest]
                for f in visible:
                    del self._visible_waiters[f]
            self._visibility_condition.notify_all()
        for f in visible:
            f.set_result(None)

    def visibility_snapshot(self) -> int | None:
        """返回需等待的 epoch；无活动写时返回 None。"""
        with self._guard:
            return self._write_epoch if self._active_write_epochs else None

    def wait_for_visibility(self, visibility_epoch: int) -> None:
        """只等待 snapshot 前已接受的写；更晚接受的写不阻塞屏障。"""
        def visible() -> bool:
            return not any(epoch <= visibility_epoch for epoch in self._active_write_epochs)

        with self._guard:
            if visible():
                return
        with observe_stage(ResourceStage.VISIBILITY_WAIT), self._visibility_condition:
            self._visibility_condition.wait_for(visible)

    async def wait_for_visibility_async(self, epoch: int) -> None:
        with self._guard:
            if not any(active <= epoch for active in self._active_write_epochs):
                return
            ready: Future[None] = Future()
            self._visible_waiters[ready] = epoch
        try:
            with observe_stage(ResourceStage.VISIBILITY_WAIT):
                await asyncio.shield(asyncio.wrap_future(ready))
        finally:
            with self._guard:
                if self._visible_waiters.pop(ready, None) is not None:
                    ready.cancel()

    def snapshot(self) -> dict[str, int]:
        """仅用于诊断和测试，不在文件热路径调用。"""
        with self._guard:
            return {
                "tracked_paths": len(self._entries),
                "references": sum(len(queue) for queue in self._entries.values()),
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


async def await_workspace_write_visibility() -> None:
    registry = _workspace_path_lock_registry
    epoch = registry.visibility_snapshot()
    if epoch is not None:
        await registry.wait_for_visibility_async(epoch)
