"""Lock-free, single-flight, bounded background OSS uploader for deferred tool/LLM media."""
from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterable
from contextlib import suppress
from dataclasses import dataclass, field
import logging
from threading import Event
import time
from typing import Any

from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry

logger = logging.getLogger(__name__)

_DEFAULT_MAX_CONCURRENT_UPLOADS = 2
_DEFAULT_MAX_PENDING_UPLOADS = 64


class FileResourceCancelledError(RuntimeError):
    pass


@dataclass(slots=True)
class _DeferredUploadEntry:
    resource_id: str
    local_storage_path: str
    mime_type: str
    fallback_service: Any
    cancel_event: Event = field(default_factory=Event)
    released: bool = False
    deleted: bool = False
    task: asyncio.Task[None] | None = None


class DeferredObjectStorageUploader:
    """进程内有界、单飞去重、无锁传输的后台 OSS 补传协调器。"""

    def __init__(
        self,
        *,
        max_concurrent: int = _DEFAULT_MAX_CONCURRENT_UPLOADS,
        max_pending: int = _DEFAULT_MAX_PENDING_UPLOADS,
    ) -> None:
        self._max_concurrent = max(1, int(max_concurrent))
        self._max_pending = max(1, int(max_pending))
        self._entries: dict[str, _DeferredUploadEntry] = {}
        self._loop: asyncio.AbstractEventLoop | None = None
        self._semaphore: asyncio.Semaphore | None = None
        self._service_resolver: Callable[[], Any] | None = None
        self._closing = False

    def bind_service_resolver(self, resolver: Callable[[], Any] | None) -> None:
        self._service_resolver = resolver

    def active_resource_ids(self) -> tuple[str, ...]:
        return tuple(self._entries.keys())

    def has_pending(self, resource_id: str) -> bool:
        return resource_id in self._entries

    def _ensure_loop_state(self) -> tuple[asyncio.AbstractEventLoop, asyncio.Semaphore]:
        loop = asyncio.get_running_loop()
        if self._loop is not loop or self._semaphore is None:
            if self._loop is not None and not self._loop.is_closed():
                raise RuntimeError("DeferredObjectStorageUploader must run on the owning application loop.")
            self._loop = loop
            self._semaphore = asyncio.Semaphore(self._max_concurrent)
            self._closing = False
        return loop, self._semaphore

    def _resolve_service(self, entry: _DeferredUploadEntry) -> Any:
        if self._service_resolver is not None:
            return self._service_resolver()
        return entry.fallback_service

    def schedule(
        self,
        resource_id: str,
        local_storage_path: str,
        mime_type: str,
        *,
        service: Any,
    ) -> bool:
        if self._closing:
            return False
        self._ensure_loop_state()
        existing = self._entries.get(resource_id)
        if existing is not None:
            if not existing.deleted and not existing.cancel_event.is_set():
                existing.released = False
            return True
        if len(self._entries) >= self._max_pending:
            logger.warning(
                "后台 OSS 补传队列已满，保留本地缓存降级使用: resource_id=%s pending=%d limit=%d",
                resource_id,
                len(self._entries),
                self._max_pending,
            )
            return False
        entry = _DeferredUploadEntry(
            resource_id=resource_id,
            local_storage_path=local_storage_path,
            mime_type=mime_type,
            fallback_service=service,
        )
        self._entries[resource_id] = entry
        entry.task = get_runtime_task_registry().create_task(
            self._run_upload(entry),
            task_name=f"file-resource-deferred-oss-{resource_id[:12]}",
            owner_type="file_resource",
            owner_id=resource_id,
            task_class="deferred_oss_upload",
            diagnostic_context={"resource_id": resource_id, "mime_type": mime_type},
        )
        return True

    def schedule_threadsafe(
        self,
        resource_id: str,
        local_storage_path: str,
        mime_type: str,
        *,
        service: Any,
    ) -> bool:
        if self._closing:
            return False
        loop = self._loop
        if loop is None or loop.is_closed() or not loop.is_running():
            return False
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is loop:
            return self.schedule(resource_id, local_storage_path, mime_type, service=service)
        with suppress(RuntimeError):
            loop.call_soon_threadsafe(
                self._schedule_from_callback,
                resource_id,
                local_storage_path,
                mime_type,
                service,
            )
            return True
        return False

    def _schedule_from_callback(
        self,
        resource_id: str,
        local_storage_path: str,
        mime_type: str,
        service: Any,
    ) -> None:
        self.schedule(resource_id, local_storage_path, mime_type, service=service)

    def notify_bound(self, resource_ids: Iterable[str]) -> None:
        for rid in resource_ids:
            entry = self._entries.get(rid)
            if entry is not None and not entry.deleted:
                entry.released = False

    def notify_released(self, resource_ids: Iterable[str]) -> None:
        for rid in resource_ids:
            entry = self._entries.get(rid)
            if entry is not None:
                entry.released = True
                entry.cancel_event.set()

    def notify_deleted(self, resource_ids: Iterable[str]) -> None:
        for rid in resource_ids:
            entry = self._entries.get(rid)
            if entry is not None:
                entry.deleted = True
                entry.cancel_event.set()

    async def await_idle(self) -> None:
        """Wait for all currently scheduled deferred uploads to settle (primarily for tests)."""
        while self._entries:
            tasks = [entry.task for entry in self._entries.values() if entry.task is not None and not entry.task.done()]
            if not tasks:
                break
            await asyncio.gather(*tasks, return_exceptions=True)

    async def aclose(self, timeout: float = 5.0) -> None:
        self._closing = True
        tasks: list[asyncio.Task[None]] = []
        for entry in list(self._entries.values()):
            entry.cancel_event.set()
            if entry.task is not None and not entry.task.done():
                tasks.append(entry.task)
        if tasks:
            _done, pending = await asyncio.wait(tasks, timeout=max(0.1, float(timeout)))
            if pending:
                registry = get_runtime_task_registry()
                for task in pending:
                    registry.cancel(
                        task,
                        message="deferred oss uploader shutdown",
                        diagnostic_context={"component": "file_resource", "phase": "shutdown"},
                    )
                await asyncio.gather(*pending, return_exceptions=True)
        self._entries.clear()

    async def _run_upload(self, entry: _DeferredUploadEntry) -> None:
        rid = entry.resource_id
        try:
            _, semaphore = self._ensure_loop_state()
            async with semaphore:
                if self._closing or entry.deleted or entry.released or entry.cancel_event.is_set():
                    return
                svc = self._resolve_service(entry)
                if not svc._is_object_storage_configured():
                    return
                try:
                    content = await svc._local_storage.aread_resource_content(entry.local_storage_path)
                except FileNotFoundError:
                    return

                if self._closing or entry.deleted or entry.released or entry.cancel_event.is_set():
                    return

                try:
                    uploaded_url, _status, _reason = await svc._aupload_object_storage_best_effort(
                        resource_id=rid,
                        content=content,
                        mime=entry.mime_type,
                        progress=None,
                        cancelled=entry.cancel_event.is_set,
                    )
                except FileResourceCancelledError:
                    return

                if not uploaded_url:
                    return

                await self._settle_uploaded_url(svc, entry, uploaded_url)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.warning("后台 OSS 补传任务异常结束: resource_id=%s", rid, exc_info=True)
        finally:
            if self._entries.get(rid) is entry:
                self._entries.pop(rid, None)

    async def _settle_uploaded_url(self, svc: Any, entry: _DeferredUploadEntry, uploaded_url: str) -> None:
        rid = entry.resource_id
        async with svc._gate("resource", rid):
            if self._closing or entry.deleted:
                await self._discard_uploaded_url(svc, rid, uploaded_url)
                return
            if entry.released and not await svc._archive("has_conversation_bindings", rid):
                await self._discard_uploaded_url(svc, rid, uploaded_url)
                return
            updated = await svc._archive("set_object_storage_url_if_empty", rid, uploaded_url)
        if not updated:
            await self._discard_uploaded_url(svc, rid, uploaded_url)

    async def _discard_uploaded_url(self, svc: Any, rid: str, uploaded_url: str) -> None:
        if not uploaded_url:
            return
        if not self._closing:
            try:
                await monitored_to_thread(
                    svc._delete_version,
                    rid,
                    uploaded_url,
                    caller="file_resource",
                    operation="resource.deferred_cleanup_discarded",
                    pool=BlockingPool.NETWORK,
                )
                return
            except Exception:
                logger.warning("丢弃多余 OSS 版本删除失败，尝试转入回收队列: resource_id=%s", rid, exc_info=True)
        if hasattr(svc._archive_repository, "aenqueue_eviction"):
            with suppress(Exception):
                await svc._archive("enqueue_eviction", rid, uploaded_url, time.time())
