from __future__ import annotations

import asyncio
import logging
import threading
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from agent_runtime.file_resource.north_gateway.resource_create_contracts import Base64CreateRequest
from agent_runtime.file_resource.service import FileResourceCancelledError, FileResourceService
from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry

logger = logging.getLogger(__name__)

TERMINAL_UPLOAD_STATUSES = {"completed", "failed", "cancelled"}


class UploadCapacityError(RuntimeError):
    pass


class UploadServiceClosedError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class _AsyncUploadTaskWaiter:
    after_seq: int
    loop: asyncio.AbstractEventLoop
    future: asyncio.Future[bool]


@dataclass(frozen=True, slots=True)
class FileResourceUploadTaskEvent:
    task_id: str
    seq: int
    status: str
    phase: str
    message: str
    progress_percent: int
    uploaded_bytes: int | None = None
    total_bytes: int | None = None
    resources: list[dict[str, Any]] | None = None
    error_message: str | None = None
    created_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

    def to_dict(self) -> dict[str, Any]:
        return {
            "task_id": self.task_id,
            "seq": self.seq,
            "status": self.status,
            "phase": self.phase,
            "message": self.message,
            "progress_percent": self.progress_percent,
            "uploaded_bytes": self.uploaded_bytes,
            "total_bytes": self.total_bytes,
            "resources": self.resources,
            "error_message": self.error_message,
            "created_at": self.created_at,
        }


@dataclass(slots=True)
class FileResourceUploadTask:
    task_id: str
    resources: list[Base64CreateRequest]
    names: list[str | None]
    cancel_event: threading.Event = field(default_factory=threading.Event)
    lock: threading.RLock = field(default_factory=threading.RLock)
    condition: threading.Condition = field(init=False)
    events: list[FileResourceUploadTaskEvent] = field(default_factory=list)
    async_waiters: dict[str, _AsyncUploadTaskWaiter] = field(default_factory=dict)
    status: str = "queued"
    phase: str = "queued"
    message: str = "等待上传处理。"
    progress_percent: int = 0
    result_resources: list[dict[str, Any]] | None = None
    error_message: str | None = None

    def __post_init__(self) -> None:
        self.condition = threading.Condition(self.lock)


class FileResourceUploadTaskService:
    """Process-local job snapshots. Creation and closing belong to the owning application loop."""

    def __init__(
        self, file_resource_service: FileResourceService | None = None, *,
        service_getter: Callable[[], FileResourceService] | None = None, max_retained_events: int = 500,
        max_in_flight: int = 128, max_completed_tasks: int = 256,
    ) -> None:
        if (service_getter is None) == (file_resource_service is None):
            raise ValueError('Attach exactly one resource service or service getter.')
        if min(max_retained_events, max_in_flight, max_completed_tasks) < 1:
            raise ValueError('Upload task limits must be positive.')
        self._service = file_resource_service
        self._service_getter = service_getter
        self._max_retained_events = min(500, max_retained_events)
        self._max_in_flight = max_in_flight
        self._max_completed_tasks = max_completed_tasks
        self._tasks: dict[str, FileResourceUploadTask] = {}
        self._tasks_lock = threading.RLock()
        self._completed: deque[str] = deque()
        self._workers: dict[str, asyncio.Task[None]] = {}
        self._loop: asyncio.AbstractEventLoop | None = None
        self._closed = False

    def create_task(self, *, resources: list[Base64CreateRequest], names: list[str | None]) -> FileResourceUploadTask:
        loop = asyncio.get_running_loop()
        if self._closed:
            raise UploadServiceClosedError('上传服务正在关闭。')
        if self._loop is not None and self._loop is not loop:
            raise RuntimeError('Upload jobs must be submitted on the owning event loop.')
        if len(self._workers) >= self._max_in_flight:
            raise UploadCapacityError('上传处理中任务已达上限，请稍后重试。')
        self._loop = loop
        service = self._service_getter() if self._service_getter is not None else self._service
        assert service is not None
        task = FileResourceUploadTask(task_id=f"file-upload-{uuid4().hex}", resources=resources, names=names)
        self._publish(task, status="queued", phase="queued", message="等待上传处理。", progress_percent=0)
        worker = get_runtime_task_registry().create_task(
            self._run_task(task, service), task_name=task.task_id, owner_type='file_resource_upload',
            owner_id=task.task_id, task_class='upload',
        )
        with self._tasks_lock:
            self._tasks[task.task_id] = task
        self._workers[task.task_id] = worker
        worker.add_done_callback(lambda finished: self._retire(task, finished))
        return task

    def _retire(self, task: FileResourceUploadTask, worker: asyncio.Task[None]) -> None:
        # A registered task can be cancelled by its owner before its first instruction.
        if worker.cancelled():
            self._publish(task, status='cancelled', phase='cancelled', message='上传已取消。', progress_percent=task.progress_percent)
        with task.lock:
            task.resources = []  # Never keep raw Base64 in completed status/SSE history.
            task.names = []
        self._workers.pop(task.task_id, None)
        with self._tasks_lock:
            self._completed.append(task.task_id)
            if len(self._completed) > self._max_completed_tasks:
                self._tasks.pop(self._completed.popleft(), None)

    async def aclose(self) -> None:
        if self._loop is not None and self._loop is not asyncio.get_running_loop():
            raise RuntimeError('Close upload jobs on the owning event loop.')
        self._closed = True
        pending = set(self._workers.values())
        for task_id in tuple(self._workers):
            self.cancel_task(task_id)
        # Cooperative stops let an in-progress SDK call or SQL commit settle. In
        # particular, caller cancellation is not proof a blocking worker exited.
        interrupted = None
        while pending:
            try:
                _, pending = await asyncio.wait(pending)
            except asyncio.CancelledError as exc:
                interrupted = exc
        if interrupted is not None:
            raise interrupted

    def get_task(self, task_id: str) -> FileResourceUploadTask | None:
        with self._tasks_lock:
            return self._tasks.get(task_id)

    def cancel_task(self, task_id: str) -> FileResourceUploadTask | None:
        task = self.get_task(task_id)
        if task is None:
            return None
        with task.lock:
            if task.status not in TERMINAL_UPLOAD_STATUSES and not task.cancel_event.is_set():
                task.cancel_event.set()
                self._publish_locked(task, status="cancelling", phase=task.phase, message="正在取消上传。", progress_percent=task.progress_percent)
        return task

    def snapshot(self, task: FileResourceUploadTask) -> dict[str, Any]:
        with task.lock:
            return {
                "task_id": task.task_id,
                "status": task.status,
                "phase": task.phase,
                "message": task.message,
                "progress_percent": task.progress_percent,
                "resources": task.result_resources,
                "error_message": task.error_message,
                "latest_seq": task.events[-1].seq if task.events else 0,
            }

    def list_events_after(self, task: FileResourceUploadTask, after_seq: int) -> list[FileResourceUploadTaskEvent]:
        with task.lock:
            return [event for event in task.events if event.seq > after_seq]

    def wait_for_event(self, task: FileResourceUploadTask, after_seq: int, timeout_seconds: float) -> bool:
        with task.condition:
            if any(event.seq > after_seq for event in task.events):
                return True
            task.condition.wait(timeout=timeout_seconds)
            return any(event.seq > after_seq for event in task.events)

    async def wait_for_event_async(self, task: FileResourceUploadTask, after_seq: int, timeout_seconds: float) -> bool:
        """Wait asynchronously for a later upload event without occupying a blocking executor worker."""

        timeout = max(float(timeout_seconds), 0.0)
        loop = asyncio.get_running_loop()
        future: asyncio.Future[bool] = loop.create_future()
        waiter_id = uuid4().hex
        with task.lock:
            if task.status in TERMINAL_UPLOAD_STATUSES or any(event.seq > after_seq for event in task.events):
                return True
            task.async_waiters[waiter_id] = _AsyncUploadTaskWaiter(
                after_seq=after_seq,
                loop=loop,
                future=future,
            )
        try:
            try:
                await asyncio.wait_for(asyncio.shield(future), timeout=timeout)
            except asyncio.TimeoutError:
                return False
            return True
        finally:
            with task.lock:
                task.async_waiters.pop(waiter_id, None)
            if not future.done():
                future.cancel()

    async def _run_task(self, task: FileResourceUploadTask, service: FileResourceService) -> None:
        try:
            self._ensure_not_cancelled(task)

            def progress_callback(phase: str, message: str, progress_percent: int, uploaded_bytes: int | None, total_bytes: int | None) -> None:
                self._publish(
                    task,
                    status="running",
                    phase=phase,
                    message=message,
                    progress_percent=progress_percent,
                    uploaded_bytes=uploaded_bytes,
                    total_bytes=total_bytes,
                )

            created = await service.acreate_resources_from_base64_contents(
                task.resources, progress_callback=progress_callback, cancel_checker=task.cancel_event.is_set,
            )
            # After the last commit wins, publish its durable result rather than losing its ID to a late stop.
            resolved = await service.aget_resource_metadata_batch([item.resource_id for item in created])
            resources = []
            statuses: list[str] = []
            for index, resource in enumerate(resolved):
                if resource is None:
                    continue
                created_item = created[index] if index < len(created) else None
                item_dict = _resource_dict(
                    resource,
                    name=task.names[index] if index < len(task.names) else None,
                    created_item=created_item,
                )
                resources.append(item_dict)
                statuses.append(str(item_dict.get("object_storage_status") or "succeeded"))
            if any(status == "failed" for status in statuses):
                completion_message = "上传完成（部分附件 OSS 上传失败，已保留本地缓存并将使用 Base64 发送）。"
            elif any(status == "skipped" for status in statuses):
                completion_message = "已完成本地缓存建档（未配置 OSS，将使用 Base64 发送）。"
            else:
                completion_message = "上传完成。"
            self._publish(task, status="completed", phase="completed", message=completion_message, progress_percent=100, resources=resources)
        except (FileResourceCancelledError, asyncio.CancelledError):
            task.cancel_event.set()
            self._publish(task, status="cancelled", phase="cancelled", message="上传已取消。", progress_percent=task.progress_percent)
            raise asyncio.CancelledError from None
        except Exception as exc:
            logger.exception("文件资源上传任务失败: task_id=%s", task.task_id)
            self._publish(task, status="failed", phase="failed", message="上传失败。", progress_percent=task.progress_percent,
                          error_message=str(exc) or exc.__class__.__name__)
            raise

    def _ensure_not_cancelled(self, task: FileResourceUploadTask) -> None:
        if task.cancel_event.is_set():
            raise FileResourceCancelledError("文件上传已取消。")

    def _publish(
        self,
        task: FileResourceUploadTask,
        *,
        status: str,
        phase: str,
        message: str,
        progress_percent: int,
        uploaded_bytes: int | None = None,
        total_bytes: int | None = None,
        resources: list[dict[str, Any]] | None = None,
        error_message: str | None = None,
    ) -> None:
        with task.lock:
            self._publish_locked(
                task,
                status=status,
                phase=phase,
                message=message,
                progress_percent=progress_percent,
                uploaded_bytes=uploaded_bytes,
                total_bytes=total_bytes,
                resources=resources,
                error_message=error_message,
            )

    def _publish_locked(
        self,
        task: FileResourceUploadTask,
        *,
        status: str,
        phase: str,
        message: str,
        progress_percent: int,
        uploaded_bytes: int | None = None,
        total_bytes: int | None = None,
        resources: list[dict[str, Any]] | None = None,
        error_message: str | None = None,
    ) -> None:
        if task.status in TERMINAL_UPLOAD_STATUSES or (task.status == 'cancelling' and status == 'running'):
            return
        event = FileResourceUploadTaskEvent(
            task_id=task.task_id,
            seq=(task.events[-1].seq + 1) if task.events else 1,
            status=status,
            phase=phase,
            message=message,
            progress_percent=max(0, min(100, progress_percent)),
            uploaded_bytes=uploaded_bytes,
            total_bytes=total_bytes,
            resources=resources,
            error_message=error_message,
        )
        task.status = status
        task.phase = phase
        task.message = message
        task.progress_percent = event.progress_percent
        if resources is not None:
            task.result_resources = resources
        if error_message is not None:
            task.error_message = error_message
        task.events.append(event)
        if len(task.events) > self._max_retained_events:
            del task.events[: len(task.events) - self._max_retained_events]
        task.condition.notify_all()
        waiters = [
            waiter
            for waiter in task.async_waiters.values()
            if not waiter.future.done() and (event.seq > waiter.after_seq or status in TERMINAL_UPLOAD_STATUSES)
        ]
        _notify_async_waiters(waiters)


def _notify_async_waiters(waiters: list[_AsyncUploadTaskWaiter]) -> None:
    for waiter in waiters:
        if waiter.loop.is_closed():
            continue
        try:
            waiter.loop.call_soon_threadsafe(_set_async_waiter_result, waiter.future)
        except RuntimeError:
            continue


def _set_async_waiter_result(future: asyncio.Future[bool]) -> None:
    if not future.done():
        future.set_result(True)


def _resource_dict(resource, *, name: str | None, created_item: Any | None = None) -> dict[str, Any]:
    metadata = resource.resource_metadata
    metadata_dict = _metadata_dict(metadata)
    object_storage_status = getattr(created_item, "object_storage_status", None) if created_item is not None else None
    if not object_storage_status:
        object_storage_status = "succeeded" if (getattr(resource, "object_storage_url", "") or "").strip() else "skipped"
    degraded_reason = getattr(created_item, "degraded_reason", None) if created_item is not None else None
    return {
        "resource_id": resource.resource_id,
        "name": name,
        "mime_type": resource.resource_mime_type,
        "size_in_bytes": resource.resource_size_in_bytes,
        "object_storage_url": resource.object_storage_url,
        "local_storage_path": resource.local_storage_path,
        "object_storage_status": object_storage_status,
        "degraded_reason": degraded_reason,
        "width": metadata_dict.get("width"),
        "height": metadata_dict.get("height"),
        "page_count": metadata_dict.get("page_count"),
        "metadata": metadata_dict,
    }


def _metadata_dict(metadata) -> dict[str, Any]:
    if hasattr(metadata, "image_width") and hasattr(metadata, "image_height"):
        return {
            "resource_category": getattr(metadata, "resource_category", "image"),
            "width": metadata.image_width,
            "height": metadata.image_height,
        }
    if hasattr(metadata, "pdf_page_count"):
        return {
            "resource_category": getattr(metadata, "resource_category", "pdf"),
            "page_count": metadata.pdf_page_count,
        }
    return {}
