"""统一文件资源管理服务。

该模块是统一文件资源服务的核心编排入口，负责：
- 从本地文件 / Base64 创建统一文件资源
- 按资源标识访问统一文件资源
- 按资源标识删除统一文件资源

内部统一编排资源接入、内容哈希去重、元数据解析、
本地内容落盘、对象存储上传、资源档案建档和资源删除协同流程。
"""
from __future__ import annotations

import asyncio
import base64
from contextlib import AsyncExitStack
from weakref import WeakValueDictionary

from agent_runtime.file_resource.models import SUPPORTED_MIME_TYPES
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
import hashlib
import logging
import mimetypes
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path
from threading import Event
from typing import Any, Callable, Coroutine, TypeVar

from agent_runtime.file_resource.local_storage import LocalResourceStorage
from agent_runtime.file_resource.metadata_parser import FileResourceMetadataParser
from agent_runtime.file_resource.models import (
    FileResourceArchive,
    FileResourceArchiveRepository,
)
from agent_runtime.file_resource.north_gateway.resource_access_contracts import (
    FileResourceAccessResult,
)
from agent_runtime.file_resource.north_gateway.resource_create_contracts import (
    Base64CreateRequest,
    FileResourceCreateResult,
    LocalFileCreateRequest,
    RemoteUrlCreateRequest,
)

from agent_runtime.file_resource.deferred_oss_uploader import (
    DeferredObjectStorageUploader,
    FileResourceCancelledError,
)
from agent_runtime.file_resource.south_gateway.object_storage.contracts import (
    ObjectStorageGateway,
    ObjectStorageUploadCancelledError,
)
from agent_runtime.file_resource.south_gateway.object_storage.runtime_configured import (
    OBJECT_STORAGE_STATUS_FAILED,
    OBJECT_STORAGE_STATUS_PENDING,
    OBJECT_STORAGE_STATUS_SKIPPED,
    OBJECT_STORAGE_STATUS_SUCCEEDED,
    OSS_DEGRADED_REASON_NOT_CONFIGURED,
    ObjectStorageConfigurationError,
    classify_oss_exception,
)

logger = logging.getLogger(__name__)

FileResourceProgressCallback = Callable[[str, str, int, int | None, int | None], None]
FileResourceCancelChecker = Callable[[], bool]


_T = TypeVar('_T')


async def _finish_effect(operation: Coroutine[Any, Any, _T], on_cancel: Callable[[], None] | None = None) -> _T:
    """Request-local child: never release a resource gate while its worker can still mutate storage."""
    child = asyncio.create_task(operation, name='file-resource-effect')
    try:
        return await asyncio.shield(child)
    except asyncio.CancelledError:
        if on_cancel is not None:
            on_cancel()
        # Cancelling an executor await does not stop the thread. Keep the child and
        # its late error owned here, including during a second shutdown/cancel request.
        while not child.done():
            try:
                await asyncio.shield(child)
            except asyncio.CancelledError:
                continue
            except Exception:
                break
        if not child.cancelled():
            error = child.exception()
            if error is not None and not isinstance(error, FileResourceCancelledError):
                logger.warning('资源操作取消收尾失败: error_type=%s', type(error).__name__)
        raise


class ResourceOperationGates:
    """Loop-local mutual exclusion for an application's old and new resource-service targets."""

    def __init__(self) -> None:
        self._gates: WeakValueDictionary[tuple[str, str], asyncio.Lock] = WeakValueDictionary()
        self.uncertain_bindings: dict[str, set[str]] = {}
        self._loop: asyncio.AbstractEventLoop | None = None
        self.deferred_uploader = DeferredObjectStorageUploader()

    def bind_service_resolver(self, resolver: Callable[[], Any] | None) -> None:
        self.deferred_uploader.bind_service_resolver(resolver)

    async def aclose_deferred_uploads(self, timeout: float = 5.0) -> None:
        await self.deferred_uploader.aclose(timeout=timeout)

    def get(self, kind: str, key: str) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        if self._loop is not loop:
            if self._loop is not None and not self._loop.is_closed():
                raise RuntimeError('Resource mutations must run on the owning application loop.')
            self._loop = loop
        gate = self._gates.get((kind, key))
        if gate is None:
            gate = asyncio.Lock()
            self._gates[kind, key] = gate
        return gate


class FileResourceService:
    """统一文件资源管理服务。

    该服务是统一文件资源系统的核心编排入口，实现北向网关定义的全部业务能力：
    - 资源创建：从本地文件路径或 Base64 内容批量接入新资源，完成哈希去重、
      元数据解析、本地落盘、对象存储上传和档案建档的完整业务流程。
    - 资源访问：按资源标识批量获取资源的本地路径、Base64 内容、对象存储地址和元数据。
    - 资源删除：按资源标识批量物理删除资源，清除档案、本地文件和对象存储内容。
    """

    def __init__(
        self,
        archive_repository: FileResourceArchiveRepository,
        local_storage: LocalResourceStorage,
        object_storage_gateway: ObjectStorageGateway,
        metadata_parser: FileResourceMetadataParser | None = None,
        batch_limit: int = 20,
        *,
        operation_gates: ResourceOperationGates | None = None,
    ) -> None:
        # 资源档案仓储。该仓储负责资源主档记录的持久化与查询，
        # 是资源去重判断和资源检索的数据基础。
        self._archive_repository = archive_repository

        # 本地资源存储服务。该服务负责把资源二进制内容按哈希分片规则落盘到本地文件系统，
        # 为资源访问提供热缓存读取能力。
        self._local_storage = local_storage

        # 对象存储南向网关。该网关负责把资源内容上传到外部对象存储服务（如阿里云 OSS），
        # 为资源提供持久化远端存储和跨设备共享访问能力。
        self._object_storage_gateway = object_storage_gateway

        # 资源元数据解析器。该解析器负责校验 MIME 类型、判断资源类别（image / pdf），
        # 并从资源二进制内容中提取结构化元数据（图片宽高、PDF 页数）。
        self._metadata_parser = metadata_parser or FileResourceMetadataParser()

        # 单次批量处理上限。统一文件资源服务对所有批量操作施加的数量上限，
        # 防止单次请求处理过多资源导致内存或 I/O 压力过大。
        self._batch_limit = batch_limit
        self._operation_gates = operation_gates if operation_gates is not None else ResourceOperationGates()
        self._managed = operation_gates is not None and hasattr(archive_repository, 'arequest_release')

    def _safe_access(self, row: FileResourceArchive, *, base64_content: str) -> FileResourceAccessResult:
        if row.resource_id in self._operation_gates.uncertain_bindings:
            row = row.with_object_storage_url('')
        return self._to_access_result(row, base64_content=base64_content)

    def _gate(self, kind: str, key: str) -> asyncio.Lock:
        return self._operation_gates.get(kind, key)

    async def _archive(self, name: str, *args):
        native = getattr(self._archive_repository, 'a' + name, None)
        if native is not None:
            return await native(*args)
        return await monitored_to_thread(getattr(self._archive_repository, name), *args,
                                         caller='file_resource', operation='archive.' + name, pool=BlockingPool.DB_CORE)

    async def aget_resource_metadata_batch(self, resource_ids: list[str]) -> list[FileResourceAccessResult | None]:
        self._assert_valid_batch_size(len(resource_ids))
        rows = [await self._archive('get_archive_by_id', rid) for rid in resource_ids]
        return [self._safe_access(row, base64_content='') if row else None for row in rows]

    async def _aget_content(self, lookup: str, keys: list[str]) -> list[FileResourceAccessResult | None]:
        self._assert_valid_batch_size(len(keys))
        results = []
        for key in keys:
            row = await self._archive(lookup, key)
            if row is None:
                results.append(None)
            else:
                content = await self._local_storage.aread_resource_content(row.local_storage_path)
                encoded = await monitored_to_thread(_encode_resource, content, caller='file_resource',
                                                    operation='resource.encode', pool=BlockingPool.CPU_RENDER)
                results.append(self._safe_access(row, base64_content=encoded))
        return results

    async def aget_resource_content(self, resource_id: str) -> tuple[bytes, str] | None:
        row = await self._archive('get_archive_by_id', resource_id)
        if row is None:
            return None
        return await self._local_storage.aread_resource_content(row.local_storage_path), row.resource_mime_type

    async def aget_resources(self, resource_ids: list[str]) -> list[FileResourceAccessResult | None]:
        return await self._aget_content('get_archive_by_id', resource_ids)

    async def alocate_by_object_storage_url(self, url: str) -> FileResourceAccessResult | None:
        """Look up one archived location without reading, encoding or authorizing its contents.

        Only an absent row is a miss. Callers must authorize the subsequent file read;
        archive failures and access errors are not permission to fetch the URL instead.
        """
        row = await self._archive('get_archive_by_object_storage_url', url)
        return self._to_access_result(row, base64_content='') if row is not None else None

    async def aget_resources_by_object_storage_urls(self, urls: list[str]) -> list[FileResourceAccessResult | None]:
        return await self._aget_content('get_archive_by_object_storage_url', urls)

    async def abind_conversation_resources(self, conversation_id: str, resource_ids: list[str] | set[str],
                                           task_id: str = '') -> None:
        ids = sorted({v.strip() for v in resource_ids if isinstance(v, str) and v.strip()})
        if not ids or not (conversation_id or '').strip():
            return
        # Order gates consistently when two conversations share more than one resource.
        async with AsyncExitStack() as stack:
            for rid in ids:
                await stack.enter_async_context(self._gate('resource', rid))
            uncertain = self._operation_gates.uncertain_bindings
            try:
                if task_id and hasattr(self._archive_repository, 'abind_task_resources'):
                    await _finish_effect(self._archive('bind_task_resources', conversation_id, ids, task_id))
                else:
                    await _finish_effect(self._archive('bind_conversation_resources', conversation_id, ids))
            except BaseException:
                for rid in ids:
                    uncertain.setdefault(rid, set()).add(conversation_id)
                raise
            for rid in ids:
                if rid in uncertain:
                    uncertain[rid].discard(conversation_id)
                    if not uncertain[rid]:
                        del uncertain[rid]
        self._operation_gates.deferred_uploader.notify_bound(ids)

    async def areclamation_page(self, cursor: int, limit: int):
        return await self._archive('binding_page', cursor, limit)

    async def ahandoff_releases(self, rows, owners, now: float):
        result = await self._archive('handoff', rows, owners, now)
        active_deferred = set(self._operation_gates.deferred_uploader.active_resource_ids())
        if active_deferred and rows:
            candidate_rids = {
                str(row[2]) for row in rows
                if len(row) > 2 and str(row[2]) in active_deferred
            }
            released_rids = [
                rid for rid in candidate_rids
                if not await self._archive('has_conversation_bindings', rid)
            ]
            if released_rids:
                self._operation_gates.deferred_uploader.notify_released(released_rids)
        return result

    async def ahandoff_unbound_deferred_archives(
        self, cutoff_timestamp: float, now: float, limit: int = 64,
    ) -> tuple[int, float, int, bool]:
        if hasattr(self._archive_repository, 'ahandoff_unbound_deferred'):
            return await self._archive('handoff_unbound_deferred', cutoff_timestamp, now, limit)
        return (0, 0.0, 0, False)

    async def await_deferred_uploads(self) -> None:
        await self._operation_gates.deferred_uploader.await_idle()

    async def aclose_deferred_uploads(self, timeout: float = 5.0) -> None:
        await self._operation_gates.aclose_deferred_uploads(timeout=timeout)

    async def adue_evictions(self, now: float, limit: int):
        return await self._archive('due_versions', now, limit)

    async def aevict_version(self, rid: str, target: str) -> None:
        import time

        token = uuid.uuid4().hex
        async with self._gate('resource', rid):
            attempts = await _finish_effect(self._archive('claim_version', rid, target, token, time.time()))
        if not attempts:
            return
        error = due = None
        try:
            # Never fall back to a mutable resource ID for a deferred effect.
            await _finish_effect(monitored_to_thread(
                self._object_storage_gateway.delete_resource_version, rid, target,
                caller='file_resource', operation='resource.evict_version', pool=BlockingPool.NETWORK,
            ))
        except Exception as exc:
            error = type(exc).__name__
            transient = (getattr(exc, 'status', None) in (408, 429, 500, 502, 503, 504)
                         or isinstance(exc, (TimeoutError, ConnectionError))
                         or error == 'RequestError')
            if attempts < 6 and transient:
                due = time.time() + 5 * 2 ** (attempts - 1)
            logger.warning('OSS 回收未完成 resource_id=%s attempt=%d error=%s retry_at=%s',
                           rid, attempts, error, due)
        await self._archive('settle_version', rid, target, token, error, due)

    def _delete_version(self, rid: str, url: str) -> None:
        delete = getattr(self._object_storage_gateway, 'delete_resource_version', None)
        if delete is not None:
            delete(rid, url)
        else:
            # Legacy single-process embedders without versioned storage.
            self._object_storage_gateway.delete_resource_content(rid)

    async def arelease_conversation_resources(self, conversation_id: str) -> list[str]:
        return await self.arelease_conversations_resources([conversation_id])

    async def arelease_conversations_resources(self, conversation_ids: list[str] | set[str]) -> list[str]:
        async def release() -> list[str]:
            candidates: dict[str, None] = {}
            for cid in conversation_ids:
                if cid and cid.strip():
                    if self._managed:
                        await self._archive('request_release', cid.strip())
                    else:
                        candidates.update(dict.fromkeys(await self._archive('unbind_conversation', cid)))
            return [rid for rid in candidates if await self.arelease_unreferenced_resource_object_storage(rid)]

        return await _finish_effect(release())

    async def arelease_unreferenced_resource_object_storage(self, resource_id: str) -> bool:
        rid = (resource_id or '').strip()
        if not rid:
            return False
        async with self._gate('resource', rid):
            if await self._archive('has_conversation_bindings', rid):
                return False
            self._operation_gates.deferred_uploader.notify_released([rid])
            row = await self._archive('get_archive_by_id', rid)
            if row is None or not row.object_storage_url:
                return False
            return await _finish_effect(self._evict_object(row))

    async def _evict_object(self, row: FileResourceArchive) -> bool:
        rid = row.resource_id
        try:
            await monitored_to_thread(self._delete_version, rid, row.object_storage_url,
                                      caller='file_resource', operation='resource.evict_object', pool=BlockingPool.NETWORK)
        except Exception:
            logger.warning('清理无关联会话资源的 OSS 对象失败: resource_id=%s', rid, exc_info=True)
            return False
        if await self._archive('has_conversation_bindings', rid):
            return False
        try:
            await self._archive('save_archive', row.with_object_storage_url(''))
        except Exception:
            logger.warning('清空资源档案 object_storage_url 失败: resource_id=%s', rid, exc_info=True)
            return False
        return True

    async def _amark_deferred_upload(self, resource_id: str) -> None:
        if hasattr(self._archive_repository, 'amark_deferred_upload') or hasattr(self._archive_repository, 'mark_deferred_upload'):
            await self._archive('mark_deferred_upload', resource_id)

    async def _aingest(
        self,
        content: bytes,
        mime: str,
        progress,
        cancelled,
        *,
        defer_object_storage_upload: bool = False,
    ) -> FileResourceCreateResult:
        self._ensure_not_cancelled(cancelled)
        validated, digest = await monitored_to_thread(self._identify_content, content, mime, caller='file_resource',
                                                      operation='resource.identify', pool=BlockingPool.CPU_RENDER)
        if defer_object_storage_upload:
            schedule_args: tuple[str, str, str] | None = None
            async with self._gate('content', digest):
                existing = await self._archive('get_archive_by_content_hash', digest)
                async with AsyncExitStack() as stack:
                    if existing is not None:
                        await stack.enter_async_context(self._gate('resource', existing.resource_id))
                        existing = await self._archive('get_archive_by_content_hash', digest)
                    self._ensure_not_cancelled(cancelled)
                    if existing is not None and existing.object_storage_url:
                        self._emit_progress(progress, 'completed', '资源已存在，复用已有档案。', 100)
                        return self._to_create_result(existing, object_storage_status=OBJECT_STORAGE_STATUS_SUCCEEDED)
                    stop = Event()

                    def should_stop() -> bool:
                        return stop.is_set() or (cancelled is not None and cancelled())

                    row, schedule_args, configured = await _finish_effect(
                        self._astore_and_archive_local_only(
                            content, validated, digest, existing, progress, should_stop,
                        ),
                        on_cancel=stop.set,
                    )
            if schedule_args is not None:
                scheduled = self._operation_gates.deferred_uploader.schedule(*schedule_args, service=self)
                status = OBJECT_STORAGE_STATUS_PENDING if scheduled else OBJECT_STORAGE_STATUS_SKIPPED
                degraded_reason = None if scheduled else 'oss_deferred_queue_full'
            elif not configured:
                status = OBJECT_STORAGE_STATUS_SKIPPED
                degraded_reason = OSS_DEGRADED_REASON_NOT_CONFIGURED
            else:
                status = OBJECT_STORAGE_STATUS_SUCCEEDED if row.object_storage_url else OBJECT_STORAGE_STATUS_SKIPPED
                degraded_reason = None
            self._ingest_completed(progress, restored=existing is not None, status=status)
            return self._to_create_result(
                row,
                object_storage_status=status,
                degraded_reason=degraded_reason,
            )

        async with self._gate('content', digest):
            existing = await self._archive('get_archive_by_content_hash', digest)
            # Restoration and last-reference eviction of a known object use the same resource gate.
            async with AsyncExitStack() as stack:
                if existing is not None:
                    await stack.enter_async_context(self._gate('resource', existing.resource_id))
                    existing = await self._archive('get_archive_by_content_hash', digest)
                self._ensure_not_cancelled(cancelled)
                if existing is not None and existing.object_storage_url:
                    self._emit_progress(progress, 'completed', '资源已存在，复用已有档案。', 100)
                    return self._to_create_result(existing, object_storage_status=OBJECT_STORAGE_STATUS_SUCCEEDED)
                stop = Event()

                def should_stop() -> bool:
                    return stop.is_set() or (cancelled is not None and cancelled())

                row, storage_status, degraded_reason = await _finish_effect(self._astore_and_archive(
                    content, validated, digest, existing, progress, should_stop,
                ), on_cancel=stop.set)
                self._ingest_completed(progress, restored=existing is not None, status=storage_status)
                return self._to_create_result(
                    row,
                    object_storage_status=storage_status,
                    degraded_reason=degraded_reason,
                )

    def _is_object_storage_configured(self) -> bool:
        checker = getattr(self._object_storage_gateway, 'is_configured', None)
        if callable(checker):
            return bool(checker())
        return True

    def _rollback_oss_object_best_effort(self, resource_id: str, url: str = '') -> None:
        if not url and hasattr(self._object_storage_gateway, 'delete_resource_version'):
            return
        try:
            self._delete_version(resource_id, url)
        except ObjectStorageConfigurationError:
            pass
        except Exception:
            logger.warning('回滚对象存储失败: resource_id=%s', resource_id, exc_info=True)

    async def _aupload_object_storage_best_effort(
        self,
        *,
        resource_id: str,
        content: bytes,
        mime: str,
        progress: FileResourceProgressCallback | None,
        cancelled: FileResourceCancelChecker,
    ) -> tuple[str, str, str | None]:
        if not self._is_object_storage_configured():
            logger.info('OSS 未配置完整，跳过上传并保留本地缓存: resource_id=%s', resource_id)
            return ('', OBJECT_STORAGE_STATUS_SKIPPED, OSS_DEGRADED_REASON_NOT_CONFIGURED)
        self._emit_progress(progress, 'oss_uploading', '正在上传到 OSS。', 30, 0, len(content))

        def uploaded(done: int, total: int) -> None:
            self._emit_progress(progress, 'oss_uploading', f'正在上传到 OSS: {done}/{total} bytes。',
                                30 + int(done / total * 60) if total > 0 else 30, done, total)

        try:
            result = await monitored_to_thread(
                self._object_storage_gateway.upload_resource_content,
                resource_id,
                content,
                mime,
                progress_callback=uploaded,
                cancel_checker=cancelled,
                caller='file_resource',
                operation='resource.upload',
                pool=BlockingPool.NETWORK,
            )
            return (result.object_storage_url, OBJECT_STORAGE_STATUS_SUCCEEDED, None)
        except ObjectStorageUploadCancelledError as exc:
            raise FileResourceCancelledError('文件上传已取消。') from exc
        except ObjectStorageConfigurationError:
            logger.info('OSS 未配置完整，跳过上传并保留本地缓存: resource_id=%s', resource_id)
            return ('', OBJECT_STORAGE_STATUS_SKIPPED, OSS_DEGRADED_REASON_NOT_CONFIGURED)
        except Exception as exc:
            reason = classify_oss_exception(exc)
            logger.warning(
                'OSS 上传失败，已降级为本地缓存: resource_id=%s reason=%s exc_type=%s',
                resource_id,
                reason,
                type(exc).__name__,
            )
            await monitored_to_thread(
                self._rollback_oss_object_best_effort,
                resource_id,
                caller='file_resource',
                operation='resource.cleanup_partial_object',
                pool=BlockingPool.NETWORK,
            )
            return ('', OBJECT_STORAGE_STATUS_FAILED, reason)

    async def _astore_and_archive_local_only(
        self,
        content: bytes,
        mime: str,
        digest: str,
        existing: FileResourceArchive | None,
        progress: FileResourceProgressCallback | None,
        cancelled: FileResourceCancelChecker,
    ) -> tuple[FileResourceArchive, tuple[str, str, str] | None, bool]:
        rid = existing.resource_id if existing is not None else str(uuid.uuid4())
        self._ensure_not_cancelled(cancelled)
        if existing is None:
            self._emit_progress(progress, 'processing', '正在解析文件元数据。', 12)
            metadata = await monitored_to_thread(self._metadata_parser.parse_metadata, content, mime, caller='file_resource',
                                                 operation='resource.parse_metadata', pool=BlockingPool.CPU_RENDER)
            category = self._metadata_parser.determine_resource_category(mime)
        else:
            metadata, category = existing.resource_metadata, existing.resource_category
        self._ensure_not_cancelled(cancelled)
        self._emit_progress(progress, 'local_storing', '正在写入本地缓存。', 18)
        local = await self._local_storage.astore_resource_content(category, digest, mime, content)
        save_started = False
        try:
            self._ensure_not_cancelled(cancelled)
            self._emit_progress(progress, 'local_stored', '本地缓存写入完成。', 90)
            if existing is not None:
                await self._amark_deferred_upload(existing.resource_id)
                configured = self._is_object_storage_configured()
                target = (existing.resource_id, local.local_storage_path, mime) if configured else None
                return existing, target, configured
            self._emit_progress(progress, 'archiving', '正在创建资源档案。', 95)
            row = FileResourceArchive.create_new(
                rid, digest, category, mime, len(content), local.local_storage_path, '', metadata,
            )
            save_started = True
            await self._archive('save_archive', row)
            await self._amark_deferred_upload(rid)
            configured = self._is_object_storage_configured()
            target = (rid, local.local_storage_path, mime) if configured else None
            return row, target, configured
        except Exception:
            remove_local = local.created and existing is None
            if save_started:
                try:
                    durable = await self._archive('get_archive_by_content_hash', digest)
                except Exception:
                    logger.warning('未能确认建档结果，保留存储内容: resource_id=%s', rid)
                    remove_local = False
                else:
                    if durable is not None:
                        remove_local = remove_local and durable.local_storage_path != local.local_storage_path
            if remove_local:
                try:
                    await self._local_storage.adelete_resource_content(local.local_storage_path)
                except Exception:
                    logger.warning('回滚本地资源失败: resource_id=%s', rid, exc_info=True)
            raise

    async def _astore_and_archive(self, content: bytes, mime: str, digest: str, existing: FileResourceArchive | None,
                                  progress: FileResourceProgressCallback | None, cancelled: FileResourceCancelChecker) -> tuple[FileResourceArchive, str, str | None]:
        rid = existing.resource_id if existing is not None else str(uuid.uuid4())
        self._ensure_not_cancelled(cancelled)
        if existing is None:
            self._emit_progress(progress, 'processing', '正在解析文件元数据。', 12)
            metadata = await monitored_to_thread(self._metadata_parser.parse_metadata, content, mime, caller='file_resource',
                                                 operation='resource.parse_metadata', pool=BlockingPool.CPU_RENDER)
            category = self._metadata_parser.determine_resource_category(mime)
        else:
            metadata, category = existing.resource_metadata, existing.resource_category
        self._ensure_not_cancelled(cancelled)
        self._emit_progress(progress, 'local_storing', '正在写入本地缓存。', 18)
        local = await self._local_storage.astore_resource_content(category, digest, mime, content)
        uploaded_url = ''
        save_started = False
        try:
            self._ensure_not_cancelled(cancelled)
            self._emit_progress(progress, 'local_stored', '本地缓存写入完成。', 25)
            uploaded_url, storage_status, degraded_reason = await self._aupload_object_storage_best_effort(
                resource_id=rid,
                content=content,
                mime=mime,
                progress=progress,
                cancelled=cancelled,
            )
            self._ensure_not_cancelled(cancelled)
            if existing is not None:
                if not uploaded_url:
                    return existing, storage_status, degraded_reason
                self._emit_progress(progress, 'archiving', '正在更新资源档案。', 95)
                row = existing.with_object_storage_url(uploaded_url)
                save_started = True
                await self._archive('save_archive', row)
                return row, OBJECT_STORAGE_STATUS_SUCCEEDED, None
            self._emit_progress(progress, 'archiving', '正在创建资源档案。', 95)
            row = FileResourceArchive.create_new(
                rid, digest, category, mime, len(content), local.local_storage_path, uploaded_url, metadata,
            )
            # Once admitted, let the transaction settle. Cancellation never races a pending COMMIT.
            save_started = True
            await self._archive('save_archive', row)
            return row, storage_status, degraded_reason
        except Exception:
            remove_local = local.created and existing is None
            remove_object = bool(uploaded_url)
            if save_started:
                # A failure can be reported after COMMIT. Never destroy another archive's preview,
                # or the newly authoritative object, when commit outcome is unknown.
                try:
                    durable = await self._archive('get_archive_by_content_hash', digest)
                except Exception:
                    logger.warning('未能确认建档结果，保留存储内容: resource_id=%s', rid)
                    remove_object = remove_local = False
                else:
                    if durable is not None:
                        remove_local = remove_local and durable.local_storage_path != local.local_storage_path
                        remove_object = remove_object and not (durable.resource_id == rid and durable.object_storage_url)
            if remove_local:
                try:
                    await self._local_storage.adelete_resource_content(local.local_storage_path)
                except Exception:
                    logger.warning('回滚本地资源失败: resource_id=%s', rid, exc_info=True)
            if remove_object:
                await monitored_to_thread(
                    self._rollback_oss_object_best_effort,
                    rid, uploaded_url,
                    caller='file_resource',
                    operation='resource.rollback_object',
                    pool=BlockingPool.NETWORK,
                )
            raise

    async def acreate_resources_from_base64_contents(self, create_requests: list[Base64CreateRequest], *,
                                                     progress_callback=None, cancel_checker=None) -> list[FileResourceCreateResult]:
        self._assert_valid_batch_size(len(create_requests))
        results = []
        for req in create_requests:
            self._ensure_not_cancelled(cancel_checker)
            self._emit_progress(progress_callback, 'decoding', '正在解码文件内容。', 5)
            content = await monitored_to_thread(_decode_resource, req.resource_base64_content, caller='file_resource',
                                                operation='resource.decode', pool=BlockingPool.CPU_RENDER)
            results.append(await self._aingest(
                content,
                req.resource_mime_type,
                progress_callback,
                cancel_checker,
                defer_object_storage_upload=bool(getattr(req, 'defer_object_storage_upload', False)),
            ))
        return results

    async def acreate_resources_from_local_files(self, create_requests: list[LocalFileCreateRequest]) -> list[FileResourceCreateResult]:
        self._assert_valid_batch_size(len(create_requests))
        results = []
        for req in create_requests:
            content = await self._local_storage.aread_local_file(req.local_file_path)
            results.append(await self._aingest(
                content,
                req.resource_mime_type,
                None,
                None,
                defer_object_storage_upload=bool(getattr(req, 'defer_object_storage_upload', False)),
            ))
        return results

    async def acreate_resources_from_remote_urls(self, create_requests: list[RemoteUrlCreateRequest], *,
                                                 progress_callback=None, cancel_checker=None) -> list[FileResourceCreateResult]:
        self._assert_valid_batch_size(len(create_requests))
        results = []
        for req in create_requests:
            self._ensure_not_cancelled(cancel_checker)
            url = _normalize_remote_resource_url(req.resource_url)
            row = await self._archive('get_archive_by_object_storage_url', url)
            if row is not None:
                self._emit_progress(progress_callback, 'completed', 'URL 已命中现有资源，复用已有档案。', 100)
                results.append(self._to_create_result(row))
                continue
            self._emit_progress(progress_callback, 'downloading', '正在下载远程文件内容。', 5)
            content, mime = await monitored_to_thread(_download_remote_resource, url, declared_mime_type=req.resource_mime_type,
                                                      max_bytes=req.max_bytes, caller='file_resource',
                                                      operation='resource.download', pool=BlockingPool.NETWORK)
            results.append(await self._aingest(
                content,
                mime,
                progress_callback,
                cancel_checker,
                defer_object_storage_upload=bool(getattr(req, 'defer_object_storage_upload', False)),
            ))
        return results

    # ── 北向能力：资源创建 ─────────────────────────────────────

    def create_resources_from_local_files(
        self,
        create_requests: list[LocalFileCreateRequest],
    ) -> list[FileResourceCreateResult]:
        """从本地文件批量创建统一文件资源。

        调用方提供一组本地文件路径和对应的 MIME 类型，
        服务逐一读取文件内容并走完资源接入全流程（哈希去重 → 元数据解析 →
        本地落盘 → 对象存储上传 → 建档），返回与输入顺序一一对应的创建结果。
        """

        self._assert_valid_batch_size(len(create_requests))
        return [
            self._create_from_local_file(req)
            for req in create_requests
        ]

    def create_resources_from_base64_contents(
        self,
        create_requests: list[Base64CreateRequest],
        *,
        progress_callback: FileResourceProgressCallback | None = None,
        cancel_checker: FileResourceCancelChecker | None = None,
    ) -> list[FileResourceCreateResult]:
        """从 Base64 内容批量创建统一文件资源。

        调用方直接提交 Base64 编码的资源内容和 MIME 类型，
        服务解码后走完与本地文件创建相同的资源接入全流程，
        返回与输入顺序一一对应的创建结果。
        """

        self._assert_valid_batch_size(len(create_requests))
        results: list[FileResourceCreateResult] = []
        for req in create_requests:
            self._ensure_not_cancelled(cancel_checker)
            results.append(
                self._create_from_base64(
                    req,
                    progress_callback=progress_callback,
                    cancel_checker=cancel_checker,
                )
            )
        return results

    def create_resources_from_remote_urls(
        self,
        create_requests: list[RemoteUrlCreateRequest],
        *,
        progress_callback: FileResourceProgressCallback | None = None,
        cancel_checker: FileResourceCancelChecker | None = None,
    ) -> list[FileResourceCreateResult]:
        """从远程 http/https URL 批量创建统一文件资源。

        如果 URL 已经是本服务已知的对象存储 URL，则直接复用对应资源；否则下载内容后
        复用统一接入流程完成 MIME 校验、哈希去重、本地缓存、对象存储上传和建档。
        """

        self._assert_valid_batch_size(len(create_requests))
        results: list[FileResourceCreateResult] = []
        for req in create_requests:
            self._ensure_not_cancelled(cancel_checker)
            results.append(
                self._create_from_remote_url(
                    req,
                    progress_callback=progress_callback,
                    cancel_checker=cancel_checker,
                )
            )
        return results

    # ── 北向能力：资源访问 ─────────────────────────────────────

    def get_resources(
        self,
        resource_ids: list[str],
    ) -> list[FileResourceAccessResult | None]:
        """按资源标识批量获取资源访问结果。

        返回与输入顺序一一对应的访问结果列表。
        对于不存在的资源标识，对应位置返回 None。
        每个访问结果包含本地路径、Base64 内容、对象存储地址和结构化元数据。
        """

        self._assert_valid_batch_size(len(resource_ids))
        return [self._get_single_resource(rid) for rid in resource_ids]

    def get_resource_metadata_batch(
        self,
        resource_ids: list[str],
    ) -> list[FileResourceAccessResult | None]:
        """按资源标识批量获取资源档案元数据（不读盘、不编码 Base64）。"""

        self._assert_valid_batch_size(len(resource_ids))
        return [self._get_single_resource_metadata(rid) for rid in resource_ids]

    def get_resources_by_object_storage_urls(
        self,
        object_storage_urls: list[str],
    ) -> list[FileResourceAccessResult | None]:
        """按对象存储访问 URL 批量获取资源访问结果。"""

        self._assert_valid_batch_size(len(object_storage_urls))
        return [self._get_single_resource_by_object_storage_url(url) for url in object_storage_urls]

    # ── 北向能力：资源删除 ─────────────────────────────────────

    def delete_resources(self, resource_ids: list[str]) -> None:
        """按资源标识批量删除统一文件资源。

        删除采用物理删除语义，资源不存在时静默跳过。
        每一步独立 try-except，确保单步失败不阻塞后续清理。
        """

        self._assert_valid_batch_size(len(resource_ids))
        for rid in resource_ids:
            self._delete_single_resource(rid)

    async def adelete_resources(self, resource_ids: list[str]) -> None:
        """异步按资源标识批量删除统一文件资源（持 resource 锁保护并终止在途后台补传）。"""
        self._assert_valid_batch_size(len(resource_ids))
        for rid in resource_ids:
            await self._adelete_single_resource(rid)

    def bind_conversation_resources(
        self,
        conversation_id: str,
        resource_ids: list[str] | set[str],
    ) -> None:
        """建立会话 ID 与资源 ID 的引用关联。"""
        self._archive_repository.bind_conversation_resources(conversation_id, resource_ids)

    def release_conversation_resources(self, conversation_id: str) -> list[str]:
        """解除单个会话的资源关联；当某资源无任何关联会话时，清理其 OSS 对象并保留本地历史预览。"""
        return self.release_conversations_resources([conversation_id])

    def release_conversations_resources(self, conversation_ids: list[str] | set[str]) -> list[str]:
        """批量解除会话的资源关联；当某资源无任何关联会话时，清理其 OSS 对象并保留本地历史预览。"""
        candidate_resource_ids: list[str] = []
        seen: set[str] = set()
        for conversation_id in conversation_ids:
            normalized_cid = (conversation_id or "").strip()
            if not normalized_cid:
                continue
            for rid in self._archive_repository.unbind_conversation(normalized_cid):
                if rid not in seen:
                    seen.add(rid)
                    candidate_resource_ids.append(rid)
        evicted_resource_ids: list[str] = []
        for rid in candidate_resource_ids:
            if self._archive_repository.has_conversation_bindings(rid):
                continue
            if self._evict_single_resource_object_storage(rid):
                evicted_resource_ids.append(rid)
        return evicted_resource_ids

    def release_unreferenced_resource_object_storage(self, resource_id: str) -> bool:
        """若指定资源不存在任何关联会话，清理其 OSS 对象并保留本地缓存文件。"""
        normalized_rid = (resource_id or "").strip()
        if not normalized_rid:
            return False
        if self._archive_repository.has_conversation_bindings(normalized_rid):
            return False
        return self._evict_single_resource_object_storage(normalized_rid)

    # ── 内部：资源接入 ─────────────────────────────────────────

    def _create_from_local_file(
        self,
        request: LocalFileCreateRequest,
    ) -> FileResourceCreateResult:
        """处理单个本地文件资源接入请求。

        从调用方指定的本地文件路径读取二进制内容，
        交由 _ingest_content 执行统一的资源接入与建档流程。
        """

        read_local = getattr(self._local_storage, "read_local_file", None)
        if read_local is not None:
            content = read_local(request.local_file_path)
        else:
            content = Path(request.local_file_path).read_bytes()
        archive, storage_status, degraded_reason = self._ingest_content(
            content,
            request.resource_mime_type,
            defer_object_storage_upload=bool(getattr(request, "defer_object_storage_upload", False)),
        )
        return self._to_create_result(
            archive,
            object_storage_status=storage_status,
            degraded_reason=degraded_reason,
        )

    def _create_from_base64(
        self,
        request: Base64CreateRequest,
        *,
        progress_callback: FileResourceProgressCallback | None = None,
        cancel_checker: FileResourceCancelChecker | None = None,
    ) -> FileResourceCreateResult:
        """处理单个 Base64 资源接入请求。

        将调用方提交的 Base64 字符串解码为二进制内容，
        交由 _ingest_content 执行统一的资源接入与建档流程。
        Base64 解码失败时抛出 ValueError 并携带原始错误信息。
        """

        self._ensure_not_cancelled(cancel_checker)
        self._emit_progress(progress_callback, "decoding", "正在解码文件内容。", 5)
        content = _decode_resource(request.resource_base64_content)
        self._ensure_not_cancelled(cancel_checker)
        archive, storage_status, degraded_reason = self._ingest_content(
            content,
            request.resource_mime_type,
            progress_callback=progress_callback,
            cancel_checker=cancel_checker,
            defer_object_storage_upload=bool(getattr(request, "defer_object_storage_upload", False)),
        )
        return self._to_create_result(
            archive,
            object_storage_status=storage_status,
            degraded_reason=degraded_reason,
        )

    def _create_from_remote_url(
        self,
        request: RemoteUrlCreateRequest,
        *,
        progress_callback: FileResourceProgressCallback | None = None,
        cancel_checker: FileResourceCancelChecker | None = None,
    ) -> FileResourceCreateResult:
        """处理单个远程 URL 资源接入请求。"""

        remote_url = _normalize_remote_resource_url(request.resource_url)
        existing = self._archive_repository.get_archive_by_object_storage_url(remote_url)
        if existing is not None:
            self._emit_progress(progress_callback, "completed", "URL 已命中现有资源，复用已有档案。", 100)
            return self._to_create_result(existing, object_storage_status=OBJECT_STORAGE_STATUS_SUCCEEDED)
        self._ensure_not_cancelled(cancel_checker)
        self._emit_progress(progress_callback, "downloading", "正在下载远程文件内容。", 5)
        content, mime_type = _download_remote_resource(
            remote_url,
            declared_mime_type=request.resource_mime_type,
            max_bytes=request.max_bytes,
        )
        self._ensure_not_cancelled(cancel_checker)
        archive, storage_status, degraded_reason = self._ingest_content(
            content,
            mime_type,
            progress_callback=progress_callback,
            cancel_checker=cancel_checker,
            defer_object_storage_upload=bool(getattr(request, "defer_object_storage_upload", False)),
        )
        return self._to_create_result(
            archive,
            object_storage_status=storage_status,
            degraded_reason=degraded_reason,
        )

    def _ingest_content(
        self,
        content: bytes,
        mime_type: str,
        *,
        progress_callback: FileResourceProgressCallback | None = None,
        cancel_checker: FileResourceCancelChecker | None = None,
        defer_object_storage_upload: bool = False,
    ) -> tuple[FileResourceArchive, str, str | None]:
        """接入资源内容并执行统一建档。

        完整业务顺序：
        1. 校验 MIME 类型
        2. 计算内容哈希
        3. 去重判断
        4. 解析元数据
        5. 写入本地文件系统
        6. 上传对象存储（尽力而为：未配置或非取消失败时保留本地缓存并空 URL 建档）
        7. 创建并保存档案
        """

        self._ensure_not_cancelled(cancel_checker)
        validated_mime, content_hash = self._identify_content(content, mime_type)
        existing = self._archive_repository.get_archive_by_content_hash(content_hash)
        if existing is not None and existing.object_storage_url:
            self._emit_progress(progress_callback, 'completed', '资源已存在，复用已有档案。', 100)
            return existing, OBJECT_STORAGE_STATUS_SUCCEEDED, None
        archive, storage_status, degraded_reason = self._stage_content(
            content, validated_mime, content_hash, existing, progress_callback, cancel_checker,
            defer_object_storage_upload=defer_object_storage_upload,
        )
        if existing is None or archive.object_storage_url:
            self._archive_repository.save_archive(archive)
        if defer_object_storage_upload and hasattr(self._archive_repository, 'mark_deferred_upload'):
            self._archive_repository.mark_deferred_upload(archive.resource_id)
        if defer_object_storage_upload and not archive.object_storage_url:
            if storage_status == OBJECT_STORAGE_STATUS_PENDING:
                scheduled = self._operation_gates.deferred_uploader.schedule_threadsafe(
                    archive.resource_id, archive.local_storage_path, validated_mime, service=self,
                )
                if not scheduled:
                    storage_status = OBJECT_STORAGE_STATUS_SKIPPED
                    degraded_reason = 'oss_deferred_loop_unavailable'
        self._ingest_completed(progress_callback, restored=existing is not None, status=storage_status)
        return archive, storage_status, degraded_reason

    def _identify_content(self, content: bytes, mime_type: str) -> tuple[str, str]:
        return self._metadata_parser.assert_supported_mime_type(mime_type), hashlib.sha256(content).hexdigest()

    def _ingest_completed(
        self,
        progress: FileResourceProgressCallback | None,
        *,
        restored: bool,
        status: str = OBJECT_STORAGE_STATUS_SUCCEEDED,
    ) -> None:
        if status == OBJECT_STORAGE_STATUS_PENDING:
            msg = '已完成本地缓存建档（后台异步上传 OSS）。'
        elif status == OBJECT_STORAGE_STATUS_SKIPPED:
            msg = '已完成本地缓存建档（未配置 OSS）。'
        elif status == OBJECT_STORAGE_STATUS_FAILED:
            msg = '已完成本地缓存建档（OSS 上传失败，已降级为本地缓存）。'
        else:
            msg = '资源已重新同步到 OSS。' if restored else '资源建档完成。'
        self._emit_progress(progress, 'completed', msg, 100)

    def _upload_object_storage_best_effort_sync(
        self,
        *,
        resource_id: str,
        content: bytes,
        validated_mime: str,
        progress_callback: FileResourceProgressCallback | None,
        cancel_checker: FileResourceCancelChecker | None,
    ) -> tuple[str, str, str | None]:
        if not self._is_object_storage_configured():
            logger.info('OSS 未配置完整，跳过上传并保留本地缓存: resource_id=%s', resource_id)
            return ('', OBJECT_STORAGE_STATUS_SKIPPED, OSS_DEGRADED_REASON_NOT_CONFIGURED)
        self._emit_progress(progress_callback, "oss_uploading", "正在上传到 OSS。", 30, 0, len(content))
        try:
            oss_result = self._object_storage_gateway.upload_resource_content(
                resource_id=resource_id,
                resource_content=content,
                resource_mime_type=validated_mime,
                progress_callback=lambda uploaded, total: self._emit_progress(
                    progress_callback,
                    "oss_uploading",
                    f"正在上传到 OSS: {uploaded}/{total} bytes。",
                    30 + int((uploaded / total) * 60) if total > 0 else 30,
                    uploaded,
                    total,
                ),
                cancel_checker=cancel_checker,
            )
            return (oss_result.object_storage_url, OBJECT_STORAGE_STATUS_SUCCEEDED, None)
        except ObjectStorageUploadCancelledError as exc:
            raise FileResourceCancelledError("文件上传已取消。") from exc
        except ObjectStorageConfigurationError:
            logger.info('OSS 未配置完整，跳过上传并保留本地缓存: resource_id=%s', resource_id)
            return ('', OBJECT_STORAGE_STATUS_SKIPPED, OSS_DEGRADED_REASON_NOT_CONFIGURED)
        except Exception as exc:
            reason = classify_oss_exception(exc)
            logger.warning(
                "OSS 上传失败，已降级为本地缓存: resource_id=%s reason=%s exc_type=%s",
                resource_id,
                reason,
                type(exc).__name__,
            )
            self._rollback_oss_object_best_effort(resource_id)
            return ('', OBJECT_STORAGE_STATUS_FAILED, reason)

    def _stage_content(
        self, content: bytes, validated_mime: str, content_hash: str, existing: FileResourceArchive | None,
        progress_callback: FileResourceProgressCallback | None, cancel_checker: FileResourceCancelChecker | None,
        *, defer_object_storage_upload: bool = False,
    ) -> tuple[FileResourceArchive, str, str | None]:
        """Stage local content and its object, without opening or waiting on the archive database."""
        if existing is not None:
            return self._stage_existing_archive_object_storage(
                existing=existing, content=content, validated_mime=validated_mime,
                progress_callback=progress_callback, cancel_checker=cancel_checker,
                defer_object_storage_upload=defer_object_storage_upload,
            )
        self._ensure_not_cancelled(cancel_checker)
        self._emit_progress(progress_callback, "processing", "正在解析文件元数据。", 12)
        category = self._metadata_parser.determine_resource_category(validated_mime)
        metadata = self._metadata_parser.parse_metadata(content, validated_mime)

        # 本地落盘
        self._ensure_not_cancelled(cancel_checker)
        self._emit_progress(progress_callback, "local_storing", "正在写入本地缓存。", 18)
        local_result = self._local_storage.store_resource_content(
            resource_category=category,
            resource_content_hash=content_hash,
            resource_mime_type=validated_mime,
            resource_content=content,
        )
        try:
            self._ensure_not_cancelled(cancel_checker)
        except FileResourceCancelledError:
            if local_result.created:
                self._local_storage.delete_resource_content(local_result.local_storage_path)
            raise
        self._emit_progress(progress_callback, "local_stored", "本地缓存写入完成。", 25)

        resource_id = str(uuid.uuid4())
        if defer_object_storage_upload:
            if self._is_object_storage_configured():
                storage_status, degraded_reason = OBJECT_STORAGE_STATUS_PENDING, None
            else:
                storage_status, degraded_reason = OBJECT_STORAGE_STATUS_SKIPPED, OSS_DEGRADED_REASON_NOT_CONFIGURED
            archive = FileResourceArchive.create_new(
                resource_id=resource_id,
                resource_content_hash=content_hash,
                resource_category=category,
                resource_mime_type=validated_mime,
                resource_size_in_bytes=len(content),
                local_storage_path=local_result.local_storage_path,
                object_storage_url='',
                resource_metadata=metadata,
            )
            return archive, storage_status, degraded_reason

        # OSS 上传（尽力而为，仅取消时清理本地缓存）
        uploaded_url = ''
        try:
            uploaded_url, storage_status, degraded_reason = self._upload_object_storage_best_effort_sync(
                resource_id=resource_id,
                content=content,
                validated_mime=validated_mime,
                progress_callback=progress_callback,
                cancel_checker=cancel_checker,
            )
            self._ensure_not_cancelled(cancel_checker)
        except FileResourceCancelledError:
            if local_result.created:
                self._local_storage.delete_resource_content(local_result.local_storage_path)
            self._rollback_oss_object_best_effort(resource_id, uploaded_url)
            raise

        self._emit_progress(progress_callback, "archiving", "正在创建资源档案。", 95)
        archive = FileResourceArchive.create_new(
            resource_id=resource_id,
            resource_content_hash=content_hash,
            resource_category=category,
            resource_mime_type=validated_mime,
            resource_size_in_bytes=len(content),
            local_storage_path=local_result.local_storage_path,
            object_storage_url=uploaded_url,
            resource_metadata=metadata,
        )
        return archive, storage_status, degraded_reason

    # ── 内部：资源访问 ─────────────────────────────────────────

    def _to_access_result(
        self,
        archive: FileResourceArchive,
        *,
        base64_content: str,
    ) -> FileResourceAccessResult:
        return FileResourceAccessResult(
            resource_id=archive.resource_id,
            local_storage_path=archive.local_storage_path,
            resource_base64_content=base64_content,
            resource_mime_type=archive.resource_mime_type,
            resource_size_in_bytes=archive.resource_size_in_bytes,
            object_storage_url=archive.object_storage_url,
            resource_metadata=archive.resource_metadata,
        )

    def _get_single_resource_metadata(self, resource_id: str) -> FileResourceAccessResult | None:
        """获取单个资源的档案元数据访问结果（不读盘、不编码 Base64）。"""

        archive = self._archive_repository.get_archive_by_id(resource_id)
        if archive is None:
            return None
        return self._to_access_result(archive, base64_content="")

    def _get_single_resource(self, resource_id: str) -> FileResourceAccessResult | None:
        """获取单个资源的完整访问结果。

        先从档案仓储读取资源主档记录，再从本地文件系统读取资源二进制内容并转为 Base64，
        最终组装包含本地路径、Base64 内容、对象存储地址和元数据的访问结果返回给调用方。
        资源不存在时返回 None。
        """

        archive = self._archive_repository.get_archive_by_id(resource_id)
        if archive is None:
            return None

        return self._read_access_result(archive)

    def _read_access_result(self, archive: FileResourceArchive) -> FileResourceAccessResult:
        content = self._local_storage.read_resource_content(archive.local_storage_path)
        b64_content = base64.b64encode(content).decode("utf-8")
        return self._to_access_result(archive, base64_content=b64_content)

    def _get_single_resource_by_object_storage_url(self, object_storage_url: str) -> FileResourceAccessResult | None:
        archive = self._archive_repository.get_archive_by_object_storage_url(object_storage_url)
        if archive is None:
            return None
        return self._get_single_resource(archive.resource_id)

    # ── 内部：资源删除 ─────────────────────────────────────────

    async def _adelete_single_resource(self, resource_id: str) -> None:
        async with self._gate('resource', resource_id):
            self._operation_gates.deferred_uploader.notify_deleted([resource_id])
            archive = await self._archive('get_archive_by_id', resource_id)
            if archive is None:
                return
            try:
                await self._archive('delete_archive', resource_id)
            except Exception:
                logger.warning("删除档案失败: resource_id=%s", resource_id, exc_info=True)
            try:
                await self._local_storage.adelete_resource_content(archive.local_storage_path)
            except Exception:
                logger.warning("删除本地文件失败: %s", archive.local_storage_path, exc_info=True)
            if (archive.object_storage_url or "").strip():
                try:
                    await monitored_to_thread(
                        self._delete_version,
                        resource_id,
                        archive.object_storage_url,
                        caller='file_resource',
                        operation='resource.delete_version',
                        pool=BlockingPool.NETWORK,
                    )
                except ObjectStorageConfigurationError:
                    logger.info("删除资源时 OSS 未配置，跳过对象清理: resource_id=%s", resource_id)
                except Exception:
                    logger.warning("删除 OSS 对象失败: resource_id=%s", resource_id, exc_info=True)

    def _delete_single_resource(self, resource_id: str) -> None:
        """删除单个统一文件资源。

        先删档案（阻止新访问），再清理存储。每步独立 try-except，
        确保单步失败不阻塞后续清理，避免孤儿资源。
        """

        self._operation_gates.deferred_uploader.notify_deleted([resource_id])
        archive = self._archive_repository.get_archive_by_id(resource_id)
        if archive is None:
            return

        # 先删档案，阻止后续访问
        try:
            self._archive_repository.delete_archive(resource_id)
        except Exception:
            logger.warning("删除档案失败: resource_id=%s", resource_id, exc_info=True)

        # 再删本地文件
        try:
            self._local_storage.delete_resource_content(archive.local_storage_path)
        except Exception:
            logger.warning(
                "删除本地文件失败: %s", archive.local_storage_path, exc_info=True
            )

        # 最后删 OSS（仅存在对象存储 URL 时清理，未配置时幂等跳过）
        if (archive.object_storage_url or "").strip():
            try:
                self._delete_version(resource_id, archive.object_storage_url)
            except ObjectStorageConfigurationError:
                logger.info("删除资源时 OSS 未配置，跳过对象清理: resource_id=%s", resource_id)
            except Exception:
                logger.warning("删除 OSS 对象失败: resource_id=%s", resource_id, exc_info=True)

    def _stage_existing_archive_object_storage(
        self,
        *,
        existing: FileResourceArchive,
        content: bytes,
        validated_mime: str,
        progress_callback: FileResourceProgressCallback | None = None,
        cancel_checker: FileResourceCancelChecker | None = None,
        defer_object_storage_upload: bool = False,
    ) -> tuple[FileResourceArchive, str, str | None]:
        """为已回收或空 URL 的既有档案尽力补传 OSS。"""
        self._ensure_not_cancelled(cancel_checker)
        self._local_storage.store_resource_content(
            resource_category=existing.resource_category,
            resource_content_hash=existing.resource_content_hash,
            resource_mime_type=validated_mime,
            resource_content=content,
        )
        self._ensure_not_cancelled(cancel_checker)
        if defer_object_storage_upload:
            if self._is_object_storage_configured():
                return existing, OBJECT_STORAGE_STATUS_PENDING, None
            return existing, OBJECT_STORAGE_STATUS_SKIPPED, OSS_DEGRADED_REASON_NOT_CONFIGURED
        uploaded_url, storage_status, degraded_reason = self._upload_object_storage_best_effort_sync(
            resource_id=existing.resource_id,
            content=content,
            validated_mime=validated_mime,
            progress_callback=progress_callback,
            cancel_checker=cancel_checker,
        )
        try:
            self._ensure_not_cancelled(cancel_checker)
        except FileResourceCancelledError:
            if uploaded_url:
                self._rollback_oss_object_best_effort(existing.resource_id, uploaded_url)
            raise
        if not uploaded_url:
            return existing, storage_status, degraded_reason
        return existing.with_object_storage_url(uploaded_url), OBJECT_STORAGE_STATUS_SUCCEEDED, None

    def _evict_single_resource_object_storage(self, resource_id: str) -> bool:
        """仅删除单个资源的 OSS 对象并清空档案中的 object_storage_url，保留本地缓存与档案供历史预览。"""
        archive = self._archive_repository.get_archive_by_id(resource_id)
        if archive is None or not archive.object_storage_url:
            return False
        try:
            self._delete_version(resource_id, archive.object_storage_url)
        except Exception:
            logger.warning("清理无关联会话资源的 OSS 对象失败: resource_id=%s", resource_id, exc_info=True)
            return False
        if self._archive_repository.has_conversation_bindings(resource_id):
            return False
        try:
            self._archive_repository.save_archive(archive.with_object_storage_url(""))
        except Exception:
            logger.warning("清空资源档案 object_storage_url 失败: resource_id=%s", resource_id, exc_info=True)
            return False
        return True

    # ── 内部：工具方法 ─────────────────────────────────────────

    def _to_create_result(
        self,
        archive: FileResourceArchive,
        *,
        object_storage_status: str | None = None,
        degraded_reason: str | None = None,
    ) -> FileResourceCreateResult:
        """将资源档案主记录转换为北向创建结果。

        从内部档案模型中提取调用方关心的字段（资源标识、对象存储地址、本地路径），
        封装为北向契约定义的创建结果返回。
        """
        status = object_storage_status or (
            OBJECT_STORAGE_STATUS_SUCCEEDED if (archive.object_storage_url or "").strip() else OBJECT_STORAGE_STATUS_SKIPPED
        )
        return FileResourceCreateResult(
            resource_id=archive.resource_id,
            object_storage_url=archive.object_storage_url,
            local_storage_path=archive.local_storage_path,
            object_storage_status=status,
            degraded_reason=degraded_reason,
        )

    def _assert_valid_batch_size(self, count: int) -> None:
        """校验批量请求数量是否在允许范围内。

        不允许空批次请求（count == 0），也不允许超过服务配置的单次批量上限。
        违规时抛出 ValueError 并携带具体数量信息。
        """

        if count == 0:
            raise ValueError("统一文件资源服务不允许空批次请求。")
        if count > self._batch_limit:
            raise ValueError(
                f"统一文件资源服务批量请求超过上限: {count} > {self._batch_limit}"
            )

    def _ensure_not_cancelled(self, cancel_checker: FileResourceCancelChecker | None) -> None:
        if cancel_checker is not None and cancel_checker():
            raise FileResourceCancelledError("文件上传已取消。")

    def _emit_progress(
        self,
        progress_callback: FileResourceProgressCallback | None,
        phase: str,
        message: str,
        progress_percent: int,
        uploaded_bytes: int | None = None,
        total_bytes: int | None = None,
    ) -> None:
        if progress_callback is not None:
            progress_callback(phase, message, progress_percent, uploaded_bytes, total_bytes)


def _encode_resource(content: bytes) -> str:
    return base64.b64encode(content).decode('ascii')


def _decode_resource(value: str) -> bytes:
    try:
        return base64.b64decode(value)
    except Exception as exc:
        raise ValueError(f'Base64 内容解码失败: {exc}') from exc


def _normalize_remote_resource_url(resource_url: str) -> str:
    url = (resource_url or "").strip()
    if not url:
        raise ValueError("远程文件 URL 不能为空。")
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme not in {"http", "https"}:
        raise ValueError("远程文件 URL 仅支持 http 或 https。")
    if not parsed.netloc:
        raise ValueError("远程文件 URL 缺少主机名。")
    return url


def _download_remote_resource(
    resource_url: str,
    *,
    declared_mime_type: str | None,
    max_bytes: int | None,
) -> tuple[bytes, str]:
    if max_bytes is not None and max_bytes <= 0:
        raise ValueError("远程文件下载大小上限必须大于 0。")
    request = urllib.request.Request(
        resource_url,
        headers={"User-Agent": "AgentRuntimeFileResource/1.0"},
        method="GET",
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            mime_type = _resolve_remote_mime_type(
                declared_mime_type,
                response.headers.get("Content-Type"),
                resource_url,
            )
            if mime_type not in SUPPORTED_MIME_TYPES:
                raise ValueError(f"不支持的远程文件 MIME 类型: {mime_type}")
            length_header = response.headers.get("Content-Length")
            if max_bytes is not None and length_header:
                try:
                    content_length = int(length_header)
                except ValueError:
                    content_length = 0
                if content_length > max_bytes:
                    raise ValueError(
                        f"远程文件大小 {content_length} bytes 超过上限 {max_bytes} bytes。"
                    )
            chunks: list[bytes] = []
            downloaded = 0
            while True:
                chunk = response.read(1024 * 1024)
                if not chunk:
                    break
                downloaded += len(chunk)
                if max_bytes is not None and downloaded > max_bytes:
                    raise ValueError(
                        f"远程文件大小超过上限 {max_bytes} bytes，已停止下载。"
                    )
                chunks.append(chunk)
    except urllib.error.URLError as exc:
        raise ValueError(f"远程文件下载失败: {exc}") from exc
    content = b"".join(chunks)
    if not content:
        raise ValueError("远程文件内容为空。")
    return content, mime_type


def _resolve_remote_mime_type(
    declared_mime_type: str | None,
    response_content_type: str | None,
    resource_url: str,
) -> str:
    candidates = [
        declared_mime_type,
        (response_content_type or "").split(";", 1)[0].strip() or None,
        mimetypes.guess_type(urllib.parse.urlparse(resource_url).path)[0],
    ]
    for candidate in candidates:
        if candidate:
            return str(candidate).strip().lower()
    raise ValueError("无法确定远程文件 MIME 类型。")
