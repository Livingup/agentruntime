# -*- coding: utf-8 -*-
"""Deterministic concurrency & lifecycle tests for deferred background OSS uploads."""
from __future__ import annotations

import asyncio
import base64
import threading
import time
from pathlib import Path

import pytest

from agent_runtime.conversation_message.message import (
    Conversation,
    ImagePart,
    UserMessage,
    render_messages,
)
from agent_runtime.conversation_message.south_gateway.resource_resolver.file_resource_adapter import (
    FileResourceResolverAdapter,
)
from agent_runtime.conversation_message.south_gateway.resource_resolver.media_ingestion import (
    FileResourceMediaIngestion,
)
from agent_runtime.file_resource.infrastructure.sqlite_file_resource_archive_repository import (
    SqliteFileResourceArchiveRepository,
)
from agent_runtime.file_resource.local_storage import LocalResourceStorage
from agent_runtime.file_resource.north_gateway.resource_create_contracts import Base64CreateRequest
from agent_runtime.file_resource.reclamation import FileResourceReclaimer
from agent_runtime.file_resource.service import FileResourceService, ResourceOperationGates
from agent_runtime.file_resource.south_gateway.object_storage.aliyun_oss import AliyunOssObjectStorageGateway
from agent_runtime.file_resource.south_gateway.object_storage.runtime_configured import (
    OBJECT_STORAGE_STATUS_PENDING,
    OBJECT_STORAGE_STATUS_SUCCEEDED,
)
from test_file_resource_upload_task_service import _minimal_png_bytes


class _BarrierBucket:
    def __init__(self) -> None:
        self.keys: set[str] = set()
        self.put_calls: int = 0
        self.delete_calls: list[str] = []
        self.put_entered = threading.Event()
        self.put_release = threading.Event()
        self.lock = threading.Lock()

    def put_object(self, key: str, data: bytes, **kwargs) -> None:
        del data, kwargs
        with self.lock:
            self.put_calls += 1
        self.put_entered.set()
        assert self.put_release.wait(10), "OSS put_object barrier expired"
        with self.lock:
            self.keys.add(key)

    def delete_object(self, key: str) -> None:
        with self.lock:
            self.delete_calls.append(key)
            self.keys.discard(key)


@pytest.fixture
def barrier_bucket(monkeypatch: pytest.MonkeyPatch) -> _BarrierBucket:
    bucket = _BarrierBucket()
    monkeypatch.setattr(AliyunOssObjectStorageGateway, "_create_oss_bucket", lambda *a, **kw: bucket)
    return bucket


def _make_service(tmp_path: Path) -> tuple[FileResourceService, SqliteFileResourceArchiveRepository]:
    repo = SqliteFileResourceArchiveRepository(tmp_path / "archive")
    storage = LocalResourceStorage(str(tmp_path / "local"))
    gateway = AliyunOssObjectStorageGateway(
        "https://oss-cn-hongkong.aliyuncs.com",
        "cn-hongkong",
        "test-bucket",
        "https://cdn.example.test/files",
        "files",
        "ak",
        "sk",
    )
    service = FileResourceService(repo, storage, gateway, operation_gates=ResourceOperationGates())
    return service, repo


def _b64_png(seed: int) -> str:
    return base64.b64encode(_minimal_png_bytes(seed)).decode("ascii")


@pytest.mark.asyncio
async def test_deferred_upload_fast_return_base64_fallback_then_url_upgrade(
    tmp_path: Path, barrier_bucket: _BarrierBucket,
) -> None:
    service, repo = _make_service(tmp_path)
    try:
        t0 = time.monotonic()
        created = (
            await service.acreate_resources_from_base64_contents(
                [Base64CreateRequest(_b64_png(1), "image/png", defer_object_storage_upload=True)]
            )
        )[0]
        elapsed = time.monotonic() - t0
        assert elapsed < 1.0
        assert created.object_storage_url == ""
        assert created.object_storage_status == OBJECT_STORAGE_STATUS_PENDING
        assert Path(created.local_storage_path).is_file()

        await asyncio.to_thread(barrier_bucket.put_entered.wait, 5)

        resolver = FileResourceResolverAdapter(service)
        conv = Conversation(
            id="c-deferred-1",
            general_system_prompt_template_id="general",
            messages=[UserMessage(content=(ImagePart(created.resource_id),))],
        )

        rendered_before = await render_messages(
            conv, "openai_responses", resolver, {"replace_base64_with_url": True},
        )
        content_before = rendered_before.input[0]["content"]
        assert any(
            isinstance(item, dict) and item.get("type") == "input_image" and str(item.get("image_url", "")).startswith("data:image/png;base64,")
            for item in content_before
        )

        barrier_bucket.put_release.set()
        await service.await_deferred_uploads()

        rendered_after_on = await render_messages(
            conv, "openai_responses", resolver, {"replace_base64_with_url": True},
        )
        assert any(
            isinstance(item, dict) and item.get("type") == "input_image" and str(item.get("image_url", "")).startswith("https://cdn.example.test/files/")
            for item in rendered_after_on.input[0]["content"]
        )

        rendered_after_off = await render_messages(
            conv, "openai_responses", resolver, {"replace_base64_with_url": False},
        )
        assert any(
            isinstance(item, dict) and item.get("type") == "input_image" and str(item.get("image_url", "")).startswith("data:image/png;base64,")
            for item in rendered_after_off.input[0]["content"]
        )
    finally:
        barrier_bucket.put_release.set()
        await service.aclose_deferred_uploads()
        repo.close()


@pytest.mark.asyncio
async def test_deferred_upload_does_not_block_conversation_binding(
    tmp_path: Path, barrier_bucket: _BarrierBucket,
) -> None:
    service, repo = _make_service(tmp_path)
    try:
        ingestion = FileResourceMediaIngestion(lambda: service)
        rid = await ingestion.ingest(
            content=_b64_png(2),
            mime_type="image/png",
            is_url=False,
            key="tool-call-2",
        )
        await asyncio.to_thread(barrier_bucket.put_entered.wait, 5)

        t0 = time.monotonic()
        await service.abind_conversation_resources("conv-bind", [rid], "task-bind")
        assert time.monotonic() - t0 < 1.0
        assert await repo.ahas_conversation_bindings(rid)

        barrier_bucket.put_release.set()
        await service.await_deferred_uploads()
        archived = await repo.aget_archive_by_id(rid)
        assert archived is not None and archived.object_storage_url.startswith("https://cdn.example.test/files/")
    finally:
        barrier_bucket.put_release.set()
        await service.aclose_deferred_uploads()
        repo.close()


@pytest.mark.asyncio
async def test_deferred_upload_single_flight_dedup_on_identical_content(
    tmp_path: Path, barrier_bucket: _BarrierBucket,
) -> None:
    service, repo = _make_service(tmp_path)
    try:
        b64 = _b64_png(3)
        first = (
            await service.acreate_resources_from_base64_contents(
                [Base64CreateRequest(b64, "image/png", defer_object_storage_upload=True)]
            )
        )[0]
        await asyncio.to_thread(barrier_bucket.put_entered.wait, 5)

        second = (
            await service.acreate_resources_from_base64_contents(
                [Base64CreateRequest(b64, "image/png", defer_object_storage_upload=True)]
            )
        )[0]
        assert second.resource_id == first.resource_id
        assert second.object_storage_status == OBJECT_STORAGE_STATUS_PENDING

        barrier_bucket.put_release.set()
        await service.await_deferred_uploads()
        assert barrier_bucket.put_calls == 1
    finally:
        barrier_bucket.put_release.set()
        await service.aclose_deferred_uploads()
        repo.close()


@pytest.mark.asyncio
async def test_delete_during_inflight_deferred_upload_prevents_zombie_and_cleans_oss(
    tmp_path: Path, barrier_bucket: _BarrierBucket,
) -> None:
    service, repo = _make_service(tmp_path)
    try:
        created = (
            await service.acreate_resources_from_base64_contents(
                [Base64CreateRequest(_b64_png(4), "image/png", defer_object_storage_upload=True)]
            )
        )[0]
        rid = created.resource_id
        await asyncio.to_thread(barrier_bucket.put_entered.wait, 5)

        await service.adelete_resources([rid])
        assert not Path(created.local_storage_path).exists()
        assert await service.aget_resources([rid]) == [None]

        barrier_bucket.put_release.set()
        await service.await_deferred_uploads()

        assert await service.aget_resources([rid]) == [None]
        assert barrier_bucket.keys == set()
        assert len(barrier_bucket.delete_calls) == 1
    finally:
        barrier_bucket.put_release.set()
        await service.aclose_deferred_uploads()
        repo.close()


@pytest.mark.asyncio
async def test_terminal_task_during_slow_deferred_upload_leaves_no_oss_orphan_and_preserves_frontend_sync(
    tmp_path: Path, barrier_bucket: _BarrierBucket,
) -> None:
    service, repo = _make_service(tmp_path)
    try:
        # 1. Slow deferred upload bound to a conversation that becomes terminal before upload finishes
        created = (
            await service.acreate_resources_from_base64_contents(
                [Base64CreateRequest(_b64_png(5), "image/png", defer_object_storage_upload=True)]
            )
        )[0]
        rid = created.resource_id
        await service.abind_conversation_resources("conv-done", [rid], "task-done")
        await asyncio.to_thread(barrier_bucket.put_entered.wait, 5)

        async def is_terminal(task_id: str) -> bool:
            return task_id == "task-done"

        async def owner_of(_cid: str) -> str | None:
            return None

        reclaimer = FileResourceReclaimer(lambda: service, is_terminal, owner_of, orphan_grace_seconds=0.0)
        await reclaimer.scan_page()
        assert not await repo.ahas_conversation_bindings(rid)

        barrier_bucket.put_release.set()
        await service.await_deferred_uploads()

        archived = await repo.aget_archive_by_id(rid)
        assert archived is not None and archived.object_storage_url == ""
        assert barrier_bucket.keys == set()

        # 2. Simulate durable orphan fallback: deferred archive has URL without bindings after grace window,
        # while a synchronous frontend attachment (deferred_oss_upload=0) without bindings yet is untouched.
        sync_created = (
            await service.acreate_resources_from_base64_contents(
                [Base64CreateRequest(_b64_png(6), "image/png")]  # defer=False
            )
        )[0]
        assert sync_created.object_storage_status == OBJECT_STORAGE_STATUS_SUCCEEDED
        assert sync_created.object_storage_url.startswith("https://cdn.example.test/files/")
        sync_key = "files/" + sync_created.object_storage_url.split("/")[-1]
        assert sync_key in barrier_bucket.keys

        # Force-fill a deferred URL directly to exercise durable orphan sweep
        orphan_created = (
            await service.acreate_resources_from_base64_contents(
                [Base64CreateRequest(_b64_png(7), "image/png", defer_object_storage_upload=True)]
            )
        )[0]
        await service.await_deferred_uploads()
        orphan_row = await repo.aget_archive_by_id(orphan_created.resource_id)
        assert orphan_row is not None and orphan_row.object_storage_url
        orphan_key = "files/" + orphan_row.object_storage_url.split("/")[-1]
        assert orphan_key in barrier_bucket.keys

        await reclaimer.scan_page()
        await reclaimer.dispatch_batch()

        orphan_after = await repo.aget_archive_by_id(orphan_created.resource_id)
        assert orphan_after is not None and orphan_after.object_storage_url == ""
        assert orphan_key not in barrier_bucket.keys
        # Synchronous non-deferred upload must NOT be swept by deferred orphan fallback!
        assert sync_key in barrier_bucket.keys
    finally:
        barrier_bucket.put_release.set()
        await service.aclose_deferred_uploads()
        repo.close()


@pytest.mark.asyncio
async def test_aclose_deferred_uploads_drains_cleanly(
    tmp_path: Path, barrier_bucket: _BarrierBucket,
) -> None:
    service, repo = _make_service(tmp_path)
    try:
        await service.acreate_resources_from_base64_contents(
            [Base64CreateRequest(_b64_png(8), "image/png", defer_object_storage_upload=True)]
        )
        await asyncio.to_thread(barrier_bucket.put_entered.wait, 5)
        barrier_bucket.put_release.set()
        await service.aclose_deferred_uploads(timeout=2.0)
        assert service._operation_gates.deferred_uploader.active_resource_ids() == ()
    finally:
        barrier_bucket.put_release.set()
        repo.close()
