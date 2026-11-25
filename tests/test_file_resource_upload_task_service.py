import asyncio
import json

from agent_runtime.file_resource.north_gateway.file_resource_rest_adapter import _format_upload_task_sse
from agent_runtime.file_resource.upload_task_service import (
    FileResourceUploadTask,
    FileResourceUploadTaskEvent,
    FileResourceUploadTaskService,
)


def _upload_task() -> FileResourceUploadTask:
    return FileResourceUploadTask(task_id="file-upload-test", resources=[], names=[])


def _task_service() -> FileResourceUploadTaskService:
    return FileResourceUploadTaskService(object())  # type: ignore[arg-type]


def test_wait_for_event_async_returns_false_on_timeout_and_removes_waiter() -> None:
    service = _task_service()
    task = _upload_task()

    async def run_case() -> None:
        result = await service.wait_for_event_async(task, after_seq=0, timeout_seconds=0.01)

        assert result is False
        assert task.async_waiters == {}

    asyncio.run(run_case())


def test_wait_for_event_async_wakes_on_later_event_and_preserves_after_seq() -> None:
    service = _task_service()
    task = _upload_task()

    async def run_case() -> None:
        waiter = asyncio.create_task(service.wait_for_event_async(task, after_seq=0, timeout_seconds=1.0))
        await asyncio.sleep(0)

        assert len(task.async_waiters) == 1

        service._publish(
            task,
            status="running",
            phase="processing",
            message="processing",
            progress_percent=10,
        )

        assert await asyncio.wait_for(waiter, timeout=1.0) is True
        assert task.async_waiters == {}
        assert [event.seq for event in service.list_events_after(task, 0)] == [1]
        assert service.list_events_after(task, 1) == []

    asyncio.run(run_case())


def test_wait_for_event_async_removes_waiter_on_await_cancellation() -> None:
    service = _task_service()
    task = _upload_task()

    async def run_case() -> None:
        waiter = asyncio.create_task(service.wait_for_event_async(task, after_seq=0, timeout_seconds=30.0))
        await asyncio.sleep(0)

        assert len(task.async_waiters) == 1

        waiter.cancel()
        try:
            await waiter
        except asyncio.CancelledError:
            pass

        assert task.async_waiters == {}

    asyncio.run(run_case())


def test_wait_for_event_async_wakes_on_terminal_status_without_newer_seq_requirement() -> None:
    service = _task_service()
    task = _upload_task()

    async def run_case() -> None:
        waiter = asyncio.create_task(service.wait_for_event_async(task, after_seq=99, timeout_seconds=1.0))
        await asyncio.sleep(0)

        assert len(task.async_waiters) == 1

        service._publish(
            task,
            status="completed",
            phase="completed",
            message="done",
            progress_percent=100,
        )

        assert await asyncio.wait_for(waiter, timeout=1.0) is True
        assert task.async_waiters == {}

    asyncio.run(run_case())


from pathlib import Path
import tempfile
from fastapi import FastAPI
from fastapi.testclient import TestClient

from agent_runtime.file_resource.north_gateway.file_resource_rest_adapter import (
    _format_upload_task_sse,
    create_file_resource_router,
)


def test_file_upload_task_sse_is_resource_scoped_and_legally_has_no_agent_owner() -> None:
    event = FileResourceUploadTaskEvent(
        task_id="file-upload-1",
        seq=1,
        status="running",
        phase="uploading",
        message="uploading",
        progress_percent=50,
    )
    frame = _format_upload_task_sse(event)
    assert frame.startswith("id: 1\nevent: file_resource_upload_task\n")
    payload = json.loads(frame.splitlines()[2].removeprefix("data: "))
    assert payload["task_id"] == "file-upload-1"
    assert "agent_instance_id" not in payload


def test_get_local_image_content_serves_valid_local_image_and_rejects_invalid_paths() -> None:
    app = FastAPI()
    app.include_router(create_file_resource_router(), prefix="/api/file-resources")
    client = TestClient(app)
    png_bytes = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x08\x06\x00\x00\x00\x1f\x15\xc4\x89"

    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp_root = Path(tmp_dir)
        image_path = tmp_root / "sample.png"
        image_path.write_bytes(png_bytes)

        text_path = tmp_root / "notes.txt"
        text_path.write_text("not an image", encoding="utf-8")

        res_ok = client.get("/api/file-resources/local-image/content", params={"path": str(image_path)})
        assert res_ok.status_code == 200
        assert res_ok.headers["content-type"].startswith("image/png")
        assert res_ok.content == png_bytes

        res_relative = client.get("/api/file-resources/local-image/content", params={"path": "relative/sample.png"})
        assert res_relative.status_code == 400

        res_missing = client.get("/api/file-resources/local-image/content", params={"path": str(tmp_root / "missing.png")})
        assert res_missing.status_code == 404

        res_non_image = client.get("/api/file-resources/local-image/content", params={"path": str(text_path)})
        assert res_non_image.status_code == 400


def _minimal_png_bytes(fill_byte: int = 0) -> bytes:
    import struct
    import zlib

    width, height = 1, 1
    raw_row = bytes([0, fill_byte & 0xFF, 0, 0, 255])
    compressed = zlib.compress(raw_row)
    def _chunk(chunk_type: bytes, data: bytes) -> bytes:
        crc = zlib.crc32(chunk_type + data) & 0xFFFFFFFF
        return struct.pack(">I", len(data)) + chunk_type + data + struct.pack(">I", crc)
    ihdr = struct.pack(">IIBBBBB", width, height, 8, 6, 0, 0, 0)
    return b"\x89PNG\r\n\x1a\n" + _chunk(b"IHDR", ihdr) + _chunk(b"IDAT", compressed) + _chunk(b"IEND", b"")


def test_conversation_resource_bindings_evict_oss_only_when_all_conversations_released_and_keep_local_preview() -> None:
    import base64
    from agent_runtime.file_resource.infrastructure.sqlite_file_resource_archive_repository import (
        SqliteFileResourceArchiveRepository,
    )
    from agent_runtime.file_resource.local_storage import LocalResourceStorage
    from agent_runtime.file_resource.north_gateway.resource_create_contracts import Base64CreateRequest
    from agent_runtime.file_resource.service import FileResourceService
    from agent_runtime.file_resource.south_gateway.object_storage.in_memory import InMemoryObjectStorageGateway

    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp_root = Path(tmp_dir)
        repo = SqliteFileResourceArchiveRepository(tmp_root / "archive")
        local_storage = LocalResourceStorage(str(tmp_root / "local"))
        oss_gateway = InMemoryObjectStorageGateway("https://oss.example.com/resources")
        service = FileResourceService(repo, local_storage, oss_gateway)
        try:
            png_b64 = base64.b64encode(_minimal_png_bytes(10)).decode("utf-8")
            created = service.create_resources_from_base64_contents(
                [Base64CreateRequest(resource_base64_content=png_b64, resource_mime_type="image/png")]
            )[0]
            rid = created.resource_id
            assert created.object_storage_url == f"https://oss.example.com/resources/{rid}"
            assert oss_gateway.get_stored_content(rid) is not None

            # 两个会话同时关联该 resource_id（例如父会话与子 Agent 会话共享）
            service.bind_conversation_resources("conv-parent", [rid])
            service.bind_conversation_resources("conv-child", [rid])
            assert repo.has_conversation_bindings(rid) is True

            # 仅释放 conv-child：因为 conv-parent 仍关联，只删当前关联，不清理 OSS
            evicted_first = service.release_conversation_resources("conv-child")
            assert evicted_first == []
            assert repo.has_conversation_bindings(rid) is True
            assert oss_gateway.get_stored_content(rid) is not None
            assert service.get_resources([rid])[0].object_storage_url == f"https://oss.example.com/resources/{rid}"

            # 再释放 conv-parent：所有关联会话均已删除，自动清理 OSS，但保留本地历史预览与档案
            evicted_second = service.release_conversation_resources("conv-parent")
            assert evicted_second == [rid]
            assert repo.has_conversation_bindings(rid) is False
            assert oss_gateway.get_stored_content(rid) is None
            access_after_evict = service.get_resources([rid])[0]
            assert access_after_evict is not None
            assert access_after_evict.object_storage_url == ""
            assert access_after_evict.resource_base64_content == png_b64
            assert Path(access_after_evict.local_storage_path).exists()
            assert repo.get_archive_by_object_storage_url("") is None

            # 后续新会话再次上传同内容文件（SHA-256 去重命中但 OSS 已清空）：自动重新上传 OSS 并回填 URL
            recreated = service.create_resources_from_base64_contents(
                [Base64CreateRequest(resource_base64_content=png_b64, resource_mime_type="image/png")]
            )[0]
            assert recreated.resource_id == rid
            assert recreated.object_storage_url == f"https://oss.example.com/resources/{rid}"
            assert oss_gateway.get_stored_content(rid) is not None
        finally:
            repo.close()


def test_release_unreferenced_resource_object_storage_respects_active_conversation_binding() -> None:
    import base64
    from agent_runtime.file_resource.infrastructure.sqlite_file_resource_archive_repository import (
        SqliteFileResourceArchiveRepository,
    )
    from agent_runtime.file_resource.local_storage import LocalResourceStorage
    from agent_runtime.file_resource.north_gateway.resource_create_contracts import Base64CreateRequest
    from agent_runtime.file_resource.service import FileResourceService
    from agent_runtime.file_resource.south_gateway.object_storage.in_memory import InMemoryObjectStorageGateway

    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp_root = Path(tmp_dir)
        repo = SqliteFileResourceArchiveRepository(tmp_root / "archive")
        local_storage = LocalResourceStorage(str(tmp_root / "local"))
        oss_gateway = InMemoryObjectStorageGateway("https://oss.example.com/resources")
        service = FileResourceService(repo, local_storage, oss_gateway)
        try:
            png1 = base64.b64encode(_minimal_png_bytes(21)).decode("utf-8")
            png2 = base64.b64encode(_minimal_png_bytes(42)).decode("utf-8")
            created = service.create_resources_from_base64_contents(
                [
                    Base64CreateRequest(resource_base64_content=png1, resource_mime_type="image/png"),
                    Base64CreateRequest(resource_base64_content=png2, resource_mime_type="image/png"),
                ]
            )
            unbound_rid = created[0].resource_id
            bound_rid = created[1].resource_id
            service.bind_conversation_resources("conv-active", [bound_rid])

            # 未绑定任何会话的附件（如输入框撤回）：直接清理 OSS 对象并保留本地缓存
            assert service.release_unreferenced_resource_object_storage(unbound_rid) is True
            assert oss_gateway.get_stored_content(unbound_rid) is None
            assert service.get_resources([unbound_rid])[0].object_storage_url == ""

            # 已绑定会话的附件：不允许被未引用清理误删 OSS
            assert service.release_unreferenced_resource_object_storage(bound_rid) is False
            assert oss_gateway.get_stored_content(bound_rid) is not None
        finally:
            repo.close()


def test_sqlite_conversation_repository_automatically_binds_and_releases_file_resources() -> None:
    import base64
    from agent_runtime.conversation_message.infrastructure.sqlite_conversation_repository import (
        SqliteConversationRepository,
    )
    from agent_runtime.conversation_message.message.models import Conversation, ImagePart, TextPart, UserMessage
    from agent_runtime.file_resource.infrastructure.sqlite_file_resource_archive_repository import (
        SqliteFileResourceArchiveRepository,
    )
    from agent_runtime.file_resource.local_storage import LocalResourceStorage
    from agent_runtime.file_resource.north_gateway.resource_create_contracts import Base64CreateRequest
    from agent_runtime.file_resource.service import FileResourceService
    from agent_runtime.file_resource.south_gateway.object_storage.in_memory import InMemoryObjectStorageGateway

    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp_root = Path(tmp_dir)
        archive_repo = SqliteFileResourceArchiveRepository(tmp_root / "archive")
        local_storage = LocalResourceStorage(str(tmp_root / "local"))
        oss_gateway = InMemoryObjectStorageGateway("https://oss.example.com/resources")
        file_service = FileResourceService(archive_repo, local_storage, oss_gateway)
        conv_repo = SqliteConversationRepository(tmp_root / "conv", file_resource_service_getter=lambda: file_service)
        try:
            png_b64 = base64.b64encode(_minimal_png_bytes(99)).decode("utf-8")
            rid = file_service.create_resources_from_base64_contents(
                [Base64CreateRequest(resource_base64_content=png_b64, resource_mime_type="image/png")]
            )[0].resource_id
            conv = Conversation(id="conv-1", general_system_prompt_template_id="tpl", tool_ids=())
            msg = UserMessage(content=(TextPart(text="hello"), ImagePart(resource_id=rid)))
            conv.append_message(msg)
            asyncio.run(conv_repo.create(conv, task_id="task-1", thread_id="th-1", agent_id="ag-1", agent_instance_id="inst-1"))
            assert archive_repo.has_conversation_bindings(rid) is True
            assert oss_gateway.get_stored_content(rid) is not None

            asyncio.run(conv_repo.delete("conv-1"))
            assert archive_repo.has_conversation_bindings(rid) is False
            assert oss_gateway.get_stored_content(rid) is None
            assert file_service.get_resources([rid])[0].resource_base64_content == png_b64
        finally:
            conv_repo.close()
            archive_repo.close()


def test_cold_archive_compatibility_references_and_rollback(tmp_path):
    from dataclasses import replace
    import sqlite3
    import pytest
    from agent_runtime.file_resource.infrastructure import SqliteFileResourceArchiveRepository
    from agent_runtime.file_resource.models import FileResourceArchive, PdfResourceMetadata
    from agent_runtime.sqlite_engine import DatabaseTier, SqliteEngineFactory

    root = tmp_path / 'archive'
    archive = FileResourceArchive.create_new('rid', 'a' * 64, 'pdf', 'application/pdf', 8,
                                              'preview.pdf', 'https://objects.invalid/rid', PdfResourceMetadata(2))
    # Old installations already have rows and conversation bindings in this file.
    legacy = SqliteFileResourceArchiveRepository(root)
    assert not root.exists()
    try:
        legacy.save_archive(archive)
        legacy.bind_conversation_resources('existing', [archive.resource_id])
    finally:
        legacy.close()

    async def run():
        engine = SqliteEngineFactory.create()
        repo = SqliteFileResourceArchiveRepository(root, sqlite_engine=engine)
        rebuilt = SqliteFileResourceArchiveRepository(root, sqlite_engine=engine)
        try:
            await repo.abind_conversation_resources('  ', ['rid'])
            assert await repo.aget_archive_by_object_storage_url('') is None
            assert not engine.list_databases()
            assert await repo.aget_archive_by_content_hash(archive.resource_content_hash) == archive
            assert await rebuilt.aget_archive_by_id('rid') == archive
            db = engine.get_database('file_resource')
            assert db.profile.tier == DatabaseTier.COLD and len(engine.list_databases()) == 1
            assert await repo.aget_archive_by_object_storage_url(archive.object_storage_url) == archive
            with pytest.raises(sqlite3.IntegrityError):
                await repo.asave_archive(replace(archive, resource_id='duplicate-hash'))
            assert await repo.aget_archive_by_id('duplicate-hash') is None

            # Duplicate binds are idempotent. Exactly the last release sees an orphan.
            await asyncio.gather(repo.abind_conversation_resources('child', [' rid ', 'rid']),
                                 rebuilt.abind_conversation_resources('child', {'rid'}))
            unbound = await asyncio.gather(repo.aunbind_conversation('existing'), rebuilt.aunbind_conversation('child'))
            assert sorted(unbound) == [[], ['rid']]
            assert not await repo.ahas_conversation_bindings('rid')
            assert await rebuilt.aget_archive_by_id('rid') == archive

            await repo.abind_conversation_resources('live', ['rid'])
            await db.execute_write("CREATE TRIGGER fail_binding_delete BEFORE DELETE ON file_resource_conversation_bindings "
                                   "BEGIN SELECT RAISE(ABORT, 'injected binding failure'); END")
            with pytest.raises(sqlite3.IntegrityError, match='injected binding failure'):
                await repo.adelete_archive('rid')
            assert await repo.aget_archive_by_id('rid') == archive and await repo.ahas_conversation_bindings('rid')
            await db.execute_write('DROP TRIGGER fail_binding_delete')
            await repo.asave_archive(archive.with_object_storage_url(''))
            assert await repo.aget_archive_by_object_storage_url(archive.object_storage_url) is None
            repo.close()  # Borrower cannot shut down the other handle.
            await rebuilt.adelete_archive('rid')
            assert await rebuilt.aget_archive_by_id('rid') is None
            assert not await rebuilt.ahas_conversation_bindings('rid')
        finally:
            await engine.aclose()

    asyncio.run(run())

