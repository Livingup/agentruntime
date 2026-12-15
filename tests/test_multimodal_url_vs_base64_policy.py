# -*- coding: utf-8 -*-
"""多模态媒体「OSS 上传」与「URL 替换 Base64」解耦策略单元测试（Steps 1-4）。"""
from __future__ import annotations

import asyncio
import base64
import sqlite3
import struct
import zlib
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from agent_runtime.conversation_message.message import (
    Conversation,
    ImagePart,
    InlineMediaBudgetTracker,
    PROTOCOL_MEDIA_CAPABILITY_MATRIX,
    PdfPart,
    TextPart,
    UserMessage,
    evaluate_media_transport,
    render_messages,
)
from agent_runtime.conversation_message.message.projection import media_reference
from agent_runtime.conversation_message.south_gateway.resource_resolver.contracts import (
    ResolvedResource,
    resolve_resource_access,
)
from agent_runtime.file_resource.infrastructure.sqlite_file_resource_archive_repository import (
    SqliteFileResourceArchiveRepository,
)
from agent_runtime.file_resource.local_storage import LocalResourceStorage
from agent_runtime.file_resource.north_gateway.file_resource_rest_adapter import (
    create_file_resource_router,
)
from agent_runtime.file_resource.north_gateway.resource_create_contracts import (
    Base64CreateRequest,
)
from agent_runtime.file_resource.service import (
    FileResourceCancelledError,
    FileResourceService,
)
from agent_runtime.file_resource.settings_repository import (
    ObjectStorageSettingsRepository,
    object_storage_settings_from_payload,
)
from agent_runtime.file_resource.south_gateway.object_storage.aliyun_oss import (
    _MIN_OSS_SOCKET_TIMEOUT_SECONDS,
    _MULTIPART_UPLOAD_PART_SIZE_BYTES,
    _MULTIPART_UPLOAD_THRESHOLD_BYTES,
)
from agent_runtime.file_resource.south_gateway.object_storage.contracts import (
    ObjectStorageUploadCancelledError,
    UploadedObjectStorageResource,
)
from agent_runtime.file_resource.south_gateway.object_storage.runtime_configured import (
    OBJECT_STORAGE_STATUS_FAILED,
    OBJECT_STORAGE_STATUS_SKIPPED,
    OBJECT_STORAGE_STATUS_SUCCEEDED,
    OSS_DEGRADED_REASON_AUTH_ERROR,
    OSS_DEGRADED_REASON_BUCKET_ERROR,
    OSS_DEGRADED_REASON_NETWORK_ERROR,
    OSS_DEGRADED_REASON_NOT_CONFIGURED,
    OSS_DEGRADED_REASON_TIMEOUT,
    RuntimeConfiguredObjectStorageGateway,
    classify_oss_exception,
)
from agent_runtime.file_resource.upload_task_service import FileResourceUploadTaskService
from agent_runtime.llm_client.llm_request_models import LlmPromptRequest
from agent_runtime.llm_client.llm_request_service import LlmRequestService
from agent_runtime.llm_client.request_definitions import ResolvedRequestDefinitions
from agent_runtime.llm_model_registry.llm_model_registry_service import (
    ResolvedLlmProviderModel,
)
from agent_runtime.llm_model_registry.llm_provider_definition import (
    LlmApiKey,
    LlmRetryPolicy,
)


def _minimal_png_bytes(fill_byte: int = 1) -> bytes:
    width, height = 1, 1
    raw_row = bytes([0, fill_byte & 0xFF, 0, 0, 255])
    compressed = zlib.compress(raw_row)

    def _chunk(chunk_type: bytes, data: bytes) -> bytes:
        crc = zlib.crc32(chunk_type + data) & 0xFFFFFFFF
        return struct.pack(">I", len(data)) + chunk_type + data + struct.pack(">I", crc)

    ihdr = struct.pack(">IIBBBBB", width, height, 8, 6, 0, 0, 0)
    return b"\x89PNG\r\n\x1a\n" + _chunk(b"IHDR", ihdr) + _chunk(b"IDAT", compressed) + _chunk(b"IEND", b"")


# ── Step 1: 设置仓储与 REST 开关契约 ───────────────────────────


def test_settings_repository_migrates_legacy_sqlite_and_pg_payload(tmp_path: Path) -> None:
    db_root = tmp_path / "db"
    db_root.mkdir(parents=True, exist_ok=True)
    db_file = db_root / "object_storage_settings.db"
    with sqlite3.connect(str(db_file)) as conn:
        conn.execute(
            """
            CREATE TABLE object_storage_settings (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                gateway_provider TEXT NOT NULL,
                object_storage_endpoint TEXT NOT NULL,
                object_storage_region TEXT NOT NULL,
                object_storage_bucket_name TEXT NOT NULL,
                object_storage_public_base_url TEXT NOT NULL,
                object_storage_object_key_prefix TEXT NOT NULL,
                object_storage_access_key_id TEXT,
                object_storage_access_key_secret TEXT,
                connect_timeout_seconds INTEGER NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            INSERT INTO object_storage_settings (
                id, gateway_provider, object_storage_endpoint, object_storage_region,
                object_storage_bucket_name, object_storage_public_base_url,
                object_storage_object_key_prefix, object_storage_access_key_id,
                object_storage_access_key_secret, connect_timeout_seconds, updated_at
            ) VALUES (
                1, 'aliyun_oss', 'https://oss-cn-hongkong.aliyuncs.com', 'cn-hongkong',
                'bucket', 'https://bucket.oss-cn-hongkong.aliyuncs.com', 'prefix',
                'ak-id', 'ak-sec', 120, '2026-01-01T00:00:00Z'
            )
            """
        )
        conn.commit()

    repo = ObjectStorageSettingsRepository(lambda: str(db_root))
    loaded = repo.get_settings()
    assert loaded.replace_base64_with_url is True
    assert loaded.configured is True

    saved_off = repo.save_settings(
        gateway_provider=loaded.gateway_provider,
        object_storage_endpoint=loaded.object_storage_endpoint,
        object_storage_region=loaded.object_storage_region,
        object_storage_bucket_name=loaded.object_storage_bucket_name,
        object_storage_public_base_url=loaded.object_storage_public_base_url,
        object_storage_object_key_prefix=loaded.object_storage_object_key_prefix,
        object_storage_access_key_id="ak-id",
        object_storage_access_key_secret="ak-sec",
        connect_timeout_seconds=120,
        replace_base64_with_url=False,
    )
    assert saved_off.replace_base64_with_url is False
    assert saved_off.configured is True
    assert repo.get_settings().replace_base64_with_url is False

    # Legacy PG payload without replace_base64_with_url defaults to True
    pg_legacy = object_storage_settings_from_payload({"object_storage_access_key_id": "ak"})
    assert pg_legacy.replace_base64_with_url is True
    pg_false = object_storage_settings_from_payload({"replace_base64_with_url": False})
    assert pg_false.replace_base64_with_url is False


def test_object_storage_settings_rest_toggles_switch_without_exposing_secrets(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from agent_runtime.config import ConfigRegistry

    monkeypatch.setattr(
        ConfigRegistry,
        "instance",
        staticmethod(
            lambda: SimpleNamespace(
                file_resource_service=SimpleNamespace(local_resource_storage_root_path=str(tmp_path / "fr")),
                cloud_user_config_database=SimpleNamespace(is_postgresql_enabled=False),
            )
        ),
    )

    app = FastAPI()
    app.include_router(create_file_resource_router(), prefix="/api/file-resources")
    client = TestClient(app)

    initial = client.get("/api/file-resources/object-storage-settings").json()
    assert initial["replace_base64_with_url"] is True
    assert initial["object_storage_access_key_id"] is None

    updated = client.put(
        "/api/file-resources/object-storage-settings",
        json={
            "gateway_provider": initial["gateway_provider"],
            "object_storage_endpoint": initial["object_storage_endpoint"],
            "object_storage_region": initial["object_storage_region"],
            "object_storage_bucket_name": initial["object_storage_bucket_name"],
            "object_storage_public_base_url": initial["object_storage_public_base_url"],
            "object_storage_object_key_prefix": initial["object_storage_object_key_prefix"],
            "object_storage_access_key_id": "secret-ak-id",
            "object_storage_access_key_secret": "secret-ak-key",
            "connect_timeout_seconds": 120,
            "replace_base64_with_url": False,
        },
    ).json()
    assert updated["replace_base64_with_url"] is False
    assert updated["object_storage_access_key_id_configured"] is True
    assert updated["object_storage_access_key_id"] is None
    assert "secret-ak" not in str(updated)


# ── Step 2: 上传尽力而为、分类、分片阈值与去重 ─────────────────


def test_aliyun_oss_multipart_thresholds_and_timeout_floor() -> None:
    assert _MIN_OSS_SOCKET_TIMEOUT_SECONDS == 120
    assert _MULTIPART_UPLOAD_THRESHOLD_BYTES == 4 * 1024 * 1024
    assert _MULTIPART_UPLOAD_PART_SIZE_BYTES == 4 * 1024 * 1024


def test_classify_oss_exception_sanitizes_details() -> None:
    assert classify_oss_exception(TimeoutError("secret=ak123 timeout")) == OSS_DEGRADED_REASON_TIMEOUT
    assert classify_oss_exception(SimpleNamespace(status=403, code="AccessDenied")) == OSS_DEGRADED_REASON_AUTH_ERROR  # type: ignore[arg-type]
    assert classify_oss_exception(SimpleNamespace(status=404, code="NoSuchBucket")) == OSS_DEGRADED_REASON_BUCKET_ERROR  # type: ignore[arg-type]
    assert classify_oss_exception(ConnectionError("connection reset")) == OSS_DEGRADED_REASON_NETWORK_ERROR


def test_file_resource_best_effort_when_oss_unconfigured_or_failed(tmp_path: Path) -> None:
    repo = SqliteFileResourceArchiveRepository(tmp_path / "archive")
    local = LocalResourceStorage(str(tmp_path / "local"))
    settings_repo = ObjectStorageSettingsRepository(lambda: str(tmp_path / "settings"))
    gateway = RuntimeConfiguredObjectStorageGateway(settings_repo)
    service = FileResourceService(repo, local, gateway)
    try:
        png_b64 = base64.b64encode(_minimal_png_bytes(7)).decode("utf-8")
        # 1. Unconfigured OSS -> skipped + oss_not_configured, archive & local cache created
        res = service.create_resources_from_base64_contents(
            [Base64CreateRequest(resource_base64_content=png_b64, resource_mime_type="image/png")]
        )[0]
        assert res.object_storage_url == ""
        assert res.object_storage_status == OBJECT_STORAGE_STATUS_SKIPPED
        assert res.degraded_reason == OSS_DEGRADED_REASON_NOT_CONFIGURED
        assert Path(res.local_storage_path).exists()

        accessed = service.get_resources([res.resource_id])[0]
        assert accessed is not None
        assert accessed.resource_base64_content == png_b64
        assert accessed.object_storage_url == ""

        # 2. Dedup re-upload when still unconfigured -> reuses resource_id without error
        dup = service.create_resources_from_base64_contents(
            [Base64CreateRequest(resource_base64_content=png_b64, resource_mime_type="image/png")]
        )[0]
        assert dup.resource_id == res.resource_id
        assert dup.object_storage_status == OBJECT_STORAGE_STATUS_SKIPPED
        assert dup.degraded_reason == OSS_DEGRADED_REASON_NOT_CONFIGURED

        # 3. Deleting resource with empty URL when unconfigured succeeds cleanly
        service.delete_resources([res.resource_id])
        assert service.get_resources([res.resource_id])[0] is None
    finally:
        repo.close()


@pytest.mark.asyncio
async def test_async_file_resource_best_effort_on_oss_failure_and_cancel_failfast(tmp_path: Path) -> None:
    class FailingGateway:
        def __init__(self) -> None:
            self.mode = "timeout"
            self.deleted_ids: list[str] = []

        def upload_resource_content(
            self,
            resource_id: str,
            resource_content: bytes,
            resource_mime_type: str,
            *,
            progress_callback=None,
            cancel_checker=None,
        ) -> UploadedObjectStorageResource:
            if self.mode == "cancel":
                raise ObjectStorageUploadCancelledError("cancelled")
            if self.mode == "timeout":
                raise TimeoutError("oss timed out")
            return UploadedObjectStorageResource(resource_id=resource_id, object_storage_url=f"https://oss.example/{resource_id}")

        def delete_resource_content(self, resource_id: str) -> None:
            self.deleted_ids.append(resource_id)

    repo = SqliteFileResourceArchiveRepository(tmp_path / "archive")
    local = LocalResourceStorage(str(tmp_path / "local"))
    gateway = FailingGateway()
    service = FileResourceService(repo, local, gateway)
    try:
        png_b64 = base64.b64encode(_minimal_png_bytes(11)).decode("utf-8")
        # 1. Timeout failure -> failed + oss_upload_timeout, local cache preserved & archive saved
        res = (await service.acreate_resources_from_base64_contents(
            [Base64CreateRequest(resource_base64_content=png_b64, resource_mime_type="image/png")]
        ))[0]
        assert res.object_storage_url == ""
        assert res.object_storage_status == OBJECT_STORAGE_STATUS_FAILED
        assert res.degraded_reason == OSS_DEGRADED_REASON_TIMEOUT
        assert Path(res.local_storage_path).exists()
        assert res.resource_id in gateway.deleted_ids

        # 2. Re-upload when gateway recovers -> backfills existing archive
        gateway.mode = "ok"
        recovered = (await service.acreate_resources_from_base64_contents(
            [Base64CreateRequest(resource_base64_content=png_b64, resource_mime_type="image/png")]
        ))[0]
        assert recovered.resource_id == res.resource_id
        assert recovered.object_storage_url == f"https://oss.example/{res.resource_id}"
        assert recovered.object_storage_status == OBJECT_STORAGE_STATUS_SUCCEEDED
        assert recovered.degraded_reason is None

        # 3. Cancelled upload on brand new file -> fail-fast and cleans up local cache
        png2_b64 = base64.b64encode(_minimal_png_bytes(22)).decode("utf-8")
        gateway.mode = "cancel"
        with pytest.raises(FileResourceCancelledError):
            await service.acreate_resources_from_base64_contents(
                [Base64CreateRequest(resource_base64_content=png2_b64, resource_mime_type="image/png")]
            )
    finally:
        repo.close()


@pytest.mark.asyncio
async def test_upload_task_service_publishes_completed_with_skipped_status(tmp_path: Path) -> None:
    repo = SqliteFileResourceArchiveRepository(tmp_path / "archive")
    local = LocalResourceStorage(str(tmp_path / "local"))
    settings_repo = ObjectStorageSettingsRepository(lambda: str(tmp_path / "settings"))
    gateway = RuntimeConfiguredObjectStorageGateway(settings_repo)
    service = FileResourceService(repo, local, gateway)
    task_service = FileResourceUploadTaskService(service)
    try:
        png_b64 = base64.b64encode(_minimal_png_bytes(33)).decode("utf-8")
        task = task_service.create_task(
            resources=[Base64CreateRequest(resource_base64_content=png_b64, resource_mime_type="image/png")],
            names=["demo.png"],
        )
        for _ in range(50):
            snap = task_service.snapshot(task)
            if snap["status"] in {"completed", "failed", "cancelled"}:
                break
            await asyncio.sleep(0.02)
        snap = task_service.snapshot(task)
        assert snap["status"] == "completed"
        assert snap["resources"] is not None and len(snap["resources"]) == 1
        assert snap["resources"][0]["object_storage_status"] == OBJECT_STORAGE_STATUS_SKIPPED
        assert snap["resources"][0]["degraded_reason"] == OSS_DEGRADED_REASON_NOT_CONFIGURED
    finally:
        await task_service.aclose()
        repo.close()


# ── Step 3: 三重判定、能力矩阵、<multimodal_file> 与内联体积保护 ──


@pytest.mark.parametrize(
    ("target", "kind", "switch_on", "url", "expected_mode", "expected_reason"),
    [
        ("openai_responses", "image", True, "https://oss.example/img", "url", "url_selected"),
        ("openai_responses", "image", False, "https://oss.example/img", "base64", "user_switch_off"),
        ("openai_responses", "image", True, "", "base64", "oss_url_missing"),
        ("openai_responses", "pdf", True, "https://oss.example/doc", "url", "url_selected"),
        ("openai_chat_completions", "image", True, "https://oss.example/img", "url", "url_selected"),
        ("openai_chat_completions", "pdf", True, "https://oss.example/doc", "base64", "protocol_not_support_url"),
        ("openai_chat_completions", "pdf", False, "https://oss.example/doc", "base64", "protocol_not_support_url"),
        ("openai_chat_completions", "pdf", True, "file-abc", "file_id", "openai_file_id"),
        ("anthropic_messages", "image", True, "https://oss.example/img", "url", "url_selected"),
        ("anthropic_messages", "pdf", False, "https://oss.example/doc", "base64", "user_switch_off"),
        ("gemini_generate_content", "image", True, "https://oss.example/img", "base64", "protocol_not_support_url"),
        ("gemini_generate_content", "pdf", False, "https://oss.example/doc", "base64", "protocol_not_support_url"),
        ("gemini_generate_content", "pdf", True, "gs://bucket/doc.pdf", "gemini_native_uri", "gemini_native_uri"),
        ("zhipu_chat_completions", "pdf", True, "https://oss.example/doc", "url", "url_selected"),
        ("zhipu_chat_completions", "pdf", False, "https://oss.example/doc", "base64", "user_switch_off"),
    ],
)
def test_evaluate_media_transport_decision_matrix(
    target: str,
    kind: str,
    switch_on: bool,
    url: str,
    expected_mode: str,
    expected_reason: str,
) -> None:
    assert target in PROTOCOL_MEDIA_CAPABILITY_MATRIX
    decision = evaluate_media_transport(
        target,
        kind,
        replace_base64_with_url=switch_on,
        object_storage_url=url,
    )
    assert decision.mode == expected_mode
    assert decision.reason == expected_reason


@pytest.mark.asyncio
async def test_projection_switch_off_keeps_multimodal_file_url_and_media_ref_path_fallback() -> None:
    b64 = base64.b64encode(_minimal_png_bytes(5)).decode("utf-8")

    class MatrixResolver:
        async def resolve_resource(self, resource_id: str):
            if resource_id == "img-with-url":
                return ResolvedResource(
                    resource_id, "image/png", "image",
                    "https://oss.example/img-with-url", b64, "/tmp/img-with-url.png", len(_minimal_png_bytes(5)),
                )
            if resource_id == "img-local-only":
                return ResolvedResource(
                    resource_id, "image/png", "image",
                    "", b64, "/tmp/img-local-only.png", len(_minimal_png_bytes(5)),
                )
            raise KeyError(resource_id)

    resolver = MatrixResolver()
    conv = Conversation(
        id="c-matrix",
        general_system_prompt_template_id="g",
        messages=[UserMessage(content=(TextPart("hi"), ImagePart("img-with-url"), ImagePart("img-local-only")))],
    )

    # Switch OFF: native blocks use Base64 even when URL exists, while <multimodal_file> keeps url/path handle!
    rendered_off = await render_messages(conv, "openai_responses", resolver, {"replace_base64_with_url": False})
    content_off = rendered_off.input[0]["content"]
    assert {"type": "input_image", "image_url": f"data:image/png;base64,{b64}"} in content_off
    assert not any(
        isinstance(item, dict) and item.get("type") == "input_image" and str(item.get("image_url", "")).startswith("https://")
        for item in content_off
    )
    texts_off = [item["text"] for item in content_off if isinstance(item, dict) and item.get("type") == "input_text"]
    assert '<multimodal_file type="image" url="https://oss.example/img-with-url">' in texts_off
    assert '<multimodal_file type="image" path="/tmp/img-local-only.png">' in texts_off

    # Switch ON: per-resource independence (img-with-url -> URL, img-local-only -> Base64)
    rendered_on = await render_messages(conv, "openai_responses", resolver, {"replace_base64_with_url": True})
    content_on = rendered_on.input[0]["content"]
    assert {"type": "input_image", "image_url": "https://oss.example/img-with-url"} in content_on
    assert {"type": "input_image", "image_url": f"data:image/png;base64,{b64}"} in content_on

    # media_reference text fallback includes path= when url is empty
    ref_text = await media_reference(ImagePart("img-local-only"), resolver)
    assert "path=/tmp/img-local-only.png" in ref_text

    # Legacy resolve_resource_access fallback also preserves local_storage_path
    class LegacyResolver:
        async def get_resource_meta(self, resource_id):
            return SimpleNamespace(mime_type="image/png", resource_category="image", size_in_bytes=10, image_width=1, image_height=1, pdf_page_count=None, duration_seconds=None)

        async def get_public_url(self, resource_id):
            return None

        async def get_local_path(self, resource_id):
            return "/legacy/path.png"

        async def get_base64(self, resource_id):
            return b64

    resolved_legacy = await resolve_resource_access(LegacyResolver(), "legacy-id")
    assert resolved_legacy.local_storage_path == "/legacy/path.png"


@pytest.mark.asyncio
async def test_large_inline_media_is_not_blocked_and_url_bypass_consumes_zero_inline_bytes() -> None:
    tiny_b64 = base64.b64encode(b"x").decode("utf-8")
    large_size = 25 * 1024 * 1024

    class LargeResolver:
        async def resolve_resource(self, resource_id: str):
            return ResolvedResource(
                resource_id, "image/png", "image",
                "https://oss.example/big", tiny_b64, "/tmp/big.png", large_size,
            )

    conv = Conversation(
        id="c-size",
        general_system_prompt_template_id="g",
        messages=[UserMessage(content=(ImagePart("too-big"),))],
    )

    # Gemini forces inlineData -> succeeds without client-side size limit rejection
    tracker = InlineMediaBudgetTracker("gemini_generate_content")
    gemini_rendered = await render_messages(
        conv,
        "gemini_generate_content",
        LargeResolver(),
        {"replace_base64_with_url": True, "_inline_media_tracker": tracker},
    )
    assert any(
        isinstance(p, dict) and p.get("inlineData", {}).get("data") == tiny_b64
        for p in gemini_rendered.contents[0]["parts"]
    )
    assert tracker.total_inline_bytes == large_size

    # OpenAI Responses with switch ON & URL present -> URL transport consumes 0 inline bytes
    url_tracker = InlineMediaBudgetTracker("openai_responses")
    rendered = await render_messages(
        conv,
        "openai_responses",
        LargeResolver(),
        {"replace_base64_with_url": True, "_inline_media_tracker": url_tracker},
    )
    assert {"type": "input_image", "image_url": "https://oss.example/big"} in rendered.input[0]["content"]
    assert url_tracker.total_inline_bytes == 0


# ── Step 4: LlmRequestService 快照锁定与降级元信息透出 ────────────


@pytest.mark.asyncio
async def test_llm_request_service_locks_switch_snapshot_and_allows_large_inline_media() -> None:
    png_b64 = base64.b64encode(_minimal_png_bytes(9)).decode("utf-8")

    class FakeRepo:
        def __init__(self, switch_val: bool) -> None:
            self.switch_val = switch_val

        def get_settings(self):
            return SimpleNamespace(replace_base64_with_url=self.switch_val)

    repo = FakeRepo(False)
    captured_rendered: list[object] = []

    class FakeClient:
        api_format = "openai_responses"
        owns_credentials_and_retries = False

        async def request(self, **kwargs):
            captured_rendered.append(kwargs["rendered_messages"])
            return {
                "id": "resp-1",
                "output": [
                    {
                        "type": "message",
                        "role": "assistant",
                        "content": [{"type": "output_text", "text": "ok"}],
                    }
                ],
                "usage": {"input_tokens": 10, "output_tokens": 2, "total_tokens": 12},
            }

    class FakeResolver:
        async def resolve_resource(self, resource_id: str):
            return ResolvedResource(
                resource_id, "image/png", "image",
                "https://oss.example/img", png_b64, "/tmp/img.png", len(_minimal_png_bytes(9)),
            )

    class FakeDefResolver:
        async def resolve(self, request, resolved):
            return ResolvedRequestDefinitions(instructions="sys", tools=(), agent_definitions={}, fingerprint="fp")

    published_events: list[tuple[str, dict]] = []

    class CapturingPublisher:
        async def publish(self, context, event_type, payload, *, source=None, metadata=None):
            published_events.append((event_type, dict(payload)))

    service = LlmRequestService(
        [FakeClient()],
        FakeResolver(),
        event_publisher=CapturingPublisher(),
        definition_resolver=FakeDefResolver(),
        object_storage_settings_accessor=lambda: repo,
    )
    resolved_model = ResolvedLlmProviderModel(
        provider_id="p1",
        binding_id="b1",
        model_id="m1",
        model_alias="m1",
        api_format="openai_responses",
        sdk_platform="openai",
        api_base_url="https://api.example.com",
        api_keys=(LlmApiKey(key="sk-1", name="k1"),),
        custom_headers={},
        retry=LlmRetryPolicy(max_retries_per_key=2, initial_delay_seconds=0.0, max_delay_seconds=0.0, retryable_status_codes=(500,)),
        tool_choice=None,
        thinking=None,
        custom_request_params=None,
        context_window=128000,
        max_output_tokens=4096,
        compression_threshold=100000,
        supports_tool_calling=True,
        supports_structured_output=True,
        supported_input_modalities=("text", "image", "pdf"),
    )
    conv = Conversation(
        id="conv-llm",
        general_system_prompt_template_id="general",
        messages=[UserMessage(content=(ImagePart("img-1"),))],
    )

    # 1. Switch OFF -> request sends Base64 & emits user_switch_off notice
    resp1 = await service.send_prompt(LlmPromptRequest(conversation=conv, resolved_model=resolved_model))
    assert any(
        isinstance(item, dict) and item.get("type") == "input_image" and str(item.get("image_url", "")).startswith("data:")
        for item in captured_rendered[0].input[0]["content"]  # type: ignore[attr-defined]
    )
    assert len(resp1.media_degradation_notices) == 1
    assert resp1.media_degradation_notices[0]["reason_code"] == "user_switch_off"
    completed = [payload for etype, payload in published_events if etype == "llm.response.completed"]
    assert len(completed) == 1 and completed[0]["media_degradation_notices"][0]["reason_code"] == "user_switch_off"

    # 2. Switch turned ON -> next request immediately sends OSS URL without restart, zero degradation notices
    repo.switch_val = True
    resp2 = await service.send_prompt(LlmPromptRequest(conversation=conv, resolved_model=resolved_model))
    assert {"type": "input_image", "image_url": "https://oss.example/img"} in captured_rendered[1].input[0]["content"]  # type: ignore[attr-defined]
    assert resp2.media_degradation_notices == ()

    # 3. Large inline media without OSS URL proceeds directly to the provider without client-side blocking
    call_counter = {"count": 0}

    class CountingClient(FakeClient):
        async def request(self, **kwargs):
            call_counter["count"] += 1
            return await super().request(**kwargs)

    large_size = 40 * 1024 * 1024

    class BigResolver:
        async def resolve_resource(self, resource_id: str):
            return ResolvedResource(resource_id, "image/png", "image", "", png_b64, "/tmp/big.png", large_size)

    large_service = LlmRequestService(
        [CountingClient()],
        BigResolver(),
        definition_resolver=FakeDefResolver(),
        object_storage_settings_accessor=lambda: FakeRepo(True),
    )
    resp3 = await large_service.send_prompt(LlmPromptRequest(conversation=conv, resolved_model=resolved_model))
    assert call_counter["count"] == 1
    assert resp3.media_degradation_notices[0]["reason_code"] == "oss_url_missing"
