# -*- coding: utf-8 -*-
"""Tests for LLM/Image/Web lightweight probe endpoints and user-configurable OSS defaults."""
from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

from fastapi import FastAPI
from fastapi.testclient import TestClient

from agent_runtime.cloud_user_config.north_gateway.bootstrap_rest_adapter import (
    create_runtime_bootstrap_router,
)
from agent_runtime.conversation_message.message.models import AssistantMessage, TextPart
from agent_runtime.file_resource.settings_repository import (
    DEFAULT_OBJECT_STORAGE_BUCKET_NAME,
    DEFAULT_OBJECT_STORAGE_ENDPOINT,
    DEFAULT_OBJECT_STORAGE_PUBLIC_BASE_URL,
    DEFAULT_OBJECT_STORAGE_REGION,
    ObjectStorageSettingsRepository,
    object_storage_settings_from_payload,
)
from agent_runtime.image_generation.models import GeneratedImageResource, ImageGenerationResult
from agent_runtime.image_generation.north_gateway.image_generation_rest_adapter import (
    create_image_generation_router,
)
from agent_runtime.image_generation.service import ImageGenerationService
from agent_runtime.llm_api_protocol import (
    API_FORMAT_OPENAI_CHAT_COMPLETIONS,
    API_FORMAT_OPENAI_RESPONSES,
)
from agent_runtime.llm_client import policy_probe
from agent_runtime.llm_model_registry.llm_execution_policy import (
    LlmExecutionPolicy,
    LlmExecutionPolicyCandidate,
)
from agent_runtime.llm_model_registry.llm_model_registry_service import (
    ResolvedLlmExecutionPolicy,
    ResolvedLlmProviderModel,
)
from agent_runtime.llm_model_registry.llm_provider_definition import LlmApiKey, LlmRetryPolicy
from agent_runtime.llm_model_registry.north_gateway.llm_model_registry_rest_adapter import (
    create_llm_model_registry_router,
)
from agent_runtime.web_tools.models import WebToolPolicyCandidate, WebToolResult, WebToolsRuntimeSettings
from agent_runtime.web_tools.north_gateway.web_tools_rest_adapter import create_web_tools_router
from agent_runtime.web_tools.service import WebToolsService


def _resolved_model(api_format: str = API_FORMAT_OPENAI_RESPONSES) -> ResolvedLlmProviderModel:
    return ResolvedLlmProviderModel(
        provider_id="prov-1",
        binding_id="bind-1",
        model_id="gpt-6.2-Astra",
        model_alias="gpt-6.2-Astra",
        api_format=api_format,
        sdk_platform="openai",
        api_base_url="https://api.example.com/v1",
        api_keys=(LlmApiKey(key="sk-secret-do-not-leak-1234567890", name="k1"),),
        custom_headers={},
        retry=LlmRetryPolicy(),
        tool_choice=None,
        thinking=None,
        custom_request_params=None,
        context_window=1000000,
        max_output_tokens=128000,
        compression_threshold=272000,
        supports_tool_calling=True,
        supports_structured_output=False,
        supported_input_modalities=("text",),
    )


def test_oss_defaults_are_empty_and_bootstrap_requires_user_oss_fields(tmp_path, monkeypatch) -> None:
    assert DEFAULT_OBJECT_STORAGE_ENDPOINT == ""
    assert DEFAULT_OBJECT_STORAGE_REGION == ""
    assert DEFAULT_OBJECT_STORAGE_BUCKET_NAME == ""
    assert DEFAULT_OBJECT_STORAGE_PUBLIC_BASE_URL == ""

    repo = ObjectStorageSettingsRepository(lambda: str(tmp_path))
    initial = repo.get_settings()
    assert initial.object_storage_endpoint == ""
    assert initial.object_storage_region == ""
    assert initial.object_storage_bucket_name == ""
    assert initial.object_storage_public_base_url == ""
    assert initial.configured is False

    from_empty_pg = object_storage_settings_from_payload({"object_storage_access_key_id": "ak"})
    assert from_empty_pg.object_storage_bucket_name == ""
    assert from_empty_pg.configured is False

    from agent_runtime.config import ConfigRegistry

    monkeypatch.setattr(
        ConfigRegistry,
        "instance",
        staticmethod(
            lambda: SimpleNamespace(
                active_cloud_database=None,
                cloud_user_config_database=SimpleNamespace(is_postgresql_enabled=False, bootstrap_data_dir=str(tmp_path)),
                cloud_user_config_database_base=SimpleNamespace(is_postgresql_enabled=False, bootstrap_data_dir=str(tmp_path)),
            )
        ),
    )
    app = FastAPI()
    app.include_router(
        create_runtime_bootstrap_router(cloud_user_config_database_active_at_start=False),
        prefix="/api/runtime-bootstrap",
    )
    client = TestClient(app)
    monkeypatch.setattr(
        "agent_runtime.cloud_user_config.north_gateway.bootstrap_rest_adapter._cloud_database_configured",
        lambda: True,
    )
    resp = client.post(
        "/api/runtime-bootstrap/configure",
        json={
            "object_storage_settings": {
                "object_storage_access_key_id": "ak",
                "object_storage_access_key_secret": "sk",
            }
        },
    )
    assert resp.status_code == 400
    assert "Region" in resp.json()["detail"]
    assert "Bucket" in resp.json()["detail"]


def test_llm_policy_test_endpoint_success_and_sanitized_failure() -> None:
    resolved = _resolved_model()
    policy = ResolvedLlmExecutionPolicy(
        policy_group_id="main-policy",
        name="Main",
        description=None,
        unsupported_input_modality_strategy="degrade",
        candidates=(
            SimpleNamespace(
                candidate=LlmExecutionPolicyCandidate(
                    id="c1", provider_id="prov-1", model_binding_id="bind-1", enabled=True
                ),
                resolved_model=resolved,
            ),
        ),
    )
    gateway = MagicMock()
    gateway.resolve_execution_policy.return_value = policy

    ok_llm = MagicMock()
    ok_llm.send_prompt = AsyncMock(
        return_value=SimpleNamespace(
            assistant_message=AssistantMessage(content=[TextPart(text="OK ready")], source_provider="openai"),
        )
    )

    app = FastAPI()
    app.include_router(
        create_llm_model_registry_router(
            gateway,
            execution_policy_tester=lambda pid: policy_probe.test_execution_policy(
                pid, registry_gateway=gateway, llm_request_service=ok_llm
            ),
        ),
        prefix="/api/llm-registry",
    )
    client = TestClient(app)
    ok_resp = client.post("/api/llm-registry/execution-policies/main-policy/test")
    assert ok_resp.status_code == 200
    body = ok_resp.json()
    assert body["success"] is True
    assert body["provider_id"] == "prov-1"
    assert body["reply_preview"] == "OK ready"
    assert "sk-secret" not in str(body)

    # Failure case sanitizes secret material and does not crash
    fail_llm = MagicMock()
    fail_llm.send_prompt = AsyncMock(
        side_effect=RuntimeError("401 Unauthorized using key sk-secret-do-not-leak-1234567890")
    )
    app_fail = FastAPI()
    app_fail.include_router(
        create_llm_model_registry_router(
            gateway,
            execution_policy_tester=lambda pid: policy_probe.test_execution_policy(
                pid, registry_gateway=gateway, llm_request_service=fail_llm
            ),
        ),
        prefix="/api/llm-registry",
    )
    fail_resp = TestClient(app_fail).post("/api/llm-registry/execution-policies/main-policy/test")
    assert fail_resp.status_code == 200
    fail_body = fail_resp.json()
    assert fail_body["success"] is False
    assert "[REDACTED]" in fail_body["error_message"]
    assert "sk-secret-do-not-leak" not in fail_body["error_message"]


def test_image_generation_test_endpoint_cleans_up_probe_resource() -> None:
    resolved = _resolved_model(api_format="openai_images_generations")
    policy = ResolvedLlmExecutionPolicy(
        policy_group_id="img-policy",
        name="Img",
        description=None,
        unsupported_input_modality_strategy="skip_candidate",
        candidates=(
            SimpleNamespace(
                candidate=LlmExecutionPolicyCandidate(
                    id="c1", provider_id="prov-1", model_binding_id="bind-1", enabled=True
                ),
                resolved_model=resolved,
            ),
        ),
    )
    settings_repo = MagicMock()
    settings_repo.get_settings.return_value = SimpleNamespace(llm_policy_group_id="img-policy", updated_at=None)
    registry_gw = MagicMock()
    registry_gw.resolve_execution_policy.return_value = policy
    class _FakeFileResourceService:
        def __init__(self) -> None:
            self.deleted_batches: list[list[str]] = []

        def delete_resources(self, resource_ids: list[str]) -> None:
            self.deleted_batches.append(list(resource_ids))

    file_svc = _FakeFileResourceService()

    service = ImageGenerationService(
        settings_repository=settings_repo,
        llm_registry_gateway=registry_gw,
        file_resource_service=file_svc,
        llm_request_service=MagicMock(),
    )
    service.generate_image = AsyncMock(
        return_value=ImageGenerationResult(
            images=(
                GeneratedImageResource(
                    resource_id="res_probe_img_1",
                    object_storage_url="",
                    local_storage_path="/tmp/probe.png",
                    mime_type="image/png",
                ),
            ),
            provider_id="prov-1",
            binding_id="bind-1",
            model_id="gpt-image-2.6-flare",
            model_alias="gpt-image-2.6-flare",
            api_format="openai_images_generations",
            candidate_index=0,
            api_key_index=0,
            attempt_count=1,
            request_params={},
        )
    )

    app = FastAPI()
    app.include_router(create_image_generation_router(service), prefix="/api/image-generation")
    resp = TestClient(app).post("/api/image-generation/test")
    assert resp.status_code == 200
    body = resp.json()
    assert body["success"] is True
    assert body["resource_cleaned"] is True
    assert file_svc.deleted_batches == [["res_probe_img_1"]]


def test_web_tools_test_endpoint_handles_unset_and_success() -> None:
    empty_repo = MagicMock()
    empty_repo.get_settings.return_value = WebToolsRuntimeSettings(candidates=())
    unset_svc = WebToolsService(
        settings_repository=empty_repo,
        llm_registry_gateway=MagicMock(),
        llm_request_service=MagicMock(),
    )
    app_unset = FastAPI()
    app_unset.include_router(create_web_tools_router(unset_svc), prefix="/api/web-tools")
    resp_unset = TestClient(app_unset).post("/api/web-tools/test")
    assert resp_unset.status_code == 200
    assert resp_unset.json()["success"] is False
    assert resp_unset.json()["error_type"] == "configuration_error"

    resolved = _resolved_model()
    ok_repo = MagicMock()
    ok_repo.get_settings.return_value = WebToolsRuntimeSettings(
        candidates=(WebToolPolicyCandidate(id="c1", provider_id="prov-1", model_binding_id="bind-1", enabled=True),)
    )
    reg_gw = MagicMock()
    reg_gw.resolve_provider_model.return_value = resolved
    ok_svc = WebToolsService(
        settings_repository=ok_repo,
        llm_registry_gateway=reg_gw,
        llm_request_service=MagicMock(),
    )
    ok_svc.web_search = AsyncMock(
        return_value=WebToolResult(
            operation="web_search",
            content="Python is a programming language.",
            data={"summary": "Python official website summary."},
            provider_id="prov-1",
            binding_id="bind-1",
            model_id="gpt-6.2-Astra",
            model_alias="gpt-6.2-Astra",
            api_format=API_FORMAT_OPENAI_RESPONSES,
            candidate_index=0,
            attempt_count=1,
            api_key_index=0,
        )
    )
    app_ok = FastAPI()
    app_ok.include_router(create_web_tools_router(ok_svc), prefix="/api/web-tools")
    resp_ok = TestClient(app_ok).post("/api/web-tools/test")
    assert resp_ok.status_code == 200
    body_ok = resp_ok.json()
    assert body_ok["success"] is True
    assert body_ok["candidate_count"] == 1
    assert "Python" in body_ok["result_preview"]


def test_web_tools_settings_exposes_supported_protocols_and_validates_protocol_id() -> None:
    saved: list[WebToolsRuntimeSettings] = []
    current = WebToolsRuntimeSettings(
        candidates=(
            WebToolPolicyCandidate(
                id="c1",
                provider_id="deepseek",
                model_binding_id="ds-chat",
                enabled=True,
                protocol_id="deepseek_web_tools",
            ),
        )
    )

    class _Repo:
        def get_settings(self) -> WebToolsRuntimeSettings:
            return saved[-1] if saved else current

        def save_settings(self, *, candidates):
            nxt = WebToolsRuntimeSettings(candidates=candidates, updated_at="2026-12-09T00:00:00Z")
            saved.append(nxt)
            return nxt

    reg_gw = MagicMock()
    reg_gw.resolve_provider_model.return_value = _resolved_model(api_format=API_FORMAT_OPENAI_CHAT_COMPLETIONS)
    svc = WebToolsService(
        settings_repository=_Repo(),
        llm_registry_gateway=reg_gw,
        llm_request_service=MagicMock(),
    )
    app = FastAPI()
    app.include_router(create_web_tools_router(svc), prefix="/api/web-tools")
    client = TestClient(app)

    get_resp = client.get("/api/web-tools/settings")
    assert get_resp.status_code == 200
    get_body = get_resp.json()
    assert [p["id"] for p in get_body["supported_protocols"]] == [
        "openai_responses",
        "deepseek_web_tools",
        "zhipu_chat_completions",
        "gemini_generate_content",
        "anthropic_messages",
    ]
    assert get_body["candidates"][0]["protocol_id"] == "deepseek_web_tools"

    # Reject candidate whose protocol_id does not permit openai_chat_completions
    bad_resp = client.put(
        "/api/web-tools/settings",
        json={
            "candidates": [
                {
                    "id": "bad",
                    "provider_id": "deepseek",
                    "model_binding_id": "ds-chat",
                    "enabled": True,
                    "protocol_id": "openai_responses",
                }
            ]
        },
    )
    assert bad_resp.status_code == 400

    # Accept valid explicit protocol_id
    put_resp = client.put(
        "/api/web-tools/settings",
        json={
            "candidates": [
                {
                    "id": "ok_ds",
                    "provider_id": "deepseek",
                    "model_binding_id": "ds-chat",
                    "enabled": True,
                    "protocol_id": "deepseek_web_tools",
                }
            ]
        },
    )
    assert put_resp.status_code == 200
    assert put_resp.json()["candidates"][0]["protocol_id"] == "deepseek_web_tools"
