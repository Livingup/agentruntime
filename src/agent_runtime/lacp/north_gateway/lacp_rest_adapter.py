from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.lacp.bridge import AgentRuntimeLacpBridge
from agent_runtime.lacp.models import LacpClientStatus, LacpInstanceRegistration
from agent_runtime.lacp.settings_repository import LacpSettingsRepository


class LacpRegistrationResponse(BaseModel):
    instance_id: str
    role_name: str
    description: str
    workspace: str | None = None
    enabled: bool
    status: str
    error_code: str | None = None
    error_message: str | None = None
    updated_at: str


class LacpInstanceEnableBody(BaseModel):
    enabled: bool = True


class LacpRegistrationListResponse(BaseModel):
    registrations: list[LacpRegistrationResponse] = Field(default_factory=list)


class LacpSettingsResponse(BaseModel):
    enabled: bool
    registry_url: str
    api_key: str | None = None
    api_key_configured: bool
    # 历史配置兼容字段；实例是否注册只由各自的用户开关决定。
    auto_register_definition_ids: list[str] = Field(default_factory=list)
    db_path: str
    updated_at: str | None = None


class LacpSettingsUpdateBody(BaseModel):
    enabled: bool
    registry_url: str = ""
    api_key: str | None = None
    # None 表示保持现有清单不变；显式传列表则整体覆盖。
    auto_register_definition_ids: list[str] | None = None


class LacpClientStatusResponse(BaseModel):
    enabled: bool
    running: bool
    connected: bool
    registry_url: str
    ws_endpoint: str | None = None
    last_error: str | None = None
    last_connected_at: str | None = None
    last_disconnected_at: str | None = None
    reconnect_attempt: int = 0
    # 本进程中由创建、Scene attach 或用户开关实际触发且未注销的实例数。
    registration_count: int
    # 当前 WebSocket 上已获 ack 且未注销的实例数；断线必须为 0。
    registered_count: int


def create_lacp_router(
    bridge: AgentRuntimeLacpBridge,
    settings_repository: LacpSettingsRepository,
) -> APIRouter:
    router = APIRouter()

    @router.get("/registrations", response_model=LacpRegistrationListResponse)
    def list_registrations() -> LacpRegistrationListResponse:
        return LacpRegistrationListResponse(
            registrations=[_registration_response(item) for item in bridge.list_registrations()],
        )

    @router.get("/status", response_model=LacpClientStatusResponse)
    def get_client_status() -> LacpClientStatusResponse:
        registration_count, registered_count = bridge.registration_counts()
        return _client_status_response(
            bridge.client_status(),
            registration_count=registration_count,
            registered_count=registered_count,
        )

    @router.get("/settings", response_model=LacpSettingsResponse)
    def get_settings() -> LacpSettingsResponse:
        return _settings_response(settings_repository)

    @router.put("/settings", response_model=LacpSettingsResponse)
    async def update_settings(body: LacpSettingsUpdateBody) -> LacpSettingsResponse:
        registry_url = body.registry_url.strip()
        current = await monitored_to_thread(
            settings_repository.get_settings,
            operation="lacp.get_settings",
            caller="lacp_rest_adapter.update_settings",
            pool=BlockingPool.DB_CORE,
        )
        next_api_key = current.api_key if body.api_key is None else body.api_key.strip()
        if body.enabled:
            if not registry_url:
                raise HTTPException(status_code=400, detail="LACP registry URL is required when LACP is enabled.")
            if not next_api_key:
                raise HTTPException(status_code=400, detail="LACP API key is required when LACP is enabled.")
        auto_ids = (
            body.auto_register_definition_ids
            if body.auto_register_definition_ids is not None
            else current.auto_register_definition_ids
        )
        try:
            await monitored_to_thread(
                lambda: settings_repository.save_settings(
                    enabled=body.enabled,
                    registry_url=registry_url,
                    api_key=next_api_key,
                    auto_register_definition_ids=auto_ids,
                ),
                operation="lacp.save_settings",
                caller="lacp_rest_adapter.update_settings",
                pool=BlockingPool.DB_CORE,
            )
            await bridge.reload_client_from_config()
        except HTTPException:
            raise
        except Exception as exc:
            raise HTTPException(status_code=500, detail=f"LACP settings update failed: {exc}") from exc
        return await monitored_to_thread(
            _settings_response,
            settings_repository,
            operation="lacp.settings_response",
            caller="lacp_rest_adapter.update_settings",
            pool=BlockingPool.DB_CORE,
        )

    @router.get("/instances/{instance_id}/registration", response_model=LacpRegistrationResponse)
    async def get_instance_registration(instance_id: str) -> LacpRegistrationResponse:
        try:
            return _registration_response(await bridge.aget_registration_view(instance_id))
        except KeyError:
            raise HTTPException(status_code=404, detail=f"Agent instance not found: {instance_id}")

    @router.put("/instances/{instance_id}/registration", response_model=LacpRegistrationResponse)
    async def set_instance_registration(instance_id: str, body: LacpInstanceEnableBody) -> LacpRegistrationResponse:
        try:
            if body.enabled:
                item = await bridge.enable_instance(instance_id)
            else:
                item = await bridge.disable_instance(instance_id)
        except KeyError:
            raise HTTPException(status_code=404, detail=f"Agent instance not found: {instance_id}")
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        return _registration_response(item or await bridge.aget_registration_view(instance_id))

    return router


def _registration_response(item: LacpInstanceRegistration) -> LacpRegistrationResponse:
    return LacpRegistrationResponse(
        instance_id=item.instance_id,
        role_name=item.role_name,
        description=item.description,
        workspace=item.workspace,
        enabled=item.enabled,
        status=item.status,
        error_code=item.error_code,
        error_message=item.error_message,
        updated_at=item.updated_at,
    )


def _client_status_response(
    item: LacpClientStatus,
    *,
    registration_count: int,
    registered_count: int,
) -> LacpClientStatusResponse:
    return LacpClientStatusResponse(
        enabled=item.enabled,
        running=item.running,
        connected=item.connected,
        registry_url=item.registry_url,
        ws_endpoint=item.ws_endpoint,
        last_error=item.last_error,
        last_connected_at=item.last_connected_at,
        last_disconnected_at=item.last_disconnected_at,
        reconnect_attempt=item.reconnect_attempt,
        registration_count=registration_count,
        registered_count=registered_count,
    )


def _settings_response(settings_repository: LacpSettingsRepository) -> LacpSettingsResponse:
    settings = settings_repository.get_settings()
    return LacpSettingsResponse(
        enabled=settings.enabled,
        registry_url=settings.registry_url,
        api_key=settings.api_key,
        api_key_configured=bool((settings.api_key or "").strip()),
        auto_register_definition_ids=list(settings.auto_register_definition_ids),
        db_path=str(settings_repository.db_path()),
        updated_at=settings.updated_at,
    )
