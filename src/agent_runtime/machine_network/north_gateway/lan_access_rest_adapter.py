# -*- coding: utf-8 -*-
"""本机网络设置 REST 接入适配。

挂在 /api/machine-network 路由下。写入口只允许 loopback 来源：监听地址一旦
能被局域网或公网设备改写，等于把服务的可达性与暴露面交给别人控制。
"""
from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel

from agent_runtime.auth.runtime_access_policy import (
    is_loopback_client_host,
    request_client_host,
)
from agent_runtime.machine_network.lan_access_definition import LanAccessSettings
from agent_runtime.machine_network.lan_access_service import LanAccessService

LAN_ACCESS_LOCAL_ONLY_DETAIL = (
    '局域网访问开关只能在运行 Runtime 的本机修改。'
    '请回到这台电脑上的 Electron 窗口或本机浏览器操作。'
)


class LanAccessSettingsResponse(BaseModel):
    enabled: bool
    configured_host: str
    configured_host_token: str
    active_host: str
    service_port: int
    config_path: str
    restart_required: bool
    updated_at: str | None = None


class LanAccessSettingsUpdateBody(BaseModel):
    enabled: bool


def create_lan_access_router(service: LanAccessService) -> APIRouter:
    router = APIRouter()

    @router.get('/lan-access', response_model=LanAccessSettingsResponse)
    async def get_lan_access_settings() -> LanAccessSettingsResponse:
        return _to_response(await service.aget_settings())

    @router.put('/lan-access', response_model=LanAccessSettingsResponse)
    async def update_lan_access_settings(
        body: LanAccessSettingsUpdateBody,
        request: Request,
    ) -> LanAccessSettingsResponse:
        _ensure_local_request(request)
        try:
            settings = await service.aset_enabled(body.enabled)
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        return _to_response(settings)

    return router


def _to_response(settings: LanAccessSettings) -> LanAccessSettingsResponse:
    return LanAccessSettingsResponse(
        enabled=settings.enabled,
        configured_host=settings.configured_host,
        configured_host_token=settings.configured_host_token,
        active_host=settings.active_host,
        service_port=settings.service_port,
        config_path=settings.config_path,
        restart_required=settings.restart_required,
        updated_at=settings.updated_at,
    )


def _ensure_local_request(request: Request) -> None:
    if not is_loopback_client_host(request_client_host(request)):
        raise HTTPException(status_code=403, detail=LAN_ACCESS_LOCAL_ONLY_DETAIL)
    if not _host_header_is_loopback(request.headers.get('host')):
        raise HTTPException(status_code=403, detail=LAN_ACCESS_LOCAL_ONLY_DETAIL)


def _host_header_is_loopback(value: str | None) -> bool:
    """Host 头兜底：FRP 会把远端请求转成 127.0.0.1，仅凭 client host 挡不住。"""
    text = (value or '').strip().lower()
    if not text:
        return False
    if text.startswith('['):
        end = text.find(']')
        if end == -1:
            return False
        text = text[1:end]
    elif ':' in text:
        text = text.rsplit(':', 1)[0]
    return is_loopback_client_host(text)
