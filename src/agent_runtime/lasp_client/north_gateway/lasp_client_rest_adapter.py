# -*- coding: utf-8 -*-
"""LASP Client 状态与连接设置 REST 适配器（/api/lasp-client/*）。"""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from agent_runtime.lasp_client.north_gateway.lasp_client_contracts import LaspClientGateway


class LaspClientSettingsUpdateBody(BaseModel):
    enabled: bool = True
    use_local_hub: bool = True
    registry_url: str = ""
    api_key: str | None = None


def create_lasp_client_router(gateway: LaspClientGateway) -> APIRouter:
    router = APIRouter()

    @router.get("/status")
    async def get_client_status() -> dict[str, Any]:
        status = await gateway.get_status()
        return status.to_dict()

    @router.get("/settings")
    async def get_client_settings(expose_secret: bool = Query(default=False)) -> dict[str, Any]:
        return await gateway.get_settings(expose_secret=expose_secret)

    @router.put("/settings")
    async def update_client_settings(body: LaspClientSettingsUpdateBody) -> dict[str, Any]:
        try:
            return await gateway.update_settings(
                enabled=body.enabled,
                use_local_hub=body.use_local_hub,
                registry_url=body.registry_url,
                api_key=body.api_key,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    return router
