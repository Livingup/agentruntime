# -*- coding: utf-8 -*-
"""LASP Client 状态与连接设置 REST 适配器（/api/lasp-client/*）。"""
from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from agent_runtime.lasp_client.north_gateway.lasp_client_contracts import LaspClientGateway

_DESKTOP_BRIDGE_KEEPALIVE_SECONDS = 15.0


class LaspClientSettingsUpdateBody(BaseModel):
    enabled: bool = True
    use_local_hub: bool = True
    registry_url: str = ""
    api_key: str | None = None


class DesktopCommandAckBody(BaseModel):
    success: bool = False
    result: dict[str, Any] = Field(default_factory=dict)
    error_code: str | None = None
    message: str | None = None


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

    @router.get("/desktop-bridge/events")
    async def subscribe_desktop_bridge_events(request: Request) -> StreamingResponse:
        session_id, queue = gateway.open_desktop_bridge_session()

        async def event_generator():
            try:
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        frame = await asyncio.wait_for(
                            queue.get(),
                            timeout=_DESKTOP_BRIDGE_KEEPALIVE_SECONDS,
                        )
                    except asyncio.TimeoutError:
                        ping_payload = json.dumps(
                            {
                                "bridge_session_id": session_id,
                                "server_time": datetime.now(timezone.utc).isoformat(),
                            },
                            ensure_ascii=False,
                            separators=(",", ":"),
                        )
                        yield f"event: bridge.ping\ndata: {ping_payload}\n\n"
                        continue
                    if frame is None:
                        break
                    event_name = str(frame.get("event") or "message")
                    data_json = json.dumps(
                        frame.get("data") or {},
                        ensure_ascii=False,
                        separators=(",", ":"),
                    )
                    yield f"event: {event_name}\ndata: {data_json}\n\n"
            finally:
                gateway.close_desktop_bridge_session(session_id)

        return StreamingResponse(
            event_generator(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    @router.post("/desktop-bridge/commands/{command_id}/ack")
    async def ack_desktop_bridge_command(
        command_id: str,
        body: DesktopCommandAckBody,
    ) -> dict[str, Any]:
        accepted = gateway.acknowledge_desktop_command(
            command_id,
            success=body.success,
            result=body.result,
            error_code=body.error_code,
            message=body.message,
        )
        return {"accepted": accepted, "command_id": command_id}

    return router
