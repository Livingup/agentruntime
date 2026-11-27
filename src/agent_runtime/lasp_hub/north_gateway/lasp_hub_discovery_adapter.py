# -*- coding: utf-8 -*-
"""LASP 服务发现、WebSocket 长连接与临时附件下载适配器（挂载于 SPA 静态托底之前）。"""
from __future__ import annotations

from fastapi import APIRouter, HTTPException, Query, Request, Response, WebSocket
from fastapi.responses import JSONResponse

from agent_runtime.lasp_hub.north_gateway.lasp_hub_contracts import LaspHubGateway


def create_lasp_discovery_router(gateway: LaspHubGateway) -> APIRouter:
    router = APIRouter()

    @router.get("/.well-known/lasp", include_in_schema=False)
    async def lasp_well_known(request: Request) -> JSONResponse:
        if not gateway.is_runtime_ready():
            return JSONResponse(
                {
                    "detail": "Runtime 尚未完成账号与系统初始化。",
                    "code": "auth_bootstrap_required",
                },
                status_code=503,
            )
        client_host = request.client.host if request.client else None
        descriptor = await gateway.get_discovery_descriptor(client_host=client_host)
        return JSONResponse(descriptor)

    @router.websocket("/lasp/ws")
    async def lasp_websocket_endpoint(websocket: WebSocket) -> None:
        await gateway.handle_ws_connection(websocket)

    @router.get("/lasp/files/{attachment_id}", include_in_schema=False)
    async def lasp_download_attachment(
        attachment_id: str,
        token: str = Query(default=""),
    ) -> Response:
        if not gateway.is_runtime_ready():
            raise HTTPException(status_code=503, detail="Runtime 尚未初始化完成。")
        try:
            loaded = await gateway.read_attachment_content(
                attachment_id,
                token=token,
                require_token=True,
            )
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        if loaded is None:
            raise HTTPException(status_code=404, detail="附件不存在。")
        record, content = loaded
        return Response(
            content=content,
            media_type=record.mime_type,
            headers={"Cache-Control": "no-store"},
        )

    return router
