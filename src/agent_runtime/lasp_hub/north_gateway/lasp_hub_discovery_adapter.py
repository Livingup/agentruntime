# -*- coding: utf-8 -*-
"""LASP 服务发现、WebSocket 长连接与临时附件上传/下载适配器（挂载于 SPA 静态托底之前）。"""
from __future__ import annotations

import base64
import binascii

from fastapi import APIRouter, HTTPException, Query, Request, Response, WebSocket
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from agent_runtime.lasp_hub.north_gateway.lasp_hub_contracts import LaspHubGateway

_MAX_CLIENT_BASE64_LEN = 4 * 1024 * 1024


class LaspClientAttachmentUploadBody(BaseModel):
    kind: str | None = None
    name: str = ""
    mime_type: str | None = None
    base64_content: str = Field(..., min_length=1)
    instance_id: str | None = None
    epoch: int | None = None


def _infer_request_origin(request: Request) -> str:
    headers = request.headers
    scheme = "https" if (headers.get("x-forwarded-proto") == "https" or request.url.scheme == "wss") else request.url.scheme or "http"
    host = headers.get("x-forwarded-host") or headers.get("host") or request.url.netloc
    return f"{scheme}://{host}".rstrip("/")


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

    @router.post("/lasp/files", include_in_schema=False)
    async def lasp_upload_attachment(
        body: LaspClientAttachmentUploadBody,
        request: Request,
    ) -> dict[str, object]:
        if not gateway.is_runtime_ready():
            raise HTTPException(status_code=503, detail="Runtime 尚未初始化完成。")
        client_host = request.client.host if request.client else None
        if not await gateway.verify_api_key(
            request.headers.get("authorization"),
            client_host=client_host,
        ):
            raise HTTPException(status_code=401, detail="无效的 LASP API Key。")
        raw_b64 = body.base64_content.strip()
        if "," in raw_b64 and raw_b64.startswith("data:"):
            raw_b64 = raw_b64.split(",", 1)[1]
        if len(raw_b64) > _MAX_CLIENT_BASE64_LEN:
            raise HTTPException(status_code=400, detail="附件内容超出大小上限。")
        try:
            content_bytes = base64.b64decode(raw_b64, validate=True)
        except (ValueError, binascii.Error) as exc:
            raise HTTPException(status_code=400, detail="无效的 base64 附件内容。") from exc
        try:
            rec = await gateway.upload_attachment(
                kind=body.kind,
                name=body.name,
                content_bytes=content_bytes,
                mime_type=body.mime_type,
                instance_id=body.instance_id,
                epoch=body.epoch,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        origin_base = _infer_request_origin(request)
        return {
            "attachment_id": rec.attachment_id,
            "kind": rec.kind,
            "name": rec.name,
            "mime_type": rec.mime_type,
            "size_bytes": rec.size_bytes,
            "url": f"{origin_base}/lasp/files/{rec.attachment_id}?token={rec.access_token}",
        }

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
