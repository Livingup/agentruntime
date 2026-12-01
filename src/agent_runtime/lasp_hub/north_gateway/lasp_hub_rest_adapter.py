# -*- coding: utf-8 -*-
"""LASP 全局聚合面板与设置 REST 适配器（/api/lasp-hub/*）。"""
from __future__ import annotations

import base64
from typing import Any, Literal

from fastapi import APIRouter, HTTPException, Query, Response
from pydantic import BaseModel, Field

from agent_runtime.lasp_hub.lasp_hub_repository import DISPATCH_CAPACITY_CODE
from agent_runtime.lasp_hub.lasp_hub_service import LaspRpcError
from agent_runtime.lasp_hub.north_gateway.lasp_hub_contracts import LaspHubGateway


class LaspHubSettingsUpdateBody(BaseModel):
    router_llm_policy_group_id: str | None = None
    require_api_key_on_loopback: bool | None = None


class LaspCreateInstanceBody(BaseModel):
    client_id: str = Field(min_length=1)
    agent_id: str = Field(min_length=1)
    workspace_path: str = Field(min_length=1)
    nickname: str | None = None
    task_summary: str | None = None


class LaspResetInstanceBody(BaseModel):
    force_abort: bool = False
    request_id: str | None = None


class LaspComposerMessageBody(BaseModel):
    content: str = ""
    router_instruction: str | None = None
    target_instance_id: str | None = None
    attachment_ids: list[str] = Field(default_factory=list)


class LaspInteractionAnswerBody(BaseModel):
    question_id: str = ""
    selected_option_ids: list[str] = Field(default_factory=list)
    write_in_text: str | None = None
    skipped: bool = False


class LaspInteractionRespondBody(BaseModel):
    interaction_id: str = Field(min_length=1)
    action: Literal["submit", "skip"] = "submit"
    answers: list[LaspInteractionAnswerBody] = Field(default_factory=list)
    request_id: str | None = None


class LaspDispatchClarificationBody(BaseModel):
    clarification_id: str | None = None
    action: Literal["select_instance", "create_instance", "approve_tool", "reject_tool"]
    target_instance_id: str | None = None
    client_id: str | None = None
    agent_id: str | None = None
    workspace_path: str | None = None
    nickname: str | None = None
    rejection_reason: str | None = None


class LaspAttachmentUploadBody(BaseModel):
    kind: str
    name: str
    mime_type: str | None = None
    base64_content: str = Field(min_length=1)


def _rpc_http_exception(exc: LaspRpcError) -> HTTPException:
    status_map = {
        "INVALID_PAYLOAD": 400,
        "UNSUPPORTED_CAPABILITY": 400,
        "AGENT_NOT_FOUND": 404,
        "WORKSPACE_NOT_FOUND": 400,
        "INSTANCE_NOT_FOUND": 404,
        "INSTANCE_ALREADY_EXISTS": 409,
        "EPOCH_MISMATCH": 409,
        "INSTANCE_BUSY": 409,
        "INTERACTION_PENDING": 409,
        "INTERACTION_NOT_FOUND": 404,
        "NATIVE_DRAFT_CONFLICT": 409,
        DISPATCH_CAPACITY_CODE: 429,
        "HOST_DISCONNECTED": 503,
        "FRONTEND_BUSY": 503,
        "DELIVERY_UNCERTAIN": 504,
        "FRONTEND_TIMEOUT": 504,
    }
    return HTTPException(
        status_code=status_map.get(exc.error_code, 400),
        detail={"error_code": exc.error_code, "message": exc.message},
    )


def create_lasp_hub_router(gateway: LaspHubGateway) -> APIRouter:
    router = APIRouter()

    @router.get("/snapshot")
    async def get_snapshot(
        instance_id: str | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=500),
    ) -> dict[str, Any]:
        return await gateway.get_snapshot(instance_id=instance_id, limit=limit)

    @router.get("/messages")
    async def list_group_messages(
        instance_id: str | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=200),
        before_order_ns: int | None = Query(default=None),
        before_entry_id: str | None = Query(default=None),
    ) -> dict[str, Any]:
        return await gateway.list_group_messages_page(
            instance_id=instance_id,
            limit=limit,
            before_order_ns=before_order_ns,
            before_entry_id=before_entry_id,
        )

    @router.get("/settings")
    async def get_settings(expose_secret: bool = Query(default=False)) -> dict[str, Any]:
        return await gateway.get_settings(expose_secret=expose_secret)

    @router.put("/settings")
    async def update_settings(body: LaspHubSettingsUpdateBody) -> dict[str, Any]:
        return await gateway.update_settings(
            router_llm_policy_group_id=body.router_llm_policy_group_id,
            require_api_key_on_loopback=body.require_api_key_on_loopback,
        )

    @router.post("/settings/rotate-key")
    async def rotate_api_key() -> dict[str, Any]:
        return await gateway.update_settings(rotate_api_key=True)

    @router.post("/attachments")
    async def upload_attachment(body: LaspAttachmentUploadBody) -> dict[str, Any]:
        raw_b64 = body.base64_content.strip()
        if "," in raw_b64 and raw_b64.startswith("data:"):
            raw_b64 = raw_b64.split(",", 1)[1]
        try:
            content_bytes = base64.b64decode(raw_b64, validate=True)
            rec = await gateway.upload_attachment(
                kind=body.kind,
                name=body.name,
                content_bytes=content_bytes,
                mime_type=body.mime_type,
            )
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {
            "attachment_id": rec.attachment_id,
            "kind": rec.kind,
            "name": rec.name,
            "mime_type": rec.mime_type,
            "size_bytes": rec.size_bytes,
            "url": f"/api/lasp-hub/attachments/{rec.attachment_id}/content",
        }

    @router.get("/attachments/{attachment_id}/content")
    async def get_attachment_content(attachment_id: str) -> Response:
        loaded = await gateway.read_attachment_content(attachment_id, require_token=False)
        if loaded is None:
            raise HTTPException(status_code=404, detail="附件不存在。")
        record, content = loaded
        return Response(
            content=content,
            media_type=record.mime_type,
            headers={"Cache-Control": "no-store"},
        )

    @router.post("/messages")
    async def submit_composer_message(body: LaspComposerMessageBody) -> dict[str, Any]:
        try:
            return await gateway.submit_composer_message(
                content=body.content,
                router_instruction=body.router_instruction,
                target_instance_id=body.target_instance_id,
                attachment_ids=body.attachment_ids,
            )
        except LaspRpcError as exc:
            raise _rpc_http_exception(exc) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @router.post("/dispatches/{dispatch_id}/retry")
    async def retry_dispatch(dispatch_id: str) -> dict[str, Any]:
        try:
            return await gateway.retry_dispatch(dispatch_id)
        except LaspRpcError as exc:
            raise _rpc_http_exception(exc) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @router.post("/dispatches/{dispatch_id}/clarify")
    async def clarify_dispatch(
        dispatch_id: str,
        body: LaspDispatchClarificationBody,
    ) -> dict[str, Any]:
        try:
            return await gateway.submit_dispatch_clarification(
                dispatch_id,
                action=body.action,
                clarification_id=body.clarification_id,
                target_instance_id=body.target_instance_id,
                client_id=body.client_id,
                agent_id=body.agent_id,
                workspace_path=body.workspace_path,
                nickname=body.nickname,
                rejection_reason=body.rejection_reason,
            )
        except LaspRpcError as exc:
            raise _rpc_http_exception(exc) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @router.delete("/dispatches/{dispatch_id}")
    async def cancel_dispatch(
        dispatch_id: str,
        keep_attachments: bool = Query(default=False),
    ) -> dict[str, Any]:
        try:
            return await gateway.cancel_dispatch(dispatch_id, keep_attachments=keep_attachments)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @router.post("/instances")
    async def create_instance(body: LaspCreateInstanceBody) -> dict[str, Any]:
        try:
            inst = await gateway.create_instance(
                client_id=body.client_id,
                agent_id=body.agent_id,
                workspace_path=body.workspace_path,
                nickname=body.nickname,
                task_summary=body.task_summary,
            )
        except LaspRpcError as exc:
            raise _rpc_http_exception(exc) from exc
        return {"instance": inst.to_dict()}

    @router.post("/instances/{instance_id}/reset")
    async def reset_instance(instance_id: str, body: LaspResetInstanceBody | None = None) -> dict[str, Any]:
        try:
            inst = await gateway.reset_instance(
                instance_id,
                force_abort=bool(body.force_abort) if body is not None else False,
                request_id=body.request_id if body is not None else None,
            )
        except LaspRpcError as exc:
            raise _rpc_http_exception(exc) from exc
        return {"instance": inst.to_dict()}

    @router.delete("/instances/{instance_id}")
    async def delete_instance(instance_id: str) -> dict[str, Any]:
        try:
            inst = await gateway.delete_instance(instance_id)
        except LaspRpcError as exc:
            raise _rpc_http_exception(exc) from exc
        return {"deleted": inst is not None, "instance_id": instance_id}

    @router.post("/instances/{instance_id}/interrupt")
    async def interrupt_instance(instance_id: str) -> dict[str, Any]:
        try:
            inst = await gateway.interrupt_instance(instance_id)
        except LaspRpcError as exc:
            raise _rpc_http_exception(exc) from exc
        return {"instance": inst.to_dict()}

    @router.post("/instances/{instance_id}/interaction-respond")
    async def respond_interaction(instance_id: str, body: LaspInteractionRespondBody) -> dict[str, Any]:
        try:
            return await gateway.respond_interaction(
                instance_id=instance_id,
                interaction_id=body.interaction_id,
                action=body.action,
                answers=[item.model_dump() for item in body.answers],
                request_id=body.request_id,
            )
        except LaspRpcError as exc:
            raise _rpc_http_exception(exc) from exc

    return router
