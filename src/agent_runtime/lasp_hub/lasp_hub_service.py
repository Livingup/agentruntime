# -*- coding: utf-8 -*-
"""LASP 注册中心核心服务：服务发现、WebSocket 会话、RPC 调度、分片落库与 SSE 推送。"""
from __future__ import annotations

import asyncio
import base64
import json
import logging
import re
import secrets
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import WebSocket, WebSocketDisconnect

from agent_runtime.auth.runtime_access_policy import (
    host_exposes_remote_clients,
    is_loopback_client_host,
)
from agent_runtime.communication.north_gateway.communication_contracts import (
    CommunicationGateway,
    CreateCommunicationStreamRequest,
    PublishCommunicationMessageRequest,
)
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry
from agent_runtime.lasp_hub.config import LaspHubConfig
from agent_runtime.lasp_hub.infrastructure.attachment_storage import (
    LaspHubAttachmentStorage,
    detect_attachment_kind,
)
from agent_runtime.lasp_hub.infrastructure.sqlite_lasp_hub_settings_repository import (
    generate_lasp_api_key,
)
from agent_runtime.lasp_hub.lasp_hub_repository import (
    LaspHubSettingsRepository,
    LaspHubStoreRepository,
)
from agent_runtime.lasp_hub.models import (
    HubAttachmentRecord,
    HubAttachmentRef,
    HubGroupMessage,
    HubMessagePageResult,
    LaspAgentDescriptor,
    LaspHubSettings,
    ManagedLaspInstance,
    RegisteredLaspClient,
    VALID_LASP_INSTANCE_STATES,
)
from agent_runtime.lasp_hub.router_agent import RouterAgentRunner, RouterTurnResult

logger = logging.getLogger(__name__)
_UNSET = object()

LASP_PROTOCOL_NAME = "lasp"
LASP_PROTOCOL_VERSION = "0.1"
_LEADING_AT_TOKEN_RE = re.compile(r"^@([^\s]+)(?:\s+([\s\S]*))?\Z")


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _normalize_workspace_path(raw: str) -> str:
    text = raw.strip()
    if not text:
        raise ValueError("workspace_path 不能为空。")
    return str(Path(text).expanduser().resolve())


def extract_leading_at_mention(
    content: str,
    instances: Sequence[ManagedLaspInstance],
    *,
    explicit_target_instance_id: str | None = None,
) -> tuple[str | None, str, str | None]:
    """解析消息最开头 `@` 命令路由。

    规则（与前端一致）：
    1. 显式传入 target_instance_id 时：直接锁定该未删除实例，若文本最开头仍残留对应 `@token` 则剥离。
    2. 未显式传入时：仅当 stripped 文本严格以 `@` 开头时尝试按 `instance_id` 或唯一 `nickname` 匹配；
       文本中间出现的 `@` 一律视为普通文本并交由全局消息路由 Agent 处理 (`target_id = None`)。
    Returns:
        (target_instance_id, clean_content, error_message)
    """
    active = [inst for inst in instances if not inst.deleted]
    by_id = {inst.instance_id: inst for inst in active}

    if explicit_target_instance_id is not None and explicit_target_instance_id.strip():
        target_id = explicit_target_instance_id.strip()
        target = by_id.get(target_id)
        if target is None:
            return None, content, f"指定的目标受管实例不存在或已删除: {target_id}"
        stripped = content.lstrip()
        match = _LEADING_AT_TOKEN_RE.match(stripped)
        if match:
            token = match.group(1).strip()
            body = (match.group(2) or "").lstrip()
            candidate_names = {
                target.instance_id,
                target.nickname or "",
                target.agent_name or "",
            }
            if token in candidate_names:
                return target_id, body, None
        return target_id, content.strip(), None

    stripped = content.lstrip()
    if not stripped.startswith("@"):
        return None, content, None

    match = _LEADING_AT_TOKEN_RE.match(stripped)
    if match is None:
        return None, content, "请输入有效的 `@实例` 目标名称后再发送。"
    token = match.group(1).strip()
    body = (match.group(2) or "").lstrip()
    if token in by_id:
        return token, body, None

    nickname_matches = [inst for inst in active if inst.nickname and inst.nickname.strip() == token]
    if len(nickname_matches) == 1:
        return nickname_matches[0].instance_id, body, None
    if len(nickname_matches) > 1:
        return None, content, f"`@{token}` 匹配到多个同名受管实例，请改用具体实例 ID 或从列表精确选择。"

    name_matches = [
        inst
        for inst in active
        if inst.agent_name.strip() == token or inst.instance_id.startswith(token)
    ]
    if len(name_matches) == 1:
        return name_matches[0].instance_id, body, None
    return None, content, f"未找到与 `@{token}` 匹配的活跃受管实例。"


class LaspRpcError(RuntimeError):
    def __init__(self, error_code: str, message: str) -> None:
        super().__init__(message)
        self.error_code = error_code
        self.message = message


@dataclass(slots=True)
class _ActiveWsSession:
    conn_id: str
    client_id: str
    websocket: WebSocket
    origin_base_url: str
    send_lock: asyncio.Lock
    pending_rpcs: dict[str, tuple[str, asyncio.Future[dict[str, Any]]]]


class LaspHubService:
    """LASP 注册中心：服务端协议实现、受管状态投影与群聊路由协调。"""

    def __init__(
        self,
        *,
        settings_repository: LaspHubSettingsRepository,
        store_repository: LaspHubStoreRepository,
        attachment_storage: LaspHubAttachmentStorage,
        communication_gateway: CommunicationGateway | None = None,
        router_runner: RouterAgentRunner | None = None,
        config_accessor: Callable[[], LaspHubConfig] | None = None,
        effective_bind_host_accessor: Callable[[], str] | None = None,
        effective_port_accessor: Callable[[], int] | None = None,
        runtime_ready_checker: Callable[[], bool] | None = None,
    ) -> None:
        self._settings_repository = settings_repository
        self._store_repository = store_repository
        self._attachment_storage = attachment_storage
        self._communication_gateway = communication_gateway
        self._router_runner = router_runner
        self._config_accessor = config_accessor or LaspHubConfig
        self._effective_bind_host_accessor = effective_bind_host_accessor or (lambda: "127.0.0.1")
        self._effective_port_accessor = effective_port_accessor or (lambda: 12590)
        self._runtime_ready_checker = runtime_ready_checker or (lambda: True)
        self._sessions: dict[str, _ActiveWsSession] = {}
        self._sessions_lock = asyncio.Lock()
        self._router_lock = asyncio.Lock()
        self._stream_ready = False
        self._started = False
        self._closed = False

    def is_runtime_ready(self) -> bool:
        return bool(self._runtime_ready_checker())

    async def start(self) -> None:
        self._closed = False
        await self._db_call(
            lambda: (
                self._settings_repository.get_settings(),
                self._store_repository.mark_all_clients_offline_on_startup(_utc_now_iso()),
                self._store_repository.prune_if_needed(),
            ),
            operation="startup",
        )
        await self._ensure_global_stream()
        self._started = True

    async def close(self) -> None:
        self._closed = True
        async with self._sessions_lock:
            sessions = list(self._sessions.values())
            self._sessions.clear()
        for session in sessions:
            self._fail_pending_rpcs(session, "LASP Hub 正在关闭。")
            try:
                await session.websocket.close(code=1001, reason="server shutting down")
            except Exception:
                pass
        await self._db_call(self._store_repository.close, operation="close")

    async def _db_call(self, fn: Callable[[], Any], *, operation: str) -> Any:
        return await monitored_to_thread(
            fn,
            caller="lasp_hub.service",
            operation=operation,
            pool=BlockingPool.DB_CORE,
        )

    async def _ensure_global_stream(self) -> str:
        stream_id = self._config_accessor().global_stream_id
        if self._communication_gateway is None or self._stream_ready:
            return stream_id
        request = CreateCommunicationStreamRequest(
            topic="lasp-hub",
            owner_id="lasp-hub-global",
            stream_id=stream_id,
            metadata={"channel": "lasp_hub", "scope": "global"},
        )
        ensure_fn = getattr(self._communication_gateway, "aensure_stream", None)
        if callable(ensure_fn):
            await ensure_fn(request)
        else:
            await self._db_call(lambda: self._communication_gateway.ensure_stream(request), operation="ensure_stream")
        self._stream_ready = True
        return stream_id

    async def _publish_sse(self, message_type: str, payload: dict[str, Any]) -> None:
        if self._communication_gateway is None or self._closed:
            return
        stream_id = await self._ensure_global_stream()
        try:
            await self._communication_gateway.publish_message(
                PublishCommunicationMessageRequest(
                    stream_id=stream_id,
                    message_type=message_type,
                    payload=payload,
                    source="lasp_hub",
                )
            )
        except Exception:
            logger.warning("发布 LASP 全局 SSE 事件失败: type=%s", message_type, exc_info=True)

    # ── Discovery & Auth ──────────────────────────────────────────

    async def requires_api_key(self, client_host: str | None = None) -> bool:
        settings: LaspHubSettings = await self._db_call(
            self._settings_repository.get_settings,
            operation="get_settings",
        )
        if settings.require_api_key_on_loopback:
            return True
        if host_exposes_remote_clients(self._effective_bind_host_accessor()):
            return True
        if client_host and not is_loopback_client_host(client_host):
            return True
        return False

    async def get_discovery_descriptor(self, *, client_host: str | None = None) -> dict[str, Any]:
        need_key = await self.requires_api_key(client_host)
        return {
            "protocol": LASP_PROTOCOL_NAME,
            "version": LASP_PROTOCOL_VERSION,
            "endpoints": {"ws": "/lasp/ws"},
            "auth": {"type": "api_key" if need_key else "none"},
        }

    async def verify_api_key(self, authorization_header: str | None, *, client_host: str | None = None) -> bool:
        if not await self.requires_api_key(client_host):
            return True
        if not authorization_header:
            return False
        prefix = "Bearer "
        if not authorization_header.startswith(prefix):
            return False
        candidate = authorization_header[len(prefix):].strip()
        if not candidate:
            return False
        settings: LaspHubSettings = await self._db_call(
            self._settings_repository.get_settings,
            operation="verify_api_key.get_settings",
        )
        if not settings.api_key:
            return False
        return secrets.compare_digest(candidate, settings.api_key)

    # ── WebSocket Server Protocol ─────────────────────────────────

    def _infer_http_origin(self, websocket: WebSocket) -> str:
        headers = websocket.headers
        scheme = "https" if (headers.get("x-forwarded-proto") == "https" or websocket.url.scheme == "wss") else "http"
        host = headers.get("x-forwarded-host") or headers.get("host")
        if host:
            return f"{scheme}://{host}"
        return f"http://127.0.0.1:{int(self._effective_port_accessor())}"

    async def handle_ws_connection(self, websocket: WebSocket) -> None:
        if not self.is_runtime_ready():
            await websocket.close(code=4401, reason="auth_bootstrap_required")
            return
        client_host = websocket.client.host if websocket.client else None
        if not await self.verify_api_key(websocket.headers.get("authorization"), client_host=client_host):
            await websocket.close(code=4401, reason="invalid_api_key")
            return
        await websocket.accept()

        conn_id = f"ws-{uuid.uuid4().hex[:12]}"
        origin_base = self._infer_http_origin(websocket)
        send_lock = asyncio.Lock()
        config = self._config_accessor()
        session: _ActiveWsSession | None = None

        async def _send_frame(frame: dict[str, Any]) -> None:
            async with send_lock:
                await websocket.send_text(json.dumps(frame, ensure_ascii=False))

        try:
            raw_handshake = await asyncio.wait_for(websocket.receive_text(), timeout=10.0)
            frame = json.loads(raw_handshake)
            if not isinstance(frame, dict) or frame.get("type") != "client.register":
                await websocket.close(code=4400, reason="client.register required")
                return
            protocol_version = str(frame.get("protocol_version") or "").strip()
            if protocol_version and protocol_version != LASP_PROTOCOL_VERSION:
                await _send_frame(
                    {
                        "type": "client.register_ack",
                        "request_id": frame.get("request_id"),
                        "success": False,
                        "error_code": "INVALID_PAYLOAD",
                        "message": f"Unsupported protocol_version: {protocol_version}",
                    }
                )
                await websocket.close(code=4400, reason="unsupported protocol_version")
                return

            client_id = str(frame.get("client_id") or "").strip()
            client_type = str(frame.get("client_type") or "unknown").strip() or "unknown"
            request_id = frame.get("request_id")
            if not client_id:
                await _send_frame(
                    {
                        "type": "client.register_ack",
                        "request_id": request_id,
                        "success": False,
                        "error_code": "INVALID_PAYLOAD",
                        "message": "client_id 不能为空。",
                    }
                )
                await websocket.close(code=4400, reason="missing client_id")
                return

            capabilities = frame.get("capabilities")
            if not isinstance(capabilities, dict):
                capabilities = {}
            agents = tuple(
                LaspAgentDescriptor.from_dict(item)
                for item in (frame.get("agents") or ())
                if isinstance(item, dict) and str(item.get("agent_id") or "").strip()
            )
            now = _utc_now_iso()
            client_record = RegisteredLaspClient(
                client_id=client_id,
                client_type=client_type,
                capabilities=capabilities,
                agents=agents,
                online=True,
                connected_at=now,
                updated_at=now,
                last_error=None,
            )

            def _reconcile_on_register() -> tuple[list[dict[str, Any]], list[ManagedLaspInstance]]:
                self._store_repository.upsert_client(client_record)
                existing_instances = {
                    inst.instance_id: inst
                    for inst in self._store_repository.list_instances(include_deleted=True)
                    if inst.client_id == client_id
                }
                cursors: list[dict[str, Any]] = []
                updated_instances: list[ManagedLaspInstance] = []
                reported_ids: set[str] = set()
                for item in (frame.get("instances") or ()):
                    if not isinstance(item, dict):
                        continue
                    inst_id = str(item.get("instance_id") or "").strip()
                    if not inst_id:
                        continue
                    reported_ids.add(inst_id)
                    rep_epoch = int(item.get("epoch") or 1)
                    rep_state = str(item.get("state") or "waiting_input")
                    if rep_state not in VALID_LASP_INSTANCE_STATES:
                        rep_state = "waiting_input"
                    existing = existing_instances.get(inst_id)
                    if existing is None:
                        workspace = str(item.get("workspace_path") or "").strip() or "."
                        agent_id = str(item.get("agent_id") or "default").strip() or "default"
                        agent_name = str(item.get("agent_name") or agent_id).strip() or agent_id
                        new_inst = ManagedLaspInstance(
                            instance_id=inst_id,
                            client_id=client_id,
                            client_type=client_type,
                            agent_id=agent_id,
                            agent_name=agent_name,
                            workspace_path=workspace,
                            nickname=str(item.get("nickname")).strip() if item.get("nickname") else None,
                            active_epoch=rep_epoch,
                            acked_seq=0,
                            state=rep_state,  # type: ignore[arg-type]
                            deleted=False,
                            created_at=now,
                            updated_at=now,
                        )
                        self._store_repository.upsert_instance(new_inst)
                        updated_instances.append(new_inst)
                        cursors.append({"instance_id": inst_id, "epoch": rep_epoch, "acked_seq": 0})
                        continue
                    if existing.deleted:
                        cursors.append(
                            {
                                "instance_id": inst_id,
                                "epoch": existing.active_epoch,
                                "acked_seq": existing.acked_seq,
                            }
                        )
                        continue
                    acked_seq = existing.acked_seq if rep_epoch == existing.active_epoch else 0
                    epoch_changed = rep_epoch != existing.active_epoch
                    reconciled = replace(
                        existing,
                        active_epoch=rep_epoch,
                        acked_seq=acked_seq,
                        state=rep_state,  # type: ignore[arg-type]
                        nickname=None if epoch_changed else existing.nickname,
                        task_summary=None if epoch_changed else existing.task_summary,
                        updated_at=now,
                    )
                    self._store_repository.upsert_instance(reconciled)
                    updated_instances.append(reconciled)
                    cursors.append(
                        {"instance_id": inst_id, "epoch": rep_epoch, "acked_seq": acked_seq}
                    )
                for inst_id, existing in existing_instances.items():
                    if not existing.deleted and inst_id not in reported_ids:
                        disc = replace(existing, state="disconnected", updated_at=now)
                        self._store_repository.upsert_instance(disc)
                        updated_instances.append(disc)
                return cursors, updated_instances

            cursors, updated_instances = await self._db_call(
                _reconcile_on_register, operation="ws.client_register",
            )
            session = _ActiveWsSession(
                conn_id=conn_id,
                client_id=client_id,
                websocket=websocket,
                origin_base_url=origin_base,
                send_lock=send_lock,
                pending_rpcs={},
            )
            async with self._sessions_lock:
                previous = self._sessions.pop(client_id, None)
                self._sessions[client_id] = session
            if previous is not None:
                self._fail_pending_rpcs(previous, "客户端发起新的连接，旧连接已替代。")
                try:
                    await previous.websocket.close(code=4009, reason="superseded by new connection")
                except Exception:
                    pass

            await _send_frame(
                {
                    "type": "client.register_ack",
                    "request_id": request_id,
                    "success": True,
                    "instance_cursors": cursors,
                }
            )
            await self._publish_sse("lasp.client.updated", {"client": client_record.to_dict()})
            for inst in updated_instances:
                await self._publish_sse("lasp.instance.updated", {"instance": inst.to_dict()})

            async def _read_frames_loop() -> None:
                while not self._closed:
                    raw = await websocket.receive_text()
                    msg = json.loads(raw)
                    if not isinstance(msg, dict):
                        continue
                    await self._handle_client_frame(session, msg, _send_frame)

            reader_task = get_runtime_task_registry().create_task(
                _read_frames_loop(),
                task_name=f"lasp-ws-reader-{client_id[:32]}",
                owner_type="lasp_hub",
                owner_id=client_id,
                task_class="lasp_ws_reader",
            )
            try:
                await reader_task
            finally:
                if not reader_task.done():
                    reader_task.cancel()
        except WebSocketDisconnect:
            pass
        except Exception as exc:
            logger.warning("LASP WebSocket 会话异常结束: client=%s err=%s", session.client_id if session else "?", exc)
        finally:
            if session is not None:
                await self._cleanup_ws_session(session)

    def _fail_pending_rpcs(self, session: _ActiveWsSession, message: str) -> None:
        for _req_id, (_expected_type, fut) in list(session.pending_rpcs.items()):
            if not fut.done():
                fut.set_exception(LaspRpcError("HOST_DISCONNECTED", message))
        session.pending_rpcs.clear()

    async def _cleanup_ws_session(self, session: _ActiveWsSession) -> None:
        self._fail_pending_rpcs(session, "客户端已断开连接。")
        async with self._sessions_lock:
            current = self._sessions.get(session.client_id)
            # 只有当前登记仍属于本连接 conn_id 时才标记离线，避免新重连会话被旧退出覆盖
            if current is None or current.conn_id != session.conn_id:
                return
            self._sessions.pop(session.client_id, None)

        now = _utc_now_iso()

        def _mark_offline() -> tuple[RegisteredLaspClient | None, list[ManagedLaspInstance]]:
            client = self._store_repository.get_client(session.client_id)
            updated_client: RegisteredLaspClient | None = None
            if client is not None:
                updated_client = replace(client, online=False, updated_at=now)
                self._store_repository.upsert_client(updated_client)
            updated_instances: list[ManagedLaspInstance] = []
            for inst in self._store_repository.list_instances(include_deleted=False):
                if inst.client_id == session.client_id:
                    disc = replace(inst, state="disconnected", updated_at=now)
                    self._store_repository.upsert_instance(disc)
                    updated_instances.append(disc)
            return updated_client, updated_instances

        updated_client, updated_instances = await self._db_call(_mark_offline, operation="ws.cleanup")
        if updated_client is not None:
            await self._publish_sse("lasp.client.updated", {"client": updated_client.to_dict()})
        for inst in updated_instances:
            await self._publish_sse("lasp.instance.updated", {"instance": inst.to_dict()})

    async def _handle_client_frame(
        self,
        session: _ActiveWsSession,
        msg: dict[str, Any],
        send_frame: Callable[[dict[str, Any]], Any],
    ) -> None:
        msg_type = str(msg.get("type") or "").strip()
        req_id = msg.get("request_id")
        if isinstance(req_id, str) and req_id in session.pending_rpcs:
            expected_type, fut = session.pending_rpcs.pop(req_id)
            if msg_type == expected_type or msg_type.endswith("_ack"):
                if not fut.done():
                    fut.set_result(msg)
                return

        if msg_type == "client.agents_updated":
            agents = tuple(
                LaspAgentDescriptor.from_dict(item)
                for item in (msg.get("agents") or ())
                if isinstance(item, dict) and str(item.get("agent_id") or "").strip()
            )
            now = _utc_now_iso()

            def _update_agents() -> RegisteredLaspClient | None:
                client = self._store_repository.get_client(session.client_id)
                if client is None:
                    return None
                updated = replace(client, agents=agents, updated_at=now)
                self._store_repository.upsert_client(updated)
                return updated

            updated_client = await self._db_call(_update_agents, operation="ws.agents_updated")
            if updated_client is not None:
                await self._publish_sse("lasp.client.updated", {"client": updated_client.to_dict()})
            return

        if msg_type == "instance.state_changed":
            await self._handle_state_changed(session, msg)
            return

        if msg_type == "conversation.event":
            await self._handle_conversation_event(session, msg, send_frame)
            return

        if msg_type in ("ping", "client.ping"):
            await send_frame({"type": "pong", "request_id": req_id})

    async def _handle_state_changed(self, session: _ActiveWsSession, msg: dict[str, Any]) -> None:
        inst_id = str(msg.get("instance_id") or "").strip()
        new_state = str(msg.get("state") or "").strip()
        if not inst_id or new_state not in VALID_LASP_INSTANCE_STATES:
            return
        now = _utc_now_iso()
        epoch = int(msg.get("epoch") or 0)

        def _update() -> ManagedLaspInstance | None:
            inst = self._store_repository.get_instance(inst_id)
            if inst is None or inst.deleted or inst.client_id != session.client_id:
                return None
            if epoch and epoch != inst.active_epoch:
                return None
            updated = replace(inst, state=new_state, updated_at=now)  # type: ignore[arg-type]
            self._store_repository.upsert_instance(updated)
            return updated

        updated = await self._db_call(_update, operation="ws.state_changed")
        if updated is not None:
            await self._publish_sse("lasp.instance.updated", {"instance": updated.to_dict()})

    async def _handle_conversation_event(
        self,
        session: _ActiveWsSession,
        msg: dict[str, Any],
        send_frame: Callable[[dict[str, Any]], Any],
    ) -> None:
        inst_id = str(msg.get("instance_id") or "").strip()
        epoch = int(msg.get("epoch") or 0)
        seq = int(msg.get("seq") or 0)
        payload = msg.get("payload")
        if not inst_id or epoch <= 0 or seq <= 0 or not isinstance(payload, dict):
            return
        kind = str(payload.get("kind") or "").strip()
        ts = str(msg.get("timestamp") or _utc_now_iso())

        def _ingest() -> tuple[ManagedLaspInstance | None, HubGroupMessage | None, bool, str | None]:
            inst = self._store_repository.get_instance(inst_id)
            if inst is None or inst.deleted or inst.client_id != session.client_id:
                return None, None, False, None
            if epoch != inst.active_epoch:
                return inst, None, False, None

            resolved_interaction_id: str | None = None
            group_msg: HubGroupMessage | None = None
            new_acked = max(inst.acked_seq, seq)
            updated_inst = replace(inst, acked_seq=new_acked, updated_at=_utc_now_iso())

            if kind == "interaction_resolved":
                iid = str(payload.get("interaction_id") or "").strip()
                if iid:
                    self._store_repository.mark_interaction_resolved(inst_id, epoch, iid)
                    resolved_interaction_id = iid
                self._store_repository.upsert_instance(updated_inst)
                return updated_inst, None, False, resolved_interaction_id

            entry_id = f"uplink:{inst_id}:{epoch}:{seq}"
            if kind == "user_message":
                group_msg = HubGroupMessage(
                    entry_id=entry_id,
                    role="user",
                    kind="user_message",
                    source=str(payload.get("source") or "native_app"),
                    content=str(payload.get("content") or ""),
                    created_at=ts,
                    instance_id=inst.instance_id,
                    client_id=inst.client_id,
                    client_type=inst.client_type,
                    workspace_path=inst.workspace_path,
                    agent_name=inst.agent_name,
                    nickname=inst.nickname,
                    epoch=epoch,
                    seq=seq,
                    attachments=tuple(
                        HubAttachmentRef.from_dict(item)
                        for item in (payload.get("attachments") or ())
                        if isinstance(item, dict) and item.get("url")
                    ),
                )
            elif kind == "assistant_message":
                group_msg = HubGroupMessage(
                    entry_id=entry_id,
                    role="assistant",
                    kind="assistant_message",
                    source=str(payload.get("source") or "agent"),
                    content=str(payload.get("content") or ""),
                    created_at=ts,
                    instance_id=inst.instance_id,
                    client_id=inst.client_id,
                    client_type=inst.client_type,
                    workspace_path=inst.workspace_path,
                    agent_name=inst.agent_name,
                    nickname=inst.nickname,
                    epoch=epoch,
                    seq=seq,
                )
            elif kind == "interaction_request":
                iid = str(payload.get("interaction_id") or f"int-{seq}")
                options = tuple(str(opt) for opt in (payload.get("options") or ()) if str(opt).strip())
                subtype = str(payload.get("subtype") or "question")
                group_msg = HubGroupMessage(
                    entry_id=entry_id,
                    role="interaction",
                    kind="interaction_request",
                    source="agent",
                    content=str(payload.get("prompt") or ""),
                    created_at=ts,
                    instance_id=inst.instance_id,
                    client_id=inst.client_id,
                    client_type=inst.client_type,
                    workspace_path=inst.workspace_path,
                    agent_name=inst.agent_name,
                    nickname=inst.nickname,
                    epoch=epoch,
                    seq=seq,
                    interaction_id=iid,
                    interaction_subtype=subtype,
                    interaction_options=options,
                    interaction_resolved=False,
                )

            inserted = False
            if group_msg is not None:
                inserted = self._store_repository.append_group_message(group_msg)
            self._store_repository.upsert_instance(updated_inst)
            return updated_inst, group_msg, inserted, resolved_interaction_id

        updated_inst, group_msg, inserted, resolved_iid = await self._db_call(
            _ingest, operation="ws.conversation_event",
        )
        if updated_inst is None:
            return
        if epoch == updated_inst.active_epoch:
            await send_frame(
                {
                    "type": "conversation.event_ack",
                    "instance_id": inst_id,
                    "epoch": epoch,
                    "seq": seq,
                }
            )
        if inserted and group_msg is not None:
            await self._publish_sse("lasp.message.appended", {"message": group_msg.to_dict()})
        if resolved_iid:
            await self._publish_sse(
                "lasp.interaction.resolved",
                {"instance_id": inst_id, "epoch": epoch, "interaction_id": resolved_iid},
            )
        # 绝不反向唤醒 RouterAgentRunner（单向唤醒铁律）

    # ── Downlink RPC Commands ─────────────────────────────────────

    async def _send_rpc(
        self,
        client_id: str,
        payload: dict[str, Any],
        *,
        expected_ack_type: str,
    ) -> tuple[dict[str, Any], _ActiveWsSession]:
        async with self._sessions_lock:
            session = self._sessions.get(client_id)
        if session is None:
            raise LaspRpcError("HOST_DISCONNECTED", f"客户端 `{client_id}` 当前不在线。")

        req_id = f"req-{uuid.uuid4().hex[:12]}"
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[dict[str, Any]] = loop.create_future()
        session.pending_rpcs[req_id] = (expected_ack_type, fut)
        frame = {**payload, "request_id": req_id}
        try:
            async with session.send_lock:
                await session.websocket.send_text(json.dumps(frame, ensure_ascii=False))
            timeout = max(2.0, float(self._config_accessor().request_timeout_seconds))
            ack = await asyncio.wait_for(fut, timeout=timeout)
        except asyncio.TimeoutError:
            session.pending_rpcs.pop(req_id, None)
            raise LaspRpcError("DELIVERY_UNCERTAIN", f"等待客户端 `{client_id}` 响应超时。") from None
        except LaspRpcError:
            session.pending_rpcs.pop(req_id, None)
            raise
        except Exception as exc:
            session.pending_rpcs.pop(req_id, None)
            raise LaspRpcError("HOST_DISCONNECTED", f"向客户端 `{client_id}` 发送指令失败: {exc}") from exc

        if not bool(ack.get("success", False)):
            raise LaspRpcError(
                str(ack.get("error_code") or "INVALID_PAYLOAD"),
                str(ack.get("message") or "客户端拒绝了该操作。"),
            )
        return ack, session

    async def create_instance(
        self,
        *,
        client_id: str,
        agent_id: str,
        workspace_path: str,
        nickname: str | None = None,
        task_summary: str | None = None,
        instance_id: str | None = None,
    ) -> ManagedLaspInstance:
        client = await self._db_call(
            lambda: self._store_repository.get_client(client_id),
            operation="create_instance.get_client",
        )
        if client is None or not client.online:
            raise LaspRpcError("HOST_DISCONNECTED", f"客户端 `{client_id}` 当前不在线。")
        if not client.capabilities.get("can_create", False):
            raise LaspRpcError("UNSUPPORTED_CAPABILITY", f"客户端 `{client_id}` 不支持创建实例。")
        agent_desc = next((a for a in client.agents if a.agent_id == agent_id), None)
        if agent_desc is None:
            raise LaspRpcError("AGENT_NOT_FOUND", f"客户端 `{client_id}` 未开放 Agent 定义 `{agent_id}`。")

        resolved_id = (instance_id or f"lasp-{uuid.uuid4().hex[:10]}").strip()
        norm_ws = workspace_path.strip()
        clean_nickname = nickname.strip() if isinstance(nickname, str) and nickname.strip() else None
        clean_summary = task_summary.strip() if isinstance(task_summary, str) and task_summary.strip() else None
        ack, _ = await self._send_rpc(
            client_id,
            {
                "type": "instance.create",
                "instance_id": resolved_id,
                "agent_id": agent_id,
                "workspace_path": norm_ws,
                "nickname": clean_nickname,
            },
            expected_ack_type="instance.create_ack",
        )
        ack_inst = ack.get("instance") or {}
        now = _utc_now_iso()
        instance = ManagedLaspInstance(
            instance_id=str(ack_inst.get("instance_id") or resolved_id),
            client_id=client.client_id,
            client_type=client.client_type,
            agent_id=agent_desc.agent_id,
            agent_name=agent_desc.name,
            workspace_path=str(ack_inst.get("workspace_path") or norm_ws),
            nickname=clean_nickname,
            task_summary=clean_summary,
            active_epoch=int(ack_inst.get("epoch") or 1),
            acked_seq=0,
            state=str(ack_inst.get("state") or "idle_empty"),  # type: ignore[arg-type]
            deleted=False,
            created_at=now,
            updated_at=now,
        )
        await self._db_call(
            lambda: self._store_repository.upsert_instance(instance),
            operation="create_instance.save",
        )
        await self._publish_sse("lasp.instance.updated", {"instance": instance.to_dict()})
        return instance

    async def reset_instance(
        self, instance_id: str, *, force_abort: bool = False,
    ) -> ManagedLaspInstance:
        existing = await self._db_call(
            lambda: self._store_repository.get_instance(instance_id),
            operation="reset_instance.get",
        )
        if existing is None or existing.deleted:
            raise LaspRpcError("INSTANCE_NOT_FOUND", f"受管实例不存在: {instance_id}")
        ack, _ = await self._send_rpc(
            existing.client_id,
            {
                "type": "instance.reset",
                "instance_id": existing.instance_id,
                "expected_epoch": existing.active_epoch,
                "force_abort": bool(force_abort),
                "clear_nickname": True,
            },
            expected_ack_type="instance.reset_ack",
        )
        new_epoch = int(ack.get("new_epoch") or (existing.active_epoch + 1))
        new_state = str(ack.get("state") or "idle_empty")
        updated = replace(
            existing,
            nickname=None,
            task_summary=None,
            active_epoch=new_epoch,
            acked_seq=0,
            state=new_state,  # type: ignore[arg-type]
            updated_at=_utc_now_iso(),
        )
        old_epoch = existing.active_epoch

        def _persist_and_cleanup() -> list[str]:
            self._store_repository.upsert_instance(updated)
            records = self._store_repository.list_attachments_for_instance_epoch(existing.instance_id, old_epoch)
            self._store_repository.prune_if_needed()
            return [r.rel_path for r in records]

        stale_rel_paths = await self._db_call(_persist_and_cleanup, operation="reset_instance.save")
        for rel in stale_rel_paths:
            await self._attachment_storage.delete_attachment(rel)
        await self._publish_sse(
            "lasp.instance.reset",
            {"instance": updated.to_dict(), "previous_epoch": old_epoch},
        )
        return updated

    async def update_instance_metadata(
        self,
        instance_id: str,
        *,
        nickname: Any = _UNSET,
        task_summary: Any = _UNSET,
    ) -> ManagedLaspInstance:
        now = _utc_now_iso()

        def _update() -> ManagedLaspInstance:
            existing = self._store_repository.get_instance(instance_id)
            if existing is None or existing.deleted:
                raise LaspRpcError("INSTANCE_NOT_FOUND", f"受管实例不存在: {instance_id}")
            next_nickname = (
                (nickname.strip() or None) if isinstance(nickname, str)
                else (None if nickname is None else existing.nickname)
            ) if nickname is not _UNSET else existing.nickname
            next_summary = (
                (task_summary.strip() or None) if isinstance(task_summary, str)
                else (None if task_summary is None else existing.task_summary)
            ) if task_summary is not _UNSET else existing.task_summary
            updated = replace(
                existing,
                nickname=next_nickname,
                task_summary=next_summary,
                updated_at=now,
            )
            self._store_repository.upsert_instance(updated)
            return updated

        updated = await self._db_call(_update, operation="update_instance_metadata")
        await self._publish_sse("lasp.instance.updated", {"instance": updated.to_dict()})
        return updated

    async def delete_instance(self, instance_id: str) -> ManagedLaspInstance | None:
        existing = await self._db_call(
            lambda: self._store_repository.get_instance(instance_id),
            operation="delete_instance.get",
        )
        if existing is None:
            return None
        async with self._sessions_lock:
            is_online = existing.client_id in self._sessions
        if is_online:
            try:
                await self._send_rpc(
                    existing.client_id,
                    {"type": "instance.delete", "instance_id": existing.instance_id},
                    expected_ack_type="instance.delete_ack",
                )
            except LaspRpcError as exc:
                if exc.error_code != "INSTANCE_NOT_FOUND":
                    raise
        updated = replace(
            existing,
            deleted=True,
            state="disconnected",
            updated_at=_utc_now_iso(),
        )

        def _mark_deleted() -> list[str]:
            self._store_repository.upsert_instance(updated)
            records = self._store_repository.list_attachments_for_instance_epoch(
                existing.instance_id, existing.active_epoch,
            )
            self._store_repository.prune_if_needed()
            return [r.rel_path for r in records]

        stale_paths = await self._db_call(_mark_deleted, operation="delete_instance.save")
        for rel in stale_paths:
            await self._attachment_storage.delete_attachment(rel)
        await self._publish_sse("lasp.instance.deleted", {"instance_id": existing.instance_id})
        return updated

    async def interrupt_instance(self, instance_id: str) -> ManagedLaspInstance:
        existing = await self._db_call(
            lambda: self._store_repository.get_instance(instance_id),
            operation="interrupt_instance.get",
        )
        if existing is None or existing.deleted:
            raise LaspRpcError("INSTANCE_NOT_FOUND", f"受管实例不存在: {instance_id}")
        await self._send_rpc(
            existing.client_id,
            {
                "type": "instance.interrupt",
                "instance_id": existing.instance_id,
                "expected_epoch": existing.active_epoch,
            },
            expected_ack_type="instance.interrupt_ack",
        )
        return await self._db_call(
            lambda: self._store_repository.get_instance(instance_id) or existing,
            operation="interrupt_instance.reload",
        )

    async def inject_user_message(
        self,
        *,
        instance_id: str,
        content: str,
        attachments: tuple[HubAttachmentRef, ...] = (),
        client_msg_id: str | None = None,
        interaction_id: str | None = None,
        record_hub_bubble: bool = True,
        task_summary: Any = _UNSET,
        nickname: Any = _UNSET,
    ) -> HubGroupMessage:
        existing = await self._db_call(
            lambda: self._store_repository.get_instance(instance_id),
            operation="inject_user.get",
        )
        if existing is None or existing.deleted:
            raise LaspRpcError("INSTANCE_NOT_FOUND", f"受管实例不存在: {instance_id}")
        if existing.state == "disconnected":
            raise LaspRpcError(
                "HOST_DISCONNECTED",
                f"受管实例 `{instance_id}` 当前处于断连（disconnected）状态，客户端未接管该会话，无法转发消息。",
            )

        async with self._sessions_lock:
            session = self._sessions.get(existing.client_id)
        if session is None:
            raise LaspRpcError("HOST_DISCONNECTED", f"客户端 `{existing.client_id}` 不在线。")

        base_url = session.origin_base_url.rstrip("/")
        resolved_atts: list[HubAttachmentRef] = []
        protocol_atts: list[dict[str, Any]] = []
        for att in attachments:
            if att.attachment_id:
                rec = await self._db_call(
                    lambda aid=att.attachment_id: self._store_repository.get_attachment(aid),
                    operation="inject_user.get_attachment",
                )
                if rec is not None:
                    full_url = f"{base_url}/lasp/files/{rec.attachment_id}?token={rec.access_token}"
                    resolved_atts.append(replace(att, url=f"/api/lasp-hub/attachments/{rec.attachment_id}/content"))
                    protocol_atts.append(
                        {
                            "kind": rec.kind,
                            "url": full_url,
                            "name": rec.name,
                            "mime_type": rec.mime_type,
                        }
                    )
                    continue
            resolved_atts.append(att)
            protocol_atts.append(att.to_protocol_dict())

        msg_id = client_msg_id or f"umsg-{uuid.uuid4().hex[:12]}"
        payload: dict[str, Any] = {
            "type": "message.inject_user",
            "instance_id": existing.instance_id,
            "epoch": existing.active_epoch,
            "client_msg_id": msg_id,
            "content": content,
            "attachments": protocol_atts,
        }
        await self._send_rpc(
            existing.client_id,
            payload,
            expected_ack_type="message.inject_ack",
        )

        now = _utc_now_iso()
        next_nickname = (
            (nickname.strip() or None) if isinstance(nickname, str)
            else (None if nickname is None else existing.nickname)
        ) if nickname is not _UNSET else existing.nickname
        next_summary = (
            (task_summary.strip() or None) if isinstance(task_summary, str)
            else (None if task_summary is None else existing.task_summary)
        ) if task_summary is not _UNSET else existing.task_summary
        metadata_changed = (next_nickname != existing.nickname) or (next_summary != existing.task_summary)

        entry = HubGroupMessage(
            entry_id=f"hub-user:{msg_id}",
            role="user",
            kind="user_message",
            source="hub_ui",
            content=content,
            created_at=now,
            instance_id=existing.instance_id,
            client_id=existing.client_id,
            client_type=existing.client_type,
            workspace_path=existing.workspace_path,
            agent_name=existing.agent_name,
            nickname=next_nickname,
            epoch=existing.active_epoch,
            attachments=tuple(resolved_atts),
            target_instance_id=existing.instance_id,
        )

        def _commit_after_ack() -> ManagedLaspInstance:
            latest = self._store_repository.get_instance(existing.instance_id) or existing
            updated_inst = replace(
                latest,
                nickname=next_nickname,
                task_summary=next_summary,
                updated_at=now,
            )
            self._store_repository.upsert_instance(updated_inst)
            if record_hub_bubble:
                self._store_repository.append_group_message(entry)
            if interaction_id:
                self._store_repository.mark_interaction_resolved(
                    existing.instance_id, existing.active_epoch, interaction_id,
                )
            return updated_inst

        updated_inst = await self._db_call(_commit_after_ack, operation="inject_user.commit")
        if metadata_changed:
            await self._publish_sse("lasp.instance.updated", {"instance": updated_inst.to_dict()})
        if record_hub_bubble:
            await self._publish_sse("lasp.message.appended", {"message": entry.to_dict()})
        if interaction_id:
            await self._publish_sse(
                "lasp.interaction.resolved",
                {
                    "instance_id": existing.instance_id,
                    "epoch": existing.active_epoch,
                    "interaction_id": interaction_id,
                },
            )
        return entry

    # ── Composer Binary Routing & Snapshot REST Operations ────────

    async def save_uploaded_attachment(
        self,
        *,
        kind: str,
        name: str,
        content_bytes: bytes,
        mime_type: str | None = None,
    ) -> HubAttachmentRecord:
        config = self._config_accessor()
        if len(content_bytes) > config.max_attachment_total_bytes:
            raise ValueError(
                f"单个附件大小超出上限 ({config.max_attachment_total_bytes} bytes)。"
            )
        actual_kind, actual_mime = detect_attachment_kind(
            content_bytes, kind.strip().lower(), mime_type,
        )
        attachment_id = f"att-{uuid.uuid4().hex[:14]}"
        token = secrets.token_urlsafe(24)
        ext = Path(name).suffix if Path(name).suffix else (".pdf" if actual_kind == "pdf" else ".png")
        rel_path = f"{attachment_id}{ext}"
        await self._attachment_storage.write_attachment(rel_path, content_bytes)
        record = HubAttachmentRecord(
            attachment_id=attachment_id,
            access_token=token,
            kind=actual_kind,  # type: ignore[arg-type]
            name=name.strip() or f"{attachment_id}{ext}",
            mime_type=actual_mime,
            size_bytes=len(content_bytes),
            rel_path=rel_path,
            instance_id=None,
            epoch=None,
            created_at=_utc_now_iso(),
        )
        await self._db_call(
            lambda: self._store_repository.save_attachment(record),
            operation="save_attachment",
        )
        return record

    async def read_attachment_content(
        self,
        attachment_id: str,
        *,
        token: str | None = None,
        require_token: bool = True,
    ) -> tuple[HubAttachmentRecord, bytes] | None:
        record = await self._db_call(
            lambda: self._store_repository.get_attachment(attachment_id),
            operation="get_attachment",
        )
        if record is None:
            return None
        if require_token:
            if not token or not secrets.compare_digest(record.access_token, token):
                raise PermissionError("附件访问令牌无效。")
        data = await self._attachment_storage.read_attachment(record.rel_path)
        if data is None:
            return None
        return record, data

    async def _resolve_attachment_ids(self, attachment_ids: Sequence[str]) -> tuple[HubAttachmentRef, ...]:
        config = self._config_accessor()
        if len(attachment_ids) > config.max_attachments_per_message:
            raise ValueError(f"单条消息最多附带 {config.max_attachments_per_message} 个附件。")
        refs: list[HubAttachmentRef] = []
        total_bytes = 0
        for aid in attachment_ids:
            rec = await self._db_call(
                lambda x=aid: self._store_repository.get_attachment(x),
                operation="resolve_attachment",
            )
            if rec is None:
                raise ValueError(f"附件不存在: {aid}")
            total_bytes += rec.size_bytes
            if total_bytes > config.max_attachment_total_bytes:
                raise ValueError(
                    f"附件总大小超出上限 ({config.max_attachment_total_bytes} bytes)。"
                )
            refs.append(
                HubAttachmentRef(
                    kind=rec.kind,
                    url=f"/api/lasp-hub/attachments/{rec.attachment_id}/content",
                    name=rec.name,
                    mime_type=rec.mime_type,
                    attachment_id=rec.attachment_id,
                    size_bytes=rec.size_bytes,
                )
            )
        return tuple(refs)

    async def submit_composer_message(
        self,
        *,
        content: str,
        target_instance_id: str | None = None,
        attachment_ids: Sequence[str] = (),
    ) -> dict[str, Any]:
        attachments = await self._resolve_attachment_ids(attachment_ids)
        instances = await self._db_call(
            lambda: self._store_repository.list_instances(include_deleted=False),
            operation="submit_composer.list_instances",
        )
        matched_id, clean_content, parse_err = extract_leading_at_mention(
            content,
            instances,
            explicit_target_instance_id=target_instance_id,
        )
        if parse_err:
            raise ValueError(parse_err)

        if matched_id is not None:
            if not clean_content.strip() and not attachments:
                raise ValueError("发送给受管实例的消息正文和附件不能同时为空。")
            entry = await self.inject_user_message(
                instance_id=matched_id,
                content=clean_content,
                attachments=attachments,
                record_hub_bubble=True,
            )
            return {"mode": "direct", "target_instance_id": matched_id, "messages": [entry.to_dict()]}

        if not content.strip() and not attachments:
            raise ValueError("消息正文和附件不能同时为空。")

        user_entry = HubGroupMessage(
            entry_id=f"router-user:{uuid.uuid4().hex[:12]}",
            role="user",
            kind="user_message",
            source="hub_ui",
            content=content.strip(),
            created_at=_utc_now_iso(),
            attachments=attachments,
        )
        await self._db_call(
            lambda: self._store_repository.append_group_message(user_entry),
            operation="submit_composer.append_user",
        )
        await self._publish_sse("lasp.message.appended", {"message": user_entry.to_dict()})

        settings = await self._db_call(
            self._settings_repository.get_settings,
            operation="submit_composer.get_settings",
        )
        if self._router_runner is None:
            raise RuntimeError("RouterAgentRunner 未初始化。")

        async with self._router_lock:
            history = await self._db_call(
                lambda: self._store_repository.list_recent_router_messages(
                    limit=self._config_accessor().router_context_window_messages,
                ),
                operation="submit_composer.history",
            )

            async def _persist_router_msg(msg_json: str, ts: str) -> None:
                await self._db_call(
                    lambda: self._store_repository.append_router_message(msg_json, ts),
                    operation="submit_composer.persist_router",
                )

            try:
                turn_result: RouterTurnResult = await self._router_runner.run_turn(
                    hub=self,
                    policy_group_id=settings.router_llm_policy_group_id,
                    user_content=content.strip(),
                    attachments=attachments,
                    history_records=history,
                    persist_message=_persist_router_msg,
                )
            except Exception as exc:
                logger.exception("LASP 路由管家执行失败: %s", exc)
                err_entry = HubGroupMessage(
                    entry_id=f"router-err:{uuid.uuid4().hex[:12]}",
                    role="system",
                    kind="router_error",
                    source="lasp_router",
                    content=f"路由管家执行失败：{exc}",
                    created_at=_utc_now_iso(),
                )
                await self._db_call(
                    lambda: self._store_repository.append_group_message(err_entry),
                    operation="submit_composer.append_error",
                )
                await self._publish_sse("lasp.message.appended", {"message": err_entry.to_dict()})
                return {
                    "mode": "router",
                    "messages": [user_entry.to_dict(), err_entry.to_dict()],
                    "error": str(exc),
                }

        reply_entry = HubGroupMessage(
            entry_id=f"router-reply:{uuid.uuid4().hex[:12]}",
            role="router",
            kind="router_reply",
            source="lasp_router",
            content=turn_result.reply_text,
            created_at=_utc_now_iso(),
            target_instance_id=(
                turn_result.forwarded_instance_ids[0]
                if len(turn_result.forwarded_instance_ids) == 1
                else None
            ),
            routed_by_steward=bool(turn_result.forwarded_instance_ids),
            routing_summary=turn_result.routing_summary,
        )
        await self._db_call(
            lambda: self._store_repository.append_group_message(reply_entry),
            operation="submit_composer.append_reply",
        )
        await self._publish_sse("lasp.message.appended", {"message": reply_entry.to_dict()})
        return {
            "mode": "router",
            "forwarded_instance_ids": list(turn_result.forwarded_instance_ids),
            "messages": [user_entry.to_dict(), reply_entry.to_dict()],
        }

    # ── RouterHubPort & UI Queries ────────────────────────────────

    async def list_clients_snapshot(self) -> list[RegisteredLaspClient]:
        return await self._db_call(self._store_repository.list_clients, operation="list_clients")

    async def list_instances_snapshot(self) -> list[ManagedLaspInstance]:
        return await self._db_call(
            lambda: self._store_repository.list_instances(include_deleted=False),
            operation="list_instances",
        )

    async def router_get_context_snapshot(
        self,
    ) -> tuple[
        list[RegisteredLaspClient],
        list[ManagedLaspInstance],
        list[tuple[ManagedLaspInstance, list[HubGroupMessage]]],
        dict[str, int],
    ]:
        config = self._config_accessor()

        def _read():
            clients = self._store_repository.list_clients()
            instances = self._store_repository.list_instances(include_deleted=False)
            previews = self._store_repository.list_recent_active_instance_messages(
                instances,
                top_instances=config.router_active_preview_instances,
                per_instance_limit=config.router_active_preview_messages_per_instance,
            )
            budgets = {
                "top_instances": config.router_active_preview_instances,
                "per_instance_limit": config.router_active_preview_messages_per_instance,
                "message_max_chars": config.router_active_preview_message_max_chars,
                "total_chars": config.router_active_preview_total_chars,
            }
            return clients, instances, previews, budgets

        return await self._db_call(_read, operation="router_context_snapshot")

    async def router_create_instance(
        self,
        *,
        client_id: str,
        agent_id: str,
        workspace_path: str,
        nickname: str | None = None,
        task_summary: str | None = None,
    ) -> dict[str, Any]:
        inst = await self.create_instance(
            client_id=client_id,
            agent_id=agent_id,
            workspace_path=workspace_path,
            nickname=nickname,
            task_summary=task_summary,
        )
        return {"success": True, "instance": inst.to_dict()}

    async def router_forward_message(
        self,
        *,
        instance_id: str,
        content: str,
        attachments: tuple[HubAttachmentRef, ...] = (),
        task_summary: str | None = None,
        nickname: str | None = None,
    ) -> dict[str, Any]:
        entry = await self.inject_user_message(
            instance_id=instance_id,
            content=content,
            attachments=attachments,
            record_hub_bubble=False,
            task_summary=task_summary if task_summary is not None else _UNSET,
            nickname=nickname if nickname is not None else _UNSET,
        )
        return {"success": True, "instance_id": instance_id, "entry_id": entry.entry_id}

    async def router_update_instance_summary(
        self,
        instance_id: str,
        *,
        task_summary: str | None = None,
        nickname: str | None = None,
    ) -> dict[str, Any]:
        inst = await self.update_instance_metadata(
            instance_id,
            task_summary=task_summary if task_summary is not None else _UNSET,
            nickname=nickname if nickname is not None else _UNSET,
        )
        return {"success": True, "instance": inst.to_dict()}

    async def router_interrupt_instance(self, instance_id: str) -> dict[str, Any]:
        inst = await self.interrupt_instance(instance_id)
        return {"success": True, "instance": inst.to_dict()}

    async def router_reset_instance(
        self, instance_id: str, *, force_abort: bool = False,
    ) -> dict[str, Any]:
        inst = await self.reset_instance(instance_id, force_abort=force_abort)
        return {"success": True, "instance": inst.to_dict()}

    async def router_delete_instance(self, instance_id: str) -> dict[str, Any]:
        inst = await self.delete_instance(instance_id)
        return {"success": True, "deleted": inst is not None, "instance_id": instance_id}

    async def router_read_instance_messages(
        self,
        instance_id: str,
        *,
        limit: int = 20,
        before_order_ns: int | None = None,
        before_entry_id: str | None = None,
    ) -> HubMessagePageResult:
        def _query() -> HubMessagePageResult:
            inst = self._store_repository.get_instance(instance_id)
            if inst is None or inst.deleted:
                raise LaspRpcError("INSTANCE_NOT_FOUND", f"受管实例不存在: {instance_id}")
            return self._store_repository.list_instance_epoch_messages_page(
                inst.instance_id,
                inst.active_epoch,
                limit=limit,
                before_order_ns=before_order_ns,
                before_entry_id=before_entry_id,
            )

        return await self._db_call(_query, operation="router_read_messages.query")

    async def get_snapshot(
        self, *, instance_id: str | None = None, limit: int = 200,
    ) -> dict[str, Any]:
        config = self._config_accessor()
        stream_id = await self._ensure_global_stream()

        def _read() -> tuple[LaspHubSettings, list[RegisteredLaspClient], list[ManagedLaspInstance], list[HubGroupMessage]]:
            return (
                self._settings_repository.get_settings(),
                self._store_repository.list_clients(),
                self._store_repository.list_instances(include_deleted=False),
                self._store_repository.list_active_group_messages(
                    instance_id=instance_id, limit=limit,
                ),
            )

        settings, clients, instances, messages = await self._db_call(_read, operation="get_snapshot")
        return {
            "stream_id": stream_id,
            "event_stream_url": f"/api/communication/streams/{stream_id}/events",
            "settings": settings.to_public_dict(expose_secret=False),
            "clients": [c.to_dict() for c in clients],
            "instances": [i.to_dict() for i in instances],
            "messages": [m.to_dict() for m in messages],
            "limits": {
                "max_attachments_per_message": config.max_attachments_per_message,
                "max_attachment_total_bytes": config.max_attachment_total_bytes,
            },
        }

    async def get_settings_public(self, *, expose_secret: bool = False) -> dict[str, Any]:
        settings = await self._db_call(self._settings_repository.get_settings, operation="get_settings_public")
        return settings.to_public_dict(expose_secret=expose_secret)

    async def update_settings(
        self,
        *,
        router_llm_policy_group_id: str | None = None,
        require_api_key_on_loopback: bool | None = None,
        rotate_api_key: bool = False,
    ) -> dict[str, Any]:
        def _save() -> LaspHubSettings:
            current = self._settings_repository.get_settings()
            next_policy = (
                (router_llm_policy_group_id.strip() or None)
                if router_llm_policy_group_id is not None
                else current.router_llm_policy_group_id
            )
            next_loopback = (
                bool(require_api_key_on_loopback)
                if require_api_key_on_loopback is not None
                else current.require_api_key_on_loopback
            )
            next_key = generate_lasp_api_key() if rotate_api_key else current.api_key
            return self._settings_repository.save_settings(
                LaspHubSettings(
                    router_llm_policy_group_id=next_policy,
                    api_key=next_key,
                    require_api_key_on_loopback=next_loopback,
                )
            )

        saved = await self._db_call(_save, operation="update_settings")
        public_dict = saved.to_public_dict(expose_secret=False)
        await self._publish_sse("lasp.settings.updated", {"settings": public_dict})
        return saved.to_public_dict(expose_secret=rotate_api_key)
