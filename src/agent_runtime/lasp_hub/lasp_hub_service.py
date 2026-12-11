# -*- coding: utf-8 -*-
"""LASP 注册中心核心服务：服务发现、WebSocket 会话、RPC 调度、分片落库与 SSE 推送。"""
from __future__ import annotations

import asyncio
import base64
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
import json
import logging
import re
import secrets
import time
import uuid
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, TypeVar
from urllib.parse import parse_qs, urlparse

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
from agent_runtime.infrastructure.runtime_resource_stages import (
    LASP_HUB_DISPATCH_STATES,
    LASP_HUB_FRAME_BUCKETS,
    LASP_HUB_RPC_OUTCOMES,
    ResourceStage,
    observe_stage,
    record_elapsed_ms,
    utc_millis,
)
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
    DISPATCH_CAPACITY_CODE,
    DispatchBatchResult,
    DispatchCapacityError,
    LaspHubSettingsRepository,
    LaspHubStoreRepository,
)
from agent_runtime.lasp_hub.models import (
    HubAttachmentRecord,
    HubAttachmentRef,
    HubGroupMessage,
    HubMessagePageResult,
    HubPendingDispatch,
    LaspAgentDescriptor,
    LaspHubSettings,
    ManagedLaspInstance,
    RegisteredLaspClient,
    VALID_INTERACTION_RESOLUTIONS,
    VALID_LASP_INSTANCE_STATES,
    format_expired_interaction_summary,
    is_interaction_expired,
    normalize_hub_text_format,
    normalize_interaction_request_structure,
    normalize_interaction_timeout,
    summarize_interaction_resolution,
    validate_and_normalize_interaction_answers,
)
from agent_runtime.lasp_hub.router_agent import (
    BoundMessageTarget,
    RouterAgentRunner,
    RouterRoutingError,
    RouterTurnResult,
)

logger = logging.getLogger(__name__)
_UNSET = object()

LASP_PROTOCOL_NAME = "lasp"
LASP_PROTOCOL_VERSION = "0.1"
_LEADING_AT_TOKEN_RE = re.compile(r"^@([^\s]+)(?:\s+([\s\S]*))?\Z")
_HUB_FILE_URL_PATH_RE = re.compile(r"^/lasp/files/([A-Za-z0-9_-]+)$")
_HUB_API_ATTACHMENT_PATH_RE = re.compile(r"^/api/lasp-hub/attachments/([A-Za-z0-9_-]+)/content$")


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


_T = TypeVar("_T")
_MAX_DISPATCH_CHANGES = 32  # admitted commit + notification owners, not another pending-dispatch queue
_MAX_WS_INBOUND_INFLIGHT = 64
_DISPATCH_CLOSE_GRACE = 2.0


def _hub_frame_bucket(msg: Mapping[str, Any]) -> str:
    raw = str(msg.get("type") or "").strip()
    if raw in (
        "conversation.event",
        "instance.state_changed",
        "instance.reset_completed",
        "instance.deleted",
        "client.agents_updated",
    ):
        return raw
    if raw in ("ping", "client.ping"):
        return "ping"
    if raw.endswith("_ack"):
        return "rpc_ack"
    return "unknown"


@dataclass(slots=True)
class _ActiveWsSession:
    conn_id: str
    client_id: str
    websocket: WebSocket
    origin_base_url: str
    send_lock: asyncio.Lock
    pending_rpcs: dict[str, tuple[str, asyncio.Future[dict[str, Any]]]]
    inbound_semaphore: asyncio.Semaphore = field(default_factory=lambda: asyncio.Semaphore(_MAX_WS_INBOUND_INFLIGHT))
    inbound_key_locks: dict[str, asyncio.Lock] = field(default_factory=dict)
    inbound_key_refs: dict[str, int] = field(default_factory=dict)
    inbound_tasks: set[asyncio.Task[Any]] = field(default_factory=set)


@dataclass(slots=True)
class _DispatchEffects:
    """One successful transition, in commit order on every affected dispatch ID."""

    keys: set[str] = field(default_factory=set)
    events: list[tuple[str, dict[str, Any]]] = field(default_factory=list)
    orphan_ids: list[str] = field(default_factory=list)
    wake_targets: set[str] = field(default_factory=set)
    wake_router: bool = False

    def state(self, item: HubPendingDispatch, *, created: bool = False) -> None:
        self.keys.add(item.dispatch_id)
        event = "lasp.dispatch.created" if created else "lasp.dispatch.updated"
        self.events.append((event, {"dispatch": item.to_dict()}))

    def removed(self, dispatch_id: str, reason: str, *, clear_error: bool = False) -> None:
        self.keys.add(dispatch_id)
        self.events.append(("lasp.dispatch.removed", {"dispatch_id": dispatch_id, "reason": reason}))
        if clear_error:
            self.clear_error(dispatch_id)

    def clear_error(self, dispatch_id: str) -> None:
        self.keys.add(dispatch_id)
        self.events.append(("lasp.system_error.cleared", {"dispatch_id": dispatch_id}))

    def failed(self, item: HubPendingDispatch, *, stage: str, target_label: str | None = None) -> None:
        self.state(item)
        self.events.append(("lasp.system_error", {"error": {
            "error_id": f"err-{uuid.uuid4().hex[:12]}", "dispatch_id": item.dispatch_id,
            "stage": stage, "error_code": item.error_code, "message": item.error_message,
            "target_instance_id": item.target_instance_id, "target_label": target_label,
            "created_at": _utc_now_iso(),
        }}))

    def bound(self, batch: DispatchBatchResult) -> None:
        self.keys.add(batch.parent.dispatch_id)
        self.keys.update(d.dispatch_id for d in batch.children)
        if not any(d.include_attachments for d in batch.children):
            self.orphan_ids.extend(a.attachment_id for a in batch.parent.attachments)
        self.events.append(("lasp.dispatch.batch_synced", {
            "primary_id": batch.parent.dispatch_id, "dispatches": [d.to_dict() for d in batch.children],
        }))
        self.wake_targets.update(d.target_instance_id for d in batch.children if d.target_instance_id)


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
        self._dispatch_lock = asyncio.Lock()
        self._change_slots = asyncio.Semaphore(_MAX_DISPATCH_CHANGES)
        self._change_jobs: set[asyncio.Task[Any]] = set()
        self._notice_tails: dict[str, asyncio.Event] = {}
        self._notice_deadlines: set[asyncio.Timeout] = set()
        self._drain_by: float | None = None
        self._drain_expired = False
        self._routing_wakeup = asyncio.Event()
        self._routing_worker_task: asyncio.Task[None] | None = None
        self._active_routing_turn_task: asyncio.Task[Any] | None = None
        self._active_routing_dispatch_id: str | None = None
        self._target_delivery_tasks: dict[str, asyncio.Task[None]] = {}
        self._target_recheck: set[str] = set()  # only targets with a live worker
        self._stream_ready = False
        self._started = False
        self._closed = False
        self._diag: Counter[str] = Counter()
        self._ws_inbound_inflight_peak = 0
        self._seen_reset_requests: dict[tuple[str, str], float] = {}

    def dispatch_queue_snapshot(self) -> dict[str, Any]:
        """In-memory committed Hub counters/heads for the runtime sampler (no SQL, I/O or target labels)."""
        return self._store_repository.dispatch_queue_snapshot().to_dict()

    def perf_snapshot(self) -> dict[str, Any]:
        """O(1) pure-memory Hub monitoring snapshot (no SQL/filesystem I/O, zero IDs/paths/payloads)."""
        q_snap = self.dispatch_queue_snapshot()
        now_ms = int(time.time() * 1000)
        states_raw = q_snap.get("states") or {}
        oldest_max = 0
        gauges: dict[str, Any] = {
            "dispatch_depth": int(q_snap.get("depth") or 0),
            "dispatch_capacity": int(q_snap.get("capacity") or 0),
        }
        for state in LASP_HUB_DISPATCH_STATES:
            info = states_raw.get(state) or {}
            gauges[f"dispatch.queue_depth.{state}"] = int(info.get("depth") or 0)
            head_ts = utc_millis(info.get("head_created_at"))
            if head_ts >= 0:
                age_ms = max(0, now_ms - head_ts)
                gauges[f"dispatch.oldest_age_ms.{state}"] = age_ms
                oldest_max = max(oldest_max, age_ms)
        gauges["dispatch.oldest_age_ms_max"] = oldest_max

        shard_snap_fn = getattr(self._store_repository, "shard_perf_snapshot", None)
        if callable(shard_snap_fn):
            shard_snap = shard_snap_fn()
            if isinstance(shard_snap, Mapping):
                for key, val in shard_snap.items():
                    gauges[str(key)] = int(val or 0)

        sessions_snap = tuple(self._sessions.values())
        ws_inbound_current = sum(len(s.inbound_tasks) for s in sessions_snap)
        active_deliveries = sum(
            1 for t in tuple(self._target_delivery_tasks.values()) if t is not None and not t.done()
        )
        routing_active = int(
            self._active_routing_turn_task is not None and not self._active_routing_turn_task.done()
        )
        gauges.update(
            {
                "ws_connected_clients": len(sessions_snap),
                "ws_inbound_inflight_current": ws_inbound_current,
                "ws_inbound_inflight_peak": max(self._ws_inbound_inflight_peak, ws_inbound_current),
                "active_delivery_workers": active_deliveries,
                "change_jobs_inflight": len(self._change_jobs),
                "change_slots_max": _MAX_DISPATCH_CHANGES,
                "routing_active": routing_active,
                "event_skipped.malformed": int(self._diag.get("event_skipped.malformed", 0)),
                "event_skipped.unknown_instance": int(self._diag.get("event_skipped.unknown_instance", 0)),
                "event_skipped.epoch_mismatch": int(self._diag.get("event_skipped.epoch_mismatch", 0)),
                "sse_unconfirmed_total": int(self._diag.get("sse_unconfirmed_total", 0)),
                "sse_not_started_total": int(self._diag.get("sse_not_started_total", 0)),
            }
        )
        for outcome in LASP_HUB_RPC_OUTCOMES:
            gauges[f"rpc_outcome.{outcome}"] = int(self._diag.get(f"rpc_outcome.{outcome}", 0))
        for bucket in LASP_HUB_FRAME_BUCKETS:
            gauges[f"frames_received.{bucket}"] = int(self._diag.get(f"frames_received.{bucket}", 0))
        return gauges

    @asynccontextmanager
    async def _timed_lock(self, lock: asyncio.Lock, stage: ResourceStage) -> AsyncIterator[None]:
        with observe_stage(stage):
            await lock.acquire()
        try:
            yield
        finally:
            lock.release()

    def is_runtime_ready(self) -> bool:
        return bool(self._runtime_ready_checker())

    async def start(self) -> None:
        self._closed = False
        self._drain_by = None
        self._drain_expired = False
        now = _utc_now_iso()

        def _startup_db() -> list[HubPendingDispatch]:
            self._settings_repository.get_settings()
            self._store_repository.mark_all_clients_offline_on_startup(now)
            self._store_repository.prune_if_needed()
            return self._store_repository.recover_pending_dispatches_on_startup(now)

        recovered = await self._db_call(_startup_db, operation="startup")
        await self._ensure_global_stream()
        self._ensure_routing_worker_started()
        if any(d.state == "queued" or (d.state == "routing" and d.clarification_response is not None) for d in recovered):
            self._routing_wakeup.set()
        self._started = True

    async def close(self) -> None:
        self._closed = True
        self._drain_expired = False
        self._drain_by = asyncio.get_running_loop().time() + _DISPATCH_CLOSE_GRACE
        for deadline in tuple(self._notice_deadlines):
            if not deadline.expired():
                deadline.reschedule(self._drain_by)
        self._routing_wakeup.set()
        await asyncio.sleep(0)
        tasks_to_await: list[asyncio.Task[Any]] = []
        if self._active_routing_turn_task is not None and not self._active_routing_turn_task.done():
            self._active_routing_turn_task.cancel()
            tasks_to_await.append(self._active_routing_turn_task)
        if self._routing_worker_task is not None and not self._routing_worker_task.done():
            self._routing_worker_task.cancel()
            tasks_to_await.append(self._routing_worker_task)
        for task in list(self._target_delivery_tasks.values()):
            if not task.done():
                task.cancel()
                tasks_to_await.append(task)
        if tasks_to_await:
            await asyncio.gather(*tasks_to_await, return_exceptions=True)
        self._active_routing_turn_task = None
        self._active_routing_dispatch_id = None
        self._routing_worker_task = None
        self._target_delivery_tasks.clear()
        self._target_recheck.clear()
        if self._change_jobs:
            await asyncio.gather(*tuple(self._change_jobs), return_exceptions=True)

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

    async def _own_dispatch_change(
        self,
        run: Callable[[], Awaitable[_T]],
        *,
        detach_waiter: asyncio.Event | None = None,
        detached_result: Callable[[], _T] | None = None,
    ) -> _T:
        # Backpressure before creating an owner or performing a write. Waiters are existing callers.
        await self._change_slots.acquire()
        if self._closed:
            self._change_slots.release()
            raise LaspRpcError("HUB_CLOSED", "LASP Hub 正在关闭。")
        try:
            job = get_runtime_task_registry().create_task(
                run(), task_name="lasp-hub-commit-and-notify", owner_type="lasp_hub",
                owner_id="global", task_class="dispatch_change",
            )
        except BaseException:
            self._change_slots.release()
            raise
        self._change_jobs.add(job)

        def finished(done: asyncio.Task[Any]) -> None:
            self._change_jobs.discard(done)
            self._change_slots.release()

        job.add_done_callback(finished)
        if detach_waiter is None:
            return await asyncio.shield(job)
        job.add_done_callback(lambda _done: detach_waiter.set())
        await detach_waiter.wait()
        if job.done():
            return job.result()
        return detached_result() if detached_result is not None else None  # type: ignore[return-value]

    async def _dispatch_change(
        self,
        commit: Callable[[_DispatchEffects], Awaitable[_T]],
        *,
        detach_notify: bool = False,
    ) -> _T:
        committed = asyncio.Event() if detach_notify else None
        committed_value: list[_T] = []

        async def run() -> _T:
            effects = _DispatchEffects()
            done = asyncio.Event()
            async with self._timed_lock(self._dispatch_lock, ResourceStage.LASP_HUB_DISPATCH_LOCK_WAIT):
                result = await commit(effects)
                previous = {self._notice_tails[k] for k in effects.keys if k in self._notice_tails}
                for key in effects.keys:
                    self._notice_tails[key] = done
                if committed is not None:
                    committed_value.append(result)
                    committed.set()

            try:
                for pred in previous:
                    await pred.wait()
                if effects.orphan_ids:
                    try:
                        await self._cleanup_unreferenced_attachments(effects.orphan_ids)
                    except Exception:
                        logger.exception("LASP 派单已提交，但孤儿附件清理失败。")
                for event, payload in effects.events:
                    await self._publish_sse(event, payload, committed=True)
                for target in effects.wake_targets:
                    self._ensure_target_delivery_running(target)
                if effects.wake_router and not self._closed:
                    self._ensure_routing_worker_started()
                    self._routing_wakeup.set()
                return result
            finally:
                done.set()
                for key in effects.keys:
                    if self._notice_tails.get(key) is done:
                        del self._notice_tails[key]

        return await self._own_dispatch_change(
            run,
            detach_waiter=committed,
            detached_result=(lambda: committed_value[0]) if detach_notify else None,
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

    async def _publish_sse(
        self, message_type: str, payload: dict[str, Any], *, committed: bool = False,
    ) -> None:
        if self._communication_gateway is None or (self._closed and not committed):
            return

        attempted = False
        key = (payload.get("dispatch_id") or payload.get("primary_id") or payload.get("dispatch", {}).get("dispatch_id")
               or payload.get("error", {}).get("dispatch_id") or payload.get("message", {}).get("entry_id"))

        async def publish() -> None:
            nonlocal attempted
            stream_id = await self._ensure_global_stream()
            request = PublishCommunicationMessageRequest(
                stream_id=stream_id, message_type=message_type, payload=payload, source="lasp_hub",
            )
            attempted = True
            await self._communication_gateway.publish_message(request)

        try:
            if not committed:
                await publish()
                return
            now = asyncio.get_running_loop().time()
            if self._drain_expired or (self._drain_by is not None and now >= self._drain_by):
                self._diag["sse_not_started_total"] += 1
                logger.warning("LASP SSE not_started: type=%s key=%s reason=shutdown_deadline", message_type, key)
                return
            # Never time out and detach an old update while a later remove is allowed to run.
            # Only shutdown shortens this await; unstarted trailing events are then diagnosed.
            deadline = asyncio.timeout_at(self._drain_by)
            try:
                async with deadline:
                    self._notice_deadlines.add(deadline)
                    try:
                        await publish()
                    finally:
                        self._notice_deadlines.discard(deadline)
            except TimeoutError:
                if deadline.expired():
                    self._drain_expired = True
                raise
        except (Exception, asyncio.CancelledError) as exc:
            if isinstance(exc, asyncio.CancelledError) and (not committed or asyncio.current_task().cancelling()):
                raise
            self._diag["sse_unconfirmed_total" if attempted else "sse_not_started_total"] += 1
            logger.warning("LASP SSE %s: type=%s key=%s cause=%s; no replay",
                           "unconfirmed" if attempted else "not_started", message_type, key, type(exc).__name__)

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

            def _reconcile_on_register() -> tuple[
                list[dict[str, Any]],
                list[ManagedLaspInstance],
                list[tuple[ManagedLaspInstance, int]],
                list[str],
                list[str],
            ]:
                self._store_repository.upsert_client(client_record)
                existing_instances = {
                    inst.instance_id: inst
                    for inst in self._store_repository.list_instances(include_deleted=True)
                    if inst.client_id == client_id
                }
                deleted_ids = {
                    str(item).strip()
                    for item in (frame.get("deleted_instance_ids") or ())
                    if isinstance(item, str) and item.strip()
                }
                cursors: list[dict[str, Any]] = []
                updated_instances: list[ManagedLaspInstance] = []
                reset_instances: list[tuple[ManagedLaspInstance, int]] = []
                deleted_inst_ids: list[str] = []
                stale_attachment_paths: list[str] = []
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
                    if rep_epoch > existing.active_epoch:
                        for ep in range(existing.active_epoch, rep_epoch):
                            for r in self._store_repository.list_attachments_for_instance_epoch(existing.instance_id, ep):
                                stale_attachment_paths.append(r.rel_path)
                        reset_instances.append((reconciled, existing.active_epoch))
                    else:
                        updated_instances.append(reconciled)
                    cursors.append(
                        {"instance_id": inst_id, "epoch": rep_epoch, "acked_seq": acked_seq}
                    )
                for inst_id, existing in existing_instances.items():
                    if not existing.deleted and inst_id not in reported_ids:
                        if inst_id in deleted_ids:
                            del_inst = replace(existing, deleted=True, state="disconnected", updated_at=now)
                            self._store_repository.upsert_instance(del_inst)
                            for r in self._store_repository.list_attachments_for_instance_epoch(
                                existing.instance_id, existing.active_epoch,
                            ):
                                stale_attachment_paths.append(r.rel_path)
                            deleted_inst_ids.append(existing.instance_id)
                        else:
                            disc = replace(existing, state="disconnected", updated_at=now)
                            self._store_repository.upsert_instance(disc)
                            updated_instances.append(disc)
                if reset_instances or deleted_inst_ids:
                    self._store_repository.prune_if_needed()
                return cursors, updated_instances, reset_instances, deleted_inst_ids, stale_attachment_paths

            cursors, updated_instances, reset_instances, deleted_inst_ids, stale_attachment_paths = await self._db_call(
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

            async def _read_frames_loop() -> None:
                while not self._closed:
                    raw = await websocket.receive_text()
                    msg = json.loads(raw)
                    if not isinstance(msg, dict):
                        continue
                    self._diag["frames_received." + _hub_frame_bucket(msg)] += 1
                    msg_type = str(msg.get("type") or "").strip()
                    req_id = msg.get("request_id")
                    if isinstance(req_id, str) and req_id in session.pending_rpcs:
                        expected_type, fut = session.pending_rpcs.pop(req_id)
                        if msg_type == expected_type or msg_type.endswith("_ack"):
                            if not fut.done():
                                fut.set_result(msg)
                            continue
                    if msg_type in ("ping", "client.ping"):
                        await _send_frame({"type": "pong", "request_id": req_id})
                        continue
                    key = self._ws_inbound_key(session, msg)
                    await self._submit_ws_inbound_work(
                        session,
                        key=key,
                        coro_factory=lambda m=msg: self._handle_client_frame(session, m, _send_frame),
                    )

            reader_task = get_runtime_task_registry().create_task(
                _read_frames_loop(),
                task_name=f"lasp-ws-reader-{client_id[:32]}",
                owner_type="lasp_hub",
                owner_id=client_id,
                task_class="lasp_ws_reader",
            )
            try:
                await self._kick_pending_deliveries_for_instances(
                    [inst.instance_id for inst in updated_instances if inst.state != "disconnected"]
                )
                await self._submit_ws_inbound_work(
                    session,
                    key=f"client:{client_id}",
                    coro_factory=lambda rec=client_record: self._publish_sse(
                        "lasp.client.updated", {"client": rec.to_dict()}, committed=True,
                    ),
                )
                for inst in updated_instances:
                    await self._submit_ws_inbound_work(
                        session,
                        key=f"inst:{inst.instance_id}",
                        coro_factory=lambda item=inst: self._publish_sse(
                            "lasp.instance.updated", {"instance": item.to_dict()}, committed=True,
                        ),
                    )
                for rel in stale_attachment_paths:
                    await self._attachment_storage.delete_attachment(rel)
                for del_inst_id in deleted_inst_ids:
                    await self._delete_bound_dispatches_for_instance(del_inst_id)
                    await self._submit_ws_inbound_work(
                        session,
                        key=f"inst:{del_inst_id}",
                        coro_factory=lambda target_id=del_inst_id: self._publish_sse(
                            "lasp.instance.deleted", {"instance_id": target_id}, committed=True,
                        ),
                    )
                for rst_inst, old_ep in reset_instances:
                    await self._submit_ws_inbound_work(
                        session,
                        key=f"inst:{rst_inst.instance_id}",
                        coro_factory=lambda item=rst_inst, prev=old_ep: self._publish_sse(
                            "lasp.instance.reset",
                            {"instance": item.to_dict(), "previous_epoch": prev},
                            committed=True,
                        ),
                    )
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

    @staticmethod
    def _ws_inbound_key(session: _ActiveWsSession, msg: dict[str, Any]) -> str:
        inst_id = str(msg.get("instance_id") or "").strip()
        if inst_id:
            return f"inst:{inst_id}"
        msg_type = str(msg.get("type") or "").strip()
        if msg_type == "client.agents_updated":
            return f"client:{session.client_id}"
        return f"frame:{msg_type or 'unknown'}"

    @staticmethod
    def _acquire_ws_key_lock(session: _ActiveWsSession, key: str) -> asyncio.Lock:
        lock = session.inbound_key_locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            session.inbound_key_locks[key] = lock
        session.inbound_key_refs[key] = session.inbound_key_refs.get(key, 0) + 1
        return lock

    @staticmethod
    def _release_ws_key_lock(session: _ActiveWsSession, key: str) -> None:
        refs = session.inbound_key_refs.get(key, 0) - 1
        if refs <= 0:
            session.inbound_key_refs.pop(key, None)
            session.inbound_key_locks.pop(key, None)
        else:
            session.inbound_key_refs[key] = refs

    async def _submit_ws_inbound_work(
        self,
        session: _ActiveWsSession,
        *,
        key: str,
        coro_factory: Callable[[], Awaitable[Any]],
    ) -> None:
        await session.inbound_semaphore.acquire()
        if self._closed:
            session.inbound_semaphore.release()
            return
        lock = self._acquire_ws_key_lock(session, key)

        async def _runner() -> None:
            try:
                async with lock:
                    await coro_factory()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("LASP WS 入站任务执行失败: client=%s key=%s", session.client_id, key)
            finally:
                self._release_ws_key_lock(session, key)

        try:
            task = get_runtime_task_registry().create_task(
                _runner(),
                task_name=f"lasp-ws-inbound-{session.client_id[:20]}",
                owner_type="lasp_hub",
                owner_id=session.client_id,
                task_class="lasp_ws_inbound",
            )
        except BaseException:
            self._release_ws_key_lock(session, key)
            session.inbound_semaphore.release()
            raise
        session.inbound_tasks.add(task)
        inflight = sum(len(s.inbound_tasks) for s in self._sessions.values())
        if inflight > self._ws_inbound_inflight_peak:
            self._ws_inbound_inflight_peak = inflight

        def _done(done_task: asyncio.Task[Any]) -> None:
            session.inbound_tasks.discard(done_task)
            session.inbound_semaphore.release()

        task.add_done_callback(_done)

    def _fail_pending_rpcs(self, session: _ActiveWsSession, message: str) -> None:
        for _req_id, (_expected_type, fut) in list(session.pending_rpcs.items()):
            if not fut.done():
                fut.set_exception(LaspRpcError("HOST_DISCONNECTED", message))
        session.pending_rpcs.clear()

    async def _cleanup_ws_session(self, session: _ActiveWsSession) -> None:
        self._fail_pending_rpcs(session, "客户端已断开连接。")
        pending_inbound = [t for t in tuple(session.inbound_tasks) if not t.done()]
        if pending_inbound:
            if self._closed:
                for t in pending_inbound:
                    t.cancel()
                await asyncio.gather(*pending_inbound, return_exceptions=True)
            else:
                try:
                    await asyncio.wait_for(
                        asyncio.gather(*pending_inbound, return_exceptions=True),
                        timeout=0.5,
                    )
                except asyncio.TimeoutError:
                    for t in pending_inbound:
                        if not t.done():
                            t.cancel()
                    await asyncio.gather(*pending_inbound, return_exceptions=True)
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

        if msg_type == "instance.reset_completed":
            await self._handle_client_reset_completed(session, msg)
            return

        if msg_type == "instance.deleted":
            await self._handle_client_instance_deleted(session, msg, send_frame)
            return

        if msg_type == "conversation.event":
            await self._handle_conversation_event(session, msg, send_frame)
            return

        if msg_type == "instance.reset_ack":
            await self._handle_late_reset_ack(session, msg)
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

        def _update() -> tuple[ManagedLaspInstance | None, bool]:
            inst = self._store_repository.get_instance(inst_id)
            if inst is None or inst.deleted or inst.client_id != session.client_id:
                return None, False
            if epoch and epoch != inst.active_epoch:
                return None, epoch > inst.active_epoch
            updated = replace(inst, state=new_state, updated_at=now)  # type: ignore[arg-type]
            self._store_repository.upsert_instance(updated)
            return updated, False

        updated, advanced = await self._db_call(_update, operation="ws.state_changed")
        if advanced:
            await self._apply_client_reset(
                session,
                inst_id=inst_id,
                new_epoch=epoch,
                new_state=new_state,
                clear_nickname=True,
                operation="ws.state_changed_reset",
            )
            return
        if updated is not None:
            await self._publish_sse("lasp.instance.updated", {"instance": updated.to_dict()})

    async def _apply_client_reset(
        self,
        session: _ActiveWsSession,
        *,
        inst_id: str,
        new_epoch: int,
        new_state: str = "idle_empty",
        prev_epoch: int | None = None,
        require_exact_prev_epoch: bool = False,
        clear_nickname: bool = True,
        request_id: str = "",
        operation: str = "ws.instance_reset",
    ) -> None:
        clean_state = new_state if new_state in VALID_LASP_INSTANCE_STATES else "idle_empty"

        def _reconcile() -> tuple[ManagedLaspInstance | None, int | None, list[str]]:
            existing = self._store_repository.get_instance(inst_id)
            if existing is None or existing.deleted or existing.client_id != session.client_id:
                return None, None, []
            if new_epoch <= existing.active_epoch:
                return None, None, []
            if require_exact_prev_epoch and prev_epoch is not None and prev_epoch != existing.active_epoch:
                return None, None, []
            old_ep = existing.active_epoch
            updated = replace(
                existing,
                nickname=None if clear_nickname else existing.nickname,
                task_summary=None,
                active_epoch=new_epoch,
                acked_seq=0,
                state=clean_state,  # type: ignore[arg-type]
                updated_at=_utc_now_iso(),
            )
            self._store_repository.upsert_instance(updated)
            stale: list[str] = []
            for ep in range(old_ep, new_epoch):
                stale.extend(
                    r.rel_path for r in self._store_repository.list_attachments_for_instance_epoch(existing.instance_id, ep)
                )
            self._store_repository.prune_if_needed()
            return updated, old_ep, stale

        updated, old_epoch, stale_paths = await self._db_call(_reconcile, operation=operation)
        if updated is None or old_epoch is None:
            return
        clean_req = request_id.strip()[:64]
        if clean_req:
            self._record_seen_reset_request(updated.instance_id, clean_req)
        for rel in stale_paths:
            await self._attachment_storage.delete_attachment(rel)
        await self._publish_sse(
            "lasp.instance.reset",
            {"instance": updated.to_dict(), "previous_epoch": old_epoch},
            committed=True,
        )

    async def _handle_client_reset_completed(self, session: _ActiveWsSession, msg: dict[str, Any]) -> None:
        inst_id = str(msg.get("instance_id") or "").strip()
        raw_new = msg.get("new_epoch") if msg.get("new_epoch") is not None else msg.get("epoch")
        raw_prev = msg.get("previous_epoch")
        if not inst_id or raw_new is None:
            return
        try:
            new_epoch = int(raw_new)
            prev_epoch = int(raw_prev) if raw_prev is not None else None
        except (TypeError, ValueError):
            return
        new_state = str(msg.get("state") or "idle_empty").strip()
        clear_nickname = bool(msg.get("clear_nickname", True))
        await self._apply_client_reset(
            session,
            inst_id=inst_id,
            new_epoch=new_epoch,
            new_state=new_state,
            prev_epoch=prev_epoch,
            require_exact_prev_epoch=False,
            clear_nickname=clear_nickname,
            operation="ws.instance_reset_completed",
        )

    async def _handle_client_instance_deleted(
        self,
        session: _ActiveWsSession,
        msg: dict[str, Any],
        send_frame: Callable[[dict[str, Any]], Any],
    ) -> None:
        inst_id = str(msg.get("instance_id") or "").strip()
        if not inst_id:
            return
        now = _utc_now_iso()

        def _mark_deleted() -> tuple[ManagedLaspInstance | None, list[str]]:
            existing = self._store_repository.get_instance(inst_id)
            if existing is None or existing.deleted or existing.client_id != session.client_id:
                return None, []
            updated = replace(existing, deleted=True, state="disconnected", updated_at=now)
            self._store_repository.upsert_instance(updated)
            records = self._store_repository.list_attachments_for_instance_epoch(
                existing.instance_id, existing.active_epoch,
            )
            self._store_repository.prune_if_needed()
            return updated, [r.rel_path for r in records]

        deleted_inst, stale_paths = await self._db_call(_mark_deleted, operation="ws.instance_deleted")
        if deleted_inst is not None:
            for rel in stale_paths:
                await self._attachment_storage.delete_attachment(rel)
            await self._delete_bound_dispatches_for_instance(deleted_inst.instance_id)
            await self._publish_sse(
                "lasp.instance.deleted",
                {"instance_id": deleted_inst.instance_id},
                committed=True,
            )
        await send_frame({"type": "instance.deleted_ack", "instance_id": inst_id, "success": True})

    async def _handle_conversation_event(
        self,
        session: _ActiveWsSession,
        msg: dict[str, Any],
        send_frame: Callable[[dict[str, Any]], Any],
    ) -> None:
        recv_mono = time.perf_counter()
        inst_id = str(msg.get("instance_id") or "").strip()
        epoch = int(msg.get("epoch") or 0)
        seq = int(msg.get("seq") or 0)
        payload = msg.get("payload")
        if not inst_id or epoch <= 0 or seq <= 0 or not isinstance(payload, dict):
            self._diag["event_skipped.malformed"] += 1
            return
        kind = str(payload.get("kind") or "").strip()
        ts = str(msg.get("timestamp") or _utc_now_iso())

        def _ingest() -> tuple[
            ManagedLaspInstance | None,
            HubGroupMessage | None,
            bool,
            tuple[str, dict[str, Any] | None] | None,
            str | None,
        ]:
            inst = self._store_repository.get_instance(inst_id)
            if inst is None or inst.deleted or inst.client_id != session.client_id:
                return None, None, False, None, "unknown_instance"
            if epoch != inst.active_epoch:
                return inst, None, False, None, "epoch_mismatch"

            resolved_interaction: tuple[str, dict[str, Any] | None] | None = None
            group_msg: HubGroupMessage | None = None
            new_acked = max(inst.acked_seq, seq)
            updated_inst = replace(inst, acked_seq=new_acked, updated_at=_utc_now_iso())

            if kind == "interaction_resolved":
                iid = str(payload.get("interaction_id") or "").strip()
                if iid:
                    raw_res = str(payload.get("resolution") or "").strip()
                    res = raw_res if raw_res in VALID_INTERACTION_RESOLUTIONS else None
                    raw_sum = payload.get("resolved_summary")
                    res_summary = (
                        str(raw_sum).strip()
                        if isinstance(raw_sum, str) and raw_sum.strip()
                        else None
                    )
                    if res == "expired" and res_summary is None:
                        res_summary = format_expired_interaction_summary(None)
                    resolved_meta = self._store_repository.mark_interaction_resolved(
                        inst_id,
                        epoch,
                        iid,
                        resolution=res,
                        resolved_summary=res_summary,
                    )
                    resolved_interaction = (iid, resolved_meta)
                self._store_repository.upsert_instance(updated_inst)
                return updated_inst, None, False, resolved_interaction, None

            entry_id = f"uplink:{inst_id}:{epoch}:{seq}"
            bind_att_ids: list[str] = []
            if kind == "user_message":
                resolved_atts, bind_att_ids = self._resolve_uplink_attachments(
                    payload.get("attachments"),
                    inst_id=inst.instance_id,
                    epoch=epoch,
                )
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
                    attachments=resolved_atts,
                    text_format=normalize_hub_text_format(
                        payload.get("text_format"),
                        default="plain_text",
                    ),
                )
            elif kind == "assistant_message":
                resolved_atts, bind_att_ids = self._resolve_uplink_attachments(
                    payload.get("attachments"),
                    inst_id=inst.instance_id,
                    epoch=epoch,
                )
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
                    attachments=resolved_atts,
                    text_format=normalize_hub_text_format(
                        payload.get("text_format"),
                        default="markdown",
                    ),
                )
            elif kind == "interaction_request":
                iid = str(payload.get("interaction_id") or f"int-{seq}")
                subtype = str(payload.get("subtype") or "question")
                questions, options, allow_skip = normalize_interaction_request_structure(payload)
                timeout_seconds, expires_at = normalize_interaction_timeout(payload, created_at=ts)
                top_prompt = str(payload.get("prompt") or "").strip() or (
                    questions[0].prompt if questions else ""
                )
                group_msg = HubGroupMessage(
                    entry_id=entry_id,
                    role="interaction",
                    kind="interaction_request",
                    source="agent",
                    content=top_prompt,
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
                    interaction_questions=questions,
                    interaction_allow_skip=allow_skip,
                    interaction_timeout_seconds=timeout_seconds,
                    interaction_expires_at=expires_at,
                    interaction_resolved=False,
                    text_format=normalize_hub_text_format(
                        payload.get("text_format"),
                        default="markdown",
                    ),
                )

            inserted = False
            if group_msg is not None:
                append_with_order = getattr(
                    self._store_repository, "append_group_message_with_order", None,
                )
                if callable(append_with_order):
                    inserted, assigned_order_ns = append_with_order(group_msg)
                    if assigned_order_ns is not None:
                        group_msg = replace(group_msg, order_ns=assigned_order_ns)
                else:
                    inserted = self._store_repository.append_group_message(group_msg)
            self._store_repository.upsert_instance(updated_inst)
            if bind_att_ids:
                self._store_repository.bind_attachments_to_instance_epoch(
                    bind_att_ids, inst.instance_id, epoch,
                )
            return updated_inst, group_msg, inserted, resolved_interaction, None

        with observe_stage(ResourceStage.LASP_HUB_MESSAGE_INGEST):
            updated_inst, group_msg, inserted, resolved_info, skip_reason = await self._db_call(
                _ingest, operation="ws.conversation_event",
            )
            if skip_reason:
                self._diag[f"event_skipped.{skip_reason}"] += 1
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
                record_elapsed_ms(
                    ResourceStage.LASP_HUB_EVENT_ACK_LAG,
                    int((time.perf_counter() - recv_mono) * 1000.0),
                )
        if inserted and group_msg is not None:
            await self._publish_sse("lasp.message.appended", {"message": group_msg.to_dict()}, committed=True)
        if resolved_info is not None:
            resolved_iid, resolved_meta = resolved_info
            await self._publish_sse(
                "lasp.interaction.resolved",
                {
                    "instance_id": inst_id,
                    "epoch": epoch,
                    "interaction_id": resolved_iid,
                    "resolution": resolved_meta.get("resolution") if resolved_meta else None,
                    "resolved_summary": resolved_meta.get("resolved_summary") if resolved_meta else None,
                    "answers": resolved_meta.get("answers", []) if resolved_meta else [],
                },
                committed=True,
            )
        # 绝不反向唤醒 RouterAgentRunner（单向唤醒铁律）

    # ── Downlink RPC Commands ─────────────────────────────────────

    async def _send_rpc(
        self,
        client_id: str,
        payload: dict[str, Any],
        *,
        expected_ack_type: str,
        request_id: str | None = None,
        timeout_seconds: float | None = None,
    ) -> tuple[dict[str, Any], _ActiveWsSession]:
        async with self._sessions_lock:
            session = self._sessions.get(client_id)
        if session is None:
            raise LaspRpcError("HOST_DISCONNECTED", f"客户端 `{client_id}` 当前不在线。")

        clean_req = request_id.strip()[:64] if isinstance(request_id, str) and request_id.strip() else ""
        req_id = clean_req or f"req-{uuid.uuid4().hex[:12]}"
        if req_id in session.pending_rpcs:
            raise LaspRpcError("INVALID_PAYLOAD", f"请求 `{req_id}` 仍在处理中，请勿重复并发提交。")
        total_timeout = (
            max(0.05, float(timeout_seconds))
            if timeout_seconds is not None
            else max(2.0, float(self._config_accessor().request_timeout_seconds))
        )
        loop = asyncio.get_running_loop()
        deadline = loop.time() + total_timeout
        fut: asyncio.Future[dict[str, Any]] = loop.create_future()
        session.pending_rpcs[req_id] = (expected_ack_type, fut)

        def _rem_s() -> float:
            return deadline - loop.time()

        try:
            acquired_send = False
            try:
                with observe_stage(ResourceStage.LASP_HUB_RPC_SEND_LOCK_WAIT):
                    rem_lock = _rem_s()
                    if rem_lock <= 0:
                        raise asyncio.TimeoutError()
                    await asyncio.wait_for(session.send_lock.acquire(), timeout=rem_lock)
                    acquired_send = True
                rem_ms = int(_rem_s() * 1000)
                if rem_ms <= 0:
                    raise asyncio.TimeoutError()
                frame = {**payload, "request_id": req_id, "timeout_ms": rem_ms}
                await asyncio.wait_for(
                    session.websocket.send_text(json.dumps(frame, ensure_ascii=False)),
                    timeout=max(0.05, _rem_s()),
                )
            finally:
                if acquired_send:
                    session.send_lock.release()

            rem_wait = _rem_s()
            if rem_wait <= 0:
                raise asyncio.TimeoutError()
            with observe_stage(ResourceStage.LASP_HUB_RPC_ACK_WAIT):
                ack = await asyncio.wait_for(fut, timeout=rem_wait)
        except asyncio.TimeoutError:
            session.pending_rpcs.pop(req_id, None)
            self._diag["rpc_outcome.timeout"] += 1
            raise LaspRpcError("DELIVERY_UNCERTAIN", f"等待客户端 `{client_id}` 响应超时。") from None
        except LaspRpcError:
            session.pending_rpcs.pop(req_id, None)
            self._diag["rpc_outcome.rpc_error"] += 1
            raise
        except Exception as exc:
            session.pending_rpcs.pop(req_id, None)
            self._diag["rpc_outcome.disconnected"] += 1
            raise LaspRpcError("HOST_DISCONNECTED", f"向客户端 `{client_id}` 发送指令失败: {exc}") from exc

        if not bool(ack.get("success", False)):
            self._diag["rpc_outcome.rpc_error"] += 1
            raise LaspRpcError(
                str(ack.get("error_code") or "INVALID_PAYLOAD"),
                str(ack.get("message") or "客户端拒绝了该操作。"),
            )
        self._diag["rpc_outcome.ok"] += 1
        return ack, session

    async def _handle_late_reset_ack(self, session: _ActiveWsSession, ack: dict[str, Any]) -> None:
        """超时后收到客户端迟到的成功 reset_ack 时自愈对齐 Hub active_epoch，防止滞留旧代引发重复重置。"""
        if not bool(ack.get("success", False)):
            return
        inst_id = str(ack.get("instance_id") or "").strip()
        raw_new = ack.get("new_epoch")
        raw_prev = ack.get("previous_epoch")
        if not inst_id or raw_new is None:
            return
        try:
            new_epoch = int(raw_new)
            prev_epoch = int(raw_prev) if raw_prev is not None else None
        except (TypeError, ValueError):
            return
        new_state = str(ack.get("state") or "idle_empty")
        req_id = str(ack.get("request_id") or "").strip()[:64]
        await self._apply_client_reset(
            session,
            inst_id=inst_id,
            new_epoch=new_epoch,
            new_state=new_state,
            prev_epoch=prev_epoch,
            require_exact_prev_epoch=True,
            clear_nickname=True,
            request_id=req_id,
            operation="ws.late_reset_ack",
        )

    def _prune_seen_reset_requests(self) -> None:
        now = time.monotonic()
        expired = [k for k, ts in self._seen_reset_requests.items() if now - ts > 600.0]
        for k in expired:
            self._seen_reset_requests.pop(k, None)
        while len(self._seen_reset_requests) > 256:
            oldest = next(iter(self._seen_reset_requests))
            self._seen_reset_requests.pop(oldest, None)

    def _has_seen_reset_request(self, instance_id: str, request_id: str) -> bool:
        self._prune_seen_reset_requests()
        return (instance_id, request_id) in self._seen_reset_requests

    def _record_seen_reset_request(self, instance_id: str, request_id: str) -> None:
        self._prune_seen_reset_requests()
        self._seen_reset_requests[(instance_id, request_id)] = time.monotonic()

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
        self,
        instance_id: str,
        *,
        force_abort: bool = False,
        request_id: str | None = None,
    ) -> ManagedLaspInstance:
        existing = await self._db_call(
            lambda: self._store_repository.get_instance(instance_id),
            operation="reset_instance.get",
        )
        if existing is None or existing.deleted:
            raise LaspRpcError("INSTANCE_NOT_FOUND", f"受管实例不存在: {instance_id}")
        clean_req = request_id.strip()[:64] if isinstance(request_id, str) and request_id.strip() else ""
        if clean_req and self._has_seen_reset_request(existing.instance_id, clean_req):
            return existing
        rpc_kwargs: dict[str, Any] = {"request_id": request_id} if clean_req else {}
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
            **rpc_kwargs,
        )
        if clean_req:
            self._record_seen_reset_request(existing.instance_id, clean_req)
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
        await self._delete_bound_dispatches_for_instance(existing.instance_id)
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
            text_format="plain_text",
        )

        def _commit_after_ack() -> tuple[ManagedLaspInstance, HubGroupMessage]:
            latest = self._store_repository.get_instance(existing.instance_id) or existing
            updated_inst = replace(
                latest,
                nickname=next_nickname,
                task_summary=next_summary,
                updated_at=now,
            )
            self._store_repository.upsert_instance(updated_inst)
            committed_entry = entry
            if record_hub_bubble:
                append_with_order = getattr(
                    self._store_repository, "append_group_message_with_order", None,
                )
                if callable(append_with_order):
                    _inserted, assigned_order_ns = append_with_order(entry)
                    if assigned_order_ns is not None:
                        committed_entry = replace(entry, order_ns=assigned_order_ns)
                else:
                    self._store_repository.append_group_message(entry)
            bound_att_ids = [att.attachment_id for att in resolved_atts if att.attachment_id]
            if bound_att_ids:
                self._store_repository.bind_attachments_to_instance_epoch(
                    bound_att_ids, existing.instance_id, existing.active_epoch,
                )
            if interaction_id:
                self._store_repository.mark_interaction_resolved(
                    existing.instance_id,
                    existing.active_epoch,
                    interaction_id,
                    resolution="submitted",
                    resolved_summary=content.strip() or None,
                )
            return updated_inst, committed_entry

        async def record_ack() -> HubGroupMessage:
            updated_inst, committed_entry = await self._db_call(_commit_after_ack, operation="inject_user.commit")
            if metadata_changed:
                await self._publish_sse("lasp.instance.updated", {"instance": updated_inst.to_dict()}, committed=True)
            if record_hub_bubble:
                await self._publish_sse("lasp.message.appended", {"message": committed_entry.to_dict()}, committed=True)
            if interaction_id:
                await self._publish_sse("lasp.interaction.resolved", {
                    "instance_id": existing.instance_id, "epoch": existing.active_epoch,
                    "interaction_id": interaction_id, "resolution": "submitted",
                    "resolved_summary": content.strip() or None, "answers": [],
                }, committed=True)
            return committed_entry

        return await self._own_dispatch_change(record_ack)

    async def respond_interaction(
        self,
        *,
        instance_id: str,
        interaction_id: str,
        action: str = "submit",
        answers: Sequence[dict[str, Any]] = (),
        request_id: str | None = None,
    ) -> dict[str, Any]:
        """通过专用下行协议 interaction.respond 提交结构化询问作答或跳过（绝不降级成聊天文本）。"""
        existing = await self._db_call(
            lambda: self._store_repository.get_instance(instance_id),
            operation="respond_interaction.lookup_inst",
        )
        if existing is None or existing.deleted:
            raise LaspRpcError("INSTANCE_NOT_FOUND", f"受管实例不存在: {instance_id}")
        if existing.state == "disconnected":
            raise LaspRpcError("HOST_DISCONNECTED", f"受管实例 `{instance_id}` 当前处于离线状态，请在原端处理或等待重连。")

        client, req_msg = await self._db_call(
            lambda: (
                self._store_repository.get_client(existing.client_id),
                self._store_repository.find_interaction_message(
                    existing.instance_id, existing.active_epoch, interaction_id,
                ),
            ),
            operation="respond_interaction.lookup_context",
        )
        if client is None or not client.online:
            raise LaspRpcError("HOST_DISCONNECTED", f"客户端 `{existing.client_id}` 不在线。")
        if not bool(client.capabilities.get("can_respond_interaction", False)):
            raise LaspRpcError(
                "UNSUPPORTED_CAPABILITY",
                f"客户端 `{existing.client_id}` 未开启结构化作答能力（can_respond_interaction），请在原端处理。",
            )
        if req_msg is None:
            raise LaspRpcError("INTERACTION_NOT_FOUND", f"未找到对应的交互询问 `{interaction_id}`。")
        if req_msg.interaction_resolved:
            raise LaspRpcError("INTERACTION_NOT_FOUND", f"交互询问 `{interaction_id}` 已处理或已关闭。")
        if is_interaction_expired(req_msg):
            exp_summary = format_expired_interaction_summary(req_msg.interaction_expires_at)
            resolved_meta = await self._db_call(
                lambda: self._store_repository.mark_interaction_resolved(
                    existing.instance_id,
                    existing.active_epoch,
                    interaction_id,
                    resolution="expired",
                    resolved_summary=exp_summary,
                ),
                operation="respond_interaction.mark_expired",
            )
            await self._publish_sse(
                "lasp.interaction.resolved",
                {
                    "instance_id": existing.instance_id,
                    "epoch": existing.active_epoch,
                    "interaction_id": interaction_id,
                    "resolution": (resolved_meta or {}).get("resolution", "expired"),
                    "resolved_summary": (resolved_meta or {}).get("resolved_summary", exp_summary),
                    "answers": (resolved_meta or {}).get("answers", []),
                },
            )
            raise LaspRpcError("INTERACTION_NOT_FOUND", exp_summary)

        questions = req_msg.interaction_questions
        if not questions:
            questions, _, _ = normalize_interaction_request_structure(
                {
                    "prompt": req_msg.content,
                    "text_format": req_msg.text_format,
                    "subtype": req_msg.interaction_subtype,
                    "options": list(req_msg.interaction_options),
                    "allow_skip": req_msg.interaction_allow_skip,
                }
            )

        normalized_answers = validate_and_normalize_interaction_answers(
            questions=questions,
            request_allow_skip=req_msg.interaction_allow_skip,
            action=action,
            answers=answers,
            error_factory=LaspRpcError,
        )

        wire_answers = [
            {
                "question_id": item["question_id"],
                "selected_option_ids": list(item["selected_option_ids"]),
                "write_in_text": item["write_in_text"],
                **({"skipped": True} if item.get("skipped") else {}),
            }
            for item in normalized_answers
        ]
        wire_payload = {
            "type": "interaction.respond",
            "instance_id": existing.instance_id,
            "epoch": existing.active_epoch,
            "interaction_id": interaction_id,
            "action": action,
            "answers": wire_answers,
        }
        try:
            await self._send_rpc(
                existing.client_id,
                wire_payload,
                expected_ack_type="interaction.respond_ack",
                request_id=request_id,
            )
        except LaspRpcError as exc:
            if exc.error_code == "INTERACTION_NOT_FOUND":
                ext_summary = "该询问已在原端处理或已关闭。"
                resolved_meta = await self._db_call(
                    lambda: self._store_repository.mark_interaction_resolved(
                        existing.instance_id,
                        existing.active_epoch,
                        interaction_id,
                        resolution="external",
                        resolved_summary=ext_summary,
                    ),
                    operation="respond_interaction.mark_external",
                )
                await self._publish_sse(
                    "lasp.interaction.resolved",
                    {
                        "instance_id": existing.instance_id,
                        "epoch": existing.active_epoch,
                        "interaction_id": interaction_id,
                        "resolution": (resolved_meta or {}).get("resolution", "external"),
                        "resolved_summary": (resolved_meta or {}).get("resolved_summary", ext_summary),
                        "answers": (resolved_meta or {}).get("answers", []),
                    },
                )
            raise

        resolution = "skipped" if action == "skip" else "submitted"
        summary = summarize_interaction_resolution(
            questions=questions,
            action=action,
            answers=normalized_answers,
        )
        await self._db_call(
            lambda: self._store_repository.mark_interaction_resolved(
                existing.instance_id,
                existing.active_epoch,
                interaction_id,
                resolution=resolution,
                resolved_summary=summary,
                answers=normalized_answers,
            ),
            operation="respond_interaction.commit",
        )
        await self._publish_sse(
            "lasp.interaction.resolved",
            {
                "instance_id": existing.instance_id,
                "epoch": existing.active_epoch,
                "interaction_id": interaction_id,
                "resolution": resolution,
                "resolved_summary": summary,
                "answers": normalized_answers,
            },
        )
        return {
            "instance_id": existing.instance_id,
            "epoch": existing.active_epoch,
            "interaction_id": interaction_id,
            "resolution": resolution,
            "resolved_summary": summary,
            "answers": normalized_answers,
        }

    # ── Composer Binary Routing & Snapshot REST Operations ────────

    def _resolve_uplink_attachments(
        self,
        raw_attachments: Any,
        *,
        inst_id: str,
        epoch: int,
    ) -> tuple[tuple[HubAttachmentRef, ...], list[str]]:
        """解析并鉴权客户端上行附件：Hub 托管附件归一为站内相对地址，外链仅放行 http(s)。"""
        if not isinstance(raw_attachments, (list, tuple)):
            return (), []
        max_count = self._config_accessor().max_attachments_per_message
        resolved: list[HubAttachmentRef] = []
        bind_ids: list[str] = []
        for item in raw_attachments:
            if len(resolved) >= max_count:
                break
            if not isinstance(item, dict):
                continue
            raw_url = str(item.get("url") or "").strip()
            raw_aid = str(item.get("attachment_id") or "").strip()
            raw_kind = str(item.get("kind") or "").strip().lower()
            raw_name = str(item.get("name") or "").strip() or None
            raw_mime = str(item.get("mime_type") or "").strip() or None
            if not raw_url and not raw_aid:
                continue

            parsed = urlparse(raw_url) if raw_url else None
            path = parsed.path if parsed is not None else ""
            hub_match = _HUB_FILE_URL_PATH_RE.match(path)
            api_match = _HUB_API_ATTACHMENT_PATH_RE.match(path) if hub_match is None else None
            matched_aid = (
                hub_match.group(1)
                if hub_match is not None
                else (api_match.group(1) if api_match is not None else raw_aid)
            )
            if hub_match is not None or api_match is not None or raw_aid:
                rec = self._store_repository.get_attachment(matched_aid)
                if rec is None:
                    continue
                if rec.instance_id is not None and (rec.instance_id != inst_id or rec.epoch != epoch):
                    continue
                if hub_match is not None and parsed is not None:
                    token = (parse_qs(parsed.query).get("token") or [""])[0].strip()
                    if not token or not secrets.compare_digest(rec.access_token, token):
                        continue
                elif rec.instance_id != inst_id or rec.epoch != epoch:
                    continue
                resolved.append(
                    HubAttachmentRef(
                        kind=rec.kind,
                        url=f"/api/lasp-hub/attachments/{rec.attachment_id}/content",
                        name=raw_name or rec.name,
                        mime_type=rec.mime_type,
                        attachment_id=rec.attachment_id,
                        size_bytes=rec.size_bytes,
                    )
                )
                if rec.instance_id is None:
                    bind_ids.append(rec.attachment_id)
                continue

            if parsed is not None and parsed.scheme in ("http", "https") and parsed.netloc:
                if raw_kind not in ("image", "pdf"):
                    continue
                resolved.append(
                    HubAttachmentRef(
                        kind=raw_kind,  # type: ignore[arg-type]
                        url=raw_url,
                        name=raw_name,
                        mime_type=raw_mime,
                    )
                )
        return tuple(resolved), bind_ids

    async def save_uploaded_attachment(
        self,
        *,
        kind: str | None = None,
        name: str,
        content_bytes: bytes,
        mime_type: str | None = None,
        instance_id: str | None = None,
        epoch: int | None = None,
    ) -> HubAttachmentRecord:
        config = self._config_accessor()
        if len(content_bytes) > config.max_attachment_total_bytes:
            raise ValueError(
                f"单个附件大小超出上限 ({config.max_attachment_total_bytes} bytes)。"
            )
        actual_kind, actual_mime = detect_attachment_kind(
            content_bytes,
            (kind or "").strip().lower() or None,
            mime_type,
        )
        bound_instance_id: str | None = None
        bound_epoch: int | None = None
        clean_inst_id = (instance_id or "").strip()
        if clean_inst_id:
            inst = await self._db_call(
                lambda: self._store_repository.get_instance(clean_inst_id),
                operation="upload_attachment.get_instance",
            )
            if inst is None or inst.deleted:
                raise ValueError("受管实例不存在或已删除。")
            if epoch is not None and int(epoch) != inst.active_epoch:
                raise ValueError("附件上传代际不匹配。")
            bound_instance_id = inst.instance_id
            bound_epoch = inst.active_epoch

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
            instance_id=bound_instance_id,
            epoch=bound_epoch,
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

    @staticmethod
    def _format_dispatch_target_label(
        *,
        client_type: str | None,
        workspace_path: str | None,
        nickname: str | None,
        agent_name: str | None,
        instance_id: str | None,
    ) -> str | None:
        session = (nickname or "").strip() or (agent_name or "").strip() or (instance_id or "").strip()
        if not session:
            return None
        ws = (workspace_path or "").strip().rstrip("\\/")
        ws_short = ws.split("\\")[-1].split("/")[-1] if ws else ""
        ctype = (client_type or "").strip().lower()
        product_map = {
            "antigravity": "Antigravity",
            "ant-lacp": "Antigravity",
            "spread-ai": "Spread AI",
            "claude-code": "Claude Code",
            "claude_code": "Claude Code",
            "codex": "Codex",
        }
        product = product_map.get(ctype) or (client_type or "").strip() or "受管客户端"
        parts = [p for p in (product, ws_short, session) if p]
        return " · ".join(parts)

    def _ensure_routing_worker_started(self) -> None:
        if self._closed:
            return
        if self._routing_worker_task is not None and not self._routing_worker_task.done():
            return
        self._routing_worker_task = get_runtime_task_registry().create_task(
            self._run_routing_loop(),
            task_name="lasp-hub-routing-worker",
            owner_type="lasp_hub",
            owner_id="global",
            task_class="routing_worker",
        )

    def _ensure_target_delivery_running(self, target_instance_id: str) -> None:
        if self._closed or not target_instance_id:
            return
        existing = self._target_delivery_tasks.get(target_instance_id)
        if existing is not None and not existing.done():
            self._target_recheck.add(target_instance_id)
            return
        self._target_delivery_tasks[target_instance_id] = get_runtime_task_registry().create_task(
            self._deliver_target_loop(target_instance_id),
            task_name=f"lasp-hub-delivery-{target_instance_id[:32]}",
            owner_type="lasp_hub",
            owner_id=target_instance_id,
            task_class="delivery_worker",
        )

    async def _kick_pending_deliveries_for_instances(self, instance_ids: Sequence[str]) -> None:
        target_set = {iid for iid in instance_ids if iid}
        if not target_set or self._closed:
            return
        def _ready_targets() -> list[str]:
            return [iid for iid in target_set
                    if (head := self._store_repository.get_delivery_head(iid)) and head.state == "queued_send"]

        for iid in await self._db_call(_ready_targets, operation="kick_deliveries.heads"):
            self._ensure_target_delivery_running(iid)

    async def _delete_bound_dispatches_for_instance(self, instance_id: str) -> None:
        """删除目标会话时，仅清理已绑定该会话的待发送及发送失败项。"""
        async def purge(effects: _DispatchEffects) -> None:
            def _op() -> tuple[list[str], list[str]]:
                delete_fn = getattr(self._store_repository, "delete_bound_dispatches_for_instance", None)
                if callable(delete_fn):
                    deleted_items = delete_fn(instance_id)
                else:
                    deleted_items = []
                    for item in self._store_repository.list_pending_dispatches():
                        if (
                            item.target_instance_id == instance_id
                            and item.state in ("queued_send", "send_failed")
                        ):
                            deleted = self._store_repository.delete_dispatch(
                                item.dispatch_id, expected_state=item.state,
                            )
                            if deleted is not None:
                                deleted_items.append(deleted)
                deleted_ids = [item.dispatch_id for item in deleted_items]
                att_ids = [
                    att.attachment_id
                    for item in deleted_items
                    for att in item.attachments
                    if att.attachment_id
                ]
                return deleted_ids, att_ids

            removed_ids, orphan_att_ids = await self._db_call(
                _op, operation="delete_instance.purge_bound_dispatches",
            )
            effects.orphan_ids.extend(orphan_att_ids)
            for dispatch_id in removed_ids:
                effects.removed(dispatch_id, "instance_deleted", clear_error=True)

        await self._dispatch_change(purge)

    async def _cleanup_unreferenced_attachments(self, attachment_ids: Sequence[str]) -> None:
        if not attachment_ids:
            return
        rel_paths = await self._db_call(
            lambda: self._store_repository.delete_orphaned_attachments(attachment_ids),
            operation="dispatch.cleanup_attachments",
        )
        if rel_paths:
            await self._attachment_storage.delete_attachments(rel_paths)

    async def _execute_routing_turn_for_dispatch(
        self,
        dispatch: HubPendingDispatch,
    ) -> RouterTurnResult:
        settings = await self._db_call(
            self._settings_repository.get_settings,
            operation="routing_worker.get_settings",
        )
        if self._router_runner is None:
            raise RuntimeError("RouterAgentRunner 未初始化。")

        async with self._router_lock:
            def _load_turn_inputs() -> tuple[list[dict[str, Any]], list[HubPendingDispatch]]:
                hist = self._store_repository.list_recent_router_messages(
                    limit=self._config_accessor().router_context_window_messages,
                )
                disps = self._store_repository.list_pending_dispatches()
                return hist, disps

            history, all_dispatches = await self._db_call(
                _load_turn_inputs, operation="routing_worker.load_inputs",
            )

            async def _persist_router_msg(msg_json: str, ts: str) -> None:
                await self._db_call(
                    lambda: self._store_repository.append_router_message(msg_json, ts),
                    operation="routing_worker.persist_router",
                )

            if dispatch.router_session_state and dispatch.clarification_response:
                return await self._router_runner.resume_clarification_turn(
                    hub=self,
                    policy_group_id=settings.router_llm_policy_group_id,
                    user_content=dispatch.raw_content,
                    router_instruction=dispatch.router_instruction,
                    attachments=dispatch.attachments,
                    history_records=history,
                    pending_dispatches=all_dispatches,
                    paused_session_state=dispatch.router_session_state,
                    clarification_response=dispatch.clarification_response,
                    persist_message=_persist_router_msg,
                )

            return await self._router_runner.run_turn(
                hub=self,
                policy_group_id=settings.router_llm_policy_group_id,
                user_content=dispatch.raw_content,
                router_instruction=dispatch.router_instruction,
                attachments=dispatch.attachments,
                history_records=history,
                pending_dispatches=all_dispatches,
                persist_message=_persist_router_msg,
            )

    def _build_bound_dispatches(
        self,
        source_dispatch: HubPendingDispatch,
        bound_targets: Sequence[BoundMessageTarget],
        instances_by_id: dict[str, ManagedLaspInstance],
    ) -> list[HubPendingDispatch]:
        now = _utc_now_iso()
        built: list[HubPendingDispatch] = []
        for idx, target in enumerate(bound_targets):
            inst = instances_by_id.get(target.instance_id)
            next_id = source_dispatch.dispatch_id if idx == 0 else f"disp-{uuid.uuid4().hex[:12]}"
            atts = source_dispatch.attachments if target.include_attachments else ()
            built.append(
                HubPendingDispatch(
                    dispatch_id=next_id,
                    seq_no=source_dispatch.seq_no,
                    sub_index=idx,
                    mode=source_dispatch.mode,
                    state="queued_send",
                    client_msg_id=f"umsg-{uuid.uuid4().hex[:12]}",
                    raw_content=source_dispatch.raw_content,
                    attachments=atts,
                    target_instance_id=target.instance_id,
                    target_client_id=inst.client_id if inst else None,
                    target_client_type=inst.client_type if inst else None,
                    target_workspace_path=inst.workspace_path if inst else None,
                    target_agent_name=inst.agent_name if inst else None,
                    target_nickname=inst.nickname if inst else None,
                    bind_type=target.bind_type,
                    resolved_content=target.resolved_content,
                    pending_task_summary=target.task_summary,
                    pending_nickname=target.nickname,
                    include_attachments=target.include_attachments,
                    error_code=None,
                    error_message=None,
                    created_at=source_dispatch.created_at or now,
                    updated_at=now,
                )
            )
        return built

    async def _run_routing_loop(self) -> None:
        while not self._closed:
            self._routing_wakeup.clear()
            async def claim(effects: _DispatchEffects) -> HubPendingDispatch | None:
                with observe_stage(ResourceStage.LASP_HUB_DISPATCH_PICK_ROUTING):
                    picked, announce = await self._db_call(
                        lambda: self._store_repository.claim_routing_dispatch(
                            updated_at=_utc_now_iso(), active_dispatch_id=self._active_routing_dispatch_id,
                        ), operation="routing_worker.pick",
                    )
                if picked is not None:
                    effects.keys.add(picked.dispatch_id)  # even a silent resume follows its clarification update
                    if announce:
                        effects.state(picked)
                return picked

            picked = await self._dispatch_change(claim)

            if picked is None:
                if self._closed:
                    break
                try:
                    await self._routing_wakeup.wait()
                except asyncio.CancelledError:
                    break
                continue

            async with self._timed_lock(self._dispatch_lock, ResourceStage.LASP_HUB_DISPATCH_LOCK_WAIT):
                current = await self._db_call(
                    lambda: self._store_repository.get_dispatch(picked.dispatch_id), operation="routing_worker.start_turn",
                )
                if self._closed or current is None or current.state != "routing":
                    continue
                turn_task = get_runtime_task_registry().create_task(
                    self._execute_routing_turn_for_dispatch(picked),
                    task_name=f"lasp-hub-routing-turn-{picked.dispatch_id}", owner_type="lasp_hub",
                    owner_id=picked.dispatch_id, task_class="routing_turn",
                )
                self._active_routing_turn_task = turn_task
                self._active_routing_dispatch_id = picked.dispatch_id
            turn_result: RouterTurnResult | None = None
            turn_error: BaseException | None = None
            cancelled_by_user = False
            try:
                turn_result = await turn_task
            except asyncio.CancelledError:
                if self._closed:
                    break
                cancelled_by_user = True
            except Exception as exc:
                turn_error = exc
            finally:
                self._active_routing_turn_task = None
                self._active_routing_dispatch_id = None

            if cancelled_by_user or self._closed:
                continue

            async def finish_route(effects: _DispatchEffects) -> None:
                current = await self._db_call(
                    lambda did=picked.dispatch_id: self._store_repository.get_dispatch(did),
                    operation="routing_worker.reload",
                )
                if current is None or current.state != "routing":
                    return

                if turn_error is not None:
                    logger.exception("LASP 路由管家执行失败: dispatch_id=%s err=%s", picked.dispatch_id, turn_error)
                    err_code = (
                        turn_error.error_code
                        if isinstance(turn_error, RouterRoutingError)
                        else (
                            "LLM_POLICY_NOT_CONFIGURED"
                            if isinstance(turn_error, ValueError) and "策略组" in str(turn_error)
                            else "ROUTER_ERROR"
                        )
                    )
                    err_msg = str(turn_error)
                    failed = replace(
                        current,
                        state="routing_failed",
                        error_code=err_code,
                        error_message=err_msg,
                        updated_at=_utc_now_iso(),
                    )
                    if not await self._db_call(
                        lambda: self._store_repository.save_dispatch(failed, expected_state="routing"),
                        operation="routing_worker.save_failed",
                    ):
                        return
                    effects.failed(failed, stage="routing")
                    return

                assert turn_result is not None
                if turn_result.status == "clarification_needed" and turn_result.clarification_request:
                    waiting = replace(
                        current,
                        state="waiting_clarification",
                        clarification_request=turn_result.clarification_request,
                        clarification_response=None,
                        router_session_state=turn_result.paused_session_state,
                        error_code=None,
                        error_message=None,
                        updated_at=_utc_now_iso(),
                    )
                    if not await self._db_call(
                        lambda: self._store_repository.save_dispatch(waiting, expected_state="routing"),
                        operation="routing_worker.save_waiting_clarification",
                    ):
                        return
                    effects.state(waiting)
                    return
                if turn_result.bound_targets:
                    instances = await self._db_call(
                        lambda: self._store_repository.list_instances(include_deleted=False),
                        operation="routing_worker.list_instances",
                    )
                    inst_map = {inst.instance_id: inst for inst in instances}
                    built = self._build_bound_dispatches(current, turn_result.bound_targets, inst_map)
                    primary, extras = built[0], built[1:]
                    result = await self._db_call(
                        lambda: self._store_repository.replace_dispatch_batch(primary, extras),
                        operation="routing_worker.commit_bind",
                    )
                    if result is None:  # cancelled before the outcome was committed
                        return
                    if not result.children:
                        effects.failed(result.parent, stage="routing")
                    else:
                        effects.bound(result)
                else:
                    att_ids = [a.attachment_id for a in current.attachments if a.attachment_id]
                    if not await self._db_call(
                        lambda: self._store_repository.delete_dispatch(current.dispatch_id, expected_state="routing"),
                        operation="routing_worker.delete_lifecycle",
                    ):
                        return
                    effects.orphan_ids.extend(att_ids)
                    reason = "lifecycle_rejected" if turn_result.status == "lifecycle_rejected" else "lifecycle"
                    effects.removed(current.dispatch_id, reason)

            await self._dispatch_change(finish_route, detach_notify=True)

    async def _deliver_target_loop(self, target_instance_id: str) -> None:
        try:
            while not self._closed:
                async def claim(effects: _DispatchEffects) -> HubPendingDispatch | None:
                    with observe_stage(ResourceStage.LASP_HUB_DISPATCH_PICK_TARGET):
                        item = await self._db_call(
                            lambda: self._store_repository.claim_delivery_dispatch(target_instance_id, updated_at=_utc_now_iso()),
                            operation="delivery_worker.pick",
                        )
                    if item is not None:
                        effects.state(item)
                    return item

                self._target_recheck.discard(target_instance_id)
                item = await self._dispatch_change(claim)
                if item is None and not self._closed and target_instance_id in self._target_recheck:
                    continue
                if item is None or self._closed:
                    break

                delivery_error: BaseException | None = None
                try:
                    await self.inject_user_message(
                        instance_id=target_instance_id,
                        content=item.resolved_content if item.resolved_content is not None else item.raw_content,
                        attachments=item.attachments if item.include_attachments else (),
                        client_msg_id=item.client_msg_id or None,
                        record_hub_bubble=True,
                        task_summary=item.pending_task_summary if item.pending_task_summary is not None else _UNSET,
                        nickname=item.pending_nickname if item.pending_nickname is not None else _UNSET,
                    )
                except asyncio.CancelledError:
                    break
                except Exception as exc:
                    delivery_error = exc

                if self._closed:
                    break

                async def finish_send(effects: _DispatchEffects) -> None:
                    current = await self._db_call(
                        lambda did=item.dispatch_id: self._store_repository.get_dispatch(did),
                        operation="delivery_worker.reload",
                    )
                    if current is None or current.state != "sending":
                        return

                    if delivery_error is None:
                        if not await self._db_call(
                            lambda: self._store_repository.delete_dispatch(current.dispatch_id, expected_state="sending"),
                            operation="delivery_worker.remove_committed",
                        ):
                            return
                        effects.removed(current.dispatch_id, "committed", clear_error=True)
                        return

                    err_code = (
                        delivery_error.error_code
                        if isinstance(delivery_error, LaspRpcError)
                        else "SEND_FAILED"
                    )
                    target_inst = await self._db_call(
                        lambda: self._store_repository.get_instance(target_instance_id),
                        operation="delivery_worker.check_target",
                    )
                    if err_code == "INSTANCE_NOT_FOUND" or target_inst is None or target_inst.deleted:
                        att_ids = [a.attachment_id for a in current.attachments if a.attachment_id]
                        if not await self._db_call(
                            lambda: self._store_repository.delete_dispatch(current.dispatch_id, expected_state="sending"),
                            operation="delivery_worker.remove_deleted_target",
                        ):
                            return
                        effects.orphan_ids.extend(att_ids)
                        effects.removed(current.dispatch_id, "instance_deleted", clear_error=True)
                        return

                    err_msg = str(delivery_error)
                    failed = replace(
                        current,
                        state="send_failed",
                        error_code=err_code,
                        error_message=err_msg,
                        updated_at=_utc_now_iso(),
                    )
                    if not await self._db_call(
                        lambda: self._store_repository.save_dispatch(failed, expected_state="sending"),
                        operation="delivery_worker.save_failed",
                    ):
                        return
                    effects.failed(
                        failed, stage="send", target_label=self._format_dispatch_target_label(
                            client_type=failed.target_client_type,
                            workspace_path=failed.target_workspace_path,
                            nickname=failed.target_nickname,
                            agent_name=failed.target_agent_name,
                            instance_id=failed.target_instance_id,
                        ),
                    )

                await self._dispatch_change(finish_send, detach_notify=True)
        finally:
            current_task = asyncio.current_task()
            if self._target_delivery_tasks.get(target_instance_id) is current_task:
                self._target_delivery_tasks.pop(target_instance_id, None)
                self._target_recheck.discard(target_instance_id)

    async def _enqueue_composer_dispatch(self, draft: HubPendingDispatch) -> HubPendingDispatch:
        async def enqueue(effects: _DispatchEffects) -> HubPendingDispatch:
            try:
                persisted = await self._db_call(
                    lambda: self._store_repository.enqueue_dispatch(draft), operation="submit_composer.enqueue",
                )
            except DispatchCapacityError as exc:
                raise LaspRpcError(DISPATCH_CAPACITY_CODE, str(exc)) from exc
            effects.state(persisted, created=True)
            if persisted.target_instance_id:
                effects.wake_targets.add(persisted.target_instance_id)
            else:
                effects.wake_router = True
            return persisted

        return await self._dispatch_change(enqueue)

    async def submit_composer_message(
        self,
        *,
        content: str,
        router_instruction: str | None = None,
        target_instance_id: str | None = None,
        attachment_ids: Sequence[str] = (),
    ) -> dict[str, Any]:
        clean_instruction = (
            router_instruction.strip()
            if isinstance(router_instruction, str) and router_instruction.strip()
            else None
        )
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

        now = _utc_now_iso()
        if matched_id is not None:
            if clean_instruction is not None:
                raise ValueError("使用 @ 直发目标会话时不经过路由管家，请清空「路由指令」后再发送。")
            if not clean_content.strip() and not attachments:
                raise ValueError("发送给受管实例的消息正文和附件不能同时为空。")
            target_inst = next((i for i in instances if i.instance_id == matched_id), None)
            if target_inst is None or target_inst.deleted:
                raise ValueError(f"指定的目标受管实例不存在或已删除: {matched_id}")
            draft = HubPendingDispatch(
                dispatch_id=f"disp-{uuid.uuid4().hex[:12]}",
                seq_no=0,
                sub_index=0,
                mode="direct",
                state="queued_send",
                client_msg_id=f"umsg-{uuid.uuid4().hex[:12]}",
                raw_content=content.strip(),
                attachments=attachments,
                router_instruction=None,
                target_instance_id=target_inst.instance_id,
                target_client_id=target_inst.client_id,
                target_client_type=target_inst.client_type,
                target_workspace_path=target_inst.workspace_path,
                target_agent_name=target_inst.agent_name,
                target_nickname=target_inst.nickname,
                bind_type="verbatim",
                resolved_content=clean_content.strip(),
                include_attachments=True,
                created_at=now,
                updated_at=now,
            )
            persisted = await self._enqueue_composer_dispatch(draft)
            return {
                "mode": "direct",
                "target_instance_id": matched_id,
                "dispatch": persisted.to_dict(),
            }

        if not content.strip() and not attachments and not clean_instruction:
            raise ValueError("消息正文、路由指令和附件不能同时为空。")

        draft = HubPendingDispatch(
            dispatch_id=f"disp-{uuid.uuid4().hex[:12]}",
            seq_no=0,
            sub_index=0,
            mode="router",
            state="queued",
            client_msg_id="",
            raw_content=content.strip(),
            attachments=attachments,
            router_instruction=clean_instruction,
            created_at=now,
            updated_at=now,
        )
        persisted = await self._enqueue_composer_dispatch(draft)
        return {
            "mode": "router",
            "dispatch": persisted.to_dict(),
        }

    async def retry_dispatch(self, dispatch_id: str) -> dict[str, Any]:
        async def retry(effects: _DispatchEffects) -> dict[str, Any]:
            existing = await self._db_call(
                lambda: self._store_repository.get_dispatch(dispatch_id),
                operation="retry_dispatch.get",
            )
            if existing is None:
                raise ValueError(f"待发送队列项不存在: {dispatch_id}")

            now = _utc_now_iso()
            if existing.state == "send_failed":
                if not existing.target_instance_id:
                    raise ValueError(f"消息 `{dispatch_id}` 缺少已绑定的目标实例。")
                updated = replace(
                    existing,
                    state="queued_send",
                    error_code=None,
                    error_message=None,
                    updated_at=now,
                )
                if not await self._db_call(
                    lambda: self._store_repository.save_dispatch(updated, expected_state="send_failed"),
                    operation="retry_dispatch.save_send",
                ):
                    raise ValueError("派单已被处理，请刷新队列。")
                effects.state(updated)
                effects.clear_error(dispatch_id)
                effects.wake_targets.add(existing.target_instance_id)
            elif existing.state == "routing_failed" and existing.error_code == DISPATCH_CAPACITY_CODE:
                try:
                    result = await self._db_call(
                        lambda: self._store_repository.retry_prepared_dispatch(dispatch_id, updated_at=now),
                        operation="retry_dispatch.commit_plan",
                    )
                except DispatchCapacityError as exc:
                    raise LaspRpcError(DISPATCH_CAPACITY_CODE, str(exc)) from exc
                if result is None:
                    raise ValueError("拆单计划已被处理，请刷新队列。")
                effects.bound(result)
                effects.clear_error(dispatch_id)
                updated = result.children[0]
                effects.wake_router = True
            elif existing.state == "routing_failed":
                updated = replace(
                    existing,
                    state="queued",
                    error_code=None,
                    error_message=None,
                    updated_at=now,
                )
                if not await self._db_call(
                    lambda: self._store_repository.save_dispatch(updated, expected_state="routing_failed"),
                    operation="retry_dispatch.save_router",
                ):
                    raise ValueError("派单已被处理，请刷新队列。")
                effects.state(updated)
                effects.clear_error(dispatch_id)
                effects.wake_router = True
            else:
                raise ValueError(f"当前状态（{existing.state}）不可手动重试。")
            return {"dispatch": updated.to_dict()}

        return await self._dispatch_change(retry)

    async def submit_dispatch_clarification(
        self,
        dispatch_id: str,
        *,
        action: str,
        clarification_id: str | None = None,
        target_instance_id: str | None = None,
        client_id: str | None = None,
        agent_id: str | None = None,
        workspace_path: str | None = None,
        nickname: str | None = None,
        rejection_reason: str | None = None,
    ) -> dict[str, Any]:
        clean_action = str(action or "").strip()
        if clean_action not in ("select_instance", "create_instance", "approve_tool", "reject_tool"):
            raise ValueError(
                f"不支持的澄清/授权动作 `{action}`，仅限 select_instance、create_instance、approve_tool 或 reject_tool。"
            )

        if clean_action in ("approve_tool", "reject_tool"):
            async with self._timed_lock(self._dispatch_lock, ResourceStage.LASP_HUB_DISPATCH_LOCK_WAIT):
                existing = await self._db_call(
                    lambda: self._store_repository.get_dispatch(dispatch_id),
                    operation="auth_dispatch.get",
                )
                if existing is None:
                    raise ValueError(f"待发送队列项不存在: {dispatch_id}")
                if existing.state != "waiting_clarification":
                    raise ValueError(f"当前状态（{existing.state}）不处于等待工具执行授权状态。")
                req_dict = existing.clarification_request if isinstance(existing.clarification_request, dict) else {}
                if req_dict.get("kind") != "tool_authorization":
                    raise ValueError("当前等待卡属于路由信息补齐，不支持工具授权动作。")
                req_cid = str(req_dict.get("clarification_id") or "").strip()
                in_cid = str(clarification_id or "").strip()
                if req_cid and in_cid and in_cid != req_cid:
                    raise ValueError("授权卡片已过期，请刷新后使用当前最新授权卡片。")
                resolved_cid = in_cid or req_cid
                op_type = str(req_dict.get("operation_type") or "").strip()
                force_abort = bool(req_dict.get("force_abort", False))
                target_info = req_dict.get("target_instance") if isinstance(req_dict.get("target_instance"), dict) else {}
                auth_target_iid = str(target_info.get("instance_id") or target_instance_id or "").strip()
                if op_type not in ("reset", "delete") or not auth_target_iid:
                    raise ValueError("工具授权请求载荷缺少操作类型或目标会话 ID。")

            exec_result: dict[str, Any] = {}
            if clean_action == "approve_tool":
                # 释放 _dispatch_lock 后再执行 WS RPC 与删档清理，避免与 delete_instance -> _delete_bound_dispatches_for_instance 互锁。
                if op_type == "reset":
                    exec_result = await self.router_reset_instance(auth_target_iid, force_abort=force_abort)
                else:
                    exec_result = await self.router_delete_instance(auth_target_iid)

            clean_rej_reason = (
                rejection_reason.strip()[:300]
                if isinstance(rejection_reason, str) and rejection_reason.strip()
                else None
            )
            now = _utc_now_iso()

            async def record_authorization(effects: _DispatchEffects) -> dict[str, Any]:
                latest = await self._db_call(
                    lambda: self._store_repository.get_dispatch(dispatch_id),
                    operation="auth_dispatch.reload",
                )
                if latest is None:
                    raise ValueError(f"待发送队列项不存在: {dispatch_id}")
                if latest.state != "waiting_clarification":
                    raise ValueError(f"当前状态（{latest.state}）已变更，无法重复提交授权。")
                latest_req = latest.clarification_request if isinstance(latest.clarification_request, dict) else {}
                latest_cid = str(latest_req.get("clarification_id") or "").strip()
                if resolved_cid and latest_cid and latest_cid != resolved_cid:
                    raise ValueError("授权卡片已过期，请刷新后使用当前最新授权卡片。")
                if clean_action == "approve_tool":
                    normalized_auth_resp: dict[str, Any] = {
                        "clarification_id": resolved_cid,
                        "action": "approve_tool",
                        "operation_type": op_type,
                        "target_instance_id": auth_target_iid,
                        "approved": True,
                        "executed": True,
                        "instance": exec_result.get("instance"),
                        "submitted_at": now,
                    }
                else:
                    normalized_auth_resp = {
                        "clarification_id": resolved_cid,
                        "action": "reject_tool",
                        "operation_type": op_type,
                        "target_instance_id": auth_target_iid,
                        "approved": False,
                        "rejected_by_user": True,
                        "rejection_reason": clean_rej_reason,
                        "submitted_at": now,
                    }
                updated = replace(
                    latest,
                    state="routing",
                    clarification_response=normalized_auth_resp,
                    error_code=None,
                    error_message=None,
                    updated_at=now,
                )
                if not await self._db_call(
                    lambda: self._store_repository.save_dispatch(updated, expected_state="waiting_clarification"),
                    operation="auth_dispatch.save",
                ):
                    raise ValueError("派单已被处理，无法提交授权。")
                effects.state(updated)
                effects.wake_router = True
                return {"dispatch": updated.to_dict()}

            return await self._dispatch_change(record_authorization)

        async def record_answer(effects: _DispatchEffects) -> dict[str, Any]:
            existing = await self._db_call(
                lambda: self._store_repository.get_dispatch(dispatch_id),
                operation="clarify_dispatch.get",
            )
            if existing is None:
                raise ValueError(f"待发送队列项不存在: {dispatch_id}")
            if existing.state != "waiting_clarification":
                raise ValueError(f"当前状态（{existing.state}）不处于等待路由补齐澄清状态。")
            if isinstance(existing.clarification_request, dict) and existing.clarification_request.get("kind") == "tool_authorization":
                raise ValueError("当前等待卡为工具执行授权，请通过同意或拒绝操作响应。")

            req_cid = (
                str(existing.clarification_request.get("clarification_id") or "").strip()
                if isinstance(existing.clarification_request, dict)
                else ""
            )
            in_cid = str(clarification_id or "").strip()
            if req_cid and in_cid and in_cid != req_cid:
                raise ValueError("澄清卡片已过期，请刷新后使用当前最新路由澄清表单。")
            resolved_cid = in_cid or req_cid

            def _load_refs():
                return (
                    self._store_repository.list_clients(),
                    self._store_repository.list_instances(include_deleted=False),
                )

            clients, instances = await self._db_call(_load_refs, operation="clarify_dispatch.refs")
            now = _utc_now_iso()
            normalized_response: dict[str, Any]
            if clean_action == "select_instance":
                clean_iid = str(target_instance_id or "").strip()
                if not clean_iid:
                    raise ValueError("请选择目标受管会话实例。")
                matched = next(
                    (inst for inst in instances if not inst.deleted and inst.instance_id == clean_iid),
                    None,
                )
                if matched is None:
                    raise ValueError(f"目标受管会话不存在或已删除: {clean_iid}")
                normalized_response = {
                    "clarification_id": resolved_cid,
                    "action": "select_instance",
                    "target_instance_id": matched.instance_id,
                    "client_id": matched.client_id,
                    "agent_id": matched.agent_id,
                    "workspace_path": matched.workspace_path,
                    "nickname": matched.nickname,
                    "submitted_at": now,
                }
            else:
                clean_client = str(client_id or "").strip()
                clean_agent = str(agent_id or "").strip()
                clean_ws = str(workspace_path or "").strip()
                if not clean_client:
                    raise ValueError("新建会话必须选择客户端 client_id。")
                if not clean_agent:
                    raise ValueError("新建会话必须选择 Agent 定义 agent_id。")
                if not clean_ws:
                    raise ValueError("新建会话必须填写项目工作目录 workspace_path。")
                cli = next((c for c in clients if c.client_id == clean_client), None)
                if cli is None:
                    raise ValueError(f"客户端 `{clean_client}` 未在注册中心登记。")
                if not cli.capabilities.get("can_create", False):
                    raise ValueError(f"客户端 `{clean_client}` 不支持新建受管会话。")
                agent_desc = next((a for a in cli.agents if a.agent_id == clean_agent), None)
                if agent_desc is None:
                    raise ValueError(f"客户端 `{clean_client}` 未暴露 Agent `{clean_agent}`。")
                clean_nick = nickname.strip() if isinstance(nickname, str) and nickname.strip() else None
                normalized_response = {
                    "clarification_id": resolved_cid,
                    "action": "create_instance",
                    "target_instance_id": None,
                    "client_id": cli.client_id,
                    "agent_id": agent_desc.agent_id,
                    "workspace_path": clean_ws,
                    "nickname": clean_nick,
                    "submitted_at": now,
                }

            updated = replace(
                existing,
                state="routing",
                clarification_response=normalized_response,
                error_code=None,
                error_message=None,
                updated_at=now,
            )
            if not await self._db_call(
                lambda: self._store_repository.save_dispatch(updated, expected_state="waiting_clarification"),
                operation="clarify_dispatch.save",
            ):
                raise ValueError("派单已被处理，无法提交澄清。")
            effects.state(updated)
            effects.wake_router = True
            return {"dispatch": updated.to_dict()}

        return await self._dispatch_change(record_answer)

    async def cancel_dispatch(
        self, dispatch_id: str, *, keep_attachments: bool = False,
    ) -> dict[str, Any]:
        async def cancel(effects: _DispatchEffects) -> HubPendingDispatch:
            existing = await self._db_call(
                lambda: self._store_repository.get_dispatch(dispatch_id),
                operation="cancel_dispatch.get",
            )
            if existing is None:
                raise ValueError(f"待发送队列项不存在: {dispatch_id}")
            if existing.state == "sending":
                raise ValueError("消息正在网络投递中，请等待结果返回后再操作。")
            if keep_attachments and existing.state not in ("queued", "waiting_clarification"):
                raise ValueError("已进入处理的消息绝对不允许重新编辑，仅支持重试或取消。")

            if (
                existing.state == "routing"
                and self._active_routing_dispatch_id == dispatch_id
                and self._active_routing_turn_task is not None
                and not self._active_routing_turn_task.done()
            ):
                self._active_routing_turn_task.cancel()

            deleted = await self._db_call(
                lambda: self._store_repository.delete_dispatch(dispatch_id, expected_state=existing.state),
                operation="cancel_dispatch.delete",
            )
            if deleted is None:
                raise ValueError(f"待发送队列项不存在: {dispatch_id}")

            if not keep_attachments:
                effects.orphan_ids.extend(a.attachment_id for a in deleted.attachments if a.attachment_id)
            effects.removed(dispatch_id, "reedit" if keep_attachments else "cancelled", clear_error=True)
            effects.wake_router = deleted.state in ("routing", "routing_failed", "waiting_clarification")
            if deleted.target_instance_id and deleted.state in ("queued_send", "send_failed"):
                effects.wake_targets.add(deleted.target_instance_id)
            return deleted

        deleted = await self._dispatch_change(cancel)

        result: dict[str, Any] = {"deleted": True, "dispatch_id": dispatch_id}
        if keep_attachments:
            result["restore"] = {
                "raw_content": deleted.raw_content,
                "router_instruction": deleted.router_instruction,
                "attachments": [a.to_dict() for a in deleted.attachments],
                "mode": deleted.mode,
                "target_instance_id": deleted.target_instance_id,
            }
        return result

    async def wait_for_dispatches_settled(self, *, timeout: float = 5.0) -> list[HubPendingDispatch]:
        """测试辅助：等待所有可推进的路由与发送任务到达稳定态（已入流、已暂停澄清或阻塞失败）。"""
        deadline = asyncio.get_running_loop().time() + max(0.2, timeout)
        while asyncio.get_running_loop().time() < deadline:
            dispatches = await self._db_call(
                self._store_repository.list_pending_dispatches,
                operation="wait_settled.list",
            )
            router_blocked = any(
                d.state in ("routing_failed", "waiting_clarification") for d in dispatches
            )
            has_queued_router = any(d.state == "queued" for d in dispatches)
            has_active_routing = (
                (self._active_routing_turn_task is not None and not self._active_routing_turn_task.done())
                or any(d.state == "routing" for d in dispatches)
                or (has_queued_router and not router_blocked)
            )
            has_active_delivery = any(
                t is not None and not t.done() for t in self._target_delivery_tasks.values()
            ) or any(d.state == "sending" for d in dispatches)

            # 检查是否仍有未启动但头部未失败的 queued_send
            first_by_target: dict[str, HubPendingDispatch] = {}
            for d in dispatches:
                if d.target_instance_id and d.state in ("queued_send", "sending", "send_failed"):
                    first_by_target.setdefault(d.target_instance_id, d)
            has_unblocked_queued_send = any(
                head.state == "queued_send" for head in first_by_target.values()
            )
            if not has_active_routing and not has_active_delivery and not has_unblocked_queued_send and not self._change_jobs:
                return dispatches
            await asyncio.sleep(0.02)
        return await self._db_call(
            self._store_repository.list_pending_dispatches,
            operation="wait_settled.timeout_list",
        )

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
            message_counts = self._store_repository.count_active_instance_messages(instances)
            budgets = {
                "top_instances": config.router_active_preview_instances,
                "per_instance_limit": config.router_active_preview_messages_per_instance,
                "message_max_chars": config.router_active_preview_message_max_chars,
                "total_chars": config.router_active_preview_total_chars,
            }
            return clients, instances, previews, budgets, message_counts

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

    async def list_group_messages_page(
        self,
        *,
        instance_id: str | None = None,
        limit: int = 50,
        before_order_ns: int | None = None,
        before_entry_id: str | None = None,
    ) -> HubMessagePageResult:
        return await self._db_call(
            lambda: self._store_repository.list_active_group_messages_page(
                instance_id=instance_id,
                limit=limit,
                before_order_ns=before_order_ns,
                before_entry_id=before_entry_id,
            ),
            operation="list_group_messages_page",
        )

    async def get_snapshot(
        self, *, instance_id: str | None = None, limit: int = 50,
    ) -> dict[str, Any]:
        config = self._config_accessor()
        stream_id = await self._ensure_global_stream()

        def _read() -> tuple[
            LaspHubSettings,
            list[RegisteredLaspClient],
            list[ManagedLaspInstance],
            HubMessagePageResult,
            list[HubPendingDispatch],
        ]:
            return (
                self._settings_repository.get_settings(),
                self._store_repository.list_clients(),
                self._store_repository.list_instances(include_deleted=False),
                self._store_repository.list_active_group_messages_page(
                    instance_id=instance_id, limit=limit,
                ),
                self._store_repository.list_pending_dispatches(),
            )

        settings, clients, instances, message_page, dispatches = await self._db_call(_read, operation="get_snapshot")
        return {
            "stream_id": stream_id,
            "event_stream_url": f"/api/communication/streams/{stream_id}/events",
            "settings": settings.to_public_dict(expose_secret=False),
            "clients": [c.to_dict() for c in clients],
            "instances": [i.to_dict() for i in instances],
            "messages": [m.to_dict() for m in message_page.messages],
            "message_page": message_page.to_meta_dict(),
            "dispatches": [d.to_dict() for d in dispatches],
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
