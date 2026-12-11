# -*- coding: utf-8 -*-
"""Spread AI LASP Client 主控与 WebSocket 出站协议栈。"""
from __future__ import annotations

import asyncio
import inspect
import json
import logging
import random
import time
import urllib.request
import uuid
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urljoin, urlparse, urlunparse

from agent_runtime.auth.runtime_access_policy import is_loopback_client_host
from agent_runtime.communication.runtime_event_publisher import RuntimeEventNotAccepted
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry
from agent_runtime.infrastructure.runtime_resource_stages import (
    LASP_CONNECTION_STATES, LASP_DISPATCH_STAGES, LASP_FRAME_BUCKETS, ResourceStage,
    observe_stage, record_elapsed_ms, utc_millis,
)
from agent_runtime.lasp_client.bridge import AgentRuntimeLaspBridge
from agent_runtime.lasp_client.config import LaspClientConfig
from agent_runtime.lasp_client.desktop_bridge import LaspDesktopBridge
from agent_runtime.lasp_client.lasp_client_repository import (
    LaspClientSettingsRepository,
    ManagedLaspSessionRepository,
)
from agent_runtime.lasp_client.models import (
    LaspClientSettings,
    LaspClientStatus,
    ManagedClientSessionRecord,
)
from agent_runtime.lasp_hub.lasp_hub_repository import LaspHubSettingsRepository
from agent_runtime.lasp_hub.lasp_hub_service import LaspRpcError
from agent_runtime.lasp_hub.models import (
    normalize_interaction_request_structure,
    summarize_interaction_resolution,
    validate_and_normalize_interaction_answers,
)

logger = logging.getLogger(__name__)
_RECEIVED_MS: ContextVar[int | None] = ContextVar('lasp_received_ms', default=None)
_COMMAND_DEADLINE: ContextVar[float | None] = ContextVar('lasp_command_deadline', default=None)


def _wall_ms() -> int:
    try:
        return time.time_ns() // 1_000_000
    except Exception:
        return -1


def _frame_bucket(frame: object) -> str:
    value = frame.get('type') if isinstance(frame, dict) else None
    return value if isinstance(value, str) and value in LASP_FRAME_BUCKETS else 'unknown'

# Bounds waiting for a FIFO slot, not writing the admitted item or sending it.
_RUNTIME_ADMISSION_TIMEOUT_SECONDS = 5.0


@dataclass(slots=True)
class _RuntimePublication:
    instance_id: str
    runtime_id: str
    epoch: int
    event: dict[str, Any] | None
    state: dict[str, Any] | None
    on_accept: Callable[[], None] | None


_SEEN_INJECTION_TTL_SECONDS = 300.0
_SEEN_INJECTION_MAX_ITEMS = 512
_DISPATCHED_MSG_TTL_SECONDS = 600.0
_DISPATCHED_MSG_MAX_ITEMS = 4096

_LASP_TEXT_FORMAT_ALIASES: dict[str, str] = {
    "html": "html",
    "htm": "html",
    "markdown": "markdown",
    "md": "markdown",
    "plain_text": "plain_text",
    "plaintext": "plain_text",
    "plain": "plain_text",
    "txt": "plain_text",
    "text": "plain_text",
}


def _normalize_lasp_text_format(value: Any, *, default: str = "markdown") -> str:
    if not isinstance(value, str):
        return default
    cleaned = value.strip().lower()
    if not cleaned:
        return default
    return _LASP_TEXT_FORMAT_ALIASES.get(cleaned, default)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ValueError("LASP 服务发现请求禁止重定向。")


def _http_fetch_discovery_sync(url: str) -> dict[str, Any]:
    req = urllib.request.Request(url, headers={"Accept": "application/json"}, method="GET")
    opener = urllib.request.build_opener(_NoRedirectHandler())
    with opener.open(req, timeout=3.5) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    if not isinstance(data, dict):
        raise ValueError("无效的 /.well-known/lasp 响应结构。")
    return data


def _to_ws_url(base_http_url: str, ws_path: str) -> str:
    resolved = urljoin(base_http_url.rstrip("/") + "/", ws_path.lstrip("/"))
    parsed = urlparse(resolved)
    scheme = (parsed.scheme or "").lower()
    host = (parsed.hostname or "").lower()
    if scheme == "https":
        ws_scheme = "wss"
    elif scheme == "http":
        if not is_loopback_client_host(host):
            raise ValueError("非本机回环 LASP 服务端必须使用 HTTPS/WSS。")
        ws_scheme = "ws"
    elif scheme in ("ws", "wss"):
        if scheme == "ws" and not is_loopback_client_host(host):
            raise ValueError("非本机回环 LASP 服务端必须使用 WSS。")
        ws_scheme = scheme
    else:
        raise ValueError(f"不支持的 LASP 协议地址: {base_http_url}")
    return urlunparse((ws_scheme, parsed.netloc, parsed.path or "/lasp/ws", "", parsed.query, ""))


def _validate_registry_origin(registry_url: str) -> str:
    parsed = urlparse(registry_url.strip())
    scheme = (parsed.scheme or "").lower()
    host = (parsed.hostname or "").lower()
    if scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError(f"无效的 LASP Registry URL: {registry_url}")
    if scheme == "http" and not is_loopback_client_host(host):
        raise ValueError("非本机回环地址必须使用 HTTPS。")
    return f"{scheme}://{parsed.netloc}"


class LaspClient:
    """主动出站连接 LASP Hub 的被控客户端，严禁扫描原生 scene.db，严禁写 ChatBubbleService。"""

    def __init__(
        self,
        *,
        settings_repository: LaspClientSettingsRepository,
        session_store: ManagedLaspSessionRepository,
        bridge: AgentRuntimeLaspBridge,
        desktop_bridge: LaspDesktopBridge | None = None,
        config_accessor: Callable[[], LaspClientConfig] | None = None,
        local_port_accessor: Callable[[], int] | None = None,
        local_hub_settings_repository: LaspHubSettingsRepository | None = None,
    ) -> None:
        self._settings_repository = settings_repository
        self._session_store = session_store
        self._bridge = bridge
        self._desktop_bridge = desktop_bridge or LaspDesktopBridge()
        self._config_accessor = config_accessor or LaspClientConfig
        self._local_port_accessor = local_port_accessor or (lambda: 12590)
        self._local_hub_settings_repository = local_hub_settings_repository

        self._running = False
        self._closed = False
        self._loop: asyncio.AbstractEventLoop | None = None
        self._run_task: asyncio.Task[None] | None = None
        self._ws: Any = None
        self._send_lock = asyncio.Lock()
        self._state_lock = asyncio.Lock()
        self._wake_event = asyncio.Event()
        self._agents_dirty_event = asyncio.Event()
        self._active_origin: str | None = None
        self._active_api_key: str | None = None
        self._last_ws_endpoint: str | None = None
        self._last_error: str | None = None
        self._last_connected_at: str | None = None
        self._last_disconnected_at: str | None = None
        self._reconnect_attempt = 0

        # 仅管理显式 LASP 台账内的会话
        self._sessions: dict[str, ManagedClientSessionRecord] = {}
        self._runtime_to_lasp: dict[str, str] = {}
        self._buffered_events: dict[str, list[dict[str, Any]]] = {}
        self._human_turn_pending_count: dict[str, int] = {}
        self._pending_assistant_text: dict[str, str | None] = {}
        self._pending_assistant_text_format: dict[str, str | None] = {}
        self._last_lifecycle_emitted: dict[str, tuple[str, str]] = {}
        self._pending_interaction_id: dict[str, str | None] = {}
        self._pending_interaction_meta: dict[str, dict[str, Any]] = {}
        self._suppressed_release_ids: set[str] = set()
        self._suppress_manual_complete_scenes: set[str] = set()
        self._suppress_manual_archive_scenes: set[str] = set()
        self._dispatched_client_msg_ids: dict[str, dict[str, Any]] = {}
        self._seen_injections: dict[tuple[str, int, str], tuple[str, float]] = {}
        self._seen_interaction_responses: dict[tuple[str, int, str, str], tuple[dict[str, Any], float]] = {}
        self._seen_resets: dict[tuple[str, str], tuple[dict[str, Any], float]] = {}
        self._pending_deleted_instance_ids: set[str] = set()
        self._loaded = False

        # F1：有界内存缓冲（实例条数 + 全局字节双预算）、字节账本与 WAL 溢写（spilled）标记
        self._admitted_states: dict[str, dict[str, Any]] = {}
        self._retiring: set[tuple[str, int]] = set()
        self._acked: dict[str, int] = {}
        self._sent: dict[str, int] = {}
        self._resident_bytes = 0
        self._buffered_bytes: dict[str, int] = {}
        self._buffered_event_bytes: dict[tuple[str, int, int], int] = {}
        self._spilled_instances: set[str] = set()
        # 持久化：会话元数据合并写 + WAL 追加 / 压缩（后台任务，start() 时启动）
        self._sessions_dirty = False
        self._wal_compaction_scheduled = False
        self._wal_compaction_watermark = 0
        self._persist_admission = asyncio.Lock()
        self._persist_room = asyncio.Condition()
        self._persist_waiters: set[asyncio.Future] = set()
        self._persist_failed_item: tuple[str, Any] | None = None
        self._persist_error: Exception | None = None
        self._persist_queue: asyncio.Queue[tuple[str, Any, asyncio.Future | None]] = asyncio.Queue(maxsize=1024)
        self._persist_task: asyncio.Task[None] | None = None
        # F2：上行发送队列（有界）与下行帧在途上限 / 同键串行锁
        self._uplink_dirty = False
        self._uplink_recovering = False
        self._uplink_generation = 0
        self._uplink_queue: asyncio.Queue[tuple[int, dict[str, Any]]] = asyncio.Queue(
            maxsize=max(1, int(self._config_accessor().uplink_queue_maxsize)),
        )
        self._uplink_task: asyncio.Task[None] | None = None
        self._inbound_semaphore = asyncio.Semaphore(
            max(1, int(self._config_accessor().max_inbound_inflight)),
        )
        self._inbound_key_locks: dict[str, asyncio.Lock] = {}
        self._inbound_key_refs: dict[str, int] = {}
        self._inbound_tasks: set[asyncio.Task[None]] = set()
        # 旁路监控计数（低基数，perf_snapshot 对外输出）
        self._buffered_events_peak_per_instance = 0
        self._buffered_events_spilled_total = 0
        self._wal_compactions_total = 0
        self._uplink_dropped_total = 0
        self._uplink_send_failures_total = 0
        self._replay_events_total = 0
        self._reconnect_total = 0
        self._inbound_inflight_peak = 0
        self._diag: Counter[str] = Counter()
        self._connection_state = 'stopped'
        self._head_lifetime: object | None = object()
        self._head_reading = False  # overlapping optional subscribers may not issue concurrent slot reads
        self._head_requests: dict[str, tuple[int, int, float]] = {}  # latest head per live instance

    @property
    def desktop_bridge(self) -> LaspDesktopBridge:
        return self._desktop_bridge

    @staticmethod
    def _normalize_loaded_record(record: ManagedClientSessionRecord) -> ManagedClientSessionRecord:
        # 进程冷重启后内存中已无执行中任务或 _pending_interaction_meta，
        # 将滞留的 executing / waiting_interaction 归位为 waiting_input 防止重连死锁。
        if not record.deleted and record.state in ("executing", "waiting_interaction"):
            return replace(record, state="waiting_input", updated_at=_utc_now_iso())
        return record

    def _ensure_loaded_sync(self) -> None:
        if self._loaded:
            return
        load = getattr(self._session_store, "load_for_client", self._session_store.load_all)
        records, buffered = load()
        self._sessions = {
            r.lasp_instance_id: self._normalize_loaded_record(r)
            for r in records
            if not r.deleted
        }
        self._runtime_to_lasp = {
            r.runtime_instance_id: r.lasp_instance_id for r in self._sessions.values()
        }
        get_deleted = getattr(self._session_store, "get_pending_deleted_instance_ids", None)
        if callable(get_deleted):
            self._pending_deleted_instance_ids = set(get_deleted())
        self._install_loaded_buffers(buffered)
        self._loaded = True

    def _legacy_write(self, sessions: list[ManagedClientSessionRecord], ops: list[dict[str, Any]]) -> None:
        # Legacy repository protocol has no append API. Apply changes to its full
        # persisted log on the file pool, never to the bounded in-memory prefix.
        _, events = self._session_store.load_all()
        events = {k: list(v) for k, v in events.items()}
        for op in ops:
            if op["op"] == "ev":
                ev = op["event"]
                events.setdefault(ev["instance_id"], []).append(ev)
            else:
                inst = op["instance_id"]
                events[inst] = [ev for ev in events.get(inst, ()) if
                    ("epoch" in op and ev["epoch"] != op["epoch"]) or
                    (op["op"] == "ack" and ev["seq"] > op["seq"])]
        self._session_store.save_all(sessions, {k: v for k, v in events.items() if v})

    async def _persist(self) -> None:
        """Compatibility entry point; even this explicit checkpoint follows the writer FIFO."""
        await self._submit_persist("checkpoint", wait=True)

    # ── 有界内存缓冲（F1）：以下方法均为锁内纯内存变更，零磁盘等待 ──
    @staticmethod
    def _event_bytes(ev: dict[str, Any]) -> int:
        return len(json.dumps(ev, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))

    def _buffered_bytes_total(self) -> int:
        return self._resident_bytes

    def _try_buffer_event_locked(self, inst_id: str, ev: dict[str, Any], size: int) -> bool:
        """锁内：在「实例条数 + 全局字节」双预算内把事件放入内存有序缓冲；超限返回 False（事件仍在 WAL，由调用方标记 spilled）。"""
        cfg = self._config_accessor()
        buf = self._buffered_events.get(inst_id)
        if buf is None:
            buf = self._buffered_events[inst_id] = []
        if len(buf) >= max(1, int(cfg.max_memory_buffered_events_per_instance)):
            return False
        if self._resident_bytes + size > max(1, int(cfg.max_memory_buffered_bytes)):
            return False
        buf.append(ev)
        self._resident_bytes += size
        self._buffered_bytes[inst_id] = self._buffered_bytes.get(inst_id, 0) + size
        self._buffered_event_bytes[(inst_id, int(ev.get("epoch") or 0), int(ev.get("seq") or 0))] = size
        if len(buf) > self._buffered_events_peak_per_instance:
            self._buffered_events_peak_per_instance = len(buf)
        return True

    def _trim_buffer_locked(self, inst_id: str, through: int | None) -> None:
        buf = self._buffered_events.get(inst_id, [])
        removed = 0
        for ev in buf:
            if through is not None and ev["seq"] > through:
                break
            size = self._buffered_event_bytes.pop((inst_id, ev["epoch"], ev["seq"]))
            self._resident_bytes -= size
            self._buffered_bytes[inst_id] -= size
            removed += 1
        del buf[:removed]
        if not buf:
            self._buffered_events.pop(inst_id, None)
            self._buffered_bytes.pop(inst_id, None)

    def _drop_buffer_locked(self, inst_id: str) -> None:
        self._trim_buffer_locked(inst_id, None)
        self._spilled_instances.discard(inst_id)
        self._acked.pop(inst_id, None)
        self._sent.pop(inst_id, None)
        self._admitted_states.pop(inst_id, None)
        self._head_requests.pop(inst_id, None)

    def _install_loaded_buffers(self, buffered: dict[str, list[dict[str, Any]]]) -> None:
        """加载：按内存预算安装每个实例最早的待重放事件（前缀）；超出部分留在 WAL 并标记 spilled，绝不丢弃。"""
        self._buffered_events = {}
        self._buffered_bytes = {}
        self._buffered_event_bytes = {}
        self._spilled_instances = set()
        self._resident_bytes = 0
        self._sent.clear()
        self._acked.clear()
        for inst_id, rec in self._sessions.items():
            events = [ev for ev in buffered.get(inst_id, ()) if ev.get("epoch") == rec.epoch]
            self._acked[inst_id] = int(events[0]["seq"]) - 1 if events else rec.seq
            if events and events[-1]["seq"] > rec.seq:
                self._sessions[inst_id] = replace(rec, seq=int(events[-1]["seq"]))
                self._mark_sessions_dirty()
            for ev in events:
                if not self._try_buffer_event_locked(inst_id, ev, self._event_bytes(ev)):
                    self._spilled_instances.add(inst_id)
                    break

    def tracks_runtime_instance(self, runtime_instance_id: str) -> bool:
        self._ensure_loaded_sync()
        return runtime_instance_id in self._runtime_to_lasp

    async def start(self) -> None:
        self._check_persist_health()
        if self._running:
            return
        if self._closed:
            self._head_lifetime = object()
        self._closed = False
        self._running = True
        self._loop = asyncio.get_running_loop()
        aload = getattr(self._session_store, "aload_for_client", None) or getattr(self._session_store, "aload_all", None)
        if not self._loaded and callable(aload):
            records, buffered = await aload()
            self._sessions = {
                r.lasp_instance_id: self._normalize_loaded_record(r)
                for r in records
                if not r.deleted
            }
            self._runtime_to_lasp = {
                r.runtime_instance_id: r.lasp_instance_id for r in self._sessions.values()
            }
            get_deleted = getattr(self._session_store, "get_pending_deleted_instance_ids", None)
            if callable(get_deleted):
                self._pending_deleted_instance_ids = set(get_deleted())
            await monitored_to_thread(
                self._install_loaded_buffers, buffered, caller="lasp_client",
                operation="size_loaded_prefix", pool=BlockingPool.FILE_RESOURCE,
            )
            self._loaded = True
        else:
            await monitored_to_thread(
                self._ensure_loaded_sync,
                caller="lasp_client",
                operation="load_sessions",
                pool=BlockingPool.FILE_RESOURCE,
            )
        self._ensure_background_workers()
        registry = get_runtime_task_registry()
        self._run_task = registry.create_task(
            self._connection_loop(),
            task_name="lasp-client-loop",
            owner_type="lasp_client",
            owner_id="main",
            task_class="lasp_client_loop",
        )

    async def stop(self) -> None:
        await self.aclose()

    def _ensure_background_workers(self) -> None:
        """启动上行发送与持久化后台任务（均经 RuntimeTaskRegistry 登记；start() 与单测共用）。"""
        registry = get_runtime_task_registry()
        if self._uplink_task is None or self._uplink_task.done():
            self._uplink_task = registry.create_task(
                self._uplink_worker(),
                task_name="lasp-client-uplink",
                owner_type="lasp_client",
                owner_id="main",
                task_class="lasp_client_uplink",
            )
        if self._persist_task is None or self._persist_task.done():
            self._persist_task = registry.create_task(
                self._persist_worker(),
                task_name="lasp-client-persist",
                owner_type="lasp_client",
                owner_id="main",
                task_class="lasp_client_persist",
            )

    async def aclose(self) -> None:
        """优雅停机：停收新事件 → 排空上行 / 持久化队列 → 关 WS → 取消并等待本 owner 登记的全部任务。"""
        self._closed = True
        self._running = False
        self._connection_state = 'stopped'
        self._head_lifetime = None  # invalidate a reader synchronously; never wait for it to drain the ledger
        self._head_requests.clear()
        self._wake_event.set()
        self._agents_dirty_event.set()
        self._desktop_bridge.close_all()
        async with self._persist_room:
            self._persist_room.notify_all()
        persisted = await self.flush_persist()
        if not persisted and self._persist_error is None:
            await self._fail_writer(RuntimeError("LASP ledger shutdown fence failed"))
        await self._flush_wire(2.0)
        ws = self._ws
        if ws is not None:
            try:
                await ws.close()
            except Exception:
                pass
        for task in (self._uplink_task, self._persist_task, self._run_task):
            if task is None:
                continue
            if not task.done():
                task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
        self._uplink_task = None
        self._persist_task = None
        self._run_task = None
        self._loop = None
        await get_runtime_task_registry().shutdown(owner_type="lasp_client", owner_id="main", timeout=5.0)
        if not persisted:
            raise RuntimeError("LASP client closed with unflushed ledger writes") from self._persist_error

    @asynccontextmanager
    async def _timed_lock(self, lock: asyncio.Lock, stage: ResourceStage) -> AsyncIterator[None]:
        """只对「等锁」计时：observe_stage 仅包裹 acquire，函数体不进阶段统计（避免 body 内异常污染阶段计数）。"""
        with observe_stage(stage):
            await lock.acquire()
        try:
            yield
        finally:
            lock.release()

    def _spawn_notify_task(self, awaitable: Awaitable[Any], *, task_name: str) -> None:
        """通知类一次性任务统一经 RuntimeTaskRegistry 登记（禁止裸 asyncio.create_task）。"""
        get_runtime_task_registry().create_task(
            awaitable,
            task_name=task_name,
            owner_type="lasp_client",
            owner_id="main",
            task_class="lasp_client_notify",
        )

    # ── 持久化：会话元数据（合并写）+ WAL 追加 / 压缩（F1） ──
    def _mark_sessions_dirty(self) -> None:
        self._sessions_dirty = True

    async def _save_sessions_now(self) -> None:
        records = list(self._sessions.values())
        asave = getattr(self._session_store, "asave_sessions", None)
        if callable(asave):
            with observe_stage(ResourceStage.LASP_PERSIST_WRITE):
                if callable(getattr(self._session_store, "get_pending_deleted_instance_ids", None)):
                    await asave(records, deleted_instance_ids=sorted(self._pending_deleted_instance_ids))
                else:
                    await asave(records)
            return
        await monitored_to_thread(
            self._legacy_write, records, [],
            caller="lasp_client",
            operation="save_sessions",
            pool=BlockingPool.FILE_RESOURCE,
        )

    async def _schedule_persist_sessions(self) -> None:
        self._mark_sessions_dirty()
        await self._submit_persist("sessions", wait=True)

    def _check_persist_health(self) -> None:
        if self._persist_error is not None:
            raise RuntimeError("LASP ledger write failed; refusing subsequent writes") from self._persist_error

    async def _write_dirty_sessions(self) -> None:
        while self._sessions_dirty:
            self._sessions_dirty = False
            try:
                await self._save_sessions_now()
            except BaseException:
                self._sessions_dirty = True
                raise

    async def _append_wal(self, records: list[dict[str, Any]]) -> None:
        if records:
            await self._submit_persist("wal", records, wait=True)

    async def _write_wal(self, records: list[dict[str, Any]]) -> None:
        append = getattr(self._session_store, "aappend_wal_records", None)
        with observe_stage(ResourceStage.LASP_PERSIST_WRITE):
            if callable(append):
                if await append(records) != len(records):
                    raise OSError("incomplete LASP WAL append")
            else:
                await monitored_to_thread(self._legacy_write, list(self._sessions.values()), records,
                    caller="lasp_client", operation="legacy_ledger_write", pool=BlockingPool.FILE_RESOURCE)

    async def _submit_persist(self, kind: str, payload: Any = None, *, wait: bool = False) -> Any:
        # No disk or socket await while holding admission in worker mode. If full,
        # cancellation here is BEFORE acceptance: no sequence or state is reserved.
        done = None
        is_event = kind == 'event' or (kind == 'publication' and payload.event is not None)
        if is_event and (self._persist_admission.locked() or self._persist_queue.full()):
            self._diag['admission_backpressured_total'] += 1
        async with self._persist_admission:
            worker = self._persist_task
            if worker is not None and not worker.done():
                async with self._persist_room:
                    await self._persist_room.wait_for(lambda: not self._persist_queue.full()
                        or self._persist_error is not None or (self._closed and kind != "fence"))
                    self._accept_persist(kind, payload)
                    if wait:
                        done = asyncio.get_running_loop().create_future()
                        self._persist_waiters.add(done)
                    self._persist_queue.put_nowait((kind, payload, done))
                    # After put_nowait the writer owns the job. Fire-and-forget
                    # publishers return without a suspension or per-frame task.
            else:
                self._accept_persist(kind, payload)
                try:
                    result = await self._run_persist_item(kind, payload)
                    await self._write_dirty_sessions()
                    return result
                except asyncio.CancelledError:
                    # In direct (not started) mode a physical write may already
                    # have happened. Never reuse a potentially committed sequence.
                    await self._fail_writer(RuntimeError("direct ledger write interrupted"))
                    raise
                except LaspRpcError:
                    raise
                except Exception as exc:
                    if kind not in ("sessions", "fence"):
                        self._persist_failed_item = (kind, payload)
                        await self._fail_writer(exc)
                    raise
                finally:
                    self._finish_transition(kind, payload)
        if done is not None:
            try:
                return await done
            finally:
                self._persist_waiters.discard(done)

    def _accept_persist(self, kind: str, payload: Any) -> None:
        if kind == 'publication':
            publication: _RuntimePublication = payload
            key = publication.instance_id, publication.epoch
            if (self._closed or self._persist_error is not None or key in self._retiring
                    or not self._current_epoch(*key)
                    or self._sessions[key[0]].runtime_instance_id != publication.runtime_id):
                if publication.event is not None:
                    self._diag['admission_rejected_total'] += 1
                raise RuntimeEventNotAccepted('LASP ledger or original session binding is unavailable') from self._persist_error
            if publication.state is not None:
                if self._effective_state(self._sessions[key[0]]) == publication.state['state']:
                    publication.state = None
                else:
                    self._admitted_states[key[0]] = publication.state
            if publication.on_accept is not None:
                publication.on_accept()
                publication.on_accept = None
            if publication.event is not None:
                self._diag['admission_accepted_total'] += 1
            return
        if kind == 'event' and (self._persist_error is not None or self._closed):
            self._diag['admission_rejected_total'] += 1
        self._check_persist_health()
        if self._closed and kind != "fence":
            raise RuntimeError("LASP client is closing; write not accepted")
        if kind in ("event", "state"):
            key = (payload["instance_id"], payload["epoch"])
            if key in self._retiring or not self._current_epoch(*key):
                if kind == 'event':
                    self._diag['admission_rejected_total'] += 1
                raise RuntimeError("LASP generation is retiring; publication not accepted")
            if kind == "state":
                self._admitted_states[key[0]] = payload
            else:
                payload["payload"] = deepcopy(payload["payload"])
                self._diag['admission_accepted_total'] += 1
        elif kind in ("reset", "forget"):
            rec = payload[0]
            key = (rec.lasp_instance_id, rec.epoch)
            if key in self._retiring:
                raise LaspRpcError("EPOCH_MISMATCH", "受管实例正在换代。")
            self._retiring.add(key)

    def _finish_transition(self, kind: str, payload: Any) -> None:
        if kind in ("reset", "forget"):
            rec = payload[0]
            self._retiring.discard((rec.lasp_instance_id, rec.epoch))

    async def _fail_writer(self, exc: Exception) -> None:
        if self._persist_error is None:
            self._persist_error = exc
        for waiter in self._persist_waiters:
            if not waiter.done():
                waiter.set_exception(exc)
        async with self._persist_room:
            self._persist_room.notify_all()

    async def _run_persist_item(self, kind: str, payload: Any) -> Any:
        if kind == "publication":
            if payload.event is not None:
                await self._commit_event(payload.event)
            if payload.state is not None:
                await self._commit_state(payload.state)
            if payload.event is not None:
                await self._compact_if_needed()
            return
        if kind == "event":
            await self._commit_event(payload)
        elif kind == "state":
            await self._commit_state(payload)
        elif kind == "ack":
            await self._commit_ack(*payload)
        elif kind == "wal":
            await self._write_wal(payload)
        elif kind == "reset":
            return await self._commit_reset(*payload)
        elif kind == "forget":
            await self._commit_forget(*payload)
        elif kind in ("sessions", "fence"):
            await self._write_dirty_sessions()
        elif kind == "checkpoint":
            self._mark_sessions_dirty()
            await self._write_dirty_sessions()
            await self._compact_wal_now(count=False)
        else:
            raise ValueError(f"unknown LASP writer operation: {kind}")
        if kind in ("event", "wal", "ack"):
            await self._compact_if_needed()

    async def _persist_worker(self) -> None:
        while True:
            kind, payload, done = await self._persist_queue.get()
            try:
                async with self._persist_room:
                    self._persist_room.notify_all()
                self._check_persist_health()
                result = await self._run_persist_item(kind, payload)
                if self._sessions_dirty and self._persist_queue.empty():
                    try:
                        await self._write_dirty_sessions()
                    except Exception:
                        logger.exception("LASP metadata remains dirty; next fence will retry")
            except asyncio.CancelledError:
                self._persist_failed_item = (kind, payload)
                await self._fail_writer(RuntimeError("LASP writer stopped with an in-flight job"))
                raise
            except Exception as exc:
                if done is not None and not done.done():
                    done.set_exception(exc)
                if kind not in ("sessions", "fence") and not isinstance(exc, LaspRpcError):
                    self._persist_failed_item = (kind, payload)
                    await self._fail_writer(exc)
                    logger.exception("LASP writer stopped; accepted jobs are not durable: %s", kind)
                    return
            else:
                if done is not None and not done.done():
                    done.set_result(result)
            finally:
                self._finish_transition(kind, payload)
                self._persist_queue.task_done()

    async def _compact_if_needed(self) -> None:
        if self._wal_compaction_scheduled:
            return
        threshold = max(1, int(self._config_accessor().wal_compaction_threshold_records))
        pending = int(getattr(self._session_store, "wal_pending_records", 0) or 0)
        # 距上次压缩至少新增 threshold 条才再次压缩，避免「活跃记录本身 ≥ 阈值」时每条追加都触发整文件重写
        if pending < threshold or pending < self._wal_compaction_watermark + threshold:
            return
        self._wal_compaction_scheduled = True
        try:
            await self._compact_wal_now()
        except asyncio.CancelledError:
            raise
        except Exception:
            if getattr(self._session_store, "positions_unavailable", False):
                raise  # replacement may already be visible; never use the old absolute offsets
            logger.exception("LASP 客户端事件 WAL 后台压缩失败。")
        finally:
            self._wal_compaction_scheduled = False

    async def _compact_wal_now(self, *, count: bool = True) -> None:
        """以 WAL 回放结果为准整文件压缩（内存缓冲仅作 WAL 缺失时的兜底），锁外执行。"""
        compact = getattr(self._session_store, "acompact_wal", None)
        if not callable(compact):
            return
        with observe_stage(ResourceStage.LASP_PERSIST_WRITE):
            compacted = await compact({})
        self._wal_compaction_watermark = max(0, int(compacted or 0))
        if count:
            self._wal_compactions_total += 1

    async def flush_persist(self, timeout: float = 2.0) -> bool:
        """排空持久化队列并补齐会话脏写；返回是否已排空。"""
        with observe_stage(ResourceStage.LASP_PERSIST_WRITE):
            try:
                await asyncio.wait_for(self._submit_persist("fence", wait=True), timeout=max(0.05, float(timeout)))
            except asyncio.TimeoutError:
                return False
            except Exception:
                logger.exception("LASP ledger did not flush")
                return False
        return True

    # ── 上行发送队列（F2） ──
    def _enqueue_uplink(self, payload: dict[str, Any]) -> None:
        if self._ws is None:
            if payload.get('type') == 'conversation.event':
                self._diag['send_deferred_offline_total'] += 1
            return  # register publishes all states; replay uses the durable WAL
        if self._uplink_dirty or self._uplink_recovering or self._uplink_queue.full():
            if not self._uplink_dirty and not self._uplink_recovering:
                logger.warning("LASP uplink full: switching to ordered WAL catch-up")
            self._uplink_dirty = True
            self._uplink_dropped_total += 1  # skipped fast-path hints, not skipped events
            if payload.get('type') == 'conversation.event':
                self._diag['send_deferred_catchup_total'] += 1
            return
        self._uplink_queue.put_nowait((self._uplink_generation, payload))

    async def _dispatch_uplink(self, payload: dict[str, Any]) -> None:
        """锁外调用：入上行队列；未 start()（无 worker，典型为直调单测）时立即排空以保持同步发送语义。"""
        self._enqueue_uplink(payload)
        if self._uplink_task is None or self._uplink_task.done():
            await self._drain_uplink_once()

    def _current_epoch(self, inst_id: str, epoch: int) -> bool:
        rec = self._sessions.get(inst_id)
        return rec is not None and not rec.deleted and rec.epoch == epoch

    async def _wire_event(self, ws: Any, ev: dict[str, Any]) -> bool:
        inst, ep, seq = ev["instance_id"], ev["epoch"], ev["seq"]
        if not self._current_epoch(inst, ep):
            return False
        last = self._sent.get(inst, self._acked.get(inst, 0))
        if seq <= last:
            return False
        if seq != last + 1:
            raise RuntimeError(f"LASP WAL sequence gap: expected {last + 1}, found {seq}")
        await self._send_json(ws, ev)
        if self._current_epoch(inst, ep):
            self._sent[inst] = seq
        return True

    async def _send_through(self, ws: Any, rec: ManagedClientSessionRecord) -> None:
        inst, ep = rec.lasp_instance_id, rec.epoch
        last = self._sent.get(inst, self._acked.get(inst, 0))
        while last < rec.seq and self._current_epoch(inst, ep):
            # Never hold state/WAL locks across a socket await. Copy only the next page.
            buf = self._buffered_events.get(inst, ())
            i = last + 1 - buf[0]["seq"] if buf else -1
            count = min(128, rec.seq - last)
            if 0 <= i < len(buf):
                page = buf[i:i + count]
            elif inst in self._spilled_instances:
                page = [ev for ev, _ in await self._read_page(
                    inst, epoch=ep, after_seq=last, limit=count, max_bytes=256 * 1024, allow_large=True)]
            else:
                page = []
            if not self._current_epoch(inst, ep):
                return
            if not page:
                raise RuntimeError("LASP replay frontier missing from WAL; refusing to skip it")
            for ev in page:
                if not self._current_epoch(inst, ep):
                    return
                if await self._wire_event(ws, ev):
                    self._replay_events_total += 1
            last = self._sent.get(inst, self._acked.get(inst, 0))

    async def _recover_uplink(self, ws: Any) -> None:
        # Producers continue writing while a socket is slow. Snapshot one frontier
        # per managed instance, not one pending object/task per missed frame.
        self._uplink_recovering = True
        try:
            while self._uplink_dirty and self._ws is ws:
                self._uplink_dirty = False
                for rec in tuple(self._sessions.values()):
                    if rec.deleted or self._ws is not ws:
                        continue
                    await self._send_through(ws, rec)
                    if self._current_epoch(rec.lasp_instance_id, rec.epoch):
                        await self._send_json(ws, {"type": "instance.state_changed",
                            "instance_id": rec.lasp_instance_id, "epoch": rec.epoch,
                            "timestamp": rec.updated_at or _utc_now_iso(), "state": rec.state})
        finally:
            self._uplink_recovering = False

    async def _deliver_queued(self, generation: int, payload: dict[str, Any]) -> None:
        ws = self._ws
        if ws is None or generation != self._uplink_generation:
            return
        try:
            if payload.get("type") == "conversation.event":
                await self._wire_event(ws, payload)
            elif payload and self._current_epoch(payload["instance_id"], payload["epoch"]):
                await self._send_json(ws, payload)
            if self._uplink_queue.empty() and self._uplink_dirty:
                await self._recover_uplink(ws)
        except Exception:
            self._uplink_send_failures_total += 1
            logger.exception("LASP uplink failed; withholding later frames until registration/replay")
            if self._ws is ws:
                self._ws = None
                await ws.close()

    async def _drain_uplink_once(self) -> None:
        while True:
            try:
                item = self._uplink_queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            try:
                await self._deliver_queued(*item)
            finally:
                self._uplink_queue.task_done()

    async def _uplink_worker(self) -> None:
        while True:
            item = await self._uplink_queue.get()
            try:
                await self._deliver_queued(*item)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("LASP 上行发送后台任务失败。")
            finally:
                self._uplink_queue.task_done()

    async def flush_uplink(self, timeout: float = 2.0) -> bool:
        deadline = asyncio.get_running_loop().time() + max(0.05, float(timeout))
        if not await self.flush_persist(timeout):
            return False
        return await self._flush_wire(max(0, deadline - asyncio.get_running_loop().time()))

    async def _flush_wire(self, timeout: float) -> bool:
        with observe_stage(ResourceStage.LASP_UPLINK_FLUSH):
            if self._uplink_task is not None and not self._uplink_task.done():
                try:
                    await asyncio.wait_for(self._uplink_queue.join(), timeout=max(0.05, float(timeout)))
                except asyncio.TimeoutError:
                    return False
                return True
            await self._drain_uplink_once()
        return self._uplink_queue.empty()

    def _head_info(self, inst: str, ep: int, ack: int) -> tuple[int, int]:
        # Pure memory only. The legacy repository may have an unknown disk-only suffix.
        try:
            read = getattr(self._session_store, '_perf_frontier', None)
            info = read(inst, ep, ack) if read is not None else None
            if info is not None:
                return info
            buf = self._buffered_events.get(inst)
            if buf and buf[0]['seq'] == ack + 1 and buf[0]['epoch'] == ep:
                known_bytes = self._buffered_bytes.get(inst, 0) if inst not in self._spilled_instances else -1
                return utc_millis(buf[0].get('timestamp')), known_bytes
        except Exception:
            pass
        return -1, -1

    def head_observation_status(self) -> tuple[object | None, bool]:
        """On-loop source state for an optional observer; no I/O, task creation or business locks."""
        item = next(iter(self._head_requests.values()), None)
        return self._head_lifetime, not self._head_reading and item is not None and item[2] <= time.monotonic()

    async def refresh_unacked_head(self, still_current: Callable[[], bool]) -> bool:
        """Observer-owned call. Reads at most one derived slot, never commits ledger state."""
        lifetime, ready = self.head_observation_status()
        if lifetime is None or not ready or not still_current():
            return False
        inst = next(iter(self._head_requests))
        ep, ack, _ = self._head_requests.pop(inst)
        target = self._session_store

        def same_frontier() -> bool:
            return (self._head_lifetime is lifetime and self._session_store is target
                    and self._current_epoch(inst, ep) and self._acked.get(inst, 0) == ack)

        if same_frontier():
            self._head_reading = True
            try:
                if target._perf_frontier(inst, ep, ack) is None:
                    await target._perf_read_head(inst, ep, ack, lambda: same_frontier() and still_current())
            except asyncio.CancelledError:
                raise
            except Exception:
                self._diag['head_refresh_errors_total'] += 1
            finally:
                self._head_reading = False
                if same_frontier() and target._perf_frontier(inst, ep, ack) is None:
                    self._head_requests.setdefault(inst, (ep, ack, time.monotonic() + 1.0))
        return self.head_observation_status()[1]

    def _backlog_snapshot(self) -> dict[str, int]:
        now = _wall_ms()
        count = total_bytes = streams = age_known = bytes_known = 0
        oldest = -1
        for inst, rec in self._sessions.copy().items():  # one immutable descriptor per session; never events
            ack = self._acked.get(inst, 0)
            if rec.deleted or rec.seq <= ack:
                continue
            streams += 1
            count += rec.seq - ack
            stamp, n = self._head_info(inst, rec.epoch, ack)
            if n >= 0:
                total_bytes += n
                bytes_known += 1
            if 0 <= stamp <= now:
                age_known += 1
                oldest = max(oldest, now - stamp)
        result = dict(unacked_events_count=count, unacked_streams=streams, unacked_age_known_streams=age_known,
                      unacked_bytes_known_streams=bytes_known, unacked_known_bytes=total_bytes)
        if oldest >= 0:
            result['unacked_oldest_known_age_ms'] = oldest
            if age_known == streams:
                result['unacked_oldest_age_ms'] = oldest
        if bytes_known == streams:
            result['unacked_events_bytes'] = total_bytes
        return result

    def perf_snapshot(self) -> dict[str, Any]:
        """旁路监控快照（低基数：零 instance_id / client_id / workspace_path / 业务正文）。"""
        return {
            **self._diag, **self._backlog_snapshot(),
            **{'connection_state.' + s: int(s == self._connection_state) for s in LASP_CONNECTION_STATES},
            "buffered_events_total": len(self._buffered_event_bytes),
            "buffered_events_bytes": int(self._buffered_bytes_total()),
            "buffered_events_peak_per_instance": int(self._buffered_events_peak_per_instance),
            "buffered_events_spilled_total": int(self._buffered_events_spilled_total),
            "spilled_instance_count": len(self._spilled_instances),
            "wal_compactions_total": int(self._wal_compactions_total),
            "wal_pending_records": int(getattr(self._session_store, "wal_pending_records", 0) or 0),
            "inbound_inflight_current": len(self._inbound_tasks),
            "inbound_inflight_peak": int(self._inbound_inflight_peak),
            "inbound_inflight_max": max(1, int(self._config_accessor().max_inbound_inflight)),
            "uplink_queue_depth": int(self._uplink_queue.qsize()),
            "uplink_queue_maxsize": int(self._uplink_queue.maxsize),
            "uplink_dropped_total": int(self._uplink_dropped_total),
            "uplink_send_failures_total": int(self._uplink_send_failures_total),
            "replay_events_total": int(self._replay_events_total),
            "reconnect_total": int(self._reconnect_total),
            "managed_session_count": len(self._sessions),
            "connected": self._ws is not None,
            **self._desktop_bridge.perf_snapshot(),
        }

    def notify_settings_changed(self) -> None:
        self._wake_event.set()
        ws = self._ws
        if ws is not None:
            try:
                loop = asyncio.get_running_loop()
                self._spawn_notify_task(ws.close(), task_name="lasp-client-ws-close")
            except RuntimeError:
                pass

    def notify_agents_changed(self) -> None:
        loop = self._loop
        if loop is not None and not loop.is_closed():
            try:
                running = asyncio.get_running_loop()
            except RuntimeError:
                running = None
            if running is not loop:
                loop.call_soon_threadsafe(self._agents_dirty_event.set)
                return
        self._agents_dirty_event.set()

    def notify_runtime_instances_released(self, runtime_instance_ids: Sequence[str]) -> None:
        released_lasp_ids: list[str] = []
        for r_id in runtime_instance_ids:
            if r_id in self._suppressed_release_ids:
                self._suppressed_release_ids.discard(r_id)
                continue
            lasp_id = self._runtime_to_lasp.get(r_id)
            if lasp_id and lasp_id in self._sessions:
                released_lasp_ids.append(lasp_id)
        if not released_lasp_ids:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        for lasp_id in released_lasp_ids:
            self._spawn_notify_task(
                self._mark_disconnected_from_release(lasp_id),
                task_name="lasp-client-mark-disconnected",
            )

    async def _mark_disconnected_from_release(self, lasp_instance_id: str) -> None:
        await self._emit_state_changed(lasp_instance_id, "disconnected")

    def notify_scene_archived(self, workspace_path: str, scene_id: str) -> None:
        del workspace_path
        clean_scene_id = (scene_id or "").strip()
        if not clean_scene_id:
            return
        if clean_scene_id in self._suppress_manual_archive_scenes:
            self._suppress_manual_archive_scenes.discard(clean_scene_id)
            return
        target_lasp_ids = [
            rec.lasp_instance_id
            for rec in list(self._sessions.values())
            if rec.scene_id == clean_scene_id and not rec.deleted
        ]
        if not target_lasp_ids:
            return
        loop = self._loop
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is not None and (loop is None or running is loop):
            for lasp_id in target_lasp_ids:
                self._spawn_notify_task(
                    self._handle_scene_archived_async(lasp_id),
                    task_name="lasp-client-scene-archived",
                )
            return
        if loop is not None and not loop.is_closed():
            for lasp_id in target_lasp_ids:
                loop.call_soon_threadsafe(
                    lambda lid=lasp_id: self._spawn_notify_task(
                        self._handle_scene_archived_async(lid),
                        task_name="lasp-client-scene-archived",
                    )
                )

    async def _handle_scene_archived_async(self, lasp_instance_id: str) -> None:
        rec = self._sessions.get(lasp_instance_id)
        if rec is None or rec.deleted:
            return
        old_epoch = rec.epoch
        self._pending_interaction_id.pop(lasp_instance_id, None)
        self._pending_interaction_meta.pop(lasp_instance_id, None)
        try:
            await self._forget_session(lasp_instance_id, record_pending_delete=True)
        except LaspRpcError:
            return
        ws = self._ws
        if ws is not None:
            try:
                await self._send_json(
                    ws,
                    {
                        "type": "instance.deleted",
                        "instance_id": lasp_instance_id,
                        "epoch": old_epoch,
                        "reason": "archived_in_client",
                        "timestamp": _utc_now_iso(),
                    },
                )
            except Exception:
                logger.warning("LASP archive: failed to send instance.deleted; closing WS for register reconciliation")
                if self._ws is ws:
                    self._ws = None
                    try:
                        await ws.close()
                    except Exception:
                        pass

    def _resolve_target_connection(self, settings: LaspClientSettings) -> tuple[str, str | None]:
        if settings.use_local_hub or not settings.registry_url.strip():
            base = f"http://127.0.0.1:{int(self._local_port_accessor())}"
            api_key: str | None = None
            if self._local_hub_settings_repository is not None:
                hub_cfg = self._local_hub_settings_repository.get_settings()
                api_key = hub_cfg.api_key or None
            return base, api_key
        base = _validate_registry_origin(settings.registry_url)
        return base, (settings.api_key.strip() or None)

    async def _send_json(self, ws: Any, payload: dict[str, Any]) -> None:
        async with self._timed_lock(self._send_lock, ResourceStage.LASP_SEND_LOCK_WAIT):
            await self._send_json_locked(ws, payload)

    async def _send_json_locked(self, ws: Any, payload: dict[str, Any]) -> None:
        # 调用方必须已持有 _send_lock（上行 worker 在 _timed_lock 内直接调用，避免重入死锁）
        data = json.dumps(payload, ensure_ascii=False)
        try:
            await ws.send(data)
        except Exception:
            self._diag['ws_send_failures_total'] += 1
            raise

    async def _connection_loop(self) -> None:
        attempt = 0
        while not self._closed and self._running:
            cfg = self._config_accessor()
            settings = await monitored_to_thread(
                self._settings_repository.get_settings,
                caller="lasp_client",
                operation="get_settings",
                pool=BlockingPool.DB_CORE,
            )
            if not settings.enabled:
                self._connection_state = 'disabled'
                self._reconnect_attempt = 0
                self._wake_event.clear()
                try:
                    await asyncio.wait_for(self._wake_event.wait(), timeout=2.0)
                except asyncio.TimeoutError:
                    pass
                continue

            try:
                self._connection_state = 'connecting'
                base_url, api_key = await monitored_to_thread(
                    lambda: self._resolve_target_connection(settings),
                    caller="lasp_client",
                    operation="resolve_target",
                    pool=BlockingPool.DB_CORE,
                )
                discovery_url = f"{base_url}/.well-known/lasp"
                descriptor = await monitored_to_thread(
                    lambda: _http_fetch_discovery_sync(discovery_url),
                    caller="lasp_client",
                    operation="fetch_discovery",
                    pool=BlockingPool.NETWORK,
                )
                ws_path = str((descriptor.get("endpoints") or {}).get("ws") or "/lasp/ws")
                ws_url = _to_ws_url(base_url, ws_path)
                auth_type = str((descriptor.get("auth") or {}).get("type") or "none").lower()
                headers = {"Authorization": f"Bearer {api_key}"} if (auth_type == "api_key" and api_key) else {}

                import websockets

                connect_kwargs: dict[str, Any] = {
                    "open_timeout": cfg.connect_timeout_seconds,
                    "ping_interval": cfg.heartbeat_interval_seconds,
                    "ping_timeout": cfg.heartbeat_interval_seconds,
                }
                if headers:
                    sig_params = inspect.signature(websockets.connect).parameters
                    hdr_key = "additional_headers" if "additional_headers" in sig_params else "extra_headers"
                    connect_kwargs[hdr_key] = headers

                async with websockets.connect(ws_url, **connect_kwargs) as ws:
                    self._active_origin = base_url
                    self._active_api_key = api_key
                    self._last_ws_endpoint = ws_url
                    self._last_error = None
                    self._last_connected_at = _utc_now_iso()
                    attempt = 0
                    self._reconnect_attempt = 0

                    await self._run_connected_session(ws, settings)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._ws = None
                self._last_error = str(exc)
                self._connection_state = 'backoff'
                self._last_disconnected_at = _utc_now_iso()
                attempt += 1
                self._reconnect_attempt = attempt
                base_delay = min(
                    float(cfg.reconnect_max_delay_seconds),
                    float(cfg.reconnect_initial_delay_seconds) * (2 ** min(attempt - 1, 8)),
                )
                delay = base_delay * random.uniform(0.85, 1.15)
                self._wake_event.clear()
                try:
                    await asyncio.wait_for(self._wake_event.wait(), timeout=max(0.2, delay))
                except asyncio.TimeoutError:
                    pass
            finally:
                self._ws = None
                if self._connection_state != 'backoff' or self._closed:
                    self._connection_state = 'stopped' if self._closed else 'connecting'

    async def _run_connected_session(self, ws: Any, settings: LaspClientSettings) -> None:
        self._connection_state = 'registering'
        agents = await self._bridge.list_exposed_agents()
        reg_req_id = f"reg-{uuid.uuid4().hex[:10]}"
        instances_payload = [
            {
                "instance_id": r.lasp_instance_id,
                "epoch": r.epoch,
                "state": r.state,
                "latest_seq": r.seq,
                "workspace_path": r.workspace_path,
                "agent_id": r.agent_id,
                "agent_name": r.agent_name,
                "nickname": r.nickname,
            }
            for r in self._sessions.values()
            if not r.deleted
        ]
        pending_deleted = sorted(self._pending_deleted_instance_ids)
        register_payload: dict[str, Any] = {
            "type": "client.register",
            "request_id": reg_req_id,
            "protocol_version": "0.1",
            "client_id": settings.client_id,
            "client_type": self._config_accessor().client_type,
            "capabilities": {
                "can_create": True,
                "can_reset": True,
                "can_delete": True,
                "can_interrupt": True,
                "can_respond_interaction": True,
                "attachments": {
                    "kinds": ["image", "pdf"],
                    "max_count": 4,
                    "max_total_bytes": 2 * 1024 * 1024,
                },
            },
            "agents": agents,
            "instances": instances_payload,
        }
        if pending_deleted:
            register_payload["deleted_instance_ids"] = pending_deleted
        await self._send_json(ws, register_payload)
        raw_ack = await asyncio.wait_for(ws.recv(), timeout=10.0)
        received_ms = _wall_ms()
        ack = self._received_frame(raw_ack)
        with observe_stage(ResourceStage.LASP_REGISTER_ACK):
            if not isinstance(ack, dict) or ack.get("type") != "client.register_ack" or not ack.get("success"):
                raise RuntimeError(f"LASP client.register 被拒绝: {ack}")
            if pending_deleted:
                async with self._timed_lock(self._state_lock, ResourceStage.LASP_STATE_LOCK_WAIT):
                    removed = any(pid in self._pending_deleted_instance_ids for pid in pending_deleted)
                    self._pending_deleted_instance_ids.difference_update(pending_deleted)
                    if removed:
                        self._mark_sessions_dirty()
                if removed:
                    await self._schedule_persist_sessions()
            self._connection_state = 'replaying'
            await self._reconcile_cursors_and_replay(ws, ack.get("instance_cursors") or (), received_ms=received_ms)
        self._uplink_generation += 1
        self._ws = ws
        self._connection_state = 'online'
        # Generation 1 is the first session to finish registration and replay.
        self._reconnect_total = self._uplink_generation - 1
        self._uplink_dirty = True
        await self._uplink_queue.put((self._uplink_generation, {}))
        self._agents_dirty_event.clear()
        agents_push_task = get_runtime_task_registry().create_task(
            self._watch_agents_updates(ws),
            task_name="lasp-client-agents-watch",
            owner_type="lasp_client",
            owner_id="main",
            task_class="lasp_client_watcher",
        )
        try:
            async for raw_frame in ws:
                received_ms = _wall_ms()
                frame = self._received_frame(raw_frame)
                if not isinstance(frame, dict):
                    continue
                await self._submit_inbound_frame(ws, frame, received_ms=received_ms)
        finally:
            agents_push_task.cancel()
            try:
                await agents_push_task
            except (asyncio.CancelledError, Exception):
                pass
            await self._cancel_inbound_tasks()

    def _received_frame(self, raw: str | bytes) -> Any:
        bucket = 'unknown'
        try:
            frame = json.loads(raw)
            bucket = _frame_bucket(frame)
            return frame
        finally:
            self._diag['frames_received.' + bucket] += 1

    @staticmethod
    def _inbound_key(frame: dict[str, Any]) -> str:
        """串行化键：优先 instance_id，其次帧类型（同键 FIFO、跨键并发）。"""
        inst = str(frame.get("instance_id") or "").strip()
        return inst or str(frame.get("type") or "")

    async def _submit_inbound_frame(self, ws: Any, frame: dict[str, Any], *, received_ms: int | None = None) -> None:
        """下行帧有界、按序派发：在途受 max_inbound_inflight 约束（读循环侧背压），任务经 RuntimeTaskRegistry 登记。"""
        deadline_mono = self._parse_frame_deadline(frame)
        key = self._inbound_key(frame)
        await self._inbound_semaphore.acquire()
        coro = self._run_inbound_frame(ws, frame, key, received_ms, deadline_mono)
        try:
            task = get_runtime_task_registry().create_task(
                coro, task_name="lasp-client-inbound", owner_type="lasp_client",
                owner_id="main", task_class="lasp_client_inbound",
            )
        except BaseException:
            coro.close()
            self._inbound_semaphore.release()
            raise
        self._inbound_tasks.add(task)
        task.add_done_callback(self._on_inbound_task_done)
        if len(self._inbound_tasks) > self._inbound_inflight_peak:
            self._inbound_inflight_peak = len(self._inbound_tasks)

    def _on_inbound_task_done(self, task: asyncio.Task[None]) -> None:
        self._inbound_tasks.discard(task)
        self._inbound_semaphore.release()

    @staticmethod
    def _parse_frame_deadline(frame: dict[str, Any]) -> float | None:
        raw_ms = frame.get("timeout_ms")
        if raw_ms is None or isinstance(raw_ms, bool):
            return None
        try:
            ms_val = float(raw_ms)
        except (TypeError, ValueError):
            return None
        if ms_val != ms_val:  # NaN
            return None
        return asyncio.get_running_loop().time() + max(0.0, ms_val) / 1000.0

    def _remaining_command_timeout(self, default_seconds: float = 22.0) -> float:
        deadline = _COMMAND_DEADLINE.get()
        if deadline is None:
            return default_seconds
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0.0:
            self._diag["command_expired_total"] += 1
            raise LaspRpcError(
                "FRONTEND_TIMEOUT",
                "下行指令在排队或前置步骤中已超出共享截止时间，已拒绝执行。",
            )
        return remaining

    async def _await_with_command_budget(
        self,
        awaitable: Awaitable[Any],
        *,
        default_seconds: float = 22.0,
    ) -> Any:
        rem = self._remaining_command_timeout(default_seconds=default_seconds)
        try:
            return await asyncio.wait_for(awaitable, timeout=rem)
        except asyncio.TimeoutError as exc:
            self._diag["command_expired_total"] += 1
            raise LaspRpcError(
                "FRONTEND_TIMEOUT",
                "下行指令前置准备已超出共享截止时间，已中止。",
            ) from exc

    def _acquire_inbound_key(self, key: str) -> asyncio.Lock:
        lock = self._inbound_key_locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._inbound_key_locks[key] = lock
        self._inbound_key_refs[key] = self._inbound_key_refs.get(key, 0) + 1
        return lock

    def _release_inbound_key(self, key: str) -> None:
        refs = self._inbound_key_refs.get(key, 0) - 1
        if refs <= 0:
            self._inbound_key_refs.pop(key, None)
            self._inbound_key_locks.pop(key, None)
        else:
            self._inbound_key_refs[key] = refs

    async def _run_inbound_frame(
        self,
        ws: Any,
        frame: dict[str, Any],
        key: str,
        received_ms: int | None,
        deadline_mono: float | None = None,
    ) -> None:
        # 同一键（同一受管实例 / 同一帧类型）严格 FIFO；跨键并发。_dispatch_inbound_frame 保持原签名与直接 await 语义。
        lock = self._acquire_inbound_key(key)
        token = _RECEIVED_MS.set(received_ms)
        dl_token = _COMMAND_DEADLINE.set(deadline_mono)
        try:
            async with lock:
                stage = LASP_DISPATCH_STAGES.get(_frame_bucket(frame), ResourceStage.LASP_UNKNOWN)
                with observe_stage(stage):
                    await self._dispatch_inbound_frame(ws, frame)
        finally:
            _COMMAND_DEADLINE.reset(dl_token)
            _RECEIVED_MS.reset(token)
            self._release_inbound_key(key)

    async def _cancel_inbound_tasks(self) -> None:
        tasks = [t for t in self._inbound_tasks if not t.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._inbound_tasks.clear()

    async def _watch_agents_updates(self, ws: Any) -> None:
        while not self._closed and self._ws is ws:
            await self._agents_dirty_event.wait()
            self._agents_dirty_event.clear()
            if self._ws is not ws:
                break
            agents = await self._bridge.list_exposed_agents()
            await self._send_json(ws, {"type": "client.agents_updated", "agents": agents})

    async def _read_page(self, inst: str, *, epoch: int, after_seq: int, limit: int,
                         max_bytes: int, allow_large: bool = False) -> list[tuple[dict, int]]:
        read = getattr(self._session_store, "aread_wal_page", None)
        if callable(read):
            return await read(inst, epoch=epoch, after_seq=after_seq, limit=limit,
                              max_bytes=max_bytes, allow_large=allow_large)
        # Old user-supplied snapshot-only repositories have no range interface.
        def legacy():
            page, used = [], 0
            for ev in self._session_store.load_all()[1].get(inst, ()):
                if ev["epoch"] != epoch or ev["seq"] <= after_seq:
                    continue
                size = self._event_bytes(ev)
                if used + size > max_bytes and not (allow_large and not page):
                    break
                page.append((ev, size))
                used += size
                if len(page) >= limit:
                    break
            return page
        return await monitored_to_thread(legacy, caller="lasp_client", operation="legacy_ledger_replay",
                                         pool=BlockingPool.FILE_RESOURCE)

    async def _reconcile_cursors_and_replay(self, ws: Any, cursors: Sequence[dict[str, Any]], *,
                                            received_ms: int | None = None) -> None:
        if received_ms is None:
            received_ms = _wall_ms()
        acked_by_inst: dict[str, tuple[int, int]] = {}
        for item in cursors:
            if not isinstance(item, dict) or not item.get('instance_id'):
                self._diag['cursor_skipped.malformed'] += 1
                continue
            inst = str(item['instance_id'])
            try:
                acked_by_inst[inst] = (int(item.get('epoch') or 1), int(item.get('acked_seq') or 0))
            except (ValueError, TypeError, OverflowError):
                self._diag['cursor_skipped.malformed'] += 1
                raise  # preserve the existing registration failure contract
            if inst not in self._sessions:
                self._diag['cursor_skipped.unknown_instance'] += 1
        self._sent.clear()
        for inst, rec in tuple(self._sessions.items()):
            ep, cursor = acked_by_inst.get(inst, (rec.epoch, 0))
            if ep == rec.epoch and 0 < cursor <= rec.seq:
                # Registration is authoritative across restarts. Ordinary frame ACKs
                # must instead be <= the contiguous frontier actually sent.
                self._sent[inst] = max(self._acked.get(inst, 0), cursor)
                await self._handle_event_ack({'instance_id': inst, 'epoch': ep, 'seq': cursor},
                                             source='cursor', received_ms=received_ms)
            elif inst in acked_by_inst:
                reason = 'epoch_mismatch' if ep != rec.epoch else ('beyond_local' if cursor > rec.seq else 'not_advanced')
                self._diag['cursor_skipped.' + reason] += 1
            await self._send_through(ws, rec)

    # ── Downlink Command Dispatch ─────────────────────────────────

    async def _send_ack(self, ws: Any, ack_type: str, request_id: Any, body: dict[str, Any]) -> None:
        await self._send_json(ws, {"type": ack_type, "request_id": request_id, **body})

    async def _dispatch_inbound_frame(self, ws: Any, frame: dict[str, Any]) -> None:
        msg_type = str(frame.get("type") or "").strip()
        req_id = frame.get("request_id")

        if msg_type == "conversation.event_ack":
            await self._handle_event_ack(frame)
            return

        if msg_type == "instance.deleted_ack":
            inst_id = str(frame.get("instance_id") or "").strip()
            if inst_id and inst_id in self._pending_deleted_instance_ids:
                async with self._timed_lock(self._state_lock, ResourceStage.LASP_STATE_LOCK_WAIT):
                    changed = inst_id in self._pending_deleted_instance_ids
                    self._pending_deleted_instance_ids.discard(inst_id)
                    if changed:
                        self._mark_sessions_dirty()
                if changed:
                    await self._schedule_persist_sessions()
            return

        ack_type_map = {
            "instance.create": "instance.create_ack",
            "instance.reset": "instance.reset_ack",
            "instance.delete": "instance.delete_ack",
            "instance.interrupt": "instance.interrupt_ack",
            "message.inject_user": "message.inject_ack",
            "interaction.respond": "interaction.respond_ack",
        }
        ack_type = ack_type_map.get(msg_type)
        if ack_type is None:
            return

        dl_token = (
            _COMMAND_DEADLINE.set(self._parse_frame_deadline(frame))
            if _COMMAND_DEADLINE.get() is None and "timeout_ms" in frame
            else None
        )
        try:
            if msg_type == "instance.create":
                res = await self._cmd_create_instance(frame)
            elif msg_type == "instance.reset":
                res = await self._cmd_reset_instance(frame)
            elif msg_type == "instance.delete":
                res = await self._cmd_delete_instance(frame)
            elif msg_type == "instance.interrupt":
                res = await self._cmd_interrupt_instance(frame)
            elif msg_type == "interaction.respond":
                res = await self._cmd_respond_interaction(frame)
            else:
                res = await self._cmd_inject_user(frame)
            await self._send_ack(ws, ack_type, req_id, {"success": True, **res})
        except LaspRpcError as exc:
            await self._send_ack(
                ws, ack_type, req_id,
                {"success": False, "error_code": exc.error_code, "message": exc.message},
            )
        except Exception as exc:
            logger.exception("处理 LASP 下行指令失败: type=%s", msg_type)
            await self._send_ack(
                ws, ack_type, req_id,
                {"success": False, "error_code": "INVALID_PAYLOAD", "message": str(exc)},
            )
        finally:
            if dl_token is not None:
                _COMMAND_DEADLINE.reset(dl_token)

    async def _handle_event_ack(self, frame: dict[str, Any], *, source: str = 'ack',
                                received_ms: int | None = None) -> None:
        if received_ms is None:
            received_ms = _RECEIVED_MS.get()
        if received_ms is None:
            received_ms = _wall_ms()
        inst_id = str(frame.get('instance_id') or '').strip()
        try:
            ep, seq = int(frame.get('epoch') or 0), int(frame.get('seq') or 0)
        except (TypeError, ValueError, OverflowError):
            self._diag[source + '_skipped.malformed'] += 1
            return
        reason = self._ack_skip(inst_id, ep, seq)
        if reason:
            self._diag[source + '_skipped.' + reason] += 1
            return
        await self._submit_persist('ack', (inst_id, ep, seq, source, received_ms), wait=True)

    def _ack_skip(self, inst_id: str, ep: int, seq: int) -> str | None:
        rec = self._sessions.get(inst_id)
        if not inst_id or ep < 1 or seq < 1:
            return 'malformed'
        if rec is None or rec.deleted:
            return 'unknown_instance'
        if ep != rec.epoch:
            return 'epoch_mismatch'
        if seq <= self._acked.get(inst_id, 0):
            return 'not_advanced'
        if seq > rec.seq:
            return 'beyond_local'
        if seq > self._sent.get(inst_id, 0):
            return 'not_sent'
        return None

    async def _commit_ack(self, inst_id: str, ep: int, seq: int, source: str, received_ms: int) -> None:
        reason = self._ack_skip(inst_id, ep, seq)  # earlier queued jobs can have advanced or retired it
        if reason:
            self._diag[source + '_skipped.' + reason] += 1
            return
        old = self._acked.get(inst_id, 0)
        stamp, old_size = self._head_info(inst_id, ep, old)
        await self._write_wal([{'op': 'ack', 'instance_id': inst_id, 'epoch': ep, 'seq': seq}])
        async with self._timed_lock(self._state_lock, ResourceStage.LASP_STATE_LOCK_WAIT):
            self._acked[inst_id] = seq
            buf = self._buffered_events.get(inst_id)
            prefix_covered = bool(buf and seq <= buf[-1]['seq'])
            before = self._buffered_bytes.get(inst_id, 0)
            self._trim_buffer_locked(inst_id, seq)
            removed = before - self._buffered_bytes.get(inst_id, 0)
            if seq == self._sessions[inst_id].seq:
                self._spilled_instances.discard(inst_id)
        self._diag[source + '_advances_total'] += 1
        self._diag[source + '_events_covered_total'] += seq - old
        if received_ms < 0 or (stamp >= 0 and received_ms < stamp):
            self._diag[source + '_lag_unavailable.clock'] += 1
        elif stamp < 0:
            reason = 'timestamp' if old_size >= 0 else 'head'
            self._diag[source + '_lag_unavailable.' + reason] += 1
        else:
            self._diag[source + '_lag_valid_total'] += 1
            record_elapsed_ms(ResourceStage.LASP_ACK_LAG if source == 'ack' else ResourceStage.LASP_CURSOR_LAG,
                              received_ms - stamp)
        if inst_id in self._spilled_instances:
            await self._reload_spilled_prefix(inst_id)  # pre-existing business read, never a diagnostic await
        self._update_perf_frontier(inst_id, ep, seq, old_size - removed if prefix_covered else -1)

    def _update_perf_frontier(self, inst: str, ep: int, ack: int, remaining: int) -> None:
        try:
            self._head_requests.pop(inst, None)
            if self._closed or not self._current_epoch(inst, ep) or ack >= self._sessions[inst].seq:
                return
            store = self._session_store
            peek = getattr(store, '_perf_frontier', None)
            if peek is None or peek(inst, ep, ack) is not None:
                return  # cold/compact/append or an existing business page supplied it
            buf = self._buffered_events.get(inst)
            if buf and buf[0]['seq'] == ack + 1:
                if inst not in self._spilled_instances:
                    remaining = self._buffered_bytes.get(inst, 0)
                if remaining > 0:
                    store._perf_resident_head(inst, ep, ack, utc_millis(buf[0].get('timestamp')), remaining)
                return
            if getattr(store, '_perf_can_read_head', False):
                self._head_requests[inst] = (ep, ack, 0.0)
        except Exception:
            pass  # optional read scheduling cannot fail a committed ACK

    async def _reload_spilled_prefix(self, inst_id: str) -> None:
        """溢写实例：ACK 腾出配额后，从 WAL 按 seq 升序补回最早的待重放事件；WAL 已无更多则解除 spilled。"""
        while inst_id in self._spilled_instances:
            async with self._timed_lock(self._state_lock, ResourceStage.LASP_STATE_LOCK_WAIT):
                rec = self._sessions.get(inst_id)
                if rec is None or rec.deleted:
                    return
                current = self._buffered_events.get(inst_id) or []
                last = current[-1]["seq"] if current else self._acked.get(inst_id, 0)
                cfg = self._config_accessor()
                free = max(1, int(cfg.max_memory_buffered_events_per_instance)) - len(current)
                budget = max(1, int(cfg.max_memory_buffered_bytes)) - self._resident_bytes
            if free <= 0 or budget <= 0:
                return
            page = await self._read_page(inst_id, epoch=rec.epoch, after_seq=last, limit=min(free, 128),
                                         max_bytes=budget)
            if not page:
                return  # next complete event exceeds remaining bytes; it stays replayable on disk
            async with self._timed_lock(self._state_lock, ResourceStage.LASP_STATE_LOCK_WAIT):
                if not self._current_epoch(inst_id, rec.epoch):
                    return
                for ev, size in page:
                    if ev["seq"] != last + 1:
                        raise RuntimeError("missing consecutive LASP refill event")
                    if not self._try_buffer_event_locked(inst_id, ev, size):
                        return
                    last = ev["seq"]
                if last == self._sessions[inst_id].seq:
                    self._spilled_instances.discard(inst_id)

    def _register_dispatched_client_msg_id(
        self,
        client_msg_id: str,
        *,
        instance_id: str,
        epoch: int,
        interaction_id: str | None = None,
        resolution: str | None = None,
    ) -> None:
        clean_id = (client_msg_id or "").strip()
        if not clean_id:
            return
        now = time.monotonic()
        expired = [
            key
            for key, info in self._dispatched_client_msg_ids.items()
            if now - float(info.get("registered_at") or 0.0) > _DISPATCHED_MSG_TTL_SECONDS
        ]
        for key in expired:
            self._dispatched_client_msg_ids.pop(key, None)
        while len(self._dispatched_client_msg_ids) >= _DISPATCHED_MSG_MAX_ITEMS:
            oldest = next(iter(self._dispatched_client_msg_ids))
            self._dispatched_client_msg_ids.pop(oldest, None)
        self._dispatched_client_msg_ids[clean_id] = {
            "instance_id": instance_id,
            "epoch": epoch,
            "interaction_id": interaction_id,
            "resolution": resolution,
            "registered_at": now,
        }

    def _untrack_dispatched_client_msg_id(self, client_msg_id: str) -> None:
        clean_id = (client_msg_id or "").strip()
        if clean_id:
            self._dispatched_client_msg_ids.pop(clean_id, None)

    def _consume_dispatched_client_msg_id(
        self,
        client_msg_id: str,
        *,
        instance_id: str,
    ) -> dict[str, Any] | None:
        clean_id = (client_msg_id or "").strip()
        if not clean_id:
            return None
        entry = self._dispatched_client_msg_ids.get(clean_id)
        if entry is None:
            return None
        if str(entry.get("instance_id") or "") != instance_id:
            return None
        return self._dispatched_client_msg_ids.pop(clean_id, None)

    def _sync_session_runtime_instance(
        self,
        lasp_instance_id: str,
        next_runtime_instance_id: Any,
    ) -> None:
        clean_rt = str(next_runtime_instance_id or "").strip()
        if not clean_rt:
            return
        rec = self._sessions.get(lasp_instance_id)
        if rec is None or rec.runtime_instance_id == clean_rt:
            return
        old_rt = rec.runtime_instance_id
        if self._runtime_to_lasp.get(old_rt) == lasp_instance_id:
            self._runtime_to_lasp.pop(old_rt, None)
        self._sessions[lasp_instance_id] = replace(
            rec,
            runtime_instance_id=clean_rt,
            updated_at=_utc_now_iso(),
        )
        self._runtime_to_lasp[clean_rt] = lasp_instance_id
        self._mark_sessions_dirty()  # the binding, unlike a new event cursor, requires a checkpoint

    async def _cmd_create_instance(self, frame: dict[str, Any]) -> dict[str, Any]:
        self._ensure_loaded_sync()
        req_inst_id = str(frame.get("instance_id") or "").strip()
        agent_id = str(frame.get("agent_id") or "").strip()
        workspace_path = str(frame.get("workspace_path") or "").strip()
        nickname = str(frame["nickname"]).strip() if isinstance(frame.get("nickname"), str) and frame["nickname"].strip() else None
        if not agent_id or not workspace_path:
            raise LaspRpcError("INVALID_PAYLOAD", "agent_id / workspace_path 均为必填项。")

        self._remaining_command_timeout()
        prep = await self._await_with_command_budget(
            self._bridge.prepare_create_context(
                agent_id=agent_id,
                workspace_path=workspace_path,
            )
        )
        norm_ws = str(prep["workspace_path"])
        if req_inst_id:
            async with self._timed_lock(self._state_lock, ResourceStage.LASP_STATE_LOCK_WAIT):
                existing = self._sessions.get(req_inst_id)
                if existing is not None and not existing.deleted:
                    if existing.agent_id == agent_id and existing.workspace_path == norm_ws:
                        return {
                            "instance": {
                                "instance_id": existing.lasp_instance_id,
                                "epoch": existing.epoch,
                                "state": existing.state,
                                "workspace_path": existing.workspace_path,
                            }
                        }
                    raise LaspRpcError("INSTANCE_ALREADY_EXISTS", f"实例 `{req_inst_id}` 已存在但绑定参数不一致。")

        scene_name = nickname or f"LASP · {prep['agent_name']}"
        created = await self._desktop_bridge.send_command(
            "session.create",
            {
                "workspace_path": norm_ws,
                "agent_definition_id": prep["agent_id"],
                "agent_name": prep["agent_name"],
                "scene_name": scene_name,
                "llm_policy_group_id": prep["llm_policy_group_id"],
                "nickname": nickname,
            },
            timeout_seconds=self._remaining_command_timeout(),
        )
        scene_id = str(created.get("scene_id") or "").strip()
        runtime_instance_id = str(created.get("root_agent_instance_id") or "").strip()
        project_id = str(created.get("project_id") or "").strip()
        canonical_ws = str(created.get("workspace_path") or norm_ws).strip() or norm_ws
        if not scene_id or not runtime_instance_id or not project_id:
            raise LaspRpcError(
                "FRONTEND_COMMAND_FAILED",
                "前端创建会话成功但未返回完整的 scene_id / project_id / root_agent_instance_id。",
            )

        # LASP 会话实例 ID 与 Spread AI Scene ID 保持 1:1 严格一致
        lasp_id = scene_id
        now = _utc_now_iso()
        record = ManagedClientSessionRecord(
            lasp_instance_id=lasp_id,
            scene_id=scene_id,
            runtime_instance_id=runtime_instance_id,
            project_id=project_id,
            workspace_path=canonical_ws,
            agent_id=prep["agent_id"],
            agent_name=prep["agent_name"],
            nickname=nickname,
            epoch=1,
            seq=0,
            state="idle_empty",
            deleted=False,
            created_at=now,
            updated_at=now,
        )
        async with self._timed_lock(self._state_lock, ResourceStage.LASP_STATE_LOCK_WAIT):
            self._pending_deleted_instance_ids.discard(lasp_id)
            self._sessions[lasp_id] = record
            self._runtime_to_lasp[runtime_instance_id] = lasp_id
            self._human_turn_pending_count[lasp_id] = 0
            self._pending_assistant_text[lasp_id] = None
            self._pending_assistant_text_format[lasp_id] = None
            self._last_lifecycle_emitted.pop(lasp_id, None)
            self._pending_interaction_id[lasp_id] = None
            self._pending_interaction_meta.pop(lasp_id, None)
            self._mark_sessions_dirty()
        await self._schedule_persist_sessions()
        return {
            "instance": {
                "instance_id": record.lasp_instance_id,
                "epoch": record.epoch,
                "state": record.state,
                "workspace_path": record.workspace_path,
            }
        }

    async def _cmd_reset_instance(self, frame: dict[str, Any]) -> dict[str, Any]:
        self._ensure_loaded_sync()
        inst_id = str(frame.get("instance_id") or "").strip()
        expected_epoch = frame.get("expected_epoch")
        force_abort = bool(frame.get("force_abort", False))
        req_id = str(frame.get("request_id") or "").strip()
        if not inst_id:
            raise LaspRpcError("INVALID_PAYLOAD", "instance_id 不能为空。")

        self._prune_seen_injections()
        if req_id:
            try:
                exp_epoch_int = int(expected_epoch) if expected_epoch is not None else None
            except (TypeError, ValueError):
                exp_epoch_int = None
            seen_reset = self._seen_resets.get((inst_id, req_id))
            if seen_reset is not None:
                cached = seen_reset[0]
                if exp_epoch_int is None or exp_epoch_int in (cached.get("previous_epoch"), cached.get("new_epoch")):
                    return {**cached, "idempotent_reused": True}

        self._remaining_command_timeout()

        async with self._timed_lock(self._state_lock, ResourceStage.LASP_STATE_LOCK_WAIT):
            rec = self._sessions.get(inst_id)
            if rec is None or rec.deleted:
                raise LaspRpcError("INSTANCE_NOT_FOUND", f"受管实例不存在: {inst_id}")
            if expected_epoch is not None and int(expected_epoch) != rec.epoch:
                raise LaspRpcError(
                    "EPOCH_MISMATCH",
                    f"实例 `{inst_id}` epoch 不匹配: expected={expected_epoch}, current={rec.epoch}",
                )
            epoch, runtime_id = rec.epoch, rec.runtime_instance_id
        running = await self._await_with_command_budget(self._bridge.is_runtime_instance_running(runtime_id))
        async with self._timed_lock(self._state_lock, ResourceStage.LASP_STATE_LOCK_WAIT):
            rec = self._require_reset_target(inst_id, epoch, runtime_id)
            if (running or self._effective_state(rec) in ("executing", "waiting_interaction")) and not force_abort:
                raise LaspRpcError("INSTANCE_BUSY", f"实例 `{inst_id}` 正在执行或等待交互，请先中断或传入 force_abort。")

        bridge_timeout = self._remaining_command_timeout()
        self._suppress_manual_complete_scenes.add(rec.scene_id)
        try:
            reset_res = await self._desktop_bridge.send_command(
                "session.reset",
                {
                    "workspace_path": rec.workspace_path,
                    "scene_id": rec.scene_id,
                    "force_abort": force_abort,
                },
                timeout_seconds=bridge_timeout,
            )
        finally:
            self._suppress_manual_complete_scenes.discard(rec.scene_id)

        return await self._submit_persist("reset", (rec, frame, reset_res), wait=True)

    async def _commit_reset(self, rec: ManagedClientSessionRecord, frame: dict[str, Any],
                            reset_res: dict[str, Any]) -> dict[str, Any]:
        inst_id, epoch, runtime_id = rec.lasp_instance_id, rec.epoch, rec.runtime_instance_id
        clear_nickname = bool(frame.get("clear_nickname", True))
        next_nickname = None if clear_nickname else rec.nickname
        new_epoch = rec.epoch + 1
        next_runtime_id = str(reset_res.get("root_agent_instance_id") or "").strip() or rec.runtime_instance_id
        updated = ManagedClientSessionRecord(
            lasp_instance_id=inst_id,
            scene_id=rec.scene_id,
            runtime_instance_id=next_runtime_id,
            project_id=rec.project_id,
            workspace_path=rec.workspace_path,
            agent_id=rec.agent_id,
            agent_name=rec.agent_name,
            nickname=next_nickname,
            epoch=new_epoch,
            seq=0,
            state="idle_empty",
            deleted=False,
            created_at=rec.created_at,
            updated_at=_utc_now_iso(),
        )
        async with self._timed_lock(self._state_lock, ResourceStage.LASP_STATE_LOCK_WAIT):
            self._require_reset_target(inst_id, epoch, runtime_id)
            self._runtime_to_lasp.pop(rec.runtime_instance_id, None)
            self._sessions[inst_id] = updated
            self._runtime_to_lasp[next_runtime_id] = inst_id
            self._drop_buffer_locked(inst_id)
            self._human_turn_pending_count[inst_id] = 0
            self._pending_assistant_text[inst_id] = None
            self._pending_assistant_text_format[inst_id] = None
            self._last_lifecycle_emitted.pop(inst_id, None)
            self._pending_interaction_id[inst_id] = None
            self._pending_interaction_meta.pop(inst_id, None)
            for k in [k for k in self._seen_injections if k[0] == inst_id and k[1] < new_epoch]:
                self._seen_injections.pop(k, None)
            for k in [k for k in self._seen_interaction_responses if k[0] == inst_id and k[1] < new_epoch]:
                self._seen_interaction_responses.pop(k, None)
            self._mark_sessions_dirty()
        await self._write_dirty_sessions()
        await self._write_wal([{"op": "del", "instance_id": inst_id, "epoch": epoch}])
        req_id = str(frame.get("request_id") or "").strip()
        result = {
            "instance_id": inst_id,
            "previous_epoch": epoch,
            "new_epoch": new_epoch,
            "state": "idle_empty",
        }
        if req_id:
            self._seen_resets[(inst_id, req_id)] = (result, time.monotonic())
        return result

    def _require_reset_target(self, inst_id: str, epoch: int, runtime_id: str) -> ManagedClientSessionRecord:
        current = self._sessions.get(inst_id)
        if current is None or current.deleted:
            raise LaspRpcError("INSTANCE_NOT_FOUND", f"受管实例不存在: {inst_id}")
        if (current.epoch, current.runtime_instance_id) != (epoch, runtime_id):
            raise LaspRpcError("EPOCH_MISMATCH", f"实例 `{inst_id}` 已换代或重新绑定。")
        return current

    async def _cmd_delete_instance(self, frame: dict[str, Any]) -> dict[str, Any]:
        self._ensure_loaded_sync()
        inst_id = str(frame.get("instance_id") or "").strip()
        if not inst_id:
            raise LaspRpcError("INVALID_PAYLOAD", "instance_id 不能为空。")
        rec = self._sessions.get(inst_id)
        if rec is None:
            return {}
        bridge_timeout = self._remaining_command_timeout()
        self._suppress_manual_archive_scenes.add(rec.scene_id)
        self._suppressed_release_ids.add(rec.runtime_instance_id)
        try:
            await self._desktop_bridge.send_command(
                "session.delete",
                {
                    "workspace_path": rec.workspace_path,
                    "scene_id": rec.scene_id,
                },
                timeout_seconds=bridge_timeout,
            )
        except Exception:
            self._suppress_manual_archive_scenes.discard(rec.scene_id)
            self._suppressed_release_ids.discard(rec.runtime_instance_id)
            raise

        await self._forget_session(inst_id)
        return {}

    async def _forget_session(self, inst_id: str, *, record_pending_delete: bool = False) -> None:
        rec = self._sessions.get(inst_id)
        if rec is not None:
            await self._submit_persist("forget", (rec, record_pending_delete), wait=True)

    async def _commit_forget(self, rec: ManagedClientSessionRecord, record_pending_delete: bool = False) -> None:
        inst_id = rec.lasp_instance_id
        self._require_reset_target(inst_id, rec.epoch, rec.runtime_instance_id)
        await self._write_wal([{"op": "del", "instance_id": inst_id, "epoch": rec.epoch}])
        async with self._timed_lock(self._state_lock, ResourceStage.LASP_STATE_LOCK_WAIT):
            self._require_reset_target(inst_id, rec.epoch, rec.runtime_instance_id)
            self._sessions.pop(inst_id, None)
            self._runtime_to_lasp.pop(rec.runtime_instance_id, None)
            if record_pending_delete:
                self._pending_deleted_instance_ids.add(inst_id)
            else:
                self._pending_deleted_instance_ids.discard(inst_id)
            self._drop_buffer_locked(inst_id)
            self._human_turn_pending_count.pop(inst_id, None)
            self._pending_assistant_text.pop(inst_id, None)
            self._pending_assistant_text_format.pop(inst_id, None)
            self._last_lifecycle_emitted.pop(inst_id, None)
            self._pending_interaction_id.pop(inst_id, None)
            self._pending_interaction_meta.pop(inst_id, None)
            self._mark_sessions_dirty()
        await self._write_dirty_sessions()

    async def _cmd_interrupt_instance(self, frame: dict[str, Any]) -> dict[str, Any]:
        self._ensure_loaded_sync()
        inst_id = str(frame.get("instance_id") or "").strip()
        expected_epoch = frame.get("expected_epoch")
        rec = self._sessions.get(inst_id)
        if rec is None or rec.deleted:
            raise LaspRpcError("INSTANCE_NOT_FOUND", f"受管实例不存在: {inst_id}")
        if expected_epoch is not None and int(expected_epoch) != rec.epoch:
            raise LaspRpcError("EPOCH_MISMATCH", f"epoch 不匹配: {expected_epoch} != {rec.epoch}")
        await self._desktop_bridge.send_command(
            "session.interrupt",
            {
                "workspace_path": rec.workspace_path,
                "scene_id": rec.scene_id,
                "runtime_instance_id": rec.runtime_instance_id,
            },
            timeout_seconds=self._remaining_command_timeout(),
        )
        return {}

    def _prune_seen_injections(self) -> None:
        now = time.monotonic()
        expired = [k for k, (_, ts) in self._seen_injections.items() if now - ts > _SEEN_INJECTION_TTL_SECONDS]
        for k in expired:
            self._seen_injections.pop(k, None)
        while len(self._seen_injections) > _SEEN_INJECTION_MAX_ITEMS:
            oldest = next(iter(self._seen_injections))
            self._seen_injections.pop(oldest, None)

        expired_resp = [
            k for k, (_, ts) in self._seen_interaction_responses.items()
            if now - ts > _SEEN_INJECTION_TTL_SECONDS
        ]
        for k in expired_resp:
            self._seen_interaction_responses.pop(k, None)
        while len(self._seen_interaction_responses) > _SEEN_INJECTION_MAX_ITEMS:
            oldest_resp = next(iter(self._seen_interaction_responses))
            self._seen_interaction_responses.pop(oldest_resp, None)

        expired_resets = [
            k for k, (_, ts) in self._seen_resets.items()
            if now - ts > _SEEN_INJECTION_TTL_SECONDS
        ]
        for k in expired_resets:
            self._seen_resets.pop(k, None)
        while len(self._seen_resets) > _SEEN_INJECTION_MAX_ITEMS:
            oldest_reset = next(iter(self._seen_resets))
            self._seen_resets.pop(oldest_reset, None)

    async def _cmd_inject_user(self, frame: dict[str, Any]) -> dict[str, Any]:
        self._ensure_loaded_sync()
        inst_id = str(frame.get("instance_id") or "").strip()
        epoch = int(frame.get("epoch") or 0)
        client_msg_id = str(frame.get("client_msg_id") or "").strip()
        content = str(frame.get("content") or "")
        attachments = list(frame.get("attachments") or ())
        if not inst_id or not client_msg_id or (not content.strip() and not attachments):
            raise LaspRpcError("INVALID_PAYLOAD", "instance_id / client_msg_id 与 content/attachments 不能为空。")

        rec = self._sessions.get(inst_id)
        if rec is None or rec.deleted:
            raise LaspRpcError("INSTANCE_NOT_FOUND", f"受管实例不存在: {inst_id}")
        if self._effective_state(rec) == "disconnected":
            raise LaspRpcError("HOST_DISCONNECTED", f"受管实例 `{inst_id}` 已失效。")
        if epoch != rec.epoch:
            raise LaspRpcError("EPOCH_MISMATCH", f"epoch 不匹配: request={epoch}, current={rec.epoch}")
        if self._effective_state(rec) == "waiting_interaction" or self._pending_interaction_id.get(inst_id):
            raise LaspRpcError(
                "INTERACTION_PENDING",
                f"受管实例 `{inst_id}` 正在等待交互询问确认，请使用 interaction.respond 作答。",
            )

        self._prune_seen_injections()
        fp = json.dumps({"content": content, "attachments": attachments}, ensure_ascii=False, sort_keys=True)
        idem_key = (inst_id, epoch, client_msg_id)
        seen = self._seen_injections.get(idem_key)
        if seen is not None:
            if seen[0] != fp:
                raise LaspRpcError("INVALID_PAYLOAD", f"幂等键 {client_msg_id} 存在不同正文内容。")
            return {"idempotent_reused": True}

        self._remaining_command_timeout()

        # 前端封装发送并透传已登记 client_message_id，确保不重复上报为原生 user_message
        frontend_attachments = await self._await_with_command_budget(
            self._bridge.ingest_attachments_for_frontend(
                attachments,
                allowed_origin=self._active_origin,
                api_key=self._active_api_key,
            )
        )
        llm_policy_group_id = await self._await_with_command_budget(
            self._bridge.resolve_agent_fallback_policy_group_id(rec.agent_id)
        )
        bridge_timeout = self._remaining_command_timeout()
        self._register_dispatched_client_msg_id(
            client_msg_id,
            instance_id=inst_id,
            epoch=rec.epoch,
        )
        try:
            send_res = await self._desktop_bridge.send_command(
                "session.send_message",
                {
                    "workspace_path": rec.workspace_path,
                    "scene_id": rec.scene_id,
                    "expected_runtime_instance_id": rec.runtime_instance_id,
                    "agent_definition_id": rec.agent_id,
                    "llm_policy_group_id": llm_policy_group_id,
                    "user_message": content,
                    "client_message_id": client_msg_id,
                    "attachments": frontend_attachments,
                    "message_metadata": {
                        "display_text": content,
                        "text_format": "markdown",
                        "lasp_origin": {
                            "instance_id": inst_id,
                            "epoch": rec.epoch,
                            "client_msg_id": client_msg_id,
                        },
                    },
                },
                timeout_seconds=bridge_timeout,
            )
        except Exception:
            self._untrack_dispatched_client_msg_id(client_msg_id)
            raise
        async with self._timed_lock(self._state_lock, ResourceStage.LASP_STATE_LOCK_WAIT):
            self._sync_session_runtime_instance(inst_id, send_res.get("agent_instance_id"))
        self._seen_injections[idem_key] = (fp, time.monotonic())
        return {"queued": bool(send_res.get("queued_for_later", True))}

    async def _cmd_respond_interaction(self, frame: dict[str, Any]) -> dict[str, Any]:
        """处理结构化交互作答：严格仅缓存 success=True 回执，失败直接抛错允许重试。"""
        self._ensure_loaded_sync()
        inst_id = str(frame.get("instance_id") or "").strip()
        epoch = int(frame.get("epoch") or 0)
        request_id = str(frame.get("request_id") or "").strip()
        interaction_id = str(frame.get("interaction_id") or "").strip()
        action = str(frame.get("action") or "submit").strip()
        answers = frame.get("answers") or []
        if not inst_id or not interaction_id:
            raise LaspRpcError("INVALID_PAYLOAD", "instance_id 与 interaction_id 不能为空。")

        rec = self._sessions.get(inst_id)
        if rec is None or rec.deleted:
            raise LaspRpcError("INSTANCE_NOT_FOUND", f"受管实例不存在: {inst_id}")
        if self._effective_state(rec) == "disconnected":
            raise LaspRpcError("HOST_DISCONNECTED", f"受管实例 `{inst_id}` 已失效。")
        if epoch != rec.epoch:
            raise LaspRpcError("EPOCH_MISMATCH", f"epoch 不匹配: request={epoch}, current={rec.epoch}")

        self._prune_seen_injections()
        idem_key = (inst_id, epoch, interaction_id, request_id) if request_id else None
        if idem_key is not None and idem_key in self._seen_interaction_responses:
            cached, _ts = self._seen_interaction_responses[idem_key]
            return {**cached, "idempotent_reused": True}

        pending_iid = self._pending_interaction_id.get(inst_id)
        pending_meta = self._pending_interaction_meta.get(inst_id)
        if not pending_iid or pending_iid != interaction_id or not pending_meta:
            raise LaspRpcError(
                "INTERACTION_NOT_FOUND",
                f"交互询问 `{interaction_id}` 不存在、已过期或已在原端处理。",
            )

        questions = pending_meta["questions"]
        request_allow_skip = bool(pending_meta.get("allow_skip", False))
        normalized_answers = validate_and_normalize_interaction_answers(
            questions=questions,
            request_allow_skip=request_allow_skip,
            action=action,
            answers=answers if isinstance(answers, list) else [],
            error_factory=LaspRpcError,
        )
        summary_text = summarize_interaction_resolution(
            questions=questions,
            action=action,
            answers=normalized_answers,
        )
        # 将结构化答案投影为底层 AgentExecutionEngine 可直接消费的人类回复文本
        if len(normalized_answers) == 1 and questions:
            q0 = questions[0]
            ans0 = normalized_answers[0]
            opt_lookup = {opt.option_id: opt.label for opt in q0.options}
            if ans0.get("write_in_text") and not ans0.get("selected_option_ids"):
                submit_text = str(ans0["write_in_text"]).strip()
            else:
                labels = [opt_lookup.get(oid, oid) for oid in ans0.get("selected_option_ids", [])]
                if ans0.get("write_in_text"):
                    labels.append(str(ans0["write_in_text"]).strip())
                submit_text = "、".join(labels) if labels else summary_text
        else:
            submit_text = summary_text

        selected_option_id: str | None = None
        if len(normalized_answers) == 1:
            selected_ids = normalized_answers[0].get("selected_option_ids") or []
            if len(selected_ids) == 1 and not normalized_answers[0].get("write_in_text"):
                selected_option_id = str(selected_ids[0])

        self._remaining_command_timeout()
        llm_policy_group_id = await self._await_with_command_budget(
            self._bridge.resolve_agent_fallback_policy_group_id(rec.agent_id)
        )
        bridge_timeout = self._remaining_command_timeout()
        synthetic_msg_id = f"ir-{interaction_id}-{request_id or uuid.uuid4().hex[:8]}"
        resolution = "skipped" if action == "skip" else "submitted"
        self._register_dispatched_client_msg_id(
            synthetic_msg_id,
            instance_id=inst_id,
            epoch=rec.epoch,
            interaction_id=interaction_id,
            resolution=resolution,
        )
        try:
            respond_res = await self._desktop_bridge.send_command(
                "session.respond_interaction",
                {
                    "workspace_path": rec.workspace_path,
                    "scene_id": rec.scene_id,
                    "expected_runtime_instance_id": rec.runtime_instance_id,
                    "agent_definition_id": rec.agent_id,
                    "llm_policy_group_id": llm_policy_group_id,
                    "interaction_id": interaction_id,
                    "action": action,
                    "answers": normalized_answers,
                    "selected_option_id": selected_option_id,
                    "user_message": submit_text,
                    "client_message_id": synthetic_msg_id,
                    "message_metadata": {
                        "display_text": submit_text,
                        "text_format": "markdown",
                        "lasp_resolved_interaction_id": interaction_id,
                        "lasp_origin": {
                            "instance_id": inst_id,
                            "epoch": rec.epoch,
                            "client_msg_id": synthetic_msg_id,
                        },
                    },
                },
                timeout_seconds=bridge_timeout,
            )
        except Exception:
            self._untrack_dispatched_client_msg_id(synthetic_msg_id)
            raise
        async with self._timed_lock(self._state_lock, ResourceStage.LASP_STATE_LOCK_WAIT):
            self._sync_session_runtime_instance(inst_id, respond_res.get("agent_instance_id"))
        self._pending_interaction_id[inst_id] = None
        self._pending_interaction_meta.pop(inst_id, None)
        result = {"resolution": resolution}
        if idem_key is not None:
            self._seen_interaction_responses[idem_key] = (result, time.monotonic())
        return result

    # ── Uplink Event Purification & State Tracking ────────────────

    async def _emit_conversation_event(
        self,
        lasp_instance_id: str,
        payload: dict[str, Any],
    ) -> None:
        rec = self._sessions.get(lasp_instance_id)
        if self._closed or rec is None or rec.deleted:
            self._diag['admission_rejected_total'] += 1
            return
        await self._submit_persist("event", {
            "type": "conversation.event", "instance_id": lasp_instance_id, "epoch": rec.epoch,
            "event_id": f"ev-{uuid.uuid4().hex[:10]}", "timestamp": _utc_now_iso(), "payload": payload,
        })

    async def _commit_event(self, ev: dict[str, Any]) -> None:
        inst = ev["instance_id"]
        rec = self._sessions[inst]
        if rec.deleted or rec.epoch != ev["epoch"]:
            raise RuntimeError("accepted LASP event lost its generation")
        ev["seq"] = rec.seq + 1
        size = await monitored_to_thread(self._event_bytes, ev, caller="lasp_client",
                                         operation="size_event", pool=BlockingPool.FILE_RESOURCE)
        await self._write_wal([{"op": "ev", "event": ev}])
        async with self._timed_lock(self._state_lock, ResourceStage.LASP_STATE_LOCK_WAIT):
            current = self._sessions[inst]
            if current.deleted or current.epoch != ev["epoch"] or current.seq + 1 != ev["seq"]:
                raise RuntimeError("LASP session changed during durable commit")
            self._sessions[inst] = replace(current, seq=ev["seq"], updated_at=ev["timestamp"])
            if inst in self._spilled_instances or not self._try_buffer_event_locked(inst, ev, size):
                self._spilled_instances.add(inst)
                self._buffered_events_spilled_total += 1
            # Native WAL owns seq and timestamp even after the last ACK and compaction.
            if not callable(getattr(self._session_store, "aread_wal_page", None)):
                self._mark_sessions_dirty()  # compatibility: snapshot-only repository
        await self._dispatch_uplink(ev)

    async def _emit_state_changed(self, lasp_instance_id: str, state: str) -> None:
        rec = self._sessions.get(lasp_instance_id)
        if self._closed or rec is None or rec.deleted or self._effective_state(rec) == state:
            return
        await self._submit_persist("state", {
            "type": "instance.state_changed", "instance_id": lasp_instance_id,
            "epoch": rec.epoch, "timestamp": _utc_now_iso(), "state": state,
        })

    def _effective_state(self, rec: ManagedClientSessionRecord) -> str:
        pending = self._admitted_states.get(rec.lasp_instance_id)
        return pending["state"] if pending and pending["epoch"] == rec.epoch else rec.state

    async def _commit_state(self, frame: dict[str, Any]) -> None:
        inst = frame["instance_id"]
        async with self._timed_lock(self._state_lock, ResourceStage.LASP_STATE_LOCK_WAIT):
            rec = self._sessions[inst]
            if rec.deleted or rec.epoch != frame["epoch"]:
                raise RuntimeError("accepted LASP state lost its generation")
            self._sessions[inst] = replace(rec, state=frame["state"], updated_at=frame["timestamp"])
            if self._admitted_states.get(inst) is frame:
                self._admitted_states.pop(inst)
            self._mark_sessions_dirty()
        await self._dispatch_uplink(frame)

    def _is_human_turn_active(self, lasp_id: str) -> bool:
        return self._human_turn_pending_count.get(lasp_id, 0) > 0

    async def on_rest_user_message_submitted(
        self,
        *,
        runtime_instance_id: str,
        user_text: str,
        client_message_id: str | None,
        attachments: Sequence[Any],
        message_metadata: dict[str, Any] | None,
        submission_result: Any = None,
    ) -> None:
        """REST /messages 入站观察：由组合根在 submit 成功后调用（取代引擎 user.message.accepted 监听）。

        仅 LASP 显式托管实例生效：激活人类回合计数，并区分「经 LASP 调度的回声」与「原端原生输入」，
        后者作为 user_message 上行 LASP Hub。LACP / 子 Agent 消息不经 REST 入口，天然被隔离。
        """
        self._ensure_loaded_sync()
        lasp_id = self._runtime_to_lasp.get(runtime_instance_id)
        rec = self._sessions.get(lasp_id) if lasp_id else None
        if lasp_id is None or rec is None or rec.deleted:
            return
        meta = dict(message_metadata or {})
        dispatched = self._consume_dispatched_client_msg_id(client_message_id, instance_id=lasp_id)
        resolved_interaction_id = self._pending_interaction_id.pop(lasp_id, None)
        self._pending_interaction_meta.pop(lasp_id, None)
        if meta.get("lasp_resolved_interaction_id"):
            resolved_interaction_id = str(meta["lasp_resolved_interaction_id"])
        elif dispatched and dispatched.get("interaction_id"):
            resolved_interaction_id = str(dispatched["interaction_id"])

        # 新人类回合开始：清除上轮残留的待发助手文本，避免泄漏上一轮内容
        self._pending_assistant_text[lasp_id] = None
        self._pending_assistant_text_format[lasp_id] = None

        queued_for_later = bool(getattr(submission_result, "queued_for_later", False))
        if queued_for_later:
            # 实例运行中排队：当前轮与排队轮各占一个计数，停靠时按真实队列收敛
            current_count = self._human_turn_pending_count.get(lasp_id, 0)
            self._human_turn_pending_count[lasp_id] = max(1, current_count) + 1
        else:
            self._human_turn_pending_count[lasp_id] = max(1, self._human_turn_pending_count.get(lasp_id, 0))

        if dispatched is not None or meta.get("lasp_origin"):
            # 经 LASP 调度（inject_user / respond_interaction）的消息已由 Hub 自行展示：屏蔽 user_message 回声
            if resolved_interaction_id:
                resolution = (
                    str(dispatched.get("resolution") or "submitted")
                    if dispatched
                    else "submitted"
                )
                await self._emit_conversation_event(
                    lasp_id,
                    {
                        "kind": "interaction_resolved",
                        "interaction_id": resolved_interaction_id,
                        "resolution": resolution,
                    },
                )
            await self._emit_state_changed(lasp_id, "executing")
            return

        # 原生桌面端用户直接输入：作为 user_message 上行 LASP
        self._last_lifecycle_emitted.pop(lasp_id, None)
        if resolved_interaction_id:
            native_summary = (
                f"已在原端回复：{user_text.strip()[:120]}" if user_text.strip() else "已在原端窗口处理"
            )
            await self._emit_conversation_event(
                lasp_id,
                {
                    "kind": "interaction_resolved",
                    "interaction_id": resolved_interaction_id,
                    "resolution": "external",
                    "resolved_summary": native_summary,
                },
            )
        safe_atts = await self._bridge.resolve_attachments_for_hub(
            attachments,
            hub_origin=self._active_origin,
            api_key=self._active_api_key,
            instance_id=lasp_id,
            epoch=rec.epoch,
        )
        user_fmt = _normalize_lasp_text_format(meta.get("text_format"), default="plain_text")
        await self._emit_conversation_event(
            lasp_id,
            {
                "kind": "user_message",
                "source": "native_app",
                "content": user_text,
                "text_format": user_fmt,
                "attachments": safe_atts,
            },
        )
        await self._emit_state_changed(lasp_id, "executing")

    async def _publish_runtime_frames(
        self, rec: ManagedClientSessionRecord, *, event: dict[str, Any] | None = None,
        state: str | None = None, on_accept: Callable[[], None] | None = None,
    ) -> None:
        """Submit one immutable projection; a rejected caller may retry it without rerunning purification."""
        key = rec.lasp_instance_id
        if event is None and (state is None or self._effective_state(rec) == state):
            if on_accept is not None:
                on_accept()
            return
        base = {'instance_id': key, 'epoch': rec.epoch, 'timestamp': _utc_now_iso()}
        item = _RuntimePublication(
            key, rec.runtime_instance_id, rec.epoch,
            {**base, 'type': 'conversation.event', 'event_id': f'ev-{uuid.uuid4().hex[:10]}',
             'payload': deepcopy(event)} if event is not None else None,
            {**base, 'type': 'instance.state_changed', 'state': state} if state is not None else None,
            on_accept,
        )

        async def admit() -> bool:
            worker = self._persist_task
            if worker is None or worker.done():  # compatibility for explicitly unstarted standalone clients
                await self._submit_persist('publication', item)
                return True
            budget = asyncio.timeout(_RUNTIME_ADMISSION_TIMEOUT_SECONDS)
            try:
                async with budget:
                    # In worker mode this only waits for admission; no await after put_nowait.
                    await self._submit_persist('publication', item)
            except TimeoutError:
                if not budget.expired():
                    raise
                if item.event is not None:
                    self._diag['admission_rejected_total'] += 1
                return False
            return True

        if not await admit():
            async def retry() -> bool:
                try:
                    return await admit()
                except RuntimeEventNotAccepted:  # never retarget a stale receipt to the new epoch
                    return False
            raise RuntimeEventNotAccepted('LASP publication not accepted: persistence FIFO full', retry=retry)

    async def handle_runtime_event(
        self,
        *,
        runtime_instance_id: str,
        event_type: str,
        payload: dict[str, Any],
        correlation_id: str | None = None,
    ) -> None:
        lasp_id = self._runtime_to_lasp.get(runtime_instance_id)
        rec = self._sessions.get(lasp_id) if lasp_id else None
        if rec is None or lasp_id is None:
            return

        if event_type in ("agent.task.started", "llm.request.started", "tool.call.started"):
            await self._publish_runtime_frames(
                rec, state="executing", on_accept=(
                    lambda: self._last_lifecycle_emitted.pop(lasp_id, None)
                ) if event_type == "agent.task.started" else None,
            )
            return

        if event_type == "agent.lifecycle.message":
            fmsg_obj = payload.get("frontend_message")
            text = str((fmsg_obj.get("text") if isinstance(fmsg_obj, dict) else None) or "").strip()
            if text:
                raw_fmt = (
                    (fmsg_obj.get("text_format") if isinstance(fmsg_obj, dict) else None)
                    or payload.get("text_format")
                )
                norm_fmt = _normalize_lasp_text_format(raw_fmt, default="markdown")
                def accepted_message() -> None:
                    self._pending_assistant_text[lasp_id] = None
                    self._pending_assistant_text_format[lasp_id] = None
                    self._last_lifecycle_emitted[lasp_id] = (text, norm_fmt)
                assistant_atts: list[dict[str, Any]] = []
                upload_fn = getattr(self._bridge, "upload_local_media_from_text", None)
                if callable(upload_fn) and self._active_origin:
                    assistant_atts = await upload_fn(
                        text,
                        hub_origin=self._active_origin,
                        api_key=self._active_api_key,
                        instance_id=lasp_id,
                        epoch=rec.epoch,
                    )
                event_payload: dict[str, Any] = {
                    "kind": "assistant_message",
                    "source": "agent",
                    "content": text,
                    "text_format": norm_fmt,
                }
                if assistant_atts:
                    event_payload["attachments"] = assistant_atts
                await self._publish_runtime_frames(
                    rec, on_accept=accepted_message, event=event_payload,
                )
            return

        if event_type == "agent.assistant.message.received":
            tool_count = int(payload.get("tool_use_count") or 0)
            # 仅人类回合内才暂存无工具步骤的纯文本；LACP / 子 Agent 等非人类回合绝不泄漏普通文本到 LASP
            if tool_count == 0 and self._is_human_turn_active(lasp_id):
                text = str(payload.get("text") or "").strip()
                if text:
                    fmsg_obj = payload.get("frontend_message")
                    raw_fmt = (
                        (fmsg_obj.get("text_format") if isinstance(fmsg_obj, dict) else None)
                        or payload.get("text_format")
                    )
                    self._pending_assistant_text[lasp_id] = text
                    self._pending_assistant_text_format[lasp_id] = _normalize_lasp_text_format(
                        raw_fmt,
                        default="markdown",
                    )
            else:
                self._pending_assistant_text[lasp_id] = None
                self._pending_assistant_text_format[lasp_id] = None
            return

        if event_type == "agent.interaction.requested":
            iid = str(payload.get("interaction_id") or correlation_id or f"int-{uuid.uuid4().hex[:8]}")
            questions, legacy_options, allow_skip = normalize_interaction_request_structure(
                {
                    **payload,
                    "allow_skip": bool(payload.get("allow_skip", False)),
                }
            )
            q_obj = payload.get("question")
            prompt = str(
                (q_obj.get("text") if isinstance(q_obj, dict) else q_obj)
                or payload.get("prompt")
                or (questions[0].prompt if questions else "")
            ).strip()
            prompt_fmt = _normalize_lasp_text_format(
                (q_obj.get("text_format") if isinstance(q_obj, dict) else None) or payload.get("text_format"),
                default="markdown",
            )
            has_options = any(bool(q.options) for q in questions) or bool(legacy_options)
            if not has_options:
                # message_user(action="request_response", options=[]) 仅触发系统内部轮次暂停；
                # 未提供选项时不视作 LASP 确认询问卡，暂存正文待停靠点（如 agent.task.paused）上行普通助手回复。
                self._pending_assistant_text[lasp_id] = prompt or None
                self._pending_assistant_text_format[lasp_id] = prompt_fmt if prompt else None
                return

            def accepted_interaction() -> None:
                self._pending_assistant_text[lasp_id] = None
                self._pending_assistant_text_format[lasp_id] = None
                self._pending_interaction_id[lasp_id] = iid
                self._pending_interaction_meta[lasp_id] = {
                    "interaction_id": iid, "questions": questions, "allow_skip": allow_skip,
                }
            await self._publish_runtime_frames(
                rec, state="waiting_interaction", on_accept=accepted_interaction, event={
                    "kind": "interaction_request",
                    "interaction_id": iid,
                    "subtype": str(payload.get("subtype") or "question"),
                    "prompt": prompt,
                    "text_format": prompt_fmt,
                    "allow_skip": allow_skip,
                    "timeout_seconds": -1,
                    "options": list(legacy_options),
                    "questions": [q.to_dict() for q in questions],
                },
            )
            return

        if event_type in ("agent.task.paused", "agent.task.completed", "agent.task.failed"):
            payload_agent_id = str(payload.get("agent_instance_id") or "").strip()
            parent_agent_id = str(payload.get("parent_agent_instance_id") or "").strip()
            # 仅允许当前受 LASP 监管 Scene 的根 Agent 自身事件推进会话生命周期；子 Agent 事件（即使携带相同 stream/metadata）不得误触根会话。
            if (
                (payload_agent_id and payload_agent_id != rec.runtime_instance_id)
                or parent_agent_id
                or payload.get("is_root_agent") is False
            ):
                return
            last_lifecycle = self._last_lifecycle_emitted.get(lasp_id)
            completion_source = str(payload.get("completion_source") or "").strip()
            # 桌面手动「结束当前任务」(user_action) 与根 Agent 主动调 end_task (agent_lifecycle_tool)
            # 都会在 Runtime 结束 Scene 任务并重置根实例，因此必须统一推进 epoch/清空标题历史并上报 Hub。
            if (
                event_type == "agent.task.completed"
                and completion_source in ("user_action", "agent_lifecycle_tool")
            ):
                self._last_lifecycle_emitted.pop(lasp_id, None)
                self._pending_assistant_text.pop(lasp_id, None)
                self._pending_assistant_text_format.pop(lasp_id, None)
                self._human_turn_pending_count[lasp_id] = 0
                if rec.scene_id in self._suppress_manual_complete_scenes:
                    return
                try:
                    reset_result = await self._submit_persist(
                        "reset",
                        (rec, {"clear_nickname": True}, {"root_agent_instance_id": rec.runtime_instance_id}),
                        wait=True,
                    )
                except LaspRpcError:
                    return
                await self._dispatch_uplink(
                    {
                        "type": "instance.reset_completed",
                        "instance_id": lasp_id,
                        "epoch": int(reset_result["new_epoch"]),
                        "previous_epoch": int(reset_result["previous_epoch"]),
                        "new_epoch": int(reset_result["new_epoch"]),
                        "state": "idle_empty",
                        "clear_nickname": True,
                        "reason": completion_source,
                        "timestamp": _utc_now_iso(),
                    }
                )
                return

            human_active = self._is_human_turn_active(lasp_id)
            pending_text = self._pending_assistant_text.get(lasp_id)
            pending_fmt = self._pending_assistant_text_format.get(lasp_id)
            # 仅人类回合内才允许从 frontend_messages 兜底提取助手回复，防止非人类回合泄漏内部文本
            if (
                not pending_text
                and human_active
                and event_type in ("agent.task.paused", "agent.task.completed")
                and not self._pending_interaction_id.get(lasp_id)
            ):
                for fmsg in (payload.get("frontend_messages") or ()):
                    if isinstance(fmsg, dict) and str(fmsg.get("text") or "").strip():
                        cand_text = str(fmsg["text"]).strip()
                        cand_fmt = _normalize_lasp_text_format(
                            fmsg.get("text_format"),
                            default="markdown",
                        )
                        if last_lifecycle == (cand_text, cand_fmt):
                            continue
                        pending_text = cand_text
                        pending_fmt = cand_fmt
                        break
            event = None
            if pending_text:
                assistant_atts: list[dict[str, Any]] = []
                upload_fn = getattr(self._bridge, "upload_local_media_from_text", None)
                if callable(upload_fn) and self._active_origin:
                    assistant_atts = await upload_fn(
                        pending_text,
                        hub_origin=self._active_origin,
                        api_key=self._active_api_key,
                        instance_id=lasp_id,
                        epoch=rec.epoch,
                    )
                event = {
                    "kind": "assistant_message", "source": "agent", "content": pending_text,
                    "text_format": _normalize_lasp_text_format(pending_fmt, default="markdown"),
                }
                if assistant_atts:
                    event["attachments"] = assistant_atts
            elif event_type == "agent.task.failed" and human_active and payload.get("failure_message"):
                event = {
                    "kind": "assistant_message", "source": "agent", "content": f"[执行异常] {payload['failure_message']}",
                    "text_format": "plain_text",
                }

            # Probe outside ledger and state locks; use its established unknown fallback on timeout.
            try:
                async with asyncio.timeout(_RUNTIME_ADMISSION_TIMEOUT_SECONDS):
                    pending_human = await self._bridge.has_pending_human_messages(runtime_instance_id)
            except TimeoutError:
                pending_human = None
            def accepted_dock() -> None:
                self._last_lifecycle_emitted.pop(lasp_id, None)
                self._pending_assistant_text.pop(lasp_id, None)
                self._pending_assistant_text_format.pop(lasp_id, None)
                current_count = self._human_turn_pending_count.get(lasp_id, 0)
                self._human_turn_pending_count[lasp_id] = (
                    0 if pending_human is False else max(int(bool(pending_human)), current_count - 1)
                )
            await self._publish_runtime_frames(
                rec, event=event, on_accept=accepted_dock,
                state="waiting_interaction" if self._pending_interaction_id.get(lasp_id) else "waiting_input",
            )

    # ── Status & Settings API Helpers ─────────────────────────────

    async def get_settings(self, *, expose_secret: bool = False) -> dict[str, Any]:
        settings = await monitored_to_thread(
            self._settings_repository.get_settings,
            caller="lasp_client",
            operation="get_settings",
            pool=BlockingPool.DB_CORE,
        )
        return settings.to_dict(expose_secret=expose_secret)

    async def update_settings(
        self,
        *,
        enabled: bool,
        use_local_hub: bool,
        registry_url: str,
        api_key: str | None = None,
    ) -> dict[str, Any]:
        def _save() -> LaspClientSettings:
            current = self._settings_repository.get_settings()
            next_key = current.api_key if api_key is None else api_key.strip()
            clean_url = registry_url.strip()
            if not use_local_hub and clean_url:
                clean_url = _validate_registry_origin(clean_url)
            return self._settings_repository.save_settings(
                LaspClientSettings(
                    enabled=enabled,
                    use_local_hub=use_local_hub,
                    registry_url=clean_url,
                    api_key=next_key,
                    client_id=current.client_id,
                )
            )

        saved = await monitored_to_thread(
            _save,
            caller="lasp_client",
            operation="save_settings",
            pool=BlockingPool.DB_CORE,
        )
        self.notify_settings_changed()
        return saved.to_dict(expose_secret=False)

    async def get_status(self) -> LaspClientStatus:
        settings = await monitored_to_thread(
            self._settings_repository.get_settings,
            caller="lasp_client",
            operation="get_status.settings",
            pool=BlockingPool.DB_CORE,
        )
        agents = await self._bridge.list_exposed_agents()
        effective_url = (
            f"http://127.0.0.1:{int(self._local_port_accessor())}"
            if settings.use_local_hub or not settings.registry_url
            else settings.registry_url
        )
        return LaspClientStatus(
            enabled=settings.enabled,
            use_local_hub=settings.use_local_hub,
            running=self._running,
            connected=self._ws is not None,
            client_id=settings.client_id,
            registry_url=effective_url,
            ws_endpoint=self._last_ws_endpoint,
            last_error=self._last_error,
            last_connected_at=self._last_connected_at,
            last_disconnected_at=self._last_disconnected_at,
            reconnect_attempt=self._reconnect_attempt,
            managed_count=len(self._sessions),
            exposed_agent_count=len(agents),
            desktop_connected=self._desktop_bridge.is_connected,
        )
