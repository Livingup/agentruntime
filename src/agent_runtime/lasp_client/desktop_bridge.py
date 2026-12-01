# -*- coding: utf-8 -*-
"""LASP Client 到 Electron 桌面主进程的持久化 SSE 控制桥。"""
from __future__ import annotations

import asyncio
import logging
import uuid
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from agent_runtime.infrastructure.runtime_resource_stages import (
    LASP_DESKTOP_ACTIONS,
    LASP_DESKTOP_OUTCOMES,
    ResourceStage,
    observe_stage,
)
from agent_runtime.lasp_hub.lasp_hub_service import LaspRpcError

logger = logging.getLogger(__name__)

DEFAULT_DESKTOP_COMMAND_TIMEOUT_SECONDS = 22.0


@dataclass(slots=True)
class _PendingDesktopCommand:
    command_id: str
    action: str
    session_id: str
    loop: asyncio.AbstractEventLoop
    future: asyncio.Future[dict[str, Any]]


@dataclass(slots=True)
class _DesktopSessionEntry:
    session_id: str
    queue: asyncio.Queue[dict[str, Any] | None]
    loop: asyncio.AbstractEventLoop


DesktopCommandExecutor = Callable[[str, dict[str, Any]], Awaitable[dict[str, Any]]]


class LaspDesktopBridge:
    """管理 Electron 桌面端控制流连接，并将 LASP 会话命令 RPC 路由到前端执行模块。"""

    def __init__(self) -> None:
        self._sessions: dict[str, _DesktopSessionEntry] = {}
        self._latest_session_id: str | None = None
        self._pending: dict[str, _PendingDesktopCommand] = {}
        self._test_executor: DesktopCommandExecutor | None = None
        self._diag: Counter[str] = Counter()

    def perf_snapshot(self) -> dict[str, int]:
        """O(1) pure-memory snapshot for LaspClientPerfProbe (zero paths/IDs/payloads)."""
        snap: dict[str, int] = {
            "desktop_command_inflight": len(self._pending),
        }
        for action in LASP_DESKTOP_ACTIONS:
            snap[f"desktop_commands_total.{action}"] = int(self._diag.get(f"desktop_commands_total.{action}", 0))
        for outcome in LASP_DESKTOP_OUTCOMES:
            snap[f"desktop_command_outcomes.{outcome}"] = int(self._diag.get(f"desktop_command_outcomes.{outcome}", 0))
        return snap

    def _record_command_metric(self, action: str, outcome: str) -> None:
        safe_action = action if action in LASP_DESKTOP_ACTIONS else "other"
        safe_outcome = outcome if outcome in LASP_DESKTOP_OUTCOMES else "error"
        self._diag[f"desktop_commands_total.{safe_action}"] += 1
        self._diag[f"desktop_command_outcomes.{safe_outcome}"] += 1

    @property
    def is_connected(self) -> bool:
        if self._test_executor is not None:
            return True
        return bool(self._latest_session_id and self._latest_session_id in self._sessions)

    def set_test_executor(self, executor: DesktopCommandExecutor | None) -> None:
        """仅供自动化测试注入同步/异步桌面前端模拟执行器。"""
        self._test_executor = executor

    @staticmethod
    def _enqueue_on_session(
        entry: _DesktopSessionEntry,
        frame: dict[str, Any] | None,
        *,
        fail_future_on_full: asyncio.Future[dict[str, Any]] | None = None,
    ) -> None:
        def _put() -> None:
            try:
                entry.queue.put_nowait(frame)
            except asyncio.QueueFull:
                if frame is not None and fail_future_on_full is not None and not fail_future_on_full.done():
                    fail_future_on_full.set_exception(
                        LaspRpcError("FRONTEND_BUSY", "Spread AI 桌面端控制队列已满，请稍后重试。")
                    )

        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is entry.loop:
            try:
                entry.queue.put_nowait(frame)
            except asyncio.QueueFull:
                if frame is None:
                    return
                raise LaspRpcError("FRONTEND_BUSY", "Spread AI 桌面端控制队列已满，请稍后重试。") from None
        elif not entry.loop.is_closed():
            entry.loop.call_soon_threadsafe(_put)

    def open_session(self) -> tuple[str, asyncio.Queue[dict[str, Any] | None]]:
        session_id = f"lasp-desktop-{uuid.uuid4().hex[:10]}"
        queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue(maxsize=256)
        loop = asyncio.get_running_loop()
        entry = _DesktopSessionEntry(session_id=session_id, queue=queue, loop=loop)
        # 新连接取代旧悬挂连接，避免重连窗口期继续把指令发给已断掉的 SSE 句柄
        stale_ids = list(self._sessions.keys())
        self._sessions[session_id] = entry
        self._latest_session_id = session_id
        for stale_id in stale_ids:
            self._close_session_internal(stale_id, reason="superseded")
        queue.put_nowait(
            {
                "event": "bridge.hello",
                "data": {"bridge_session_id": session_id},
            }
        )
        return session_id, queue

    def close_session(self, session_id: str) -> None:
        self._close_session_internal(session_id, reason="closed")

    def close_all(self) -> None:
        for session_id in list(self._sessions.keys()):
            self._close_session_internal(session_id, reason="stopped")

    def _close_session_internal(self, session_id: str, *, reason: str) -> None:
        session_entry = self._sessions.pop(session_id, None)
        if self._latest_session_id == session_id:
            self._latest_session_id = next(reversed(self._sessions), None)
        if session_entry is not None:
            self._enqueue_on_session(session_entry, None)
        for cmd_id, pending in list(self._pending.items()):
            if pending.session_id == session_id:
                self._pending.pop(cmd_id, None)
                exc = LaspRpcError(
                    "FRONTEND_NOT_AVAILABLE",
                    f"Spread AI 桌面端控制通道已断开（{reason}），无法完成前端会话操作。",
                )
                def _fail(p: _PendingDesktopCommand = pending, err: Exception = exc) -> None:
                    if not p.future.done():
                        p.future.set_exception(err)

                try:
                    running = asyncio.get_running_loop()
                except RuntimeError:
                    running = None
                if running is pending.loop:
                    _fail()
                elif not pending.loop.is_closed():
                    pending.loop.call_soon_threadsafe(_fail)

    async def send_command(
        self,
        action: str,
        payload: dict[str, Any],
        *,
        timeout_seconds: float = DEFAULT_DESKTOP_COMMAND_TIMEOUT_SECONDS,
    ) -> dict[str, Any]:
        budget = float(timeout_seconds)
        if budget <= 0.0:
            self._record_command_metric(action, "expired")
            raise LaspRpcError(
                "FRONTEND_TIMEOUT",
                f"桌面端指令 `{action}` 在下发前已超出共享截止时间。",
            )

        with observe_stage(ResourceStage.LASP_DESKTOP_COMMAND_WAIT):
            if self._test_executor is not None:
                try:
                    res = await asyncio.wait_for(self._test_executor(action, dict(payload)), timeout=budget)
                    self._record_command_metric(action, "ok")
                    return res
                except asyncio.TimeoutError as exc:
                    self._record_command_metric(action, "timeout")
                    raise LaspRpcError(
                        "FRONTEND_TIMEOUT",
                        f"等待 Spread AI 前端执行 `{action}` 超时。",
                    ) from exc
                except LaspRpcError as exc:
                    self._record_command_metric(action, "timeout" if exc.error_code == "FRONTEND_TIMEOUT" else "error")
                    raise
                except Exception:
                    self._record_command_metric(action, "error")
                    raise

            session_id = self._latest_session_id
            session_entry = self._sessions.get(session_id) if session_id else None
            if session_id is None or session_entry is None:
                self._record_command_metric(action, "offline")
                raise LaspRpcError(
                    "FRONTEND_NOT_AVAILABLE",
                    "Spread AI Electron 桌面端未运行或尚未完成登录，无法通过前端窗口创建或控制会话。",
                )

            command_id = f"lasp-cmd-{uuid.uuid4().hex[:12]}"
            loop = asyncio.get_running_loop()
            future: asyncio.Future[dict[str, Any]] = loop.create_future()
            self._pending[command_id] = _PendingDesktopCommand(
                command_id=command_id,
                action=action,
                session_id=session_id,
                loop=loop,
                future=future,
            )
            try:
                frame = {
                    "event": "desktop.command",
                    "data": {
                        "command_id": command_id,
                        "action": action,
                        "payload": payload,
                        "timeout_ms": max(1, int(budget * 1000)),
                    },
                }
                self._enqueue_on_session(session_entry, frame, fail_future_on_full=future)
                ack = await asyncio.wait_for(future, timeout=budget)
            except asyncio.TimeoutError as exc:
                self._record_command_metric(action, "timeout")
                raise LaspRpcError(
                    "FRONTEND_TIMEOUT",
                    f"等待 Spread AI 前端执行 `{action}` 超时。",
                ) from exc
            except LaspRpcError as exc:
                self._record_command_metric(
                    action,
                    "busy" if exc.error_code == "FRONTEND_BUSY" else (
                        "offline" if exc.error_code == "FRONTEND_NOT_AVAILABLE" else "error"
                    ),
                )
                raise
            finally:
                self._pending.pop(command_id, None)

            if not bool(ack.get("success", False)):
                err_code = str(ack.get("error_code") or "FRONTEND_COMMAND_FAILED")
                self._record_command_metric(
                    action,
                    "timeout" if err_code == "FRONTEND_TIMEOUT" else "error",
                )
                raise LaspRpcError(
                    err_code,
                    str(ack.get("message") or f"前端执行 `{action}` 失败。"),
                )
            self._record_command_metric(action, "ok")
            result = ack.get("result")
            return dict(result) if isinstance(result, dict) else {}

    def acknowledge_command(
        self,
        command_id: str,
        *,
        success: bool,
        result: dict[str, Any] | None = None,
        error_code: str | None = None,
        message: str | None = None,
    ) -> bool:
        entry = self._pending.get(command_id)
        if entry is None:
            return False
        payload = {
            "success": bool(success),
            "result": result or {},
            "error_code": error_code,
            "message": message,
        }

        def _resolve() -> None:
            if not entry.future.done():
                entry.future.set_result(payload)

        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is entry.loop:
            _resolve()
        elif not entry.loop.is_closed():
            entry.loop.call_soon_threadsafe(_resolve)
        return True
