# -*- coding: utf-8 -*-
"""Provider 级在途与退避协调；不包含任何真实 API Key。"""
from __future__ import annotations

import asyncio
import math
import os
import threading
import time
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import timezone
from email.utils import parsedate_to_datetime
from typing import Any, Callable

from agent_runtime.infrastructure.runtime_resource_stages import ResourceStage, observe_stage

_RegisterCanceller = Callable[[Callable[[], None]], Callable[[], None] | None]
_FLAG_RECHECK_SECONDS = 0.25


def parse_retry_after_seconds(value: str | None, *, now: Callable[[], float] = time.time) -> float | None:
    """解析 Retry-After 秒数或 HTTP 日期；无效值返回 None。"""
    if value is None or not value.strip():
        return None
    normalized = value.strip()
    try:
        seconds = float(normalized)
        return max(0.0, seconds) if math.isfinite(seconds) and seconds >= 0 else None
    except ValueError:
        pass
    try:
        parsed = parsedate_to_datetime(normalized)
    except (TypeError, ValueError, OverflowError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return max(0.0, parsed.timestamp() - now())


@dataclass(frozen=True, slots=True)
class ProviderAdmissionScope:
    provider_id: str
    binding_id: str
    key_slot: str = "0"


class ProviderAdmissionOverloadedError(RuntimeError):
    """显式启用等待者上限后，新请求在真实上游调用前被背压。"""


class ProviderAdmissionTimeoutError(TimeoutError):
    """准入等待达到调用方既有 attempt deadline。"""

    def __init__(self, timeout_seconds: float) -> None:
        self.timeout_seconds = max(0.0, timeout_seconds)
        super().__init__(f"Provider admission wait exceeded attempt deadline: {self.timeout_seconds:.3f}s")


@dataclass(slots=True)
class _ProviderScopeState:
    condition: asyncio.Condition = field(default_factory=asyncio.Condition)
    inflight: int = 0
    waiting: int = 0
    cooldown_until: float = 0.0
    max_inflight: int | None = None
    max_waiters: int | None = None


class ProviderAdmissionLease:
    """一次真实上游请求的在途租约；release 幂等。"""

    def __init__(self, controller: ProviderAdmissionController, scope: ProviderAdmissionScope) -> None:
        self._controller = controller
        self.scope = scope
        self._released = False

    async def release(self) -> None:
        if self._released:
            return
        self._released = True
        await self._controller._release(self.scope)


class ProviderAdmissionController:
    """单 Runtime 主事件循环内共享的 Provider 协调器。

    默认不限制在途与等待者，只协调显式 Retry-After；配置非负上限后才启用背压。
    """

    def __init__(self, *, max_inflight: int | None = None, max_waiters: int | None = None) -> None:
        self._default_max_inflight = _normalize_limit(max_inflight)
        self._default_max_waiters = _normalize_limit(max_waiters)
        self._states: dict[ProviderAdmissionScope, _ProviderScopeState] = {}
        self._state_lock = threading.RLock()

    @classmethod
    def from_environment(cls) -> ProviderAdmissionController:
        return cls(
            max_inflight=_limit_from_environment("SPREAD_AI_LLM_PROVIDER_MAX_INFLIGHT"),
            max_waiters=_limit_from_environment("SPREAD_AI_LLM_PROVIDER_MAX_WAITERS"),
        )

    async def acquire(
        self,
        scope: ProviderAdmissionScope,
        *,
        deadline_at_epoch: float | None = None,
        cancellation_checker: Callable[[], bool] | None = None,
        register_canceller: _RegisterCanceller | None = None,
    ) -> ProviderAdmissionLease:
        with observe_stage(ResourceStage.PROVIDER_ADMISSION):
            return await self._acquire(scope, deadline_at_epoch, cancellation_checker, register_canceller)

    async def _acquire(
        self, scope: ProviderAdmissionScope, deadline_at_epoch: float | None,
        cancellation_checker: Callable[[], bool] | None, register_canceller: _RegisterCanceller | None,
    ) -> ProviderAdmissionLease:
        started_at_epoch = time.time()
        state = self._state_for(scope)
        registered = False
        granted = False
        async with state.condition:
            try:
                while True:
                    if cancellation_checker is not None and cancellation_checker():
                        raise asyncio.CancelledError
                    now_mono = time.monotonic()
                    now_epoch = time.time()
                    if deadline_at_epoch is not None and deadline_at_epoch <= now_epoch:
                        raise ProviderAdmissionTimeoutError(max(0.0, now_epoch - started_at_epoch))
                    with self._state_lock:
                        can_acquire = state.cooldown_until <= now_mono and (
                            state.max_inflight is None or state.inflight < state.max_inflight
                        )
                        if can_acquire:
                            state.inflight += 1
                            if registered:
                                state.waiting = max(0, state.waiting - 1)
                            granted = True
                            return ProviderAdmissionLease(self, scope)
                        if not registered:
                            if state.max_waiters is not None and state.waiting >= state.max_waiters:
                                raise ProviderAdmissionOverloadedError(
                                    f"Provider admission waiting capacity exceeded: waiting={state.waiting} "
                                    f"max_waiters={state.max_waiters}",
                                )
                            state.waiting += 1
                            registered = True
                        timeout: float | None = None
                        if state.cooldown_until > now_mono:
                            timeout = state.cooldown_until - now_mono
                        if deadline_at_epoch is not None:
                            deadline_timeout = max(0.0, deadline_at_epoch - now_epoch)
                            timeout = deadline_timeout if timeout is None else min(timeout, deadline_timeout)
                    if register_canceller is None and cancellation_checker is not None:
                        timeout = _FLAG_RECHECK_SECONDS if timeout is None else min(timeout, _FLAG_RECHECK_SECONDS)
                    timer = asyncio.timeout(timeout)
                    try:
                        async with timer:
                            await _wait_for_change(state.condition, register_canceller)
                    except TimeoutError:
                        if not timer.expired():
                            raise
                        # Recheck cancellation, deadline, cooldown and capacity in order.
            except BaseException:
                if registered and not granted:
                    with self._state_lock:
                        state.waiting = max(0, state.waiting - 1)
                    # Waiter admission is fail-fast. No inflight slot or cooldown changed.
                self._prune_if_idle(scope, state)
                raise

    async def report_retry_after(self, scope: ProviderAdmissionScope, retry_after_seconds: float) -> None:
        if retry_after_seconds < 0:
            return
        state = self._state_for(scope)
        async with state.condition:
            with self._state_lock:
                state.cooldown_until = max(state.cooldown_until, time.monotonic() + retry_after_seconds)
            state.condition.notify_all()

    async def _release(self, scope: ProviderAdmissionScope) -> None:
        state = self._state_for(scope)
        async with state.condition:
            with self._state_lock:
                state.inflight = max(0, state.inflight - 1)
            state.condition.notify_all()
            self._prune_if_idle(scope, state)

    def snapshot(self, *, limit: int = 20) -> dict[str, Any]:
        now = time.monotonic()
        with self._state_lock:
            scopes = []
            for scope, state in self._states.items():
                scopes.append(
                    {
                        "provider_id": scope.provider_id,
                        "binding_id": scope.binding_id,
                        "key_slot": scope.key_slot,
                        "inflight": state.inflight,
                        "waiting": state.waiting,
                        "cooldown_remaining_ms": max(0, int((state.cooldown_until - now) * 1000)),
                        "max_inflight": state.max_inflight,
                        "max_waiters": state.max_waiters,
                    }
                )
            scopes.sort(key=lambda item: (item["waiting"], item["inflight"], item["cooldown_remaining_ms"]), reverse=True)
            return {
                "default_max_inflight": self._default_max_inflight,
                "default_max_waiters": self._default_max_waiters,
                "inflight": sum(state.inflight for state in self._states.values()),
                "waiting": sum(state.waiting for state in self._states.values()),
                "scope_count": len(self._states),
                "scopes": scopes[: max(0, limit)],
            }

    def _state_for(self, scope: ProviderAdmissionScope) -> _ProviderScopeState:
        with self._state_lock:
            state = self._states.get(scope)
            if state is None:
                state = _ProviderScopeState(
                    max_inflight=self._default_max_inflight,
                    max_waiters=self._default_max_waiters,
                )
                self._states[scope] = state
            return state

    def _prune_if_idle(self, scope: ProviderAdmissionScope, state: _ProviderScopeState) -> None:
        with self._state_lock:
            if state.inflight == 0 and state.waiting == 0 and state.cooldown_until <= time.monotonic():
                if self._states.get(scope) is state:
                    self._states.pop(scope, None)


async def _wait_for_change(condition: asyncio.Condition, register: _RegisterCanceller | None) -> None:
    if register is None:
        await condition.wait()
        return
    # Target the disposable wait, never the caller task: a late cross-thread signal
    # must not cancel work performed after this admission or after a timeout.
    loop = asyncio.get_running_loop()
    wait = loop.create_task(condition.wait())
    unregister = None
    try:
        unregister = register(lambda: loop.call_soon_threadsafe(wait.cancel))
        await wait
    finally:
        if unregister is not None:
            unregister()
        if not wait.done():  # Registration itself failed before we could await the wait.
            wait.cancel()
            with suppress(asyncio.CancelledError):
                await wait


def _normalize_limit(value: int | None) -> int | None:
    if value is None or value < 0:
        return None
    return value


def _limit_from_environment(name: str) -> int | None:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return None
    try:
        return _normalize_limit(int(raw.strip()))
    except ValueError:
        return None
