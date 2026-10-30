# -*- coding: utf-8 -*-
"""pythonsdk CancellationToken 与 agentruntime 取消检查机制的桥接适配器。"""
from __future__ import annotations

import asyncio
from typing import Callable

from pythonsdk import CancellationToken

CancellationChecker = Callable[[], bool]


class CancellationBridge:
    """负责将 cancellation_checker 转换为 pythonsdk CancellationToken，并提供周期检测同步。"""

    def __init__(
        self,
        cancellation_checker: CancellationChecker | None = None,
        poll_interval_seconds: float = 0.5,
    ) -> None:
        self._cancellation_checker = cancellation_checker
        self._poll_interval = poll_interval_seconds
        self._token = CancellationToken()
        self._watchdog_task: asyncio.Task[None] | None = None

        if self._cancellation_checker is not None and self._cancellation_checker():
            self._token.cancel("LLM request already cancelled before start.")

    @property
    def token(self) -> CancellationToken:
        return self._token

    def start_watchdog(self) -> None:
        """启动后台轻量检测任务，若 checker 变为 True 则调用 cancel() 唤醒底层中断。"""
        if self._cancellation_checker is None or self._token.is_cancelled:
            return

        async def _watch() -> None:
            checker = self._cancellation_checker
            assert checker is not None
            while not self._token.is_cancelled:
                await asyncio.sleep(self._poll_interval)
                if checker():
                    self._token.cancel("LLM request cancelled by cancellation_checker.")
                    break

        self._watchdog_task = asyncio.create_task(_watch())

    def stop_watchdog(self) -> None:
        """停止后台检测任务。"""
        if self._watchdog_task is not None and not self._watchdog_task.done():
            self._watchdog_task.cancel()
            self._watchdog_task = None

    def check_and_cancel_if_needed(self) -> None:
        """同步检查一次。"""
        if (
            self._cancellation_checker is not None
            and not self._token.is_cancelled
            and self._cancellation_checker()
        ):
            self._token.cancel("LLM request cancelled by cancellation_checker.")
