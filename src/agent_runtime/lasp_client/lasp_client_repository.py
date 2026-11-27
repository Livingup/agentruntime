# -*- coding: utf-8 -*-
"""LASP Client 存储仓储协议。"""
from __future__ import annotations

from typing import Any, Protocol

from agent_runtime.lasp_client.models import (
    LaspClientSettings,
    ManagedClientSessionRecord,
)


class LaspClientSettingsRepository(Protocol):
    def get_settings(self) -> LaspClientSettings: ...
    def save_settings(self, settings: LaspClientSettings) -> LaspClientSettings: ...


class ManagedLaspSessionRepository(Protocol):
    def load_all(self) -> tuple[list[ManagedClientSessionRecord], dict[str, list[dict[str, Any]]]]: ...
    def save_all(
        self,
        records: list[ManagedClientSessionRecord],
        buffered_events: dict[str, list[dict[str, Any]]],
    ) -> None: ...
