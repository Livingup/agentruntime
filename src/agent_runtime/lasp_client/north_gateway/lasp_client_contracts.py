# -*- coding: utf-8 -*-
"""LASP Client 北向网关契约。"""
from __future__ import annotations

from typing import Any, Protocol

from agent_runtime.lasp_client.models import LaspClientStatus


class LaspClientGateway(Protocol):
    async def get_status(self) -> LaspClientStatus: ...
    async def get_settings(self, *, expose_secret: bool = False) -> dict[str, Any]: ...
    async def update_settings(
        self,
        *,
        enabled: bool,
        use_local_hub: bool,
        registry_url: str,
        api_key: str | None = None,
    ) -> dict[str, Any]: ...
    def notify_agents_changed(self) -> None: ...
