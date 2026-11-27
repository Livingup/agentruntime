# -*- coding: utf-8 -*-
"""LASP Client 北向网关实现。"""
from __future__ import annotations

from typing import Any

from agent_runtime.lasp_client.client import LaspClient
from agent_runtime.lasp_client.models import LaspClientStatus


class LaspClientGatewayImpl:
    def __init__(self, client: LaspClient) -> None:
        self._client = client

    async def get_status(self) -> LaspClientStatus:
        return await self._client.get_status()

    async def get_settings(self, *, expose_secret: bool = False) -> dict[str, Any]:
        return await self._client.get_settings(expose_secret=expose_secret)

    async def update_settings(
        self,
        *,
        enabled: bool,
        use_local_hub: bool,
        registry_url: str,
        api_key: str | None = None,
    ) -> dict[str, Any]:
        return await self._client.update_settings(
            enabled=enabled,
            use_local_hub=use_local_hub,
            registry_url=registry_url,
            api_key=api_key,
        )

    def notify_agents_changed(self) -> None:
        self._client.notify_agents_changed()
