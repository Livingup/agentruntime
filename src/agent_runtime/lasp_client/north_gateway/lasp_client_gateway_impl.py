# -*- coding: utf-8 -*-
"""LASP Client 北向网关实现。"""
from __future__ import annotations

import asyncio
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

    def open_desktop_bridge_session(self) -> tuple[str, asyncio.Queue[dict[str, Any] | None]]:
        return self._client.desktop_bridge.open_session()

    def close_desktop_bridge_session(self, session_id: str) -> None:
        self._client.desktop_bridge.close_session(session_id)

    def acknowledge_desktop_command(
        self,
        command_id: str,
        *,
        success: bool,
        result: dict[str, Any] | None = None,
        error_code: str | None = None,
        message: str | None = None,
    ) -> bool:
        return self._client.desktop_bridge.acknowledge_command(
            command_id,
            success=success,
            result=result,
            error_code=error_code,
            message=message,
        )
