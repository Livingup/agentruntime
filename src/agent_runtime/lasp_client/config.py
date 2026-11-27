# -*- coding: utf-8 -*-
"""LASP Client 运行期配置。"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class LaspClientConfig:
    enabled: bool = True
    registry_url: str = ""
    api_key: str | None = None
    data_dir: str = "~/.spread-ai/lasp-client"
    client_id: str | None = None
    client_type: str = "spread-ai"
    connect_timeout_seconds: float = 10.0
    request_timeout_seconds: float = 10.0
    reconnect_initial_delay_seconds: float = 1.0
    reconnect_max_delay_seconds: float = 30.0
    heartbeat_interval_seconds: float = 20.0
