# -*- coding: utf-8 -*-
"""LASP 注册中心模块运行期配置。"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class LaspHubConfig:
    enabled: bool = True
    data_dir: str = "~/.spread-ai/lasp-hub"
    global_stream_id: str = "lasp-hub-global"
    heartbeat_interval_seconds: float = 20.0
    heartbeat_timeout_seconds: float = 60.0
    request_timeout_seconds: float = 30.0
    shard_max_bytes: int = 32 * 1024 * 1024
    retention_max_shards: int = 8
    max_attachments_per_message: int = 4
    max_attachment_total_bytes: int = 2 * 1024 * 1024
    router_max_tool_rounds: int = 8
    router_context_window_messages: int = 24
    router_active_preview_instances: int = 5
    router_active_preview_messages_per_instance: int = 6
    router_active_preview_message_max_chars: int = 400
    router_active_preview_total_chars: int = 10_000
    max_pending_dispatches: int = 1024

    def __post_init__(self) -> None:
        if type(self.max_pending_dispatches) is not int or self.max_pending_dispatches < 1:
            raise ValueError("lasp_hub.max_pending_dispatches must be a positive integer")
