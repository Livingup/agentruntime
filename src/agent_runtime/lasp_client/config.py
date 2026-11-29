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
    # F1：未 ACK 上行事件内存缓冲上限（按实例条数 + 全局字节双预算）与 WAL 压缩阈值
    max_memory_buffered_events_per_instance: int = 1000
    max_memory_buffered_bytes: int = 16 * 1024 * 1024
    wal_compaction_threshold_records: int = 500
    # F2：下行帧在途并发上限与上行发送队列容量
    max_inbound_inflight: int = 32
    uplink_queue_maxsize: int = 2048
