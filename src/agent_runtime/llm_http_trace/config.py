# -*- coding: utf-8 -*-
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class LlmHttpTraceConfig:
    enabled: bool = True
    data_dir: str = "~/.spread-ai/llm-http-traces"
    shard_max_bytes: int = 256 * 1024**2
    high_watermark_bytes: int = 5 * 1024**3
    low_watermark_bytes: int = 4 * 1024**3
    retention_days: int | None = 14

    def __post_init__(self) -> None:
        if not isinstance(self.data_dir, str) or not self.data_dir.strip():
            raise ValueError("llm_http_trace.data_dir 不能为空。")
        for name in ("shard_max_bytes", "high_watermark_bytes", "low_watermark_bytes"):
            value = getattr(self, name)
            if type(value) is not int or value <= 0:
                raise ValueError(f"llm_http_trace.{name} must be a positive integer.")
        if self.low_watermark_bytes >= self.high_watermark_bytes:
            raise ValueError("llm_http_trace.low_watermark_bytes must be below high_watermark_bytes.")
        if self.retention_days is not None and (type(self.retention_days) is not int or self.retention_days < 1):
            raise ValueError("llm_http_trace.retention_days must be null or a positive integer.")
