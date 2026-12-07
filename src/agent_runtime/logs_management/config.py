from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class LogsRetentionConfig:
    """Lifecycle & diagnostic retention thresholds for logs_management."""

    enabled: bool = True
    schedule_hour: int = 4
    schedule_minute: int = 0
    misfire_startup_delay_seconds: int = 180
    execution_state_grace_seconds: int = 24 * 60 * 60
    agent_trace_retention_days: int = 14
    agent_trace_high_watermark_bytes: int = 512 * 1024 * 1024
    agent_trace_low_watermark_bytes: int = 384 * 1024 * 1024
    loop_log_retention_days: int = 14
    loop_log_high_watermark_bytes: int = 256 * 1024 * 1024
    loop_log_low_watermark_bytes: int = 192 * 1024 * 1024
    orchestrator_log_retention_days: int = 14
    orchestrator_log_high_watermark_bytes: int = 256 * 1024 * 1024
    orchestrator_log_low_watermark_bytes: int = 192 * 1024 * 1024
    completed_queue_retention_days: int = 30
    auto_compact_enabled: bool = True
    auto_compact_min_freelist_bytes: int = 50 * 1024 * 1024
    auto_compact_min_freelist_ratio: float = 0.30

    def __post_init__(self) -> None:
        if type(self.enabled) is not bool:
            raise ValueError("logs_retention.enabled must be a boolean.")
        if type(self.auto_compact_enabled) is not bool:
            raise ValueError("logs_retention.auto_compact_enabled must be a boolean.")
        if type(self.schedule_hour) is not int or not (0 <= self.schedule_hour <= 23):
            raise ValueError("logs_retention.schedule_hour must be an int between 0 and 23.")
        if type(self.schedule_minute) is not int or not (0 <= self.schedule_minute <= 59):
            raise ValueError("logs_retention.schedule_minute must be an int between 0 and 59.")
        for name in ("misfire_startup_delay_seconds", "execution_state_grace_seconds", "auto_compact_min_freelist_bytes"):
            value = getattr(self, name)
            if type(value) is not int or value < 0:
                raise ValueError(f"logs_retention.{name} must be a non-negative integer.")
        for name in (
            "agent_trace_retention_days",
            "agent_trace_high_watermark_bytes",
            "agent_trace_low_watermark_bytes",
            "loop_log_retention_days",
            "loop_log_high_watermark_bytes",
            "loop_log_low_watermark_bytes",
            "orchestrator_log_retention_days",
            "orchestrator_log_high_watermark_bytes",
            "orchestrator_log_low_watermark_bytes",
            "completed_queue_retention_days",
        ):
            value = getattr(self, name)
            if type(value) is not int or value <= 0:
                raise ValueError(f"logs_retention.{name} must be a positive integer.")
        if self.agent_trace_low_watermark_bytes >= self.agent_trace_high_watermark_bytes:
            raise ValueError("logs_retention.agent_trace_low_watermark_bytes must be below high watermark.")
        if self.loop_log_low_watermark_bytes >= self.loop_log_high_watermark_bytes:
            raise ValueError("logs_retention.loop_log_low_watermark_bytes must be below high watermark.")
        if self.orchestrator_log_low_watermark_bytes >= self.orchestrator_log_high_watermark_bytes:
            raise ValueError("logs_retention.orchestrator_log_low_watermark_bytes must be below high watermark.")
        ratio = float(self.auto_compact_min_freelist_ratio)
        if not (0.0 < ratio <= 1.0):
            raise ValueError("logs_retention.auto_compact_min_freelist_ratio must be in (0.0, 1.0].")
