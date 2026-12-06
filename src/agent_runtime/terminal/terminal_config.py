from __future__ import annotations

import ctypes
from dataclasses import dataclass, field
from functools import lru_cache
import os


def _detect_total_physical_ram_gib() -> float:
    """读取本机物理总内存（GiB）；探测失败时返回安全默认值 16.0 GiB。"""
    if os.name == "nt":
        try:
            class _MEMORYSTATUSEX(ctypes.Structure):
                _fields_ = [
                    ("dwLength", ctypes.c_ulong),
                    ("dwMemoryLoad", ctypes.c_ulong),
                    ("ullTotalPhys", ctypes.c_ulonglong),
                    ("ullAvailPhys", ctypes.c_ulonglong),
                    ("ullTotalPageFile", ctypes.c_ulonglong),
                    ("ullAvailPageFile", ctypes.c_ulonglong),
                    ("ullTotalVirtual", ctypes.c_ulonglong),
                    ("ullAvailVirtual", ctypes.c_ulonglong),
                    ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
                ]

            stat = _MEMORYSTATUSEX()
            stat.dwLength = ctypes.sizeof(_MEMORYSTATUSEX)
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            if kernel32.GlobalMemoryStatusEx(ctypes.byref(stat)) and stat.ullTotalPhys > 0:
                return stat.ullTotalPhys / (1024 ** 3)
        except Exception:
            pass
    elif hasattr(os, "sysconf"):
        try:
            page_size = os.sysconf("SC_PAGE_SIZE")
            phys_pages = os.sysconf("SC_PHYS_PAGES")
            if isinstance(page_size, int) and isinstance(phys_pages, int) and page_size > 0 and phys_pages > 0:
                return (page_size * phys_pages) / (1024 ** 3)
        except (OSError, ValueError):
            pass
    try:
        import psutil  # type: ignore[import-not-found]

        total = psutil.virtual_memory().total
        if total > 0:
            return total / (1024 ** 3)
    except Exception:
        pass
    return 16.0


@lru_cache(maxsize=1)
def detect_hardware_terminal_limits() -> tuple[int, int, int]:
    """进程期计算一次默认终端配额：(max_live_terminals, max_live_terminals_per_agent, max_concurrent_commands)。"""
    ram_gib = _detect_total_physical_ram_gib()
    cpu_count = os.cpu_count() or 4
    max_live = max(8, min(48, int(ram_gib * 1.25)))
    per_agent = max(4, min(16, max_live // 3))
    max_concurrent = min(max_live, max(8, min(24, cpu_count * 3)))
    return max_live, per_agent, max_concurrent


def default_max_live_terminals() -> int:
    return detect_hardware_terminal_limits()[0]


def default_max_live_terminals_per_agent() -> int:
    return detect_hardware_terminal_limits()[1]


def default_max_concurrent_commands() -> int:
    return detect_hardware_terminal_limits()[2]


@dataclass(frozen=True, slots=True)
class TerminalConfig:
    data_dir: str = "~/.spread-ai/terminal"
    default_shell: str | None = None
    # REST/attach tail 单次最大字符数（与前端 LATEST_TERMINAL_OUTPUT_CHAR_LIMIT 对齐）。
    max_output_chars_per_read: int = 100_000
    # Runtime 同时 live terminal（已挂载 PTY/ConPTY runtime）硬上限；默认按总物理内存动态计算。
    max_live_terminals: int = field(default_factory=default_max_live_terminals)
    # 同一 agent_instance_id 同时 live terminal 上限；默认 clamp(max_live // 3, 4, 16)。
    max_live_terminals_per_agent: int = field(default_factory=default_max_live_terminals_per_agent)
    # 全局并发执行命令上限；默认 min(max_live, clamp(cpu_count * 3, 8, 24))。
    max_concurrent_commands: int = field(default_factory=default_max_concurrent_commands)
    # 命令并发满槽位时短等待时间（秒）；超时未空出槽位则快速拒绝。
    command_concurrency_wait_seconds: float = 3.0
    # 空闲已挂载物理 PTY 自动回收阈值（秒）与后台扫描间隔（秒）；保留逻辑 terminal_id 与输出。
    idle_reap_seconds: float = 600.0
    idle_reap_interval_seconds: float = 60.0
    # 命令结束时持久化到 SQLite 的尾部输出最大行数快照。
    output_snapshot_max_lines: int = 500
    # 输出 coalesce 时间窗（毫秒）；用于降低 SSE 事件与 ring 写入开销。
    output_coalesce_interval_ms: int = 50
    # 单 session 待合并输出达到该字符数时立即 flush。
    output_coalesce_max_chars: int = 16_384
    # 单 session 待合并原始 chunk 数达到该值时立即 flush。
    output_coalesce_max_chunks: int = 32
    # 兼容旧字段：映射到 max_chars（若 YAML 仍写 max_bytes）。
    output_coalesce_max_bytes: int = 16_384
    # 进程内 TerminalOutputRing：按 terminal_id 保留最近 tail。
    output_ring_max_chunks: int = 1000
    output_ring_max_chars: int = 100_000
    # 输出日志 SQLite pending 全局字节水位；None 表示不启用额外字节背压。
    output_pending_high_water_bytes: int | None = None
    output_pending_low_water_bytes: int | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.data_dir, str) or not self.data_dir.strip():
            raise ValueError("terminal.data_dir 不能为空。")
        if self.default_shell is not None and not self.default_shell.strip():
            raise ValueError("terminal.default_shell 不能为空白字符串。")
        if self.max_output_chars_per_read < 1000:
            raise ValueError("terminal.max_output_chars_per_read 不能小于 1000。")
        if self.max_live_terminals < 1:
            raise ValueError("terminal.max_live_terminals 不能小于 1。")
        if self.max_live_terminals_per_agent < 1:
            raise ValueError("terminal.max_live_terminals_per_agent 不能小于 1。")
        if self.max_live_terminals_per_agent > self.max_live_terminals:
            raise ValueError("terminal.max_live_terminals_per_agent 不能大于 max_live_terminals。")
        if self.max_concurrent_commands < 1:
            raise ValueError("terminal.max_concurrent_commands 不能小于 1。")
        if self.command_concurrency_wait_seconds < 0:
            raise ValueError("terminal.command_concurrency_wait_seconds 不能为负数。")
        if self.idle_reap_seconds <= 0:
            raise ValueError("terminal.idle_reap_seconds 必须大于 0。")
        if self.idle_reap_interval_seconds <= 0:
            raise ValueError("terminal.idle_reap_interval_seconds 必须大于 0。")
        if self.output_snapshot_max_lines < 1:
            raise ValueError("terminal.output_snapshot_max_lines 不能小于 1。")
        if self.output_coalesce_interval_ms < 0:
            raise ValueError("terminal.output_coalesce_interval_ms 不能为负数。")
        if self.output_coalesce_max_chars < 1 and self.output_coalesce_max_bytes < 1:
            raise ValueError("terminal.output_coalesce_max_chars 不能小于 1。")
        if self.output_coalesce_max_chunks < 1:
            raise ValueError("terminal.output_coalesce_max_chunks 不能小于 1。")
        if self.output_ring_max_chunks < 1:
            raise ValueError("terminal.output_ring_max_chunks 不能小于 1。")
        if self.output_ring_max_chars < 1000:
            raise ValueError("terminal.output_ring_max_chars 不能小于 1000。")
        if self.output_pending_high_water_bytes is not None and self.output_pending_high_water_bytes < 1:
            raise ValueError("terminal.output_pending_high_water_bytes 必须大于 0 或为 None。")
        if self.output_pending_low_water_bytes is not None and self.output_pending_low_water_bytes < 0:
            raise ValueError("terminal.output_pending_low_water_bytes 不能为负数。")
        if (
            self.output_pending_high_water_bytes is not None
            and self.output_pending_low_water_bytes is not None
            and self.output_pending_low_water_bytes >= self.output_pending_high_water_bytes
        ):
            raise ValueError("terminal.output_pending_low_water_bytes 必须小于 high_water_bytes。")
