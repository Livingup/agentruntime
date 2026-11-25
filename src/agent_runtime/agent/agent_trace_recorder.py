# -*- coding: utf-8 -*-
"""Agent 实例执行过程 Markdown Trace 记录器。"""
from __future__ import annotations

import json
import re
import threading
from collections import OrderedDict
from dataclasses import dataclass
from agent_runtime.conversation_message.message.tool_result_output import _json_value
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable
from uuid import uuid4

from agent_runtime.conversation_message.message.models import (
    TextPart,
    ThinkingPart,
    ToolResultPart,
    ToolUsePart,
    Message, message_parts,
)
from agent_runtime.file_io import (
    AppendChannelConfig,
    AppendChannelContract,
    BackpressurePolicy,
    Durability,
    FileIoClosedError,
    FileIoFactory,
    FileIoService,
)


_TRACE_FILE_SAFE_PATTERN = re.compile(r"[^A-Za-z0-9_.-]+")
_TRACE_BUFFER_SIZE_BYTES = 64 * 1024
_TRACE_MAX_PENDING_BUFFERS = 8
_TRACE_FLUSH_INTERVAL_MS = 50
_DEFAULT_MAX_OPEN_TRACE_CHANNELS = 32


@dataclass(frozen=True, slots=True)
class AgentTraceIdentity:
    """Agent 实例 Trace 文件头所需的运行态身份信息。"""

    # 任务唯一标识。
    task_id: str

    # Agent 运行时实例唯一标识。
    instance_id: str

    # 所属线程标识。
    thread_id: str

    # 静态 Agent 定义 ID。Trace 只记录定义 ID，不记录系统提示词内容。
    agent_definition_id: str

    # 本实例对应的 trace_id，用于和运行日志关联。
    trace_id: str


class AgentTraceRecorder:
    """按 Agent 实例记录执行过程的 Markdown Trace。

    Trace 只记录 Agent 定义 ID 和对话过程详情，刻意不记录系统提示词、工具 schema、工具清单、
    API Key、请求头等敏感或冗余信息。每个 Agent 实例对应一个独立 Markdown 文件，并按 task_id 子目录归档，方便人工排障。
    写入与延迟 Markdown 格式化统一下沉到 file_io AppendChannel，避免阻塞 asyncio 事件循环或自建后台队列线程。
    """

    def __init__(
        self,
        trace_dir_accessor: Any,
        *,
        enabled: bool = False,
        file_io_service: FileIoService | None = None,
        max_open_channels: int = _DEFAULT_MAX_OPEN_TRACE_CHANNELS,
    ) -> None:
        # Trace 文件根目录访问器。默认关闭实时 .md 落盘（会话历史已由 messages_log/*.jsonl 与 llm_http_traces.db 完整保存）。
        self._trace_dir_accessor = trace_dir_accessor
        self._enabled = bool(enabled)
        self._file_io_service = file_io_service
        self._owned_file_io_service: FileIoService | None = None
        self._max_open_channels = max(1, int(max_open_channels))
        self._channels_lock = threading.Lock()
        self._channels: OrderedDict[Path, AppendChannelContract] = OrderedDict()

    def _service(self) -> FileIoService:
        if self._file_io_service is not None:
            return self._file_io_service
        with self._channels_lock:
            if self._owned_file_io_service is None or self._owned_file_io_service.is_closed:
                self._owned_file_io_service = FileIoFactory.create()
            return self._owned_file_io_service

    def _close_channel_safely(self, channel: AppendChannelContract) -> None:
        try:
            self._service().close_append_channel_sync(channel.channel_id)
        except Exception:
            pass

    def _get_or_open_channel(self, trace_path: Path, *, reset_existing: bool = False) -> AppendChannelContract:
        key = trace_path.resolve()
        evicted: list[AppendChannelContract] = []
        service = self._service()
        with self._channels_lock:
            existing = self._channels.get(key)
            if existing is not None:
                if not reset_existing:
                    self._channels.move_to_end(key)
                    return existing
                self._channels.pop(key, None)
                evicted.append(existing)
            while len(self._channels) >= self._max_open_channels:
                _, old_channel = self._channels.popitem(last=False)
                evicted.append(old_channel)

        for old_channel in evicted:
            self._close_channel_safely(old_channel)

        if reset_existing and key.exists():
            try:
                key.unlink()
            except OSError:
                pass

        channel = service.open_append_channel_sync(
            key,
            AppendChannelConfig(
                channel_id=f"agent-trace-{uuid4().hex[:12]}",
                durability=Durability.BUFFERED,
                backpressure=BackpressurePolicy.DROP_OLDEST,
                buffer_size_bytes=_TRACE_BUFFER_SIZE_BYTES,
                max_pending_buffers=_TRACE_MAX_PENDING_BUFFERS,
                flush_interval_ms=_TRACE_FLUSH_INTERVAL_MS,
                create_parents=True,
            ),
        )
        to_close_duplicate: AppendChannelContract | None = None
        evicted_after: list[AppendChannelContract] = []
        with self._channels_lock:
            if key in self._channels:
                to_close_duplicate = channel
                channel = self._channels[key]
                self._channels.move_to_end(key)
            else:
                self._channels[key] = channel
                while len(self._channels) > self._max_open_channels:
                    _, old_channel = self._channels.popitem(last=False)
                    evicted_after.append(old_channel)
        if to_close_duplicate is not None:
            self._close_channel_safely(to_close_duplicate)
        for old_channel in evicted_after:
            self._close_channel_safely(old_channel)
        return channel

    def _close_trace_channel(self, trace_path: Path) -> None:
        key = trace_path.resolve()
        with self._channels_lock:
            channel = self._channels.pop(key, None)
        if channel is not None:
            self._close_channel_safely(channel)

    def _enqueue_content(
        self,
        trace_path: Path,
        content_or_factory: str | Callable[[], str],
        *,
        reset_existing: bool = False,
    ) -> None:
        if not self._enabled:
            return
        try:
            channel = self._get_or_open_channel(trace_path, reset_existing=reset_existing)
            if callable(content_or_factory):
                channel.try_append(lambda: content_or_factory().encode("utf-8", errors="replace"))
            else:
                channel.try_append(content_or_factory.encode("utf-8", errors="replace"))
        except (FileIoClosedError, Exception):
            pass

    def start_trace(self, identity: AgentTraceIdentity) -> Path:
        """返回 Agent 实例逻辑 Trace 路径；仅在显式启用时写入 Markdown 文件。"""
        trace_path = self._trace_path(identity)
        if not self._enabled:
            return trace_path
        now = _utc_now_text()
        content = "\n".join([
            f"# Agent Trace: {identity.agent_definition_id}",
            f"**Time**: {now}",
            f"**Task ID**: `{identity.task_id}`",
            f"**Instance ID**: `{identity.instance_id}`",
            f"**Thread ID**: `{identity.thread_id}`",
            f"**Trace ID**: `{identity.trace_id}`",
            f"**Agent Definition ID**: `{identity.agent_definition_id}`",
            "",
            "> 本 Trace 只记录 Agent 定义 ID 与对话执行过程详情；不记录系统提示词和工具定义。",
            "",
            "## Execution Events",
            "",
            f"### {now} - instance_started",
            "Agent 实例开始执行。",
            "",
        ])
        self._enqueue_content(trace_path, content, reset_existing=True)
        return trace_path

    def record_user_message(self, trace_path: Path, message: Message) -> None:
        """追加用户输入消息。"""
        self._append_lazy_section(trace_path, "user_message", lambda: _format_message(message))

    def record_llm_response(self, trace_path: Path, message: Message) -> None:
        """追加 LLM assistant 响应消息。"""
        self._append_lazy_section(trace_path, "assistant_message", lambda: _format_message(message))

    def record_tool_result(self, trace_path: Path, message: Message) -> None:
        """追加工具执行结果消息。"""
        self._append_lazy_section(trace_path, "tool_result", lambda: _format_message(message))

    def record_event(self, trace_path: Path, event_name: str, details: Any = None) -> None:
        """追加普通执行事件。"""
        self._append_lazy_section(trace_path, event_name, lambda: "" if details is None else _format_value(details))

    def record_failure(self, trace_path: Path, failure_message: str) -> None:
        """追加失败事件并关闭对应 Trace 追加通道以释放句柄与后台线程。"""
        self._append_section(trace_path, "instance_failed", failure_message)
        self._close_trace_channel(trace_path)

    def record_completed(self, trace_path: Path) -> None:
        """追加完成事件并关闭对应 Trace 追加通道以释放句柄与后台线程。"""
        self._append_section(trace_path, "instance_completed", "Agent 实例执行完成。")
        self._close_trace_channel(trace_path)

    def _append_section(self, trace_path: Path, title: str, body: str) -> None:
        """以 Markdown 小节形式追加执行过程。"""
        if not self._enabled:
            return
        now = _utc_now_text()
        text = _render_section_text(now, title, body)
        self._enqueue_content(trace_path, text)

    def _append_lazy_section(self, trace_path: Path, title: str, body_factory: Callable[[], str]) -> None:
        """在后台写线程中惰性执行大对象 Markdown 格式化与文件追加。"""
        if not self._enabled:
            return
        now = _utc_now_text()
        self._enqueue_content(
            trace_path,
            lambda: _render_section_text(now, title, body_factory()),
        )

    def flush(self, timeout: float = 5.0) -> None:
        """等待所有已打开的 Trace 追加通道落盘。"""
        if not self._enabled:
            return
        with self._channels_lock:
            channels = list(self._channels.values())
        for channel in channels:
            try:
                channel.flush_sync(sync=False, timeout_seconds=timeout)
            except Exception:
                pass

    def close(self) -> None:
        """关闭所有尚未释放的 Trace 追加通道。"""
        with self._channels_lock:
            channels = list(self._channels.values())
            self._channels.clear()
            self._owned_file_io_service = None
        for channel in channels:
            self._close_channel_safely(channel)

    def _trace_path(self, identity: AgentTraceIdentity) -> Path:
        """根据 Agent 实例身份生成按 task 分组的 Trace 文件路径。"""
        root = Path(str(self._trace_dir_accessor()))
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        safe_task_id = _safe_file_part(identity.task_id)
        safe_agent_id = _safe_file_part(identity.agent_definition_id)
        safe_instance_id = _safe_file_part(identity.instance_id)
        safe_trace_id = _safe_file_part(identity.trace_id)
        suffix = uuid4().hex[:8]
        return root / safe_task_id / f"{safe_agent_id}_{timestamp}_{safe_instance_id}_{safe_trace_id}_{suffix}.md"


def _render_section_text(now: str, title: str, body: str) -> str:
    lines = [f"\n### {now} - {title}\n"]
    if body:
        lines.append(body.rstrip() + "\n")
    lines.append("\n")
    return "".join(lines)


def _format_message(message: Message) -> str:
    """将统一消息格式化为 Markdown，避免记录 provider raw 大对象。"""
    lines = [f"**role**: `{message.TYPE}`"]
    if getattr(message, "source_provider", None):
        lines.append(f"**source_provider**: `{message.source_provider}`")
    if getattr(message, "source_vendor", None):
        lines.append(f"**source_vendor**: `{message.source_vendor}`")
    lines.append("")
    for index, part in enumerate(message_parts(message), start=1):
        lines.append(f"#### Part {index}: `{getattr(part, 'kind', 'unknown')}`")
        lines.append(_format_part(part))
        lines.append("")
    return "\n".join(lines)


def _format_part(part: Any) -> str:
    """格式化单个消息内容块。"""
    if isinstance(part, TextPart):
        return part.text
    if isinstance(part, ThinkingPart):
        return part.text or ""
    if isinstance(part, ToolUsePart):
        return _format_value({"name": part.name, "input": part.input})
    if isinstance(part, ToolResultPart):
        return _format_value({"tool_use_id": part.tool_use_id, "output": part.output})
    resource_id = getattr(part, "resource_id", None)
    if resource_id is not None:
        return f"resource_id: `{resource_id}`"
    return _format_value(part)


def _format_value(value: Any) -> str:
    """将任意结构化值格式化为 Markdown 代码块。"""
    if isinstance(value, str):
        return value
    try:
        text = json.dumps(_json_value(value), ensure_ascii=False, indent=2)
    except TypeError:
        text = str(value)
    return "```json\n" + text + "\n```"


def _safe_file_part(value: str) -> str:
    """把业务标识转换为安全文件名片段。"""
    normalized = _TRACE_FILE_SAFE_PATTERN.sub("_", value).strip("._-")
    return normalized or "agent"


def _utc_now_text() -> str:
    """返回 ISO 格式 UTC 时间字符串。"""
    return datetime.now(timezone.utc).isoformat()
