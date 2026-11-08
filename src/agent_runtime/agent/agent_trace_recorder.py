# -*- coding: utf-8 -*-
"""Agent 实例执行过程 Markdown Trace 记录器。"""
from __future__ import annotations

import json
import queue
import re
import threading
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


_TRACE_FILE_SAFE_PATTERN = re.compile(r"[^A-Za-z0-9_.-]+")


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


_TRACE_QUEUE_MAX_SIZE = 4096
_TRACE_BATCH_SIZE = 64


class _TraceFlushBarrier:
    __slots__ = ("done",)

    def __init__(self) -> None:
        self.done = threading.Event()


@dataclass(slots=True)
class _TraceWriteTask:
    trace_path: Path
    mode: str
    content_or_factory: str | Callable[[], str]

    def render(self) -> str:
        if callable(self.content_or_factory):
            return self.content_or_factory()
        return self.content_or_factory


class AgentTraceRecorder:
    """按 Agent 实例记录执行过程的 Markdown Trace。

    Trace 只记录 Agent 定义 ID 和对话过程详情，刻意不记录系统提示词、工具 schema、工具清单、
    API Key、请求头等敏感或冗余信息。每个 Agent 实例对应一个独立 Markdown 文件，并按 task_id 子目录归档，方便人工排障。
    通过后台队列异步执行大消息 JSON 格式化与磁盘追加写入，避免阻塞 asyncio 事件循环。
    """

    def __init__(self, trace_dir_accessor: Any, *, enabled: bool = False) -> None:
        # Trace 文件根目录访问器。默认关闭实时 .md 落盘（会话历史已由 messages_log/*.jsonl 与 llm_http_traces.db 完整保存）。
        self._trace_dir_accessor = trace_dir_accessor
        self._enabled = bool(enabled)
        self._queue: queue.Queue[_TraceWriteTask | _TraceFlushBarrier] = queue.Queue(maxsize=_TRACE_QUEUE_MAX_SIZE)
        self._writer_thread: threading.Thread | None = None
        if self._enabled:
            self._writer_thread = threading.Thread(
                target=self._writer_loop,
                name="agent-trace-recorder-writer",
                daemon=True,
            )
            self._writer_thread.start()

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
        self._enqueue(_TraceWriteTask(trace_path=trace_path, mode="w", content_or_factory=content))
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
        """追加失败事件。"""
        self._append_section(trace_path, "instance_failed", failure_message)

    def record_completed(self, trace_path: Path) -> None:
        """追加完成事件。"""
        self._append_section(trace_path, "instance_completed", "Agent 实例执行完成。")

    def _append_section(self, trace_path: Path, title: str, body: str) -> None:
        """以 Markdown 小节形式追加执行过程。"""
        if not self._enabled:
            return
        now = _utc_now_text()
        text = _render_section_text(now, title, body)
        self._enqueue(_TraceWriteTask(trace_path=trace_path, mode="a", content_or_factory=text))

    def _append_lazy_section(self, trace_path: Path, title: str, body_factory: Callable[[], str]) -> None:
        """在后台写线程中惰性执行大对象 Markdown 格式化与文件追加。"""
        if not self._enabled:
            return
        now = _utc_now_text()
        self._enqueue(
            _TraceWriteTask(
                trace_path=trace_path,
                mode="a",
                content_or_factory=lambda: _render_section_text(now, title, body_factory()),
            )
        )

    def flush(self, timeout: float = 5.0) -> None:
        """等待所有已入队的 Trace 写入落盘。"""
        if not self._enabled or self._writer_thread is None or not self._writer_thread.is_alive():
            return
        barrier = _TraceFlushBarrier()
        try:
            self._queue.put(barrier, timeout=timeout)
            barrier.done.wait(timeout=timeout)
        except queue.Full:
            pass

    def _enqueue(self, task: _TraceWriteTask) -> None:
        if not self._enabled:
            return
        if self._writer_thread is None or not self._writer_thread.is_alive():
            self._execute_batch([task])
            return
        try:
            self._queue.put_nowait(task)
        except queue.Full:
            # 队列满时丢弃最旧一条普通追加任务，确保 start_trace(mode="w") 不丢失且不阻塞事件循环
            try:
                dropped = self._queue.get_nowait()
                if isinstance(dropped, _TraceFlushBarrier) or (isinstance(dropped, _TraceWriteTask) and dropped.mode == "w"):
                    self._queue.put_nowait(dropped)
            except queue.Empty:
                pass
            try:
                self._queue.put_nowait(task)
            except queue.Full:
                pass

    def _writer_loop(self) -> None:
        batch: list[_TraceWriteTask] = []
        while True:
            item = self._queue.get()
            if isinstance(item, _TraceFlushBarrier):
                self._execute_batch(batch)
                batch.clear()
                item.done.set()
                continue
            batch.append(item)
            while len(batch) < _TRACE_BATCH_SIZE:
                try:
                    next_item = self._queue.get_nowait()
                except queue.Empty:
                    break
                if isinstance(next_item, _TraceFlushBarrier):
                    self._execute_batch(batch)
                    batch.clear()
                    next_item.done.set()
                    break
                batch.append(next_item)
            if batch:
                self._execute_batch(batch)
                batch.clear()

    @staticmethod
    def _execute_batch(batch: list[_TraceWriteTask]) -> None:
        if not batch:
            return
        for task in batch:
            try:
                task.trace_path.parent.mkdir(parents=True, exist_ok=True)
                rendered = task.render()
                if task.mode == "w":
                    task.trace_path.write_text(rendered, encoding="utf-8")
                else:
                    with open(task.trace_path, "a", encoding="utf-8") as file:
                        file.write(rendered)
            except Exception:
                pass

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
