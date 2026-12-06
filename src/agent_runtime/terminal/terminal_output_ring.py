# -*- coding: utf-8 -*-
"""进程内 terminal 输出 tail ring（非 communication 权威日志）。"""
from __future__ import annotations

from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
import re
from threading import RLock
from typing import Deque

from agent_runtime.terminal.terminal_output import TerminalOutputChunk

_LINE_BREAK_PATTERN = re.compile(r"\r\n|\r|\n")


@dataclass(frozen=True, slots=True)
class TerminalOutputRingEntry:
    terminal_id: str
    command_id: str
    chunk_index: int
    stream: str
    chunk: str
    char_len: int
    byte_offset: int = 0
    created_at: datetime | None = None

    def to_chunk(self, *, text: str | None = None) -> TerminalOutputChunk:
        return TerminalOutputChunk(
            terminal_id=self.terminal_id,
            command_id=self.command_id,
            chunk_index=self.chunk_index,
            byte_offset=self.byte_offset,
            stream=self.stream,
            chunk=self.chunk if text is None else text,
            created_at=self.created_at or datetime.now(timezone.utc),
        )


def _count_output_lines(text: str) -> int:
    if text == "":
        return 0
    lines = len(_LINE_BREAK_PATTERN.findall(text))
    if not _LINE_BREAK_PATTERN.search(text[-1]):
        lines += 1
    return lines


def _trim_text_to_latest_lines(text: str, max_lines: int) -> str:
    if max_lines <= 0:
        return ""
    line_count = _count_output_lines(text)
    if line_count <= max_lines:
        return text
    lines_to_drop = line_count - max_lines
    for match in _LINE_BREAK_PATTERN.finditer(text):
        lines_to_drop -= 1
        if lines_to_drop <= 0:
            return text[match.end():]
    return ""


class TerminalOutputRing:
    """按 terminal_id 保留最近输出 chunk，供 live 读取与命令结束快照使用。"""

    def __init__(
        self, *, max_chunks: int = 1000, max_chars: int = 100_000,
        limits_accessor: Callable[[], tuple[int, int]] | None = None,
    ) -> None:
        if max_chunks < 1:
            raise ValueError("max_chunks 必须大于 0。")
        if max_chars < 1:
            raise ValueError("max_chars 必须大于 0。")
        self._limits = limits_accessor or (lambda: (max_chunks, max_chars))
        self._lock = RLock()
        self._entries: dict[str, Deque[TerminalOutputRingEntry]] = {}
        self._chars: dict[str, int] = {}

    def append(
        self,
        *,
        terminal_id: str,
        command_id: str,
        chunk_index: int,
        stream: str,
        chunk: str,
        byte_offset: int = 0,
        created_at: datetime | None = None,
    ) -> None:
        if not terminal_id or not chunk:
            return
        entry = TerminalOutputRingEntry(
            terminal_id=terminal_id,
            command_id=command_id,
            chunk_index=chunk_index,
            stream=stream,
            chunk=chunk,
            char_len=len(chunk),
            byte_offset=byte_offset,
            created_at=created_at or datetime.now(timezone.utc),
        )
        with self._lock:
            queue = self._entries.get(terminal_id)
            if queue is None:
                queue = deque()
                self._entries[terminal_id] = queue
                self._chars[terminal_id] = 0
            queue.append(entry)
            self._chars[terminal_id] = self._chars.get(terminal_id, 0) + entry.char_len
            self._evict_locked(terminal_id, *self._limits())

    def has_entries(self, terminal_id: str, *, command_id: str | None = None) -> bool:
        with self._lock:
            queue = self._entries.get(terminal_id)
            if not queue:
                return False
            if command_id is None:
                return True
            return any(entry.command_id == command_id for entry in queue)

    def list_tail(
        self,
        terminal_id: str,
        *,
        max_chunks: int | None = None,
        max_chars: int | None = None,
    ) -> list[TerminalOutputRingEntry]:
        with self._lock:
            chunks, chars = self._limits()
            self._evict_locked(terminal_id, chunks, chars)
            chunk_limit = max_chunks if max_chunks is not None else chunks
            char_limit = max_chars if max_chars is not None else chars
            queue = self._entries.get(terminal_id)
            if not queue:
                return []
            selected: list[TerminalOutputRingEntry] = []
            used_chars = 0
            for entry in reversed(queue):
                if len(selected) >= chunk_limit:
                    break
                if used_chars + entry.char_len > char_limit and selected:
                    break
                selected.append(entry)
                used_chars += entry.char_len
            selected.reverse()
            return selected

    def list_chunks(
        self,
        terminal_id: str,
        *,
        command_id: str | None = None,
        after_chunk_index: int | None = None,
        offset: int = 0,
        limit: int = 500,
    ) -> list[TerminalOutputChunk]:
        capped_limit = max(1, min(limit, 5000))
        safe_offset = max(offset, 0)
        with self._lock:
            queue = self._entries.get(terminal_id)
            if not queue:
                return []
            matched = [
                entry
                for entry in queue
                if (command_id is None or entry.command_id == command_id)
                and (after_chunk_index is None or entry.chunk_index > after_chunk_index)
            ]
        return [entry.to_chunk() for entry in matched[safe_offset:safe_offset + capped_limit]]

    def search_chunks(
        self,
        terminal_id: str,
        query: str,
        *,
        command_id: str | None = None,
        case_sensitive: bool = False,
        limit: int = 100,
    ) -> list[TerminalOutputChunk]:
        capped_limit = max(1, min(limit, 1000))
        needle = query if case_sensitive else query.lower()
        results: list[TerminalOutputChunk] = []
        with self._lock:
            queue = self._entries.get(terminal_id)
            if not queue:
                return []
            snapshot = list(queue)
        for entry in snapshot:
            if command_id is not None and entry.command_id != command_id:
                continue
            haystack = entry.chunk if case_sensitive else entry.chunk.lower()
            if needle in haystack:
                results.append(entry.to_chunk())
                if len(results) >= capped_limit:
                    break
        return results

    def command_tail_snapshot_chunks(
        self,
        terminal_id: str,
        command_id: str,
        *,
        max_lines: int = 500,
    ) -> list[TerminalOutputChunk]:
        """提取单条命令结尾不超过 max_lines 行的块切片，用于命令结束一次性落库。"""
        if max_lines <= 0:
            return []
        with self._lock:
            queue = self._entries.get(terminal_id)
            if not queue:
                return []
            entries = [entry for entry in queue if entry.command_id == command_id]
        if not entries:
            return []
        remaining = max_lines
        selected: list[TerminalOutputChunk] = []
        for entry in reversed(entries):
            lines = _count_output_lines(entry.chunk)
            if lines <= remaining:
                selected.append(entry.to_chunk())
                remaining -= lines
                if remaining <= 0:
                    break
            else:
                trimmed = _trim_text_to_latest_lines(entry.chunk, remaining)
                if trimmed:
                    selected.append(entry.to_chunk(text=trimmed))
                break
        selected.reverse()
        return selected

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()
            self._chars.clear()

    def clear_terminal(self, terminal_id: str) -> None:
        with self._lock:
            self._entries.pop(terminal_id, None)
            self._chars.pop(terminal_id, None)

    def _evict_locked(self, terminal_id: str, max_chunks: int, max_chars: int) -> None:
        queue = self._entries.get(terminal_id)
        if queue is None:
            return
        while len(queue) > max_chunks or self._chars.get(terminal_id, 0) > max_chars:
            if not queue:
                break
            old = queue.popleft()
            self._chars[terminal_id] = max(0, self._chars.get(terminal_id, 0) - old.char_len)
        if not queue:
            self._entries.pop(terminal_id, None)
            self._chars.pop(terminal_id, None)

