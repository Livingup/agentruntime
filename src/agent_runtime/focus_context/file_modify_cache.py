"""Per-segment programmatic cumulative net-diff cache for file_modify (T1 write compaction)."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
import difflib
from pathlib import Path
from threading import RLock
from typing import TYPE_CHECKING

from agent_runtime.conversation_message.message import (
    AssistantMessage,
    ToolMessage,
    ToolUsePart,
)
from agent_runtime.conversation_message.message.context_token_estimator import (
    _estimate_part_tokens,
    _estimate_text_tokens,
)

if TYPE_CHECKING:
    from agent_runtime.conversation_message.message import Message


@dataclass
class FileModifyCacheEntry:
    """Mutable per-file cumulative diff state within an open problem segment."""

    file_path: str
    baseline_content: str
    net_diff: str
    source_tool_use_ids: list[str] = field(default_factory=list)
    source_call_ids: list[str] = field(default_factory=list)
    write_count: int = 0
    fallback_tokens_estimate: int = 0


@dataclass(frozen=True)
class FrozenFileModifyEntry:
    """Frozen per-file net-diff record evaluated at resolve time."""

    file_path: str
    net_diff: str
    source_tool_use_ids: tuple[str, ...]
    source_call_ids: tuple[str, ...]
    write_count: int
    rendered_block: str
    diff_tokens: int
    original_tokens: int
    mergeable: bool


@dataclass(frozen=True)
class FrozenSegmentFileModifyState:
    """Frozen write-compaction state for a closed problem segment."""

    conversation_id: str
    problem_id: str
    segment_id: str
    mergeable_entries: tuple[FrozenFileModifyEntry, ...]
    replaceable_tool_use_ids: tuple[str, ...]
    replaceable_call_ids: tuple[str, ...]
    rendered_section: str

    @property
    def has_replaceable_writes(self) -> bool:
        return bool(self.mergeable_entries and self.replaceable_tool_use_ids)


@dataclass
class _ConversationCache:
    lock: RLock = field(default_factory=RLock)
    users: int = 0
    active: dict[str, str] = field(default_factory=dict)
    opened: dict[str, dict[str, FileModifyCacheEntry]] = field(default_factory=dict)
    frozen: dict[str, FrozenSegmentFileModifyState] = field(default_factory=dict)


_REGISTRY_LOCK = RLock()
_CONVERSATIONS: dict[str, _ConversationCache] = {}


@contextmanager
def _cache_reference(conv_id: str) -> Iterator[_ConversationCache]:
    # Count both holders and waiters. The last reference alone can reap an empty
    # cache; acquiring an owner's lock must never block the process registry.
    with _REGISTRY_LOCK:
        cache = _CONVERSATIONS.get(conv_id)
        if cache is None:
            cache = _CONVERSATIONS[conv_id] = _ConversationCache()
        cache.users += 1
    try:
        yield cache
    finally:
        with _REGISTRY_LOCK:
            cache.users -= 1
            if not cache.users and not (cache.active or cache.opened or cache.frozen):
                del _CONVERSATIONS[conv_id]


@contextmanager
def _conversation_cache(conv_id: str) -> Iterator[_ConversationCache]:
    with _cache_reference(conv_id) as cache, cache.lock:
        yield cache


def has_bounded_diff_history(conv_id: str, problem_id: str, normalized_file_path: str) -> bool:
    """Admission hint; never resolve a path, generate a diff or wait on an owner.

    The workspace caller already owns the write turn for this exact file. Another
    writer cannot install a larger baseline for it between this check and publish;
    lifecycle operations can discard the old baseline, not enlarge it.
    """
    with _cache_reference(conv_id) as cache:
        if not cache.lock.acquire(blocking=False):
            return False
        try:
            segment = cache.active.get(problem_id, f'seg_auto_{problem_id}')
            entry = cache.opened.get(segment, {}).get(normalized_file_path)
            return entry is None or (len(entry.baseline_content) <= 4096 and entry.write_count < 64)
        finally:
            cache.lock.release()


def normalize_cache_file_path(file_path: str) -> str:
    try:
        return Path(file_path).resolve().as_posix()
    except Exception:
        return file_path.replace("\\", "/")


def make_unified_diff(
    baseline_content: str,
    written_content: str,
    file_path: str = "file",
) -> str:
    """Compute unified diff from fixed baseline_content to latest written_content."""
    if baseline_content == written_content:
        return ""
    display_path = file_path.replace("\\", "/")
    before_lines = baseline_content.splitlines(keepends=True)
    after_lines = written_content.splitlines(keepends=True)
    diff_iter = difflib.unified_diff(
        before_lines,
        after_lines,
        fromfile=f"a/{display_path}",
        tofile=f"b/{display_path}",
        lineterm="\n",
    )
    return "".join(diff_iter)


def render_file_net_diff_block(file_path: str, net_diff: str) -> str:
    """Render a single file's net-diff block for the T1 CompactionMessage."""
    if not net_diff.strip():
        return f"### {file_path}\n本段曾有实际修改，最终净变化为零。"
    return f"### {file_path}\n```diff\n{net_diff.rstrip()}\n```"


def render_file_net_diff_section(entries: list[FrozenFileModifyEntry] | tuple[FrozenFileModifyEntry, ...]) -> str:
    """Render the '文件净变化' section for mergeable file_modify entries."""
    if not entries:
        return ""
    blocks = [entry.rendered_block for entry in entries]
    return "## 文件净变化\n" + "\n\n".join(blocks)


def build_t1_compaction_text(read_summary: str, file_net_diff_section: str) -> str:
    """Combine T1 read_summary and frozen file_net_diff_section into CompactionMessage text."""
    parts: list[str] = []
    clean_read = (read_summary or "").strip()
    if clean_read:
        if clean_read.startswith("## 核心读信息"):
            parts.append(clean_read)
        else:
            parts.append(f"## 核心读信息\n{clean_read}")
    clean_write = (file_net_diff_section or "").strip()
    if clean_write:
        parts.append(clean_write)
    return "\n\n".join(parts)


def open_segment_file_modify_cache(
    conversation_id: str,
    problem_id: str,
    segment_id: str,
) -> None:
    """Register a newly opened problem segment for file_modify caching."""
    conv_id = conversation_id or "__default__"
    with _conversation_cache(conv_id) as cache:
        cache.active[problem_id] = segment_id
        cache.opened[segment_id] = {}


def record_file_modify_diff(
    *,
    conversation_id: str | None = None,
    agent_instance_id: str | None = None,
    problem_id: str,
    tool_use_id: str | None = None,
    call_id: str | None = None,
    file_path: str | None = None,
    normalized_file_path: str | None = None,
    before_content: str,
    written_content: str,
    dry_run: bool = False,
    actual_write: bool = True,
    call_tokens_estimate: int = 0,
    has_partial_failure: bool = False,
) -> None:
    """Update the per-segment cumulative net-diff cache after an actual file_modify write."""
    if dry_run or not actual_write:
        return
    conv_id = conversation_id or agent_instance_id or "__default__"
    raw_path = normalized_file_path or file_path or "file"
    norm_path = normalize_cache_file_path(raw_path)
    with _conversation_cache(conv_id) as cache:
        segment_id = cache.active.get(problem_id)
        if not segment_id:
            segment_id = f"seg_auto_{problem_id}"
            cache.active[problem_id] = segment_id
        seg_cache = cache.opened.setdefault(segment_id, {})
        existing = seg_cache.get(norm_path)
        baseline = before_content if existing is None else existing.baseline_content
        net_diff = make_unified_diff(baseline, written_content, norm_path)
        if existing is None:
            entry = FileModifyCacheEntry(
                file_path=norm_path,
                baseline_content=baseline,
                net_diff=net_diff,
                source_tool_use_ids=[],
                source_call_ids=[],
                write_count=0,
                fallback_tokens_estimate=0,
            )
            seg_cache[norm_path] = entry
        else:
            entry = existing
            entry.net_diff = net_diff

        entry.write_count += 1
        entry.fallback_tokens_estimate += max(call_tokens_estimate, 1)
        if not has_partial_failure and tool_use_id:
            if tool_use_id not in entry.source_tool_use_ids:
                entry.source_tool_use_ids.append(tool_use_id)
            effective_call_id = call_id or tool_use_id
            if effective_call_id not in entry.source_call_ids:
                entry.source_call_ids.append(effective_call_id)


def _estimate_calls_tokens_from_messages(
    messages: list[Message] | None,
    tool_use_ids: list[str],
    fallback_tokens: int,
) -> int:
    if not messages or not tool_use_ids:
        return fallback_tokens
    target_set = set(tool_use_ids)
    total = 0
    for message in messages:
        if isinstance(message, AssistantMessage):
            for part in message.content:
                if isinstance(part, ToolUsePart) and part.tool_use_id in target_set:
                    total += _estimate_part_tokens(part)
        elif isinstance(message, ToolMessage):
            for result in message.results:
                if result.tool_use_id in target_set:
                    total += _estimate_part_tokens(result)
    return total if total > 0 else fallback_tokens


def freeze_segment_file_modify_cache(
    conversation_id: str,
    problem_id: str,
    segment_id: str,
    messages: list[Message] | None = None,
) -> FrozenSegmentFileModifyState:
    """Freeze a segment's file_modify cache at resolve time and evaluate per-file mergeability."""
    conv_id = conversation_id or "__default__"
    with _conversation_cache(conv_id) as cache:
        if segment_id in cache.frozen:
            return cache.frozen[segment_id]
        active_seg = cache.active.get(problem_id)
        if active_seg == segment_id:
            cache.active.pop(problem_id, None)
        seg_cache = cache.opened.pop(segment_id, {})
        if not seg_cache and active_seg and active_seg != segment_id:
            seg_cache = cache.opened.pop(active_seg, {})

        mergeable_entries: list[FrozenFileModifyEntry] = []
        replaceable_tool_use_ids: list[str] = []
        replaceable_call_ids: list[str] = []

        for norm_path, entry in seg_cache.items():
            if not entry.source_tool_use_ids:
                continue
            rendered_block = render_file_net_diff_block(entry.file_path, entry.net_diff)
            diff_tokens = _estimate_text_tokens(rendered_block)
            orig_tokens = _estimate_calls_tokens_from_messages(
                messages,
                entry.source_tool_use_ids,
                entry.fallback_tokens_estimate,
            )
            if len(entry.source_tool_use_ids) >= 2:
                mergeable = True
            else:
                mergeable = diff_tokens < orig_tokens

            frozen_entry = FrozenFileModifyEntry(
                file_path=entry.file_path,
                net_diff=entry.net_diff,
                source_tool_use_ids=tuple(entry.source_tool_use_ids),
                source_call_ids=tuple(entry.source_call_ids),
                write_count=entry.write_count,
                rendered_block=rendered_block,
                diff_tokens=diff_tokens,
                original_tokens=orig_tokens,
                mergeable=mergeable,
            )
            if mergeable:
                mergeable_entries.append(frozen_entry)
                for t_id in entry.source_tool_use_ids:
                    if t_id not in replaceable_tool_use_ids:
                        replaceable_tool_use_ids.append(t_id)
                for c_id in entry.source_call_ids:
                    if c_id not in replaceable_call_ids:
                        replaceable_call_ids.append(c_id)

        state = FrozenSegmentFileModifyState(
            conversation_id=conv_id,
            problem_id=problem_id,
            segment_id=segment_id,
            mergeable_entries=tuple(mergeable_entries),
            replaceable_tool_use_ids=tuple(replaceable_tool_use_ids),
            replaceable_call_ids=tuple(replaceable_call_ids),
            rendered_section=render_file_net_diff_section(mergeable_entries),
        )
        cache.frozen[segment_id] = state
        return state


def get_frozen_segment_file_modify_state(
    conversation_id: str,
    segment_id: str,
) -> FrozenSegmentFileModifyState | None:
    conv_id = conversation_id or "__default__"
    with _conversation_cache(conv_id) as cache:
        return cache.frozen.get(segment_id)


def release_segment_file_modify_cache(conversation_id: str, segment_id: str) -> None:
    """Release open and frozen file_modify caches for a specific segment."""
    conv_id = conversation_id or "__default__"
    with _conversation_cache(conv_id) as cache:
        cache.opened.pop(segment_id, None)
        cache.frozen.pop(segment_id, None)
        for problem in [key for key, value in cache.active.items() if value == segment_id]:
            del cache.active[problem]


def reconcile_file_modify_cache_after_t2(conversation_id: str, messages: list[Message]) -> None:
    """Invalidate indivisible cumulative diffs whose source calls T2 removed.

    Run only after the edited conversation has been saved. A partial cumulative diff
    cannot be reconstructed without replaying disk writes; retaining the surviving
    original calls is safer. A subsequent write starts a fresh in-memory baseline.
    """
    present = {
        part.tool_use_id
        for message in messages if isinstance(message, AssistantMessage)
        for part in message.content if isinstance(part, ToolUsePart)
    }
    conv_id = conversation_id or "__default__"
    with _conversation_cache(conv_id) as cache:
        for entries in cache.opened.values():
            for path, entry in list(entries.items()):
                if not set(entry.source_tool_use_ids).issubset(present):
                    del entries[path]
        # Closed segments have normally drained through T1 before T2 starts.
        # Invalidate an affected frozen record too, rather than resurrecting its diff.
        for key, frozen in list(cache.frozen.items()):
            if not set(frozen.replaceable_tool_use_ids).issubset(present):
                del cache.frozen[key]


def clear_conversation_file_modify_cache(conversation_id: str) -> None:
    """Clear all open and frozen file_modify caches for a conversation (e.g., on end_task)."""
    conv_id = conversation_id or "__default__"
    with _conversation_cache(conv_id) as cache:
        cache.active.clear()
        cache.opened.clear()
        cache.frozen.clear()
