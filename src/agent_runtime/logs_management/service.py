from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import re
import sqlite3
import threading
import time
import uuid
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, TypeVar

from agent_runtime.config import ConfigRegistry
from agent_runtime.file_io import (
    CallContext as FileIoCallContext,
    FileIoClosedError,
    FileIoError,
    FileIoFactory,
    FileIoService,
)
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry
from agent_runtime.infrastructure.sqlite_compaction import (
    pending_sqlite_compaction_summaries,
    run_pending_sqlite_compactions,
)
from agent_runtime.infrastructure.sqlite_maintenance import (
    SafeSqliteStoreMaintenanceGateway,
    SqliteStoreMaintenanceGateway,
    get_sqlite_maintenance_coordinator,
    measure_sqlite_store,
)
from agent_runtime.llm_http_trace.config import LlmHttpTraceConfig
from agent_runtime.llm_http_trace.infrastructure.sqlite_llm_http_trace_repository import TraceShardCatalog
from agent_runtime.llm_http_trace.service import clean_trace_storage, trace_storage_overview
from agent_runtime.logs_management.config import LogsRetentionConfig
from agent_runtime.logs_management.deferred_cleanup_store import DeferredCleanupStore
from agent_runtime.sqlite_engine import (
    CallContext as SqliteCallContext,
    DatabaseHandle,
    DatabaseProfile,
    DatabaseTier,
    ReadLane,
    SqliteEngineClosedError,
    SqliteEngineFactory,
    SqliteEngineService,
)

logger = logging.getLogger(__name__)
_LOGS_FILE_CTX = FileIoCallContext(caller_id="logs_management")
_LOGS_SQLITE_CTX = SqliteCallContext(caller_id="logs_management")
_T = TypeVar("_T")

LIFECYCLE_ENDED_TASKS = "ended_tasks"
LIFECYCLE_ARCHIVED_SCENES = "archived_scenes"

CLEANUP_MODE_PREVIEW = "preview"
CLEANUP_MODE_EXECUTE = "execute"

SPACE_RELEASE_MODE_LOGICAL_ONLY = "logical_only"
SPACE_RELEASE_MODE_SAFE_PHYSICAL_RELEASE = "safe_physical_release"
SUPPORTED_SPACE_RELEASE_MODES: frozenset[str] = frozenset({
    SPACE_RELEASE_MODE_LOGICAL_ONLY,
    SPACE_RELEASE_MODE_SAFE_PHYSICAL_RELEASE,
})

CLEANUP_PHASE_RESOLVING_SCOPE = "resolving_scope"
CLEANUP_PHASE_DELETING_DATA = "deleting_data"
CLEANUP_PHASE_RELEASING_SPACE = "releasing_space"
CLEANUP_PHASE_COMPACT_COPYING = "compact_copying"
CLEANUP_PHASE_SWAPPING = "swapping"
CLEANUP_PHASE_REOPENING = "reopening"
CLEANUP_PHASE_COMPLETED = "completed"
CLEANUP_PHASE_FAILED = "failed"

CLEANUP_JOB_STATUS_QUEUED = "queued"
CLEANUP_JOB_STATUS_RUNNING = "running"
CLEANUP_JOB_STATUS_SUCCEEDED = "succeeded"
CLEANUP_JOB_STATUS_FAILED = "failed"

CATEGORY_COMMUNICATION_MESSAGES = "communication_messages"
CATEGORY_CHAT_BUBBLES = "chat_bubbles"
CATEGORY_LLM_HTTP_TRACE = "llm_http_trace"
CATEGORY_CONTEXT_COMPRESSION_ARCHIVE = "context_compression_archive"
CATEGORY_FOCUS_CONTEXT = "focus_context"
CATEGORY_TERMINAL_HISTORY = "terminal_history"
CATEGORY_AGENT_TRACE_MARKDOWN = "agent_trace_markdown"
CATEGORY_AGENT_EXECUTION_LOOP_LOG = "agent_execution_loop_log"
CATEGORY_CONVERSATIONS = "conversations"
CATEGORY_TASK_ORCHESTRATION = "task_orchestration"
CATEGORY_ORCHESTRATOR_LOGS = "orchestrator_logs"

GOVERNANCE_MANUAL_USER_HISTORY = "manual_user_history"
GOVERNANCE_AUTO_EXECUTION_STATE = "auto_execution_state"
GOVERNANCE_AUTO_DIAGNOSTIC_LOG = "auto_diagnostic_log"

MANUAL_CLEANUP_CATEGORIES: frozenset[str] = frozenset({
    CATEGORY_CHAT_BUBBLES,
})

EXECUTION_LOOP_LOG_SUBDIR = "agent-execution-loop"
ORCHESTRATOR_LOGS_SUBDIR = "orchestrator-logs"
_ORCHESTRATOR_DEVICE_NAME = re.compile(r"(?:con|prn|aux|nul|com[1-9]|lpt[1-9])(?:\.|$)", re.I)
ORPHAN_LOOP_LOG_GRACE_SECONDS = 24 * 60 * 60
ORPHAN_TRACE_DIR_GRACE_SECONDS = 24 * 60 * 60
_SCHEDULED_TASK_BATCH_SIZE = 100

SUPPORTED_LIFECYCLE_FILTERS: frozenset[str] = frozenset({
    LIFECYCLE_ENDED_TASKS,
    LIFECYCLE_ARCHIVED_SCENES,
})

CATEGORY_LABELS: dict[str, str] = {
    CATEGORY_COMMUNICATION_MESSAGES: "Communication messages",
    CATEGORY_CHAT_BUBBLES: "Chat Bubbles",
    CATEGORY_CONVERSATIONS: "Conversations (LLM context)",
    CATEGORY_LLM_HTTP_TRACE: "LLM HTTP Trace",
    CATEGORY_CONTEXT_COMPRESSION_ARCHIVE: "Context Compression archive",
    CATEGORY_FOCUS_CONTEXT: "Focus context (T1/T2 snapshots & edit audit)",
    CATEGORY_TASK_ORCHESTRATION: "Task orchestration",
    CATEGORY_TERMINAL_HISTORY: "Terminal history",
    CATEGORY_AGENT_TRACE_MARKDOWN: "Agent Trace Markdown",
    CATEGORY_AGENT_EXECUTION_LOOP_LOG: "Agent execution-loop log",
    CATEGORY_ORCHESTRATOR_LOGS: "Orchestrator process logs",
}

MAINTENANCE_CATEGORY_ORDER: tuple[str, ...] = (
    CATEGORY_COMMUNICATION_MESSAGES,
    CATEGORY_CHAT_BUBBLES,
    CATEGORY_CONVERSATIONS,
    CATEGORY_LLM_HTTP_TRACE,
    CATEGORY_CONTEXT_COMPRESSION_ARCHIVE,
    CATEGORY_FOCUS_CONTEXT,
    CATEGORY_TASK_ORCHESTRATION,
    CATEGORY_TERMINAL_HISTORY,
    CATEGORY_AGENT_TRACE_MARKDOWN,
    CATEGORY_AGENT_EXECUTION_LOOP_LOG,
    CATEGORY_ORCHESTRATOR_LOGS,
)

FILE_ONLY_CATEGORIES: frozenset[str] = frozenset({
    CATEGORY_AGENT_TRACE_MARKDOWN,
    CATEGORY_AGENT_EXECUTION_LOOP_LOG,
    CATEGORY_ORCHESTRATOR_LOGS,
})

_UNSET = object()


def _orchestrator_log_filename(task_id: str) -> str:
    if (
        re.fullmatch(r"[a-z0-9_-][a-z0-9_.-]{0,119}", task_id)
        and not task_id.endswith(".")
        and not _ORCHESTRATOR_DEVICE_NAME.match(task_id)
    ):
        return task_id + ".md"
    return "~" + hashlib.sha256(task_id.encode("utf-8")).hexdigest() + ".md"


@dataclass(frozen=True, slots=True)
class LogsStorePaths:
    agent_runtime_db: Path
    scene_db: Path
    communication_db: Path
    chat_bubbles_db: Path
    llm_http_trace_db: Path
    context_compression_dir: Path
    context_compression_db: Path
    focus_context_db: Path
    terminal_db: Path
    agent_traces_dir: Path
    conversations_dir: Path | None = None
    conversations_db: Path | None = None
    deferred_cleanup_db: Path | None = None
    task_orchestration_db: Path | None = None
    orchestrator_logs_dir: Path | None = None

    @property
    def resolved_conversations_dir(self) -> Path:
        return self.conversations_dir if self.conversations_dir is not None else self.focus_context_db.parent

    @property
    def resolved_conversations_db(self) -> Path:
        return (
            self.conversations_db
            if self.conversations_db is not None
            else self.resolved_conversations_dir / "conversations.db"
        )

    @property
    def resolved_deferred_cleanup_db(self) -> Path:
        return (
            self.deferred_cleanup_db
            if self.deferred_cleanup_db is not None
            else self.agent_runtime_db.parent / "logs_cleanup_queue.db"
        )

    @property
    def resolved_task_orchestration_db(self) -> Path:
        return (
            self.task_orchestration_db
            if self.task_orchestration_db is not None
            else self.agent_runtime_db.parent / "task_orchestration.db"
        )

    @property
    def resolved_orchestrator_logs_dir(self) -> Path:
        return (
            self.orchestrator_logs_dir
            if self.orchestrator_logs_dir is not None
            else self.agent_traces_dir.parent / ORCHESTRATOR_LOGS_SUBDIR
        )


@dataclass(frozen=True, slots=True)
class CleanupScope:
    lifecycle_filters: tuple[str, ...]
    task_ids: frozenset[str]
    scene_ids: frozenset[str]

    @property
    def is_empty(self) -> bool:
        return not self.task_ids and not self.scene_ids


@dataclass(frozen=True, slots=True)
class CleanupJobState:
    job_id: str
    mode: str
    status: str
    space_release_mode: str
    phase: str
    active_store_id: str | None
    lifecycle_filters: tuple[str, ...]
    categories: tuple[str, ...]
    release_only: bool
    created_at: datetime
    updated_at: datetime
    started_at: datetime | None = None
    completed_at: datetime | None = None
    result: dict[str, Any] | None = None
    error_message: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "job_id": self.job_id,
            "mode": self.mode,
            "status": self.status,
            "space_release_mode": self.space_release_mode,
            "phase": self.phase,
            "active_store_id": self.active_store_id,
            "release_only": self.release_only,
            "lifecycle_filters": list(self.lifecycle_filters),
            "categories": list(self.categories),
            "created_at": _datetime_to_iso(self.created_at),
            "updated_at": _datetime_to_iso(self.updated_at),
            "started_at": _datetime_to_iso(self.started_at),
            "completed_at": _datetime_to_iso(self.completed_at),
            "result": self.result,
            "error_message": self.error_message,
        }


def _next_scheduled_local_datetime(now_local: datetime, hour: int, minute: int) -> datetime:
    candidate = now_local.replace(hour=hour, minute=minute, second=0, microsecond=0)
    if candidate <= now_local:
        candidate = candidate + timedelta(days=1)
    return candidate


def _should_run_misfire_catchup(
    now_local: datetime,
    last_run_local_date: str | None,
    hour: int,
    minute: int,
) -> bool:
    today = now_local.date()
    today_str = today.isoformat()
    if last_run_local_date == today_str:
        return False
    scheduled_today = now_local.replace(hour=hour, minute=minute, second=0, microsecond=0)
    if now_local >= scheduled_today:
        return True
    if last_run_local_date is not None and last_run_local_date < (today - timedelta(days=1)).isoformat():
        return True
    return False


def _parse_iso_timestamp(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def _format_duration_hours(seconds: int) -> str:
    if seconds % 3600 == 0 and seconds >= 3600:
        return f"{seconds // 3600} 小时"
    if seconds >= 60:
        return f"{max(1, seconds // 60)} 分钟"
    return f"{seconds} 秒"


def _format_bytes_policy(num_bytes: int) -> str:
    if num_bytes >= 1024**3 and num_bytes % (1024**3) == 0:
        return f"{num_bytes // (1024**3)} GB"
    return f"{max(1, num_bytes // (1024**2))} MB"


class LogsManagementService:
    """Logs 工作区与三层生命周期治理服务（原生异步 + sqlite_engine + file_io）。

    1. **用户可见历史**（`chat_bubbles`）：仅支持用户在手动清理页显式预览/删除与释放空间。
    2. **执行期状态**（`conversations` / `focus_context` / `communication_messages` / `terminal_history` /
       遗留 `context_compression_archive`）：通过持久化延迟删除队列 + 每日 04:00（含开机漏跑补偿）
       按宽限窗自动物理清理已结束任务与已删除终端墓碑，绝不触碰运行中/暂停中任务。
    3. **排障诊断日志**（`llm_http_trace` / `agent_trace_markdown` / `agent_execution_loop_log`）：
       按保留天数 + 高低容量双水位在后台自动滚动淘汰，并支持旧分片清理。
    """

    def __init__(
        self,
        paths_accessor: Callable[[], LogsStorePaths] | None = None,
        maintenance_gateway: SqliteStoreMaintenanceGateway | None = None,
        *,
        file_io_service: FileIoService | None = None,
        sqlite_engine: SqliteEngineService | None = None,
        retention_config_accessor: Callable[[], LogsRetentionConfig] | None = None,
        llm_trace_config_accessor: Callable[[], LlmHttpTraceConfig] | None = None,
    ) -> None:
        self._paths_accessor = paths_accessor or log_store_paths_from_config
        self._maintenance_gateway = maintenance_gateway or SafeSqliteStoreMaintenanceGateway()
        self._owns_file_io = file_io_service is None
        self._file_io = file_io_service or FileIoFactory.create()
        self._owns_sqlite_engine = sqlite_engine is None
        self._sqlite_engine = sqlite_engine or SqliteEngineFactory.create(
            maintenance_lease=get_sqlite_maintenance_coordinator(),
        )
        self._retention_config_accessor = retention_config_accessor or self._default_retention_config
        self._llm_trace_config_accessor = llm_trace_config_accessor or self._default_llm_trace_config

        self._deferred_store = DeferredCleanupStore(
            db_path_accessor=lambda: self._paths_accessor().resolved_deferred_cleanup_db,
            sqlite_engine=self._sqlite_engine,
            path_exists_fn=self._apath_exists,
        )
        self._owned_db_ids: dict[Path, str] = {}
        self._jobs_lock = threading.RLock()
        self._jobs: dict[str, CleanupJobState] = {}
        self._job_tasks: set[asyncio.Task[Any]] = set()
        self._enqueue_tasks: set[asyncio.Task[Any]] = set()
        self._cleanup_lock_guard = threading.Lock()
        self._cleanup_async_lock: asyncio.Lock | None = None
        self._cleanup_async_lock_loop: asyncio.AbstractEventLoop | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._scheduler_task: asyncio.Task[Any] | None = None
        self._scheduler_wake_event: asyncio.Event | None = None
        self._closed = False
        self._closing = False

        # 仅面向完全无外部事件循环的纯同步调用兜底（生产及 async 测试不创建）。
        self._portal_lock = threading.Lock()
        self._portal_loop: asyncio.AbstractEventLoop | None = None
        self._portal_thread: threading.Thread | None = None

    @staticmethod
    def _default_retention_config() -> LogsRetentionConfig:
        return ConfigRegistry.instance().logs_retention

    @staticmethod
    def _default_llm_trace_config() -> LlmHttpTraceConfig:
        return ConfigRegistry.instance().llm_http_trace

    def bind_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        if not self._closed and not loop.is_closed():
            self._loop = loop

    def _capture_running_loop(self) -> asyncio.AbstractEventLoop | None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return None
        if not loop.is_closed():
            self._loop = loop
            return loop
        return None

    def _get_cleanup_lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        with self._cleanup_lock_guard:
            if self._cleanup_async_lock is None or self._cleanup_async_lock_loop is not loop:
                self._cleanup_async_lock = asyncio.Lock()
                self._cleanup_async_lock_loop = loop
            return self._cleanup_async_lock

    def _retention_config(self) -> LogsRetentionConfig:
        try:
            return self._retention_config_accessor()
        except Exception:
            return LogsRetentionConfig()

    def _llm_trace_config(self) -> LlmHttpTraceConfig:
        try:
            return self._llm_trace_config_accessor()
        except Exception:
            return LlmHttpTraceConfig()

    def _ensure_sync_portal_loop(self) -> asyncio.AbstractEventLoop:
        with self._portal_lock:
            if (
                self._portal_loop is not None
                and not self._portal_loop.is_closed()
                and self._portal_loop.is_running()
            ):
                return self._portal_loop
            ready = threading.Event()
            holder: dict[str, asyncio.AbstractEventLoop] = {}

            def _runner() -> None:
                loop = asyncio.new_event_loop()
                asyncio.set_event_loop(loop)
                holder["loop"] = loop
                self._portal_loop = loop
                self._loop = loop
                ready.set()
                try:
                    loop.run_forever()
                finally:
                    pending = asyncio.all_tasks(loop)
                    for task in pending:
                        task.cancel()
                    if pending:
                        loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
                    loop.close()

            thread = threading.Thread(
                target=_runner,
                name="logs-mgmt-sync-portal",
                daemon=True,
            )
            self._portal_thread = thread
            thread.start()
            ready.wait(timeout=5.0)
            loop = holder.get("loop")
            if loop is None:
                raise RuntimeError("Failed to start logs management portal event loop.")
            return loop

    def _run_sync(self, coro_factory: Callable[[], Awaitable[_T]]) -> _T:
        if self._file_io.is_closed:
            raise FileIoClosedError("FileIoService is closed.")
        if self._sqlite_engine.is_closed:
            raise SqliteEngineClosedError("SqliteEngineService is closed.")
        if self._file_io.has_running_loop:
            return self._file_io.run_on_loop_sync(coro_factory)
        if self._sqlite_engine.has_running_loop:
            return self._sqlite_engine.run_on_loop_sync(coro_factory)
        target_loop = self._loop
        if target_loop is not None and not target_loop.is_closed() and target_loop.is_running():
            try:
                running = asyncio.get_running_loop()
            except RuntimeError:
                running = None
            if running is target_loop:
                raise RuntimeError("Cannot call sync LogsManagementService method on the owning event loop thread.")
            return asyncio.run_coroutine_threadsafe(coro_factory(), target_loop).result(timeout=60.0)
        portal = self._ensure_sync_portal_loop()
        return asyncio.run_coroutine_threadsafe(coro_factory(), portal).result(timeout=60.0)

    def _ensure_open_engines(self) -> None:
        if self._file_io.is_closed:
            raise FileIoClosedError("FileIoService is closed.")
        if self._sqlite_engine.is_closed:
            raise SqliteEngineClosedError("SqliteEngineService is closed.")

    async def _apath_exists(self, path: Path) -> bool:
        self._ensure_open_engines()
        try:
            await self._file_io.stat(path, ctx=_LOGS_FILE_CTX)
        except FileIoClosedError:
            raise
        except (FileNotFoundError, NotADirectoryError, OSError, FileIoError):
            return False
        return True

    async def _asqlite_store_size(self, db_path: Path) -> int:
        self._ensure_open_engines()
        targets = (db_path, Path(str(db_path) + "-wal"), Path(str(db_path) + "-shm"))

        async def _one(target: Path) -> int:
            try:
                st = await self._file_io.stat(target, ctx=_LOGS_FILE_CTX)
            except FileIoClosedError:
                raise
            except (FileNotFoundError, NotADirectoryError, OSError, FileIoError):
                return 0
            return int(st.size) if st.is_file else 0

        return sum(await asyncio.gather(*(_one(target) for target in targets)))

    async def _adirectory_metrics(self, path: Path) -> tuple[int, int]:
        """返回目录下的 (总字节数, 普通文件数)。"""
        self._ensure_open_engines()
        try:
            st = await self._file_io.stat(path, ctx=_LOGS_FILE_CTX)
        except FileIoClosedError:
            raise
        except (FileNotFoundError, NotADirectoryError, OSError, FileIoError):
            return 0, 0
        if not st.is_dir:
            return 0, 0
        total_size = 0
        total_files = 0
        async for batch in self._file_io.iter_dir(
            path,
            predicate=lambda entry: entry.is_file,
            ctx=_LOGS_FILE_CTX,
        ):
            for entry in batch:
                total_files += 1
                total_size += int(entry.size or 0)
        return total_size, total_files

    async def _afile_mtime(self, path: Path) -> float:
        self._ensure_open_engines()
        try:
            st = await self._file_io.stat(path, ctx=_LOGS_FILE_CTX)
        except FileIoClosedError:
            raise
        except (FileNotFoundError, NotADirectoryError, OSError, FileIoError):
            return float("inf")
        return st.mtime_ns / 1_000_000_000.0

    async def _alist_agent_trace_task_dirs(self, traces_dir: Path) -> list[Path]:
        self._ensure_open_engines()
        try:
            st = await self._file_io.stat(traces_dir, ctx=_LOGS_FILE_CTX)
        except FileIoClosedError:
            raise
        except (FileNotFoundError, NotADirectoryError, OSError, FileIoError):
            return []
        if not st.is_dir:
            return []
        root = Path(st.path)
        result: list[Path] = []
        async for batch in self._file_io.iter_dir(root, max_depth=0, ctx=_LOGS_FILE_CTX):
            for entry in batch:
                if entry.name == EXECUTION_LOOP_LOG_SUBDIR or entry.is_symlink or not entry.is_dir:
                    continue
                candidate = Path(entry.path)
                try:
                    candidate.resolve().relative_to(root)
                except (OSError, ValueError):
                    continue
                result.append(candidate)
        result.sort()
        return result

    async def _alist_dir_files_with_suffix(self, directory: Path, suffix: str) -> list[Path]:
        self._ensure_open_engines()
        try:
            st = await self._file_io.stat(directory, ctx=_LOGS_FILE_CTX)
        except FileIoClosedError:
            raise
        except (FileNotFoundError, NotADirectoryError, OSError, FileIoError):
            return []
        if not st.is_dir:
            return []
        root = Path(st.path)
        result: list[Path] = []
        async for batch in self._file_io.iter_dir(
            root,
            max_depth=0,
            predicate=lambda entry: entry.is_file and not entry.is_symlink and entry.name.endswith(suffix),
            ctx=_LOGS_FILE_CTX,
        ):
            for entry in batch:
                candidate = Path(entry.path)
                try:
                    candidate.resolve().relative_to(root)
                except (OSError, ValueError):
                    continue
                result.append(candidate)
        result.sort()
        return result

    async def _alist_loop_log_files(self, loop_dir: Path) -> list[Path]:
        return await self._alist_dir_files_with_suffix(loop_dir, ".log")

    async def _alist_orchestrator_log_files(self, orch_dir: Path) -> list[Path]:
        return await self._alist_dir_files_with_suffix(orch_dir, ".md")

    async def _alist_immediate_subdirs(self, root_dir: Path) -> list[Path]:
        self._ensure_open_engines()
        try:
            st = await self._file_io.stat(root_dir, ctx=_LOGS_FILE_CTX)
        except FileIoClosedError:
            raise
        except (FileNotFoundError, NotADirectoryError, OSError, FileIoError):
            return []
        if not st.is_dir:
            return []
        root = Path(st.path)
        result: list[Path] = []
        async for batch in self._file_io.iter_dir(root, max_depth=0, ctx=_LOGS_FILE_CTX):
            for entry in batch:
                if entry.is_symlink or not entry.is_dir:
                    continue
                candidate = Path(entry.path)
                try:
                    candidate.resolve().relative_to(root)
                except (OSError, ValueError):
                    continue
                result.append(candidate)
        result.sort()
        return result

    async def _adelete_archive_file(self, archive_dir: Path, raw_path: Any) -> bool:
        if not raw_path:
            return False
        self._ensure_open_engines()
        try:
            path = Path(str(raw_path)).expanduser()
            archive_root = archive_dir.expanduser().resolve()
            resolved = path.resolve()
            resolved.relative_to(archive_root)
        except (OSError, ValueError):
            return False
        try:
            st = await self._file_io.stat(resolved, ctx=_LOGS_FILE_CTX)
            if not st.is_file:
                return False
            result = await self._file_io.atomic_delete(resolved, ctx=_LOGS_FILE_CTX)
            return bool(result.deleted)
        except FileIoClosedError:
            raise
        except (FileNotFoundError, OSError, FileIoError):
            return False

    async def _adelete_dir_tree(self, directory: Path, *, root_boundary: Path | None = None) -> int:
        self._ensure_open_engines()
        try:
            st = await self._file_io.stat(directory, ctx=_LOGS_FILE_CTX)
        except FileIoClosedError:
            raise
        except (FileNotFoundError, NotADirectoryError, OSError, FileIoError):
            return 0
        if not st.is_dir or st.is_symlink:
            return 0
        if root_boundary is not None:
            try:
                Path(st.path).resolve().relative_to(root_boundary.expanduser().resolve())
            except (OSError, ValueError):
                return 0
        files_to_delete: list[Path] = []
        subdirs: list[Path] = []
        async for batch in self._file_io.iter_dir(directory, ctx=_LOGS_FILE_CTX):
            for entry in batch:
                if entry.is_symlink:
                    continue
                if entry.is_file:
                    files_to_delete.append(Path(entry.path))
                elif entry.is_dir:
                    subdirs.append(Path(entry.path))
        deleted = 0
        for file_path in files_to_delete:
            try:
                result = await self._file_io.atomic_delete(file_path, ctx=_LOGS_FILE_CTX)
                if result.deleted:
                    deleted += 1
            except FileIoClosedError:
                raise
            except (OSError, FileIoError):
                continue
        subdirs.sort(key=lambda item: len(item.parts), reverse=True)
        for dir_path in subdirs:
            try:
                await self._file_io.remove_empty_dir(dir_path, ctx=_LOGS_FILE_CTX)
            except FileIoClosedError:
                raise
            except (OSError, FileIoError):
                continue
        try:
            await self._file_io.remove_empty_dir(directory, ctx=_LOGS_FILE_CTX)
        except FileIoClosedError:
            raise
        except (OSError, FileIoError):
            pass
        return deleted

    async def _resolve_db_handle(self, db_path: Path) -> DatabaseHandle | None:
        self._ensure_open_engines()
        if not await self._apath_exists(db_path):
            return None
        resolved = db_path.expanduser().resolve(strict=False)
        existing = self._sqlite_engine.find_database_by_path(resolved)
        if existing is not None:
            return existing
        db_id = self._owned_db_ids.get(resolved)
        if db_id is None:
            digest = hashlib.sha1(os.fsencode(resolved)).hexdigest()[:12]
            db_id = f"logs_mgmt:{digest}"
            self._sqlite_engine.register_database(
                DatabaseProfile(
                    db_id=db_id,
                    path=resolved,
                    tier=DatabaseTier.COLD,
                    foreign_keys=True,
                    schema_initializer=None,
                )
            )
            self._owned_db_ids[resolved] = db_id
            return self._sqlite_engine.get_database(db_id)
        try:
            return self._sqlite_engine.get_database(db_id)
        except Exception:
            self._owned_db_ids.pop(resolved, None)
            self._sqlite_engine.register_database(
                DatabaseProfile(
                    db_id=db_id,
                    path=resolved,
                    tier=DatabaseTier.COLD,
                    foreign_keys=True,
                    schema_initializer=None,
                )
            )
            self._owned_db_ids[resolved] = db_id
            return self._sqlite_engine.get_database(db_id)

    async def _atable_exists(self, handle: DatabaseHandle, table_name: str) -> bool:
        try:
            res = await handle.query_one(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
                (table_name,),
                lane=ReadLane.HEAVY,
                ctx=_LOGS_SQLITE_CTX,
            )
            return bool(res.rows)
        except sqlite3.OperationalError:
            return False

    async def _atable_columns(self, handle: DatabaseHandle, table_name: str) -> set[str]:
        if not await self._atable_exists(handle, table_name):
            return set()
        res = await handle.query_all(
            f"PRAGMA table_info({table_name})",
            (),
            lane=ReadLane.HEAVY,
            ctx=_LOGS_SQLITE_CTX,
        )
        return {str(row[1]) for row in res.rows}

    async def _acount_rows(self, db_path: Path, table_name: str) -> int:
        handle = await self._resolve_db_handle(db_path)
        if handle is None:
            return 0
        try:
            if not await self._atable_exists(handle, table_name):
                return 0
            res = await handle.query_one(
                f"SELECT COUNT(*) FROM {table_name}",
                (),
                lane=ReadLane.HEAVY,
                ctx=_LOGS_SQLITE_CTX,
            )
            return int(res.rows[0][0]) if res.rows else 0
        except sqlite3.Error:
            return 0

    async def _acount_where(
        self,
        db_path: Path,
        table_name: str,
        where_sql: str,
        params: list[Any],
    ) -> int:
        handle = await self._resolve_db_handle(db_path)
        if handle is None:
            return 0
        try:
            if not await self._atable_exists(handle, table_name):
                return 0
            res = await handle.query_one(
                f"SELECT COUNT(*) FROM {table_name} WHERE {where_sql}",
                tuple(params),
                lane=ReadLane.HEAVY,
                ctx=_LOGS_SQLITE_CTX,
            )
            return int(res.rows[0][0]) if res.rows else 0
        except sqlite3.Error:
            return 0

    async def _adelete_where(
        self,
        db_path: Path,
        table_name: str,
        where_sql: str,
        params: list[Any],
        *,
        foreign_keys: bool = False,
    ) -> int:
        handle = await self._resolve_db_handle(db_path)
        if handle is None:
            return 0

        def _tx(conn: sqlite3.Connection) -> int:
            if foreign_keys:
                conn.execute("PRAGMA foreign_keys=ON")
            row = conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
                (table_name,),
            ).fetchone()
            if row is None:
                return 0
            result = conn.execute(f"DELETE FROM {table_name} WHERE {where_sql}", tuple(params))
            return int(result.rowcount or 0)

        deleted, _receipt = await handle.write_transaction(_tx, ctx=_LOGS_SQLITE_CTX)
        return int(deleted)

    async def _adelete_task_orchestration(self, db_path: Path, scope: CleanupScope) -> int:
        if not scope.task_ids:
            return 0
        handle = await self._resolve_db_handle(db_path)
        if handle is None:
            return 0
        task_values = sorted(scope.task_ids)
        placeholders = _placeholders(task_values)
        child_tables = (
            "orchestration_search_docs",
            "orchestration_digests",
            "orchestration_events",
            "orchestration_id_counters",
            "worker_instance_profiles",
            "problem_assignments",
            "knowledge_artifacts",
            "knowledge_claims",
            "dependency_edges",
            "problem_approaches",
            "problem_nodes",
            "task_tracks",
        )

        def _tx(conn: sqlite3.Connection) -> int:
            conn.execute("PRAGMA foreign_keys=ON")
            existing = {
                str(r[0])
                for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
            }
            if "orchestration_fts" in existing and "orchestration_search_docs" in existing:
                conn.execute(
                    "DELETE FROM orchestration_fts WHERE rowid IN ("
                    "SELECT rowid FROM orchestration_search_docs WHERE task_id IN (" + placeholders + "))",
                    tuple(task_values),
                )
            child_deleted = 0
            for tbl in child_tables:
                if tbl in existing:
                    res = conn.execute(
                        f"DELETE FROM {tbl} WHERE task_id IN ({placeholders})",
                        tuple(task_values),
                    )
                    child_deleted += int(res.rowcount or 0)
            if "task_charters" in existing:
                res = conn.execute(
                    f"DELETE FROM task_charters WHERE task_id IN ({placeholders})",
                    tuple(task_values),
                )
                return int(res.rowcount or 0) or (1 if child_deleted > 0 else 0)
            return 1 if child_deleted > 0 else 0

        deleted, _receipt = await handle.write_transaction(_tx, ctx=_LOGS_SQLITE_CTX)
        return int(deleted)

    # ------------------------------------------------------------------
    # Manual cleanup jobs & public capabilities/overview
    # ------------------------------------------------------------------

    async def aget_capabilities(self) -> dict[str, Any]:
        self._ensure_open_engines()
        self._capture_running_loop()
        pending = await monitored_to_thread(
            pending_sqlite_compaction_summaries,
            controlled_log_database_paths(self._paths_accessor()),
            pool=BlockingPool.DIAGNOSTIC,
            caller="logs_management.capabilities",
            operation="logs.pending_compactions",
        )
        return {
            "supported_space_release_modes": sorted(SUPPORTED_SPACE_RELEASE_MODES),
            "release_only_retry_supported": True,
            "pending_compaction_count": len(pending),
            "pending_compactions": pending,
            "manual_cleanup_categories": sorted(MANUAL_CLEANUP_CATEGORIES),
        }

    def get_capabilities(self) -> dict[str, Any]:
        return self._run_sync(self.aget_capabilities)

    async def aget_overview(self) -> dict[str, Any]:
        self._ensure_open_engines()
        self._capture_running_loop()
        paths = self._paths_accessor()
        retention = self._retention_config()
        llm_trace_cfg = self._llm_trace_config()
        grace_text = _format_duration_hours(retention.execution_state_grace_seconds)
        sched_text = f"{retention.schedule_hour:02d}:{retention.schedule_minute:02d}"

        llm_overview, conv_overview, trace_md_overview, loop_overview, orch_log_overview, cc_overview = await asyncio.gather(
            monitored_to_thread(
                trace_storage_overview,
                paths.llm_http_trace_db.parent,
                pool=BlockingPool.DIAGNOSTIC,
                caller="logs_management.overview",
                operation="logs.llm_http_trace_overview",
            ),
            self._aconversations_overview(paths),
            self._aagent_trace_markdown_overview(paths.agent_traces_dir),
            self._aagent_execution_loop_overview(paths.agent_traces_dir),
            self._aorchestrator_logs_overview(paths.resolved_orchestrator_logs_dir),
            self._acontext_compression_overview(paths.context_compression_dir, paths.context_compression_db),
        )
        comm_item, bubble_item, focus_item, orch_db_item, term_item = await asyncio.gather(
            self._asqlite_store_overview(
                store_id=CATEGORY_COMMUNICATION_MESSAGES,
                title=CATEGORY_LABELS[CATEGORY_COMMUNICATION_MESSAGES],
                db_path=paths.communication_db,
                table_name="communication_messages",
                governance_group=GOVERNANCE_AUTO_EXECUTION_STATE,
                cleanup_policy=f"任务终态后缓冲 {grace_text}，每日 {sched_text} 延迟队列自动清理",
            ),
            self._asqlite_store_overview(
                store_id=CATEGORY_CHAT_BUBBLES,
                title=CATEGORY_LABELS[CATEGORY_CHAT_BUBBLES],
                db_path=paths.chat_bubbles_db,
                table_name="chat_bubble_messages",
                governance_group=GOVERNANCE_MANUAL_USER_HISTORY,
                cleanup_policy="仅用户手动清理（保护用户聊天历史浏览）",
            ),
            self._asqlite_store_overview(
                store_id=CATEGORY_FOCUS_CONTEXT,
                title=CATEGORY_LABELS[CATEGORY_FOCUS_CONTEXT],
                db_path=paths.focus_context_db,
                table_name="focus_jobs",
                governance_group=GOVERNANCE_AUTO_EXECUTION_STATE,
                cleanup_policy=f"任务终态后缓冲 {grace_text}，每日 {sched_text} 延迟队列自动清理",
            ),
            self._asqlite_store_overview(
                store_id=CATEGORY_TASK_ORCHESTRATION,
                title=CATEGORY_LABELS[CATEGORY_TASK_ORCHESTRATION],
                db_path=paths.resolved_task_orchestration_db,
                table_name="task_charters",
                governance_group=GOVERNANCE_AUTO_EXECUTION_STATE,
                cleanup_policy=f"任务终态后缓冲 {grace_text}，每日 {sched_text} 延迟队列自动清理",
            ),
            self._asqlite_store_overview(
                store_id=CATEGORY_TERMINAL_HISTORY,
                title=CATEGORY_LABELS[CATEGORY_TERMINAL_HISTORY],
                db_path=paths.terminal_db,
                table_name="terminals",
                governance_group=GOVERNANCE_AUTO_EXECUTION_STATE,
                cleanup_policy=f"终端删除或任务终态后缓冲 {grace_text}，每日 {sched_text} 延迟队列自动清理",
            ),
        )

        llm_days = (
            f"{llm_trace_cfg.retention_days} 天"
            if llm_trace_cfg.retention_days is not None
            else "无天数上限"
        )
        llm_item = {
            "store_id": CATEGORY_LLM_HTTP_TRACE,
            "title": CATEGORY_LABELS[CATEGORY_LLM_HTTP_TRACE],
            **llm_overview,
            "governance_group": GOVERNANCE_AUTO_DIAGNOSTIC_LOG,
            "cleanup_policy": (
                f"自动兜底：滚动分片保留 {llm_days} / "
                f"高水位 {_format_bytes_policy(llm_trace_cfg.high_watermark_bytes)}"
            ),
        }
        conv_overview["governance_group"] = GOVERNANCE_AUTO_EXECUTION_STATE
        conv_overview["cleanup_policy"] = f"任务终态后缓冲 {grace_text}，每日 {sched_text} 延迟队列自动清理"
        cc_overview["governance_group"] = GOVERNANCE_AUTO_EXECUTION_STATE
        cc_overview["cleanup_policy"] = f"历史遗留空壳，随每日 {sched_text} 延迟队列自动清理"
        trace_md_overview["governance_group"] = GOVERNANCE_AUTO_DIAGNOSTIC_LOG
        trace_md_overview["cleanup_policy"] = (
            f"自动兜底：保留 {retention.agent_trace_retention_days} 天 / "
            f"高水位 {_format_bytes_policy(retention.agent_trace_high_watermark_bytes)}"
        )
        loop_overview["governance_group"] = GOVERNANCE_AUTO_DIAGNOSTIC_LOG
        loop_overview["cleanup_policy"] = (
            f"自动兜底：保留 {retention.loop_log_retention_days} 天 / "
            f"高水位 {_format_bytes_policy(retention.loop_log_high_watermark_bytes)}"
        )
        orch_log_overview["governance_group"] = GOVERNANCE_AUTO_DIAGNOSTIC_LOG
        orch_log_overview["cleanup_policy"] = (
            f"自动兜底：保留 {retention.orchestrator_log_retention_days} 天 / "
            f"高水位 {_format_bytes_policy(retention.orchestrator_log_high_watermark_bytes)}"
        )

        items = [
            bubble_item,
            conv_overview,
            focus_item,
            orch_db_item,
            comm_item,
            term_item,
            cc_overview,
            llm_item,
            trace_md_overview,
            loop_overview,
            orch_log_overview,
        ]
        pending_count, sched_state = await asyncio.gather(
            self._deferred_store.acount_pending(),
            self._deferred_store.aget_scheduler_state(),
        )
        now_local = datetime.now().astimezone()
        next_run = _next_scheduled_local_datetime(
            now_local, retention.schedule_hour, retention.schedule_minute
        )
        automation = {
            "enabled": retention.enabled,
            "schedule_time": sched_text,
            "grace_window_hours": round(retention.execution_state_grace_seconds / 3600.0, 2),
            "pending_queue_count": pending_count,
            "last_run_local_date": sched_state.last_run_local_date if sched_state else None,
            "last_run_completed_at": sched_state.last_run_completed_at if sched_state else None,
            "last_run_status": sched_state.last_run_status if sched_state else None,
            "next_run_at": next_run.isoformat() if retention.enabled else None,
            "last_run_summary": sched_state.last_run_summary if sched_state else None,
        }
        return {
            "items": items,
            "total_size_bytes": sum(int(item["size_bytes"]) for item in items),
            "automation": automation,
        }

    def get_overview(self) -> dict[str, Any]:
        return self._run_sync(self.aget_overview)

    async def acreate_cleanup_job(
        self,
        *,
        mode: str,
        lifecycle_filters: Iterable[str],
        categories: Iterable[str],
        space_release_mode: str = SPACE_RELEASE_MODE_LOGICAL_ONLY,
        release_only: bool = False,
    ) -> dict[str, Any]:
        self._ensure_open_engines()
        self._capture_running_loop()
        normalized_mode = _normalize_cleanup_mode(mode)
        normalized_lifecycle = _normalize_lifecycle_filters(lifecycle_filters)
        normalized_categories = _normalize_manual_categories(categories)
        normalized_space_release_mode = _normalize_space_release_mode(space_release_mode)
        if release_only and (
            normalized_mode != CLEANUP_MODE_EXECUTE
            or normalized_space_release_mode != SPACE_RELEASE_MODE_SAFE_PHYSICAL_RELEASE
        ):
            raise ValueError("仅空间释放重试必须使用 execute + safe_physical_release。")
        now = _utc_now()
        job = CleanupJobState(
            job_id=uuid.uuid4().hex,
            mode=normalized_mode,
            status=CLEANUP_JOB_STATUS_QUEUED,
            space_release_mode=normalized_space_release_mode,
            phase=CLEANUP_PHASE_RESOLVING_SCOPE,
            active_store_id=None,
            lifecycle_filters=normalized_lifecycle,
            categories=normalized_categories,
            created_at=now,
            updated_at=now,
            release_only=release_only,
        )
        with self._jobs_lock:
            self._jobs[job.job_id] = job
        task = get_runtime_task_registry().create_task(
            self._arun_cleanup_job(job.job_id),
            task_name=f"logs-cleanup-job-{job.job_id[:8]}",
            owner_type="logs_management",
            owner_id=job.job_id,
            task_class="cleanup_job",
            diagnostic_context={"mode": normalized_mode, "categories": list(normalized_categories)},
        )
        self._job_tasks.add(task)
        task.add_done_callback(self._job_tasks.discard)
        return job.to_dict()

    def create_cleanup_job(
        self,
        *,
        mode: str,
        lifecycle_filters: Iterable[str],
        categories: Iterable[str],
        space_release_mode: str = SPACE_RELEASE_MODE_LOGICAL_ONLY,
        release_only: bool = False,
    ) -> dict[str, Any]:
        return self._run_sync(
            lambda: self.acreate_cleanup_job(
                mode=mode,
                lifecycle_filters=lifecycle_filters,
                categories=categories,
                space_release_mode=space_release_mode,
                release_only=release_only,
            )
        )

    def get_cleanup_job(self, job_id: str) -> dict[str, Any] | None:
        with self._jobs_lock:
            job = self._jobs.get(job_id)
            return job.to_dict() if job is not None else None

    def list_cleanup_jobs(
        self,
        *,
        limit: int = 10,
        active_only: bool = False,
    ) -> dict[str, Any]:
        del active_only
        normalized_limit = max(1, min(int(limit), 50))
        active_statuses = {CLEANUP_JOB_STATUS_QUEUED, CLEANUP_JOB_STATUS_RUNNING}
        with self._jobs_lock:
            jobs = [
                job
                for job in self._jobs.values()
                if job.mode == CLEANUP_MODE_EXECUTE and job.status in active_statuses
            ]
        jobs.sort(key=lambda job: job.created_at, reverse=True)
        return {
            "items": [job.to_dict() for job in jobs[:normalized_limit]],
            "active_count": len(jobs),
            "volatile": True,
            "retention_note": "只返回当前后端进程内未完成的 execute 删除任务；预览任务和已完成删除任务不会出现在恢复列表中，后端重启后未完成任务状态不会保留。",
        }

    async def apreview_cleanup(
        self,
        *,
        lifecycle_filters: Iterable[str],
        categories: Iterable[str],
        space_release_mode: str = SPACE_RELEASE_MODE_LOGICAL_ONLY,
    ) -> dict[str, Any]:
        self._ensure_open_engines()
        self._capture_running_loop()
        async with self._get_cleanup_lock():
            return await self._abuild_cleanup_result(
                lifecycle_filters=tuple(lifecycle_filters),
                categories=tuple(categories),
                execute=False,
                space_release_mode=space_release_mode,
            )

    def preview_cleanup(
        self,
        *,
        lifecycle_filters: Iterable[str],
        categories: Iterable[str],
        space_release_mode: str = SPACE_RELEASE_MODE_LOGICAL_ONLY,
    ) -> dict[str, Any]:
        return self._run_sync(
            lambda: self.apreview_cleanup(
                lifecycle_filters=lifecycle_filters,
                categories=categories,
                space_release_mode=space_release_mode,
            )
        )

    async def aexecute_cleanup(
        self,
        *,
        lifecycle_filters: Iterable[str],
        categories: Iterable[str],
        space_release_mode: str = SPACE_RELEASE_MODE_LOGICAL_ONLY,
        release_only: bool = False,
    ) -> dict[str, Any]:
        self._ensure_open_engines()
        self._capture_running_loop()
        async with self._get_cleanup_lock():
            return await self._abuild_cleanup_result(
                lifecycle_filters=tuple(lifecycle_filters),
                categories=tuple(categories),
                execute=True,
                space_release_mode=space_release_mode,
                release_only=release_only,
            )

    def execute_cleanup(
        self,
        *,
        lifecycle_filters: Iterable[str],
        categories: Iterable[str],
        space_release_mode: str = SPACE_RELEASE_MODE_LOGICAL_ONLY,
        release_only: bool = False,
    ) -> dict[str, Any]:
        return self._run_sync(
            lambda: self.aexecute_cleanup(
                lifecycle_filters=lifecycle_filters,
                categories=categories,
                space_release_mode=space_release_mode,
                release_only=release_only,
            )
        )

    async def _arun_cleanup_job(self, job_id: str) -> None:
        async with self._get_cleanup_lock():
            self._update_job(
                job_id,
                status=CLEANUP_JOB_STATUS_RUNNING,
                phase=CLEANUP_PHASE_RESOLVING_SCOPE,
                active_store_id=None,
                started_at=_utc_now(),
            )
            try:
                job = self._get_job_state(job_id)
                result = await self._abuild_cleanup_result(
                    lifecycle_filters=job.lifecycle_filters,
                    categories=job.categories,
                    execute=job.mode == CLEANUP_MODE_EXECUTE,
                    space_release_mode=job.space_release_mode,
                    release_only=job.release_only,
                    progress_callback=lambda phase, store_id=None: self._update_job(
                        job_id,
                        phase=phase,
                        active_store_id=store_id,
                    ),
                )
                self._update_job(
                    job_id,
                    status=CLEANUP_JOB_STATUS_SUCCEEDED,
                    phase=CLEANUP_PHASE_COMPLETED,
                    active_store_id=None,
                    completed_at=_utc_now(),
                    result=result,
                )
            except asyncio.CancelledError:
                self._update_job(
                    job_id,
                    status="cancelled",
                    phase=CLEANUP_PHASE_FAILED,
                    active_store_id=None,
                    completed_at=_utc_now(),
                    error_message="日志清理任务已取消。",
                )
                raise
            except Exception:
                logger.exception("日志清理任务执行失败: job_id=%s", job_id)
                self._update_job(
                    job_id,
                    status=CLEANUP_JOB_STATUS_FAILED,
                    phase=CLEANUP_PHASE_FAILED,
                    active_store_id=None,
                    completed_at=_utc_now(),
                    error_message="日志清理任务未完成；请稍后重试或查看各日志库的安全维护结果。",
                )

    def _get_job_state(self, job_id: str) -> CleanupJobState:
        with self._jobs_lock:
            return self._jobs[job_id]

    def _update_job(
        self,
        job_id: str,
        *,
        status: str | None = None,
        phase: str | None = None,
        active_store_id: str | None | object = _UNSET,
        started_at: datetime | None = None,
        completed_at: datetime | None = None,
        result: dict[str, Any] | None = None,
        error_message: str | None = None,
    ) -> None:
        with self._jobs_lock:
            current = self._jobs[job_id]
            self._jobs[job_id] = CleanupJobState(
                job_id=current.job_id,
                mode=current.mode,
                status=status or current.status,
                space_release_mode=current.space_release_mode,
                phase=phase if phase is not None else current.phase,
                active_store_id=(
                    current.active_store_id
                    if active_store_id is _UNSET
                    else active_store_id
                ),
                lifecycle_filters=current.lifecycle_filters,
                categories=current.categories,
                release_only=current.release_only,
                created_at=current.created_at,
                updated_at=_utc_now(),
                started_at=started_at if started_at is not None else current.started_at,
                completed_at=completed_at if completed_at is not None else current.completed_at,
                result=result if result is not None else current.result,
                error_message=error_message if error_message is not None else current.error_message,
            )

    # ------------------------------------------------------------------
    # Deferred deletion queue & daily 04:00 lifecycle/retention scheduler
    # ------------------------------------------------------------------

    def _target_event_loop(self) -> asyncio.AbstractEventLoop | None:
        try:
            running = asyncio.get_running_loop()
            if not running.is_closed():
                self._loop = running
                return running
        except RuntimeError:
            pass
        for candidate in (self._loop,):
            if candidate is not None and not candidate.is_closed() and candidate.is_running():
                return candidate
        return None

    def enqueue_task_terminal_nowait(self, task_id: str, status: str) -> None:
        """Non-blocking hot-path hook when an AgentTask transitions to terminal status."""
        if self._closed or self._closing or not task_id:
            return
        retention = self._retention_config()
        if not retention.enabled:
            return
        delete_after = time.time() + retention.execution_state_grace_seconds
        self._schedule_enqueue(
            entity_type="task",
            entity_id=task_id,
            reason=f"task:{status}",
            delete_after_at=delete_after,
        )

    def enqueue_terminal_deleted_nowait(self, terminal_id: str) -> None:
        """Non-blocking hook when a terminal is deleted (tombstone cleanup on next scheduled pass)."""
        if self._closed or self._closing or not terminal_id:
            return
        retention = self._retention_config()
        if not retention.enabled:
            return
        self._schedule_enqueue(
            entity_type="terminal",
            entity_id=terminal_id,
            reason="terminal:deleted",
            delete_after_at=time.time(),
        )

    def _schedule_enqueue(
        self,
        *,
        entity_type: str,
        entity_id: str,
        reason: str,
        delete_after_at: float,
    ) -> None:
        target_loop = self._target_event_loop()
        if target_loop is None:
            return

        async def _do_enqueue() -> None:
            if self._closed or self._closing or self._sqlite_engine.is_closed:
                return
            await self._deferred_store.aenqueue(
                entity_type=entity_type,
                entity_id=entity_id,
                reason=reason,
                delete_after_at=delete_after_at,
            )

        def _spawn() -> None:
            if self._closed or self._closing:
                return
            task = asyncio.create_task(_do_enqueue(), name=f"logs-enqueue-{entity_type}")
            self._enqueue_tasks.add(task)

            def _done(finished: asyncio.Task[Any]) -> None:
                self._enqueue_tasks.discard(finished)
                if finished.cancelled():
                    return
                exc = finished.exception()
                if exc is not None and not isinstance(exc, (SqliteEngineClosedError, FileIoClosedError)):
                    logger.warning(
                        "延迟删除入队失败: entity_type=%s entity_id=%s err=%s",
                        entity_type,
                        entity_id,
                        exc,
                    )

            task.add_done_callback(_done)

        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is target_loop:
            _spawn()
        else:
            try:
                target_loop.call_soon_threadsafe(_spawn)
            except RuntimeError:
                pass

    def start_scheduler(self) -> None:
        """Start the daily 04:00 cleanup scheduler (plus misfire catch-up) on the event loop."""
        if self._closed or self._closing:
            return
        if self._scheduler_task is not None and not self._scheduler_task.done():
            return
        retention = self._retention_config()
        if not retention.enabled:
            return
        self._capture_running_loop()
        self._scheduler_wake_event = asyncio.Event()
        self._scheduler_task = get_runtime_task_registry().create_task(
            self._ascheduler_loop(),
            task_name="logs-deferred-cleanup-scheduler",
            owner_type="logs_management",
            owner_id="daily_scheduler",
            task_class="maintenance_scheduler",
            diagnostic_context={
                "schedule_hour": retention.schedule_hour,
                "schedule_minute": retention.schedule_minute,
            },
        )

    async def _ascheduler_loop(self) -> None:
        try:
            retention = self._retention_config()
            if not retention.enabled:
                return
            state = await self._deferred_store.aget_scheduler_state()
            now_local = datetime.now().astimezone()
            last_date = state.last_run_local_date if state else None
            if _should_run_misfire_catchup(
                now_local, last_date, retention.schedule_hour, retention.schedule_minute
            ):
                delay = max(0, retention.misfire_startup_delay_seconds)
                if delay > 0:
                    await self._await_or_wake(delay)
                if not self._closed and not self._closing:
                    try:
                        await self.arun_scheduled_cleanup_pass()
                    except (asyncio.CancelledError, FileIoClosedError, SqliteEngineClosedError):
                        raise
                    except Exception:
                        logger.exception("开机漏跑补偿清理执行失败。")

            while not self._closed and not self._closing:
                retention = self._retention_config()
                if not retention.enabled:
                    break
                now_local = datetime.now().astimezone()
                next_run = _next_scheduled_local_datetime(
                    now_local, retention.schedule_hour, retention.schedule_minute
                )
                wait_seconds = max(1.0, (next_run - now_local).total_seconds())
                await self._await_or_wake(wait_seconds)
                if self._closed or self._closing:
                    break
                try:
                    await self.arun_scheduled_cleanup_pass()
                except (asyncio.CancelledError, FileIoClosedError, SqliteEngineClosedError):
                    raise
                except Exception:
                    logger.exception("每日定时日志清理执行失败。")
        except asyncio.CancelledError:
            raise

    async def _await_or_wake(self, timeout_seconds: float) -> None:
        event = self._scheduler_wake_event
        if event is None:
            await asyncio.sleep(timeout_seconds)
            return
        try:
            await asyncio.wait_for(event.wait(), timeout=timeout_seconds)
        except asyncio.TimeoutError:
            return

    async def stop_scheduler(self) -> None:
        task = self._scheduler_task
        self._scheduler_task = None
        if self._scheduler_wake_event is not None:
            self._scheduler_wake_event.set()
        if task is not None and not task.done():
            get_runtime_task_registry().cancel(
                task,
                message="logs_management shutdown",
                diagnostic_context={"component": "logs_management", "phase": "shutdown"},
            )
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass

    async def arun_scheduled_cleanup_pass(
        self,
        *,
        now: datetime | None = None,
        record_run: bool = True,
    ) -> dict[str, Any]:
        """Execute one full lifecycle + diagnostic retention cleanup pass."""
        self._ensure_open_engines()
        self._capture_running_loop()
        async with self._get_cleanup_lock():
            now_dt = now or datetime.now().astimezone()
            if now_dt.tzinfo is None:
                now_dt = now_dt.replace(tzinfo=timezone.utc)
            started_iso = now_dt.isoformat()
            now_ts = now_dt.timestamp()
            paths = self._paths_accessor()
            retention = self._retention_config()
            llm_trace_cfg = self._llm_trace_config()
            status = "succeeded"
            summary: dict[str, Any] = {
                "due_task_count": 0,
                "conversations_deleted": 0,
                "conversation_files_deleted": 0,
                "conversation_orphan_files_deleted": 0,
                "focus_context_deleted": 0,
                "task_orchestration_deleted": 0,
                "communication_messages_deleted": 0,
                "terminal_rows_deleted": 0,
                "context_compression_deleted": 0,
                "context_compression_files_deleted": 0,
                "completed_queue_purged": 0,
                "llm_http_trace_shards_remaining_over_budget": False,
                "agent_trace_files_deleted": 0,
                "loop_log_files_deleted": 0,
                "orchestrator_logs_deleted": 0,
                "auto_compacted_stores": [],
                "auto_compacted_reclaimed_bytes": 0,
            }
            try:
                ended_records = await self._aended_task_records(paths.agent_runtime_db)
                ended_task_ids = frozenset(ended_records)
                due_entries = await self._deferred_store.alist_due(now_ts, limit=2000)

                due_task_ids_set: set[str] = set()
                task_entry_keys: dict[str, str] = {}
                terminal_entry_keys: list[str] = []
                stale_task_entry_keys: list[str] = []
                for entry in due_entries:
                    if entry.entity_type == "task":
                        if entry.entity_id in ended_task_ids:
                            due_task_ids_set.add(entry.entity_id)
                            task_entry_keys[entry.entity_id] = entry.entry_key
                        else:
                            # Task is active/paused/missing: mark completed so active work is never retried/touched.
                            stale_task_entry_keys.append(entry.entry_key)
                    elif entry.entity_type == "terminal":
                        terminal_entry_keys.append(entry.entry_key)

                if stale_task_entry_keys:
                    await self._deferred_store.amark_completed(stale_task_entry_keys, now_ts=now_ts)

                # Backfill legacy/unenqueued ended tasks whose terminal timestamp exceeded the grace window.
                grace_cutoff = now_ts - retention.execution_state_grace_seconds
                for task_id, ended_ts in ended_records.items():
                    if ended_ts is not None and ended_ts <= grace_cutoff:
                        due_task_ids_set.add(task_id)

                due_tasks = sorted(due_task_ids_set)
                summary["due_task_count"] = len(due_tasks)

                for i in range(0, max(1, len(due_tasks)), _SCHEDULED_TASK_BATCH_SIZE):
                    batch = due_tasks[i : i + _SCHEDULED_TASK_BATCH_SIZE]
                    if not batch:
                        break
                    # Final safety check before touching storage: re-read ended tasks.
                    current_ended = frozenset(await self._aended_task_records(paths.agent_runtime_db))
                    safe_batch = frozenset(tid for tid in batch if tid in current_ended)
                    if safe_batch:
                        batch_scope = CleanupScope(
                            lifecycle_filters=(LIFECYCLE_ENDED_TASKS,),
                            task_ids=safe_batch,
                            scene_ids=frozenset(),
                        )
                        conv_rows, conv_files = await self._adelete_conversations(paths, batch_scope)
                        focus_rows = await self._adelete_focus_context(paths.focus_context_db, batch_scope)
                        orch_rows = await self._adelete_task_orchestration(
                            paths.resolved_task_orchestration_db, batch_scope
                        )
                        comm_rows = await self._adelete_communication_messages(paths.communication_db, batch_scope)
                        term_rows = await self._adelete_terminal_history(paths.terminal_db, batch_scope)
                        cc_rows, cc_files = await self._adelete_context_compression_archive(
                            paths.context_compression_dir,
                            paths.context_compression_db,
                            batch_scope,
                        )
                        summary["conversations_deleted"] += conv_rows
                        summary["conversation_files_deleted"] += conv_files
                        summary["focus_context_deleted"] += focus_rows
                        summary["task_orchestration_deleted"] += orch_rows
                        summary["communication_messages_deleted"] += comm_rows
                        summary["terminal_rows_deleted"] += term_rows
                        summary["context_compression_deleted"] += cc_rows
                        summary["context_compression_files_deleted"] += cc_files

                    done_keys = [task_entry_keys[tid] for tid in batch if tid in task_entry_keys]
                    if done_keys:
                        await self._deferred_store.amark_completed(done_keys, now_ts=now_ts)

                # Always sweep already-deleted terminal tombstones (zero business risk).
                tombstone_deleted = await self._adelete_where(
                    paths.terminal_db,
                    "terminals",
                    "status = 'deleted'",
                    [],
                    foreign_keys=True,
                )
                summary["terminal_rows_deleted"] += tombstone_deleted
                if terminal_entry_keys:
                    await self._deferred_store.amark_completed(terminal_entry_keys, now_ts=now_ts)

                known_task_ids = await self._aall_task_ids(paths.agent_runtime_db)
                summary["conversation_orphan_files_deleted"] = await self._asweep_orphan_conversation_dirs(
                    paths, known_task_ids, now_ts=now_ts
                )
                completed_cutoff = now_ts - retention.completed_queue_retention_days * 86400
                summary["completed_queue_purged"] = await self._deferred_store.apurge_completed_before(
                    completed_cutoff
                )

                # Phase 2: diagnostic logs automatic age + capacity dual-watermark retention.
                over_budget = await monitored_to_thread(
                    TraceShardCatalog(paths.llm_http_trace_db.parent).prune,
                    llm_trace_cfg,
                    pool=BlockingPool.DIAGNOSTIC,
                    caller="logs_management.scheduler",
                    operation="logs.prune_llm_http_trace",
                )
                summary["llm_http_trace_shards_remaining_over_budget"] = bool(over_budget)
                summary["agent_trace_files_deleted"] = await self._aprune_agent_trace_markdown(
                    paths, ended_task_ids, retention, known_task_ids=known_task_ids, now_ts=now_ts
                )
                summary["loop_log_files_deleted"] = await self._aprune_execution_loop_logs(
                    paths, ended_task_ids, retention, now_ts=now_ts
                )
                summary["orchestrator_logs_deleted"] = await self._aprune_orchestrator_logs(
                    paths, ended_task_ids, retention, known_task_ids=known_task_ids, now_ts=now_ts
                )

                # Phase 3: safe physical compaction for auto-managed SQLite DBs above freelist threshold.
                compacted_stores, reclaimed_bytes = await self._aauto_compact_sqlite_stores(paths, retention)
                summary["auto_compacted_stores"] = compacted_stores
                summary["auto_compacted_reclaimed_bytes"] = reclaimed_bytes
                return summary
            except Exception:
                status = "failed"
                raise
            finally:
                if record_run:
                    try:
                        completed_iso = datetime.now().astimezone().isoformat()
                        await self._deferred_store.arecord_scheduler_run(
                            local_date=now_dt.astimezone().date().isoformat(),
                            started_at=started_iso,
                            completed_at=completed_iso,
                            status=status,
                            summary=summary,
                        )
                    except Exception:
                        logger.exception("记录定时清理调度状态失败。")

    @staticmethod
    def _select_prunable_entries(
        eligible: list[tuple[float, Path, int]],
        *,
        total_size: int,
        retention_days: int,
        high_watermark: int,
        low_watermark: int,
        now_ts: float,
    ) -> list[Path]:
        if not eligible:
            return []
        ordered = sorted(eligible, key=lambda entry: entry[0])
        cutoff = now_ts - retention_days * 86400
        over_budget = total_size >= high_watermark
        running_size = total_size
        selected: list[Path] = []
        for mtime, target_path, size_bytes in ordered:
            if not (mtime <= cutoff or (over_budget and running_size > low_watermark)):
                break
            selected.append(target_path)
            running_size = max(0, running_size - size_bytes)
        return selected

    async def _aprune_agent_trace_markdown(
        self,
        paths: LogsStorePaths,
        ended_task_ids: frozenset[str],
        retention: LogsRetentionConfig,
        *,
        known_task_ids: set[str] | None = None,
        now_ts: float,
    ) -> int:
        dirs = await self._alist_agent_trace_task_dirs(paths.agent_traces_dir)
        if not dirs:
            return 0
        if known_task_ids is None:
            known_task_ids = await self._aall_task_ids(paths.agent_runtime_db)
        eligible: list[tuple[float, Path, int]] = []
        total_size = 0
        for d in dirs:
            size_bytes, _files = await self._adirectory_metrics(d)
            total_size += size_bytes
            is_ended = d.name in ended_task_ids
            mtime = await self._afile_mtime(d)
            is_aged_orphan = (
                known_task_ids is not None
                and d.name not in known_task_ids
                and (now_ts - mtime) >= ORPHAN_TRACE_DIR_GRACE_SECONDS
            )
            if is_ended or is_aged_orphan:
                eligible.append((mtime, d, size_bytes))
        to_delete = self._select_prunable_entries(
            eligible,
            total_size=total_size,
            retention_days=retention.agent_trace_retention_days,
            high_watermark=retention.agent_trace_high_watermark_bytes,
            low_watermark=retention.agent_trace_low_watermark_bytes,
            now_ts=now_ts,
        )
        deleted_files = 0
        trace_root = paths.agent_traces_dir
        for directory in to_delete:
            deleted_files += await self._adelete_dir_tree(directory, root_boundary=trace_root)
        return deleted_files

    async def _aprune_file_entries(
        self,
        files: list[Path],
        is_eligible_fn: Callable[[Path, float], bool],
        *,
        retention_days: int,
        high_watermark: int,
        low_watermark: int,
        now_ts: float,
    ) -> int:
        if not files:
            return 0
        eligible: list[tuple[float, Path, int]] = []
        total_size = 0
        for item in files:
            try:
                st = await self._file_io.stat(item, ctx=_LOGS_FILE_CTX)
                size_bytes = int(st.size) if st.is_file else 0
                mtime = st.mtime_ns / 1_000_000_000.0
            except (FileNotFoundError, NotADirectoryError, OSError, FileIoError):
                continue
            total_size += size_bytes
            if is_eligible_fn(item, mtime):
                eligible.append((mtime, item, size_bytes))
        to_delete = self._select_prunable_entries(
            eligible,
            total_size=total_size,
            retention_days=retention_days,
            high_watermark=high_watermark,
            low_watermark=low_watermark,
            now_ts=now_ts,
        )
        deleted_count = 0
        for item in to_delete:
            try:
                res = await self._file_io.atomic_delete(item, ctx=_LOGS_FILE_CTX)
                if res.deleted:
                    deleted_count += 1
            except FileIoClosedError:
                raise
            except (OSError, FileIoError):
                continue
        return deleted_count

    async def _aprune_execution_loop_logs(
        self,
        paths: LogsStorePaths,
        ended_task_ids: frozenset[str],
        retention: LogsRetentionConfig,
        *,
        now_ts: float,
    ) -> int:
        loop_dir = paths.agent_traces_dir / EXECUTION_LOOP_LOG_SUBDIR
        files = await self._alist_loop_log_files(loop_dir)
        if not files:
            return 0
        ended_instance_ids = await self._ainstance_ids_for_tasks(paths.agent_runtime_db, ended_task_ids)
        known_instance_ids = await self._aall_instance_ids(paths.agent_runtime_db)

        def _eligible(item: Path, mtime: float) -> bool:
            instance_id = item.name[: -len(".log")]
            if instance_id in ended_instance_ids:
                return True
            return (
                known_instance_ids is not None
                and instance_id not in known_instance_ids
                and (now_ts - mtime) >= ORPHAN_LOOP_LOG_GRACE_SECONDS
            )

        return await self._aprune_file_entries(
            files,
            _eligible,
            retention_days=retention.loop_log_retention_days,
            high_watermark=retention.loop_log_high_watermark_bytes,
            low_watermark=retention.loop_log_low_watermark_bytes,
            now_ts=now_ts,
        )

    async def _aprune_orchestrator_logs(
        self,
        paths: LogsStorePaths,
        ended_task_ids: frozenset[str],
        retention: LogsRetentionConfig,
        *,
        known_task_ids: set[str] | None = None,
        now_ts: float,
    ) -> int:
        files = await self._alist_orchestrator_log_files(paths.resolved_orchestrator_logs_dir)
        if not files:
            return 0
        if known_task_ids is None:
            known_task_ids = await self._aall_task_ids(paths.agent_runtime_db)
        ended_names = {_orchestrator_log_filename(tid) for tid in ended_task_ids}
        known_names = (
            {_orchestrator_log_filename(tid) for tid in known_task_ids}
            if known_task_ids is not None
            else None
        )

        def _eligible(item: Path, mtime: float) -> bool:
            if item.name in ended_names:
                return True
            return (
                known_names is not None
                and item.name not in known_names
                and (now_ts - mtime) >= ORPHAN_TRACE_DIR_GRACE_SECONDS
            )

        return await self._aprune_file_entries(
            files,
            _eligible,
            retention_days=retention.orchestrator_log_retention_days,
            high_watermark=retention.orchestrator_log_high_watermark_bytes,
            low_watermark=retention.orchestrator_log_low_watermark_bytes,
            now_ts=now_ts,
        )

    async def _asweep_orphan_conversation_dirs(
        self,
        paths: LogsStorePaths,
        known_task_ids: set[str] | None,
        *,
        now_ts: float,
    ) -> int:
        if known_task_ids is None:
            return 0
        conv_dir = paths.resolved_conversations_dir
        deleted_files = 0
        for sub in ("messages", "messages_log"):
            sub_root = conv_dir / sub
            for subdir in await self._alist_immediate_subdirs(sub_root):
                if subdir.name in known_task_ids:
                    continue
                mtime = await self._afile_mtime(subdir)
                if (now_ts - mtime) < ORPHAN_TRACE_DIR_GRACE_SECONDS:
                    continue
                deleted_files += await self._adelete_dir_tree(subdir, root_boundary=sub_root)
        return deleted_files

    async def _aauto_compact_sqlite_stores(
        self,
        paths: LogsStorePaths,
        retention: LogsRetentionConfig,
    ) -> tuple[list[str], int]:
        if not retention.auto_compact_enabled:
            return [], 0
        candidates = (
            (CATEGORY_CONVERSATIONS, paths.resolved_conversations_db),
            (CATEGORY_FOCUS_CONTEXT, paths.focus_context_db),
            (CATEGORY_TASK_ORCHESTRATION, paths.resolved_task_orchestration_db),
            (CATEGORY_COMMUNICATION_MESSAGES, paths.communication_db),
            (CATEGORY_TERMINAL_HISTORY, paths.terminal_db),
        )
        compacted_ids: list[str] = []
        total_reclaimed = 0
        for store_id, db_path in candidates:
            if not await self._apath_exists(db_path):
                continue
            handle = await self._resolve_db_handle(db_path)
            if handle is None:
                continue
            try:
                page_size_res, page_count_res, freelist_res = await asyncio.gather(
                    handle.query_one("PRAGMA page_size", (), lane=ReadLane.HEAVY, ctx=_LOGS_SQLITE_CTX),
                    handle.query_one("PRAGMA page_count", (), lane=ReadLane.HEAVY, ctx=_LOGS_SQLITE_CTX),
                    handle.query_one("PRAGMA freelist_count", (), lane=ReadLane.HEAVY, ctx=_LOGS_SQLITE_CTX),
                )
                page_size = int(page_size_res.rows[0][0]) if page_size_res.rows else 0
                page_count = int(page_count_res.rows[0][0]) if page_count_res.rows else 0
                freelist_count = int(freelist_res.rows[0][0]) if freelist_res.rows else 0
            except sqlite3.Error:
                continue
            if page_size <= 0 or page_count <= 0:
                continue
            freelist_bytes = page_size * freelist_count
            freelist_ratio = freelist_count / page_count
            if (
                freelist_bytes < retention.auto_compact_min_freelist_bytes
                or freelist_ratio < retention.auto_compact_min_freelist_ratio
            ):
                continue
            resolved = db_path.expanduser().resolve(strict=False)
            owned_db_id = self._owned_db_ids.pop(resolved, None)
            if owned_db_id is not None and not self._sqlite_engine.is_closed:
                try:
                    await self._sqlite_engine.unregister_database(owned_db_id)
                except Exception:
                    pass
            try:
                outcome = await monitored_to_thread(
                    lambda s=store_id, p=db_path: self._maintenance_gateway.maintain_store(store_id=s, db_path=p),
                    pool=BlockingPool.DIAGNOSTIC,
                    caller="logs_management.scheduler",
                    operation="logs.auto_compact_store",
                )
                if outcome.get("status") in {"released", "completed"}:
                    compacted_ids.append(store_id)
                    total_reclaimed += max(0, int(outcome.get("reclaimed_size_bytes") or 0))
            except Exception:
                logger.warning("定时日志清理自动物理压缩失败: store_id=%s", store_id, exc_info=True)
        return compacted_ids, total_reclaimed

    # ------------------------------------------------------------------
    # Lifecycle shutdown
    # ------------------------------------------------------------------

    async def aclose(self) -> None:
        if self._closed:
            return
        self._closing = True
        await self.stop_scheduler()
        for task in list(self._enqueue_tasks):
            if not task.done():
                task.cancel()
        if self._enqueue_tasks:
            await asyncio.gather(*list(self._enqueue_tasks), return_exceptions=True)
        for task in list(self._job_tasks):
            if not task.done():
                get_runtime_task_registry().cancel(
                    task,
                    message="logs_management shutdown",
                    diagnostic_context={"component": "logs_management", "phase": "shutdown"},
                )
        if self._job_tasks:
            await asyncio.gather(*list(self._job_tasks), return_exceptions=True)
        try:
            await self._deferred_store.aclose()
        finally:
            if not self._sqlite_engine.is_closed:
                for db_id in list(self._owned_db_ids.values()):
                    try:
                        await self._sqlite_engine.unregister_database(db_id)
                    except Exception:
                        pass
            self._owned_db_ids.clear()
            if self._owns_sqlite_engine and not self._sqlite_engine.is_closed:
                await self._sqlite_engine.aclose()
            if self._owns_file_io and not self._file_io.is_closed:
                await self._file_io.aclose()
            self._closed = True

    def close(self, *, wait: bool = False) -> None:
        if self._closed:
            return
        portal_to_stop = None
        with self._portal_lock:
            portal_to_stop = self._portal_loop
        if (
            self._file_io.has_running_loop
            or self._sqlite_engine.has_running_loop
            or (self._loop is not None and not self._loop.is_closed() and self._loop.is_running())
        ):
            self._run_sync(self.aclose)
        else:
            self._closing = True
            self._closed = True
        if portal_to_stop is not None and not portal_to_stop.is_closed():
            portal_to_stop.call_soon_threadsafe(portal_to_stop.stop)
            if wait and self._portal_thread is not None and self._portal_thread is not threading.current_thread():
                self._portal_thread.join(timeout=5.0)

    # ------------------------------------------------------------------
    # Internal cleanup execution & overview helpers
    # ------------------------------------------------------------------

    async def _abuild_cleanup_result(
        self,
        *,
        lifecycle_filters: tuple[str, ...],
        categories: tuple[str, ...],
        execute: bool,
        space_release_mode: str = SPACE_RELEASE_MODE_LOGICAL_ONLY,
        release_only: bool = False,
        progress_callback: Callable[[str, str | None], None] | None = None,
    ) -> dict[str, Any]:
        selected_categories = _normalize_categories(categories)
        normalized_space_release_mode = _normalize_space_release_mode(space_release_mode)
        if release_only and (
            not execute or normalized_space_release_mode != SPACE_RELEASE_MODE_SAFE_PHYSICAL_RELEASE
        ):
            raise ValueError("仅空间释放重试必须使用 execute + safe_physical_release。")
        if progress_callback is not None:
            progress_callback(CLEANUP_PHASE_RESOLVING_SCOPE, None)
        scope = await self._aresolve_scope(lifecycle_filters)
        paths = self._paths_accessor()
        if execute and not release_only and progress_callback is not None:
            progress_callback(CLEANUP_PHASE_DELETING_DATA, None)
        category_results = [
            await self._acategory_result(
                paths,
                scope,
                category,
                execute=execute and not release_only,
            )
            for category in selected_categories
        ]
        if normalized_space_release_mode == SPACE_RELEASE_MODE_LOGICAL_ONLY:
            space_release = _logical_only_space_release_result()
        elif not execute:
            space_release = await self._apreview_space_release(paths, selected_categories)
        else:
            space_release = await self._aexecute_space_release(
                paths,
                selected_categories,
                progress_callback=progress_callback,
            )
        if CATEGORY_LLM_HTTP_TRACE in selected_categories:
            space_release["warnings"].append(
                "HTTP Trace 仅整片回收；不对活动分片、历史分片或旧单库执行 VACUUM。"
            )
        physical_release_deferred = bool(
            space_release is not None
            and (
                space_release.get("compaction_pending")
                or space_release.get("status") in {
                    "requires_runtime_restart",
                    "requires_more_space",
                    "partial",
                    "deferred_busy",
                    "failed",
                }
            )
        )
        cleanup_outcome = (
            "data_deleted_compaction_pending"
            if execute and not release_only and physical_release_deferred
            else "completed" if execute else "preview"
        )
        return {
            "mode": "execute" if execute else "preview",
            "space_release_mode": normalized_space_release_mode,
            "release_only": release_only,
            "logical_delete_committed": bool(execute and not release_only),
            "cleanup_outcome": cleanup_outcome,
            "lifecycle_filters": list(scope.lifecycle_filters),
            "categories": list(selected_categories),
            "scope": {
                "task_count": len(scope.task_ids),
                "scene_count": len(scope.scene_ids),
            },
            "category_results": category_results,
            "total_matched_count": sum(int(item["matched_count"]) for item in category_results),
            "total_deleted_count": sum(int(item["deleted_count"]) for item in category_results),
            "space_release": space_release,
        }

    async def _apreview_space_release(
        self,
        paths: LogsStorePaths,
        selected_categories: tuple[str, ...],
    ) -> dict[str, Any]:
        stores: list[dict[str, Any]] = []
        for category in MAINTENANCE_CATEGORY_ORDER:
            if category not in selected_categories:
                continue
            db_path = _category_db_path(paths, category)
            if db_path is None:
                continue
            db_exists = await self._apath_exists(db_path)
            measurement = await monitored_to_thread(
                measure_sqlite_store,
                db_path,
                pool=BlockingPool.DIAGNOSTIC,
                caller="logs_management.preview",
                operation="logs.measure_sqlite_store",
            )
            stores.append({
                "store_id": category,
                "eligible": db_exists,
                "status": "preview_only" if db_exists else "not_available",
                "vacuum_started": False,
                "compaction_pending": False,
                "compact_copy_started": False,
                "compact_target_size_bytes": None,
                "required_compact_target_size_bytes": None,
                "compact_output_size_bytes": None,
                "pending_manifest_epoch": None,
                "required_working_bytes": None,
                "available_bytes": None,
                "page_size_bytes": None,
                "page_count": None,
                "freelist_count": None,
                "auto_vacuum_mode": None,
                "freelist_potential_bytes": None,
                "before_size_bytes": measurement.total_size_bytes,
                "after_size_bytes": None,
                "reclaimed_size_bytes": 0,
                "net_size_change_bytes": 0,
                "before_db_size_bytes": measurement.db_size_bytes,
                "after_db_size_bytes": None,
                "before_wal_size_bytes": measurement.wal_size_bytes,
                "after_wal_size_bytes": None,
                "before_shm_size_bytes": measurement.shm_size_bytes,
                "after_shm_size_bytes": None,
                "error_code": None if db_exists else "database_not_available",
                "message": (
                    "执行阶段将尝试安全 checkpoint + VACUUM；实际释放量以完成后测量为准。"
                    if db_exists
                    else "数据库文件当前不存在。"
                ),
            })
        eligible = [item for item in stores if item["eligible"]]
        return {
            "requested_mode": SPACE_RELEASE_MODE_SAFE_PHYSICAL_RELEASE,
            "status": "preview_only",
            "eligible_store_count": len(eligible),
            "before_total_size_bytes": sum(int(item["before_size_bytes"]) for item in eligible),
            "after_total_size_bytes": None,
            "reclaimed_size_bytes": 0,
            "net_size_change_bytes": 0,
            "freelist_potential_bytes": 0,
            "compact_target_size_bytes": None,
            "required_compact_target_size_bytes": None,
            "compact_output_size_bytes": None,
            "compaction_pending": False,
            "pending_compaction_count": 0,
            "stores": stores,
            "warnings": ["预览不执行 DELETE、checkpoint 或 VACUUM，也不估算可释放字节。"],
        }

    async def _aexecute_space_release(
        self,
        paths: LogsStorePaths,
        selected_categories: tuple[str, ...],
        *,
        progress_callback: Callable[[str, str | None], None] | None,
    ) -> dict[str, Any]:
        stores: list[dict[str, Any]] = []
        for category in MAINTENANCE_CATEGORY_ORDER:
            if category not in selected_categories:
                continue
            db_path = _category_db_path(paths, category)
            if db_path is None:
                continue
            pending_before = await monitored_to_thread(
                pending_sqlite_compaction_summaries,
                (db_path,),
                pool=BlockingPool.DIAGNOSTIC,
                caller="logs_management.execute",
                operation="logs.pending_compactions_store",
            )
            if progress_callback is not None:
                progress_callback(
                    CLEANUP_PHASE_COMPACT_COPYING if pending_before else CLEANUP_PHASE_RELEASING_SPACE,
                    category,
                )
            store_result = await monitored_to_thread(
                lambda c=category, p=db_path: self._maintenance_gateway.maintain_store(store_id=c, db_path=p),
                pool=BlockingPool.DIAGNOSTIC,
                caller="logs_management.execute",
                operation="logs.maintain_sqlite_store",
            )
            if progress_callback is not None and store_result.get("compact_copy_started"):
                progress_callback(CLEANUP_PHASE_SWAPPING, category)
                progress_callback(CLEANUP_PHASE_REOPENING, category)
            stores.append(store_result)
        if progress_callback is not None:
            progress_callback(CLEANUP_PHASE_RELEASING_SPACE, None)
        return _aggregate_space_release_results(stores)

    async def _aresolve_scope(self, lifecycle_filters: tuple[str, ...]) -> CleanupScope:
        filters = _normalize_lifecycle_filters(lifecycle_filters)
        paths = self._paths_accessor()
        task_ids: set[str] = set()
        scene_ids: set[str] = set()

        if LIFECYCLE_ENDED_TASKS in filters:
            ended = await self._aended_task_records(paths.agent_runtime_db)
            task_ids.update(ended.keys())

        if LIFECYCLE_ARCHIVED_SCENES in filters:
            archived_scene_ids = await self._aarchived_scene_ids(paths.scene_db)
            scene_ids.update(archived_scene_ids)
            task_ids.update(await self._atask_ids_for_scenes(paths.agent_runtime_db, archived_scene_ids))

        return CleanupScope(
            lifecycle_filters=filters,
            task_ids=frozenset(task_ids),
            scene_ids=frozenset(scene_ids),
        )

    async def _acategory_result(
        self,
        paths: LogsStorePaths,
        scope: CleanupScope,
        category: str,
        *,
        execute: bool,
    ) -> dict[str, Any]:
        archive_files_deleted_count = 0
        if category == CATEGORY_COMMUNICATION_MESSAGES:
            matched = await self._acount_communication_messages(paths.communication_db, scope)
            deleted = await self._adelete_communication_messages(paths.communication_db, scope) if execute else 0
        elif category == CATEGORY_CHAT_BUBBLES:
            matched = await self._acount_chat_bubbles(paths.chat_bubbles_db, scope)
            deleted = await self._adelete_chat_bubbles(paths.chat_bubbles_db, scope) if execute else 0
        elif category == CATEGORY_CONVERSATIONS:
            matched = await self._acount_task_table(paths.resolved_conversations_db, "conversations", "task_id", scope)
            if execute:
                deleted, archive_files_deleted_count = await self._adelete_conversations(paths, scope)
            else:
                deleted = 0
        elif category == CATEGORY_LLM_HTTP_TRACE:
            ended = await self._aended_task_records(paths.agent_runtime_db)
            ended_in_scope = scope.task_ids.intersection(ended.keys())
            matched, deleted = await monitored_to_thread(
                lambda: clean_trace_storage(paths.llm_http_trace_db.parent, ended_in_scope, execute=execute),
                pool=BlockingPool.DIAGNOSTIC,
                caller="logs_management.cleanup",
                operation="logs.clean_trace_storage",
            )
        elif category == CATEGORY_CONTEXT_COMPRESSION_ARCHIVE:
            matched = await self._acount_task_table(
                paths.context_compression_db,
                "context_compression_jobs",
                "task_id",
                scope,
            )
            if execute:
                deleted, archive_files_deleted_count = await self._adelete_context_compression_archive(
                    paths.context_compression_dir,
                    paths.context_compression_db,
                    scope,
                )
            else:
                deleted = 0
        elif category == CATEGORY_FOCUS_CONTEXT:
            matched = await self._acount_focus_context(paths.focus_context_db, scope)
            deleted = await self._adelete_focus_context(paths.focus_context_db, scope) if execute else 0
        elif category == CATEGORY_TASK_ORCHESTRATION:
            matched = await self._acount_task_table(
                paths.resolved_task_orchestration_db, "task_charters", "task_id", scope
            )
            deleted = (
                await self._adelete_task_orchestration(paths.resolved_task_orchestration_db, scope)
                if execute
                else 0
            )
        elif category == CATEGORY_TERMINAL_HISTORY:
            matched = await self._acount_terminal_history(paths.terminal_db, scope)
            deleted = await self._adelete_terminal_history(paths.terminal_db, scope) if execute else 0
        elif category == CATEGORY_AGENT_TRACE_MARKDOWN:
            matched_dirs = await self._amatch_agent_trace_dirs(paths.agent_traces_dir, scope)
            matched = 0
            for item in matched_dirs:
                _, count = await self._adirectory_metrics(item)
                matched += count
            deleted = (
                sum([await self._adelete_dir_tree(d, root_boundary=paths.agent_traces_dir) for d in matched_dirs])
                if execute
                else 0
            )
        elif category == CATEGORY_AGENT_EXECUTION_LOOP_LOG:
            matched_files = await self._amatch_execution_loop_logs(
                paths.agent_traces_dir,
                paths.agent_runtime_db,
                scope,
            )
            matched = len(matched_files)
            deleted = await self._adelete_execution_loop_logs(matched_files) if execute else 0
        elif category == CATEGORY_ORCHESTRATOR_LOGS:
            matched_files = await self._amatch_orchestrator_logs(
                paths.resolved_orchestrator_logs_dir,
                paths.agent_runtime_db,
                scope,
            )
            matched = len(matched_files)
            deleted = await self._adelete_execution_loop_logs(matched_files) if execute else 0
        else:  # pragma: no cover - guarded by _normalize_categories
            raise ValueError(f"不支持的日志清理类别: {category}")
        return {
            "category": category,
            "label": CATEGORY_LABELS[category],
            "matched_count": matched,
            "deleted_count": deleted,
            "archive_files_deleted_count": archive_files_deleted_count,
        }

    async def _asqlite_store_overview(
        self,
        *,
        store_id: str,
        title: str,
        db_path: Path,
        table_name: str,
        governance_group: str = GOVERNANCE_AUTO_EXECUTION_STATE,
        cleanup_policy: str = "",
    ) -> dict[str, Any]:
        record_count, size_bytes, available = await asyncio.gather(
            self._acount_rows(db_path, table_name),
            self._asqlite_store_size(db_path),
            self._apath_exists(db_path),
        )
        return {
            "store_id": store_id,
            "title": title,
            "size_bytes": size_bytes,
            "record_count": record_count,
            "path": str(db_path),
            "available": available,
            "governance_group": governance_group,
            "cleanup_policy": cleanup_policy,
        }

    async def _aconversations_overview(self, paths: LogsStorePaths) -> dict[str, Any]:
        conv_dir = paths.resolved_conversations_dir
        conv_db = paths.resolved_conversations_db
        record_count, db_size, (msg_size, _), (log_size, _), available = await asyncio.gather(
            self._acount_rows(conv_db, "conversations"),
            self._asqlite_store_size(conv_db),
            self._adirectory_metrics(conv_dir / "messages"),
            self._adirectory_metrics(conv_dir / "messages_log"),
            self._apath_exists(conv_db),
        )
        return {
            "store_id": CATEGORY_CONVERSATIONS,
            "title": CATEGORY_LABELS[CATEGORY_CONVERSATIONS],
            "size_bytes": db_size + msg_size + log_size,
            "record_count": record_count,
            "path": str(conv_dir),
            "available": available,
        }

    async def _aagent_trace_markdown_overview(self, traces_dir: Path) -> dict[str, Any]:
        task_dirs = await self._alist_agent_trace_task_dirs(traces_dir)
        total_size = 0
        total_records = 0
        for item in task_dirs:
            dir_size, dir_files = await self._adirectory_metrics(item)
            total_size += dir_size
            total_records += dir_files
        return {
            "store_id": CATEGORY_AGENT_TRACE_MARKDOWN,
            "title": CATEGORY_LABELS[CATEGORY_AGENT_TRACE_MARKDOWN],
            "size_bytes": total_size,
            "record_count": total_records,
            "path": str(traces_dir),
            "available": await self._apath_exists(traces_dir),
        }

    async def _aagent_execution_loop_overview(self, traces_dir: Path) -> dict[str, Any]:
        loop_dir = traces_dir / EXECUTION_LOOP_LOG_SUBDIR
        size_bytes, record_count = await self._adirectory_metrics(loop_dir)
        return {
            "store_id": CATEGORY_AGENT_EXECUTION_LOOP_LOG,
            "title": CATEGORY_LABELS[CATEGORY_AGENT_EXECUTION_LOOP_LOG],
            "size_bytes": size_bytes,
            "record_count": record_count,
            "path": str(loop_dir),
            "available": await self._apath_exists(loop_dir),
        }

    async def _aorchestrator_logs_overview(self, orch_dir: Path) -> dict[str, Any]:
        size_bytes, record_count = await self._adirectory_metrics(orch_dir)
        return {
            "store_id": CATEGORY_ORCHESTRATOR_LOGS,
            "title": CATEGORY_LABELS[CATEGORY_ORCHESTRATOR_LOGS],
            "size_bytes": size_bytes,
            "record_count": record_count,
            "path": str(orch_dir),
            "available": await self._apath_exists(orch_dir),
        }

    async def _acontext_compression_overview(self, archive_dir: Path, db_path: Path) -> dict[str, Any]:
        db_size, (h_size, _), (s_size, _), (sum_size, _), rows, dir_ok, db_ok = await asyncio.gather(
            self._asqlite_store_size(db_path),
            self._adirectory_metrics(archive_dir / "histories"),
            self._adirectory_metrics(archive_dir / "snapshots"),
            self._adirectory_metrics(archive_dir / "summaries"),
            self._acount_rows(db_path, "context_compression_jobs"),
            self._apath_exists(archive_dir),
            self._apath_exists(db_path),
        )
        return {
            "store_id": CATEGORY_CONTEXT_COMPRESSION_ARCHIVE,
            "title": CATEGORY_LABELS[CATEGORY_CONTEXT_COMPRESSION_ARCHIVE],
            "size_bytes": db_size + h_size + s_size + sum_size,
            "record_count": rows,
            "path": str(archive_dir),
            "available": dir_ok or db_ok,
        }

    async def _acount_chat_bubbles(self, db_path: Path, scope: CleanupScope) -> int:
        where_sql, params = _task_scene_where(scope, task_column="task_id", scene_column="scene_id")
        return await self._acount_where(db_path, "chat_bubble_messages", where_sql, params)

    async def _adelete_chat_bubbles(self, db_path: Path, scope: CleanupScope) -> int:
        where_sql, params = _task_scene_where(scope, task_column="task_id", scene_column="scene_id")
        return await self._adelete_where(db_path, "chat_bubble_messages", where_sql, params)

    async def _acount_task_table(self, db_path: Path, table_name: str, task_column: str, scope: CleanupScope) -> int:
        where_sql, params = _task_only_where(scope, task_column)
        return await self._acount_where(db_path, table_name, where_sql, params)

    async def _adelete_conversations(self, paths: LogsStorePaths, scope: CleanupScope) -> tuple[int, int]:
        if not scope.task_ids:
            return 0, 0
        where_sql, params = _task_only_where(scope, "task_id")
        deleted_rows = await self._adelete_where(
            paths.resolved_conversations_db,
            "conversations",
            where_sql,
            params,
            foreign_keys=True,
        )
        conv_dir = paths.resolved_conversations_dir
        deleted_files = 0
        for sub in ("messages", "messages_log"):
            sub_root = conv_dir / sub
            for task_id in sorted(scope.task_ids):
                if not task_id or "/" in task_id or "\\" in task_id or task_id in (".", ".."):
                    continue
                deleted_files += await self._adelete_dir_tree(sub_root / task_id, root_boundary=sub_root)
        return deleted_rows, deleted_files

    def _communication_messages_where(self, scope: CleanupScope) -> tuple[str, list[Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if scope.task_ids:
            task_values = sorted(scope.task_ids)
            placeholders = _placeholders(task_values)
            clauses.append(f"json_extract(metadata, '$.task_id') IN ({placeholders})")
            params.extend(task_values)
        if scope.scene_ids:
            scene_values = sorted(scope.scene_ids)
            scene_placeholders = _placeholders(scene_values)
            stream_ids = [f"stream-scene-{scene_id}" for scene_id in scene_values]
            stream_placeholders = _placeholders(stream_ids)
            clauses.append(f"stream_id IN ({stream_placeholders})")
            params.extend(stream_ids)
            clauses.append(f"json_extract(metadata, '$.scene_id') IN ({scene_placeholders})")
            params.extend(scene_values)
        if not clauses:
            return "0 = 1", []
        return "(" + " OR ".join(clauses) + ")", params

    async def _acount_communication_messages(self, db_path: Path, scope: CleanupScope) -> int:
        where_sql, params = self._communication_messages_where(scope)
        return await self._acount_where(db_path, "communication_messages", where_sql, params)

    async def _adelete_communication_messages(self, db_path: Path, scope: CleanupScope) -> int:
        where_sql, params = self._communication_messages_where(scope)
        return await self._adelete_where(db_path, "communication_messages", where_sql, params)

    def _terminal_history_where(self, scope: CleanupScope) -> tuple[str, list[Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if scope.task_ids:
            task_values = sorted(scope.task_ids)
            task_placeholders = _placeholders(task_values)
            clauses.append(f"(owner_type = 'task' AND owner_id IN ({task_placeholders}))")
            params.extend(task_values)
            clauses.append(f"json_extract(metadata_json, '$.task_id') IN ({task_placeholders})")
            params.extend(task_values)
        if scope.scene_ids:
            scene_values = sorted(scope.scene_ids)
            scene_placeholders = _placeholders(scene_values)
            clauses.append(f"(owner_type = 'scene' AND owner_id IN ({scene_placeholders}))")
            params.extend(scene_values)
            clauses.append(f"json_extract(metadata_json, '$.scene_id') IN ({scene_placeholders})")
            params.extend(scene_values)
        if not clauses:
            return "0 = 1", []
        return "(" + " OR ".join(clauses) + ")", params

    async def _acount_terminal_history(self, db_path: Path, scope: CleanupScope) -> int:
        where_sql, params = self._terminal_history_where(scope)
        return await self._acount_where(db_path, "terminals", where_sql, params)

    async def _adelete_terminal_history(self, db_path: Path, scope: CleanupScope) -> int:
        where_sql, params = self._terminal_history_where(scope)
        return await self._adelete_where(db_path, "terminals", where_sql, params, foreign_keys=True)

    async def _acount_focus_context(self, db_path: Path, scope: CleanupScope) -> int:
        if not scope.task_ids:
            return 0
        handle = await self._resolve_db_handle(db_path)
        if handle is None or not await self._atable_exists(handle, "focus_jobs"):
            return 0
        task_values = sorted(scope.task_ids)
        placeholders = _placeholders(task_values)
        res = await handle.query_one(
            f"""
            SELECT COUNT(*) FROM focus_jobs
            WHERE status IN ('applied', 'failed', 'aborted')
              AND task_id IN ({placeholders})
            """,
            tuple(task_values),
            lane=ReadLane.HEAVY,
            ctx=_LOGS_SQLITE_CTX,
        )
        return int(res.rows[0][0]) if res.rows else 0

    async def _adelete_focus_context(self, db_path: Path, scope: CleanupScope) -> int:
        if not scope.task_ids:
            return 0
        handle = await self._resolve_db_handle(db_path)
        if handle is None:
            return 0
        task_values = sorted(scope.task_ids)
        placeholders = _placeholders(task_values)

        def _tx(conn: sqlite3.Connection) -> int:
            conn.execute("PRAGMA foreign_keys=ON")
            has_jobs = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'focus_jobs'"
            ).fetchone()
            if has_jobs is None:
                return 0
            conn.execute(
                "DELETE FROM focus_snapshots WHERE job_id IN ("
                "    SELECT job_id FROM focus_jobs"
                "    WHERE status IN ('applied', 'failed', 'aborted') AND task_id IN (" + placeholders + "))",
                tuple(task_values),
            )
            conn.execute(
                "DELETE FROM focus_edit_log WHERE job_id IN ("
                "    SELECT job_id FROM focus_jobs"
                "    WHERE status IN ('applied', 'failed', 'aborted') AND task_id IN (" + placeholders + "))",
                tuple(task_values),
            )
            conn.execute(
                "DELETE FROM focus_patches WHERE job_id IN ("
                "    SELECT job_id FROM focus_jobs"
                "    WHERE status IN ('applied', 'failed', 'aborted') AND task_id IN (" + placeholders + "))",
                tuple(task_values),
            )
            conn.execute(
                "DELETE FROM focus_t2_edit_log WHERE conversation_id IN ("
                "    SELECT DISTINCT conversation_id FROM focus_jobs"
                "    WHERE status IN ('applied', 'failed', 'aborted') AND task_id IN (" + placeholders + "))",
                tuple(task_values),
            )
            result = conn.execute(
                "DELETE FROM focus_jobs"
                " WHERE status IN ('applied', 'failed', 'aborted') AND task_id IN (" + placeholders + ")",
                tuple(task_values),
            )
            return int(result.rowcount or 0)

        deleted, _receipt = await handle.write_transaction(_tx, ctx=_LOGS_SQLITE_CTX)
        return int(deleted)

    async def _adelete_task_orchestration(self, db_path: Path, scope: CleanupScope) -> int:
        if not scope.task_ids:
            return 0
        handle = await self._resolve_db_handle(db_path)
        if handle is None:
            return 0
        task_values = sorted(scope.task_ids)
        placeholders = _placeholders(task_values)
        child_tables = (
            "orchestration_search_docs",
            "orchestration_digests",
            "orchestration_events",
            "orchestration_id_counters",
            "worker_instance_profiles",
            "problem_assignments",
            "knowledge_artifacts",
            "knowledge_claims",
            "dependency_edges",
            "problem_approaches",
            "problem_nodes",
            "task_tracks",
        )

        def _tx(conn: sqlite3.Connection) -> int:
            conn.execute("PRAGMA foreign_keys=ON")
            existing = {
                str(r[0])
                for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
            }
            if "orchestration_fts" in existing and "orchestration_search_docs" in existing:
                conn.execute(
                    "DELETE FROM orchestration_fts WHERE rowid IN ("
                    "SELECT rowid FROM orchestration_search_docs WHERE task_id IN (" + placeholders + "))",
                    tuple(task_values),
                )
            child_deleted = 0
            for tbl in child_tables:
                if tbl in existing:
                    res = conn.execute(
                        f"DELETE FROM {tbl} WHERE task_id IN ({placeholders})",
                        tuple(task_values),
                    )
                    child_deleted += int(res.rowcount or 0)
            if "task_charters" in existing:
                res = conn.execute(
                    f"DELETE FROM task_charters WHERE task_id IN ({placeholders})",
                    tuple(task_values),
                )
                return int(res.rowcount or 0) or (1 if child_deleted > 0 else 0)
            return 1 if child_deleted > 0 else 0

        deleted, _receipt = await handle.write_transaction(_tx, ctx=_LOGS_SQLITE_CTX)
        return int(deleted)

    async def _adelete_context_compression_archive(
        self,
        archive_dir: Path,
        db_path: Path,
        scope: CleanupScope,
    ) -> tuple[int, int]:
        if not scope.task_ids:
            return 0, 0
        handle = await self._resolve_db_handle(db_path)
        if handle is None:
            return 0, 0
        existing = await self._atable_columns(handle, "context_compression_jobs")
        if "job_id" not in existing:
            return 0, 0
        task_values = sorted(scope.task_ids)
        placeholders = _placeholders(task_values)
        path_columns = (
            "final_summary_path",
            "before_messages_snapshot_path",
            "after_messages_snapshot_path",
            "native_history_path",
            "final_markdown_path",
        )
        selected = ["job_id"] + [column for column in path_columns if column in existing]
        select_sql = ", ".join(selected)
        res = await handle.query_all(
            f"SELECT {select_sql} FROM context_compression_jobs WHERE task_id IN ({placeholders})",
            tuple(task_values),
            lane=ReadLane.HEAVY,
            ctx=_LOGS_SQLITE_CTX,
        )
        rows = [tuple(row) for row in res.rows]

        def _tx(conn: sqlite3.Connection) -> int:
            result = conn.execute(
                f"DELETE FROM context_compression_jobs WHERE task_id IN ({placeholders})",
                tuple(task_values),
            )
            return int(result.rowcount or 0)

        deleted_count, _receipt = await handle.write_transaction(_tx, ctx=_LOGS_SQLITE_CTX)
        archive_files_deleted_count = 0
        if deleted_count > 0:
            for row in rows:
                for value in row[1:]:
                    archive_files_deleted_count += int(await self._adelete_archive_file(archive_dir, value))
        return int(deleted_count), archive_files_deleted_count

    async def _amatch_agent_trace_dirs(self, traces_dir: Path, scope: CleanupScope) -> list[Path]:
        if not scope.task_ids:
            return []
        return [item for item in await self._alist_agent_trace_task_dirs(traces_dir) if item.name in scope.task_ids]

    async def _amatch_execution_loop_logs(
        self,
        traces_dir: Path,
        agent_runtime_db: Path,
        scope: CleanupScope,
    ) -> list[Path]:
        files = await self._alist_loop_log_files(traces_dir / EXECUTION_LOOP_LOG_SUBDIR)
        if not files:
            return []
        in_scope_instance_ids = await self._ainstance_ids_for_tasks(agent_runtime_db, scope.task_ids)
        known_instance_ids = await self._aall_instance_ids(agent_runtime_db)
        now = time.time()
        matched: list[Path] = []
        for item in files:
            instance_id = item.name[: -len(".log")]
            if instance_id in in_scope_instance_ids:
                matched.append(item)
                continue
            if known_instance_ids is None or instance_id in known_instance_ids:
                continue
            if now - await self._afile_mtime(item) >= ORPHAN_LOOP_LOG_GRACE_SECONDS:
                matched.append(item)
        return matched

    async def _amatch_orchestrator_logs(
        self,
        orch_dir: Path,
        agent_runtime_db: Path,
        scope: CleanupScope,
    ) -> list[Path]:
        files = await self._alist_orchestrator_log_files(orch_dir)
        if not files or not scope.task_ids:
            return []
        target_names = {_orchestrator_log_filename(tid) for tid in scope.task_ids}
        return [item for item in files if item.name in target_names]

    async def _adelete_execution_loop_logs(self, matched: Iterable[Path]) -> int:
        self._ensure_open_engines()
        deleted = 0
        for item in list(matched):
            try:
                result = await self._file_io.atomic_delete(item, ctx=_LOGS_FILE_CTX)
                if result.deleted:
                    deleted += 1
            except FileIoClosedError:
                raise
            except (OSError, FileIoError):
                continue
        return deleted

    async def _aended_task_records(self, agent_runtime_db: Path) -> dict[str, float | None]:
        handle = await self._resolve_db_handle(agent_runtime_db)
        if handle is None:
            return {}
        columns = await self._atable_columns(handle, "agent_tasks")
        if "task_id" not in columns or "status" not in columns:
            return {}
        ts_cols = [
            c
            for c in ("completed_at", "finished_at", "failed_at", "updated_at", "created_at")
            if c in columns
        ]
        if len(ts_cols) >= 2:
            ts_expr = f"COALESCE({', '.join(ts_cols)})"
        elif len(ts_cols) == 1:
            ts_expr = ts_cols[0]
        else:
            ts_expr = "NULL"
        res = await handle.query_all(
            f"SELECT task_id, {ts_expr} FROM agent_tasks WHERE status IN ('completed', 'failed', 'cancelled')",
            (),
            lane=ReadLane.HEAVY,
            ctx=_LOGS_SQLITE_CTX,
        )
        return {str(row[0]): _parse_iso_timestamp(row[1]) for row in res.rows if row[0]}

    async def _aall_task_ids(self, agent_runtime_db: Path) -> set[str] | None:
        handle = await self._resolve_db_handle(agent_runtime_db)
        if handle is None or not await self._atable_exists(handle, "agent_tasks"):
            return None
        try:
            res = await handle.query_all(
                "SELECT task_id FROM agent_tasks",
                (),
                lane=ReadLane.HEAVY,
                ctx=_LOGS_SQLITE_CTX,
            )
            return {str(row[0]) for row in res.rows if row[0]}
        except sqlite3.Error:
            return None

    async def _atask_ids_for_scenes(self, agent_runtime_db: Path, scene_ids: Iterable[str]) -> set[str]:
        scene_values = sorted({scene_id for scene_id in scene_ids if scene_id})
        if not scene_values:
            return set()
        handle = await self._resolve_db_handle(agent_runtime_db)
        if handle is None:
            return set()
        columns = await self._atable_columns(handle, "agent_tasks")
        if "scene_id" not in columns:
            return set()
        placeholders = _placeholders(scene_values)
        res = await handle.query_all(
            f"SELECT task_id FROM agent_tasks WHERE scene_id IN ({placeholders})",
            tuple(scene_values),
            lane=ReadLane.HEAVY,
            ctx=_LOGS_SQLITE_CTX,
        )
        return {str(row[0]) for row in res.rows if row[0]}

    async def _aarchived_scene_ids(self, scene_db: Path) -> set[str]:
        handle = await self._resolve_db_handle(scene_db)
        if handle is None or not await self._atable_exists(handle, "scenes"):
            return set()
        res = await handle.query_all(
            "SELECT scene_id FROM scenes WHERE status = 'archived'",
            (),
            lane=ReadLane.HEAVY,
            ctx=_LOGS_SQLITE_CTX,
        )
        return {str(row[0]) for row in res.rows if row[0]}

    async def _aall_instance_ids(self, agent_runtime_db: Path) -> set[str] | None:
        handle = await self._resolve_db_handle(agent_runtime_db)
        if handle is None or not await self._atable_exists(handle, "agent_instances"):
            return None
        try:
            res = await handle.query_all(
                "SELECT instance_id FROM agent_instances",
                (),
                lane=ReadLane.HEAVY,
                ctx=_LOGS_SQLITE_CTX,
            )
            return {str(row[0]) for row in res.rows if row[0]}
        except sqlite3.Error:
            return None

    async def _ainstance_ids_for_tasks(
        self,
        agent_runtime_db: Path,
        task_ids: Iterable[str],
    ) -> set[str]:
        task_values = sorted({task_id for task_id in task_ids if task_id})
        if not task_values:
            return set()
        handle = await self._resolve_db_handle(agent_runtime_db)
        if handle is None or not await self._atable_exists(handle, "agent_instances"):
            return set()
        try:
            placeholders = _placeholders(task_values)
            res = await handle.query_all(
                f"SELECT instance_id FROM agent_instances WHERE task_id IN ({placeholders})",
                tuple(task_values),
                lane=ReadLane.HEAVY,
                ctx=_LOGS_SQLITE_CTX,
            )
            return {str(row[0]) for row in res.rows if row[0]}
        except sqlite3.Error:
            return set()


def _category_db_path(paths: LogsStorePaths, category: str) -> Path | None:
    """纯文件类别与滚动分片 HTTP Trace 返回 None，不参与在线 VACUUM。"""
    if category in FILE_ONLY_CATEGORIES or category == CATEGORY_LLM_HTTP_TRACE:
        return None
    mapping = {
        CATEGORY_COMMUNICATION_MESSAGES: paths.communication_db,
        CATEGORY_CHAT_BUBBLES: paths.chat_bubbles_db,
        CATEGORY_CONVERSATIONS: paths.resolved_conversations_db,
        CATEGORY_CONTEXT_COMPRESSION_ARCHIVE: paths.context_compression_db,
        CATEGORY_FOCUS_CONTEXT: paths.focus_context_db,
        CATEGORY_TASK_ORCHESTRATION: paths.resolved_task_orchestration_db,
        CATEGORY_TERMINAL_HISTORY: paths.terminal_db,
    }
    try:
        return mapping[category]
    except KeyError as exc:
        raise ValueError(f"不支持的日志清理类别: {category}") from exc


def _logical_only_space_release_result() -> dict[str, Any]:
    return {
        "requested_mode": SPACE_RELEASE_MODE_LOGICAL_ONLY,
        "status": "not_requested",
        "eligible_store_count": 0,
        "before_total_size_bytes": 0,
        "after_total_size_bytes": 0,
        "reclaimed_size_bytes": 0,
        "net_size_change_bytes": 0,
        "freelist_potential_bytes": 0,
        "compact_target_size_bytes": None,
        "required_compact_target_size_bytes": None,
        "compact_output_size_bytes": None,
        "compaction_pending": False,
        "pending_compaction_count": 0,
        "stores": [],
        "warnings": ["SQLite 文件未执行 checkpoint/VACUUM；已删除行形成的空闲页可供后续写入复用。"],
    }


def _aggregate_space_release_results(stores: list[dict[str, Any]]) -> dict[str, Any]:
    eligible = [item for item in stores if item.get("eligible")]
    successful_statuses = {"released", "completed", "skipped_no_changes"}
    deferred_statuses = {"busy", "timeout"}
    pending_statuses = {"requires_runtime_restart", "requires_more_space"}
    failed_statuses = {"insufficient_disk_space", "permission_denied", "io_error", "failed"}
    statuses = {str(item.get("status")) for item in eligible}
    if not eligible:
        status = "skipped_no_changes"
    elif statuses <= {"skipped_no_changes"}:
        status = "skipped_no_changes"
    elif statuses <= successful_statuses:
        status = "completed"
    elif statuses <= {"requires_more_space"}:
        status = "requires_more_space"
    elif statuses <= pending_statuses:
        status = "requires_runtime_restart"
    elif statuses and statuses <= deferred_statuses:
        status = "deferred_busy"
    elif statuses & successful_statuses or statuses & pending_statuses:
        status = "partial"
    elif statuses & failed_statuses:
        status = "failed"
    else:
        status = "partial"
    warnings = [
        f"{CATEGORY_LABELS.get(str(item.get('store_id')), str(item.get('store_id')))}：{item.get('message')}"
        for item in stores
        if item.get("status") not in successful_statuses and item.get("message")
    ]
    return {
        "requested_mode": SPACE_RELEASE_MODE_SAFE_PHYSICAL_RELEASE,
        "status": status,
        "eligible_store_count": len(eligible),
        "before_total_size_bytes": sum(int(item.get("before_size_bytes") or 0) for item in eligible),
        "after_total_size_bytes": sum(int(item.get("after_size_bytes") or 0) for item in eligible),
        "reclaimed_size_bytes": sum(int(item.get("reclaimed_size_bytes") or 0) for item in eligible),
        "net_size_change_bytes": sum(int(item.get("net_size_change_bytes") or 0) for item in eligible),
        "freelist_potential_bytes": sum(int(item.get("freelist_potential_bytes") or 0) for item in eligible),
        "compact_target_size_bytes": sum(int(item.get("compact_target_size_bytes") or 0) for item in eligible) or None,
        "required_compact_target_size_bytes": (
            sum(
                int(item.get("required_compact_target_size_bytes") or item.get("compact_target_size_bytes") or 0)
                for item in eligible
            )
            or None
        ),
        "compact_output_size_bytes": sum(int(item.get("compact_output_size_bytes") or 0) for item in eligible) or None,
        "compaction_pending": any(bool(item.get("compaction_pending")) for item in eligible),
        "pending_compaction_count": sum(1 for item in eligible if item.get("compaction_pending")),
        "stores": stores,
        "warnings": warnings,
    }


def log_store_paths_from_config(*, terminal_db: Path | None = None) -> LogsStorePaths:
    config = ConfigRegistry.instance()
    agent_runtime_dir = Path(config.agent_runtime.data_dir).expanduser()
    communication_dir = Path(config.communication.data_dir).expanduser()
    llm_http_trace_dir = Path(config.llm_http_trace.data_dir).expanduser()
    context_compression_dir = Path(config.legacy_context_archive_dir).expanduser()
    if terminal_db is None:
        terminal_db = (Path(config.terminal.data_dir).expanduser() / "terminal.db").resolve()
    conversation_dir = Path(config.conversation_repository.data_dir).expanduser()
    return LogsStorePaths(
        agent_runtime_db=agent_runtime_dir / "agent_runtime.db",
        scene_db=Path(config.scene.scenes_db_path).expanduser(),
        communication_db=communication_dir / "communication.db",
        chat_bubbles_db=agent_runtime_dir / "chat_bubbles.db",
        llm_http_trace_db=llm_http_trace_dir / "llm_http_traces.db",
        context_compression_dir=context_compression_dir,
        context_compression_db=context_compression_dir / "context_compression.db",
        focus_context_db=conversation_dir / "focus_context.db",
        terminal_db=terminal_db,
        agent_traces_dir=Path(config.agent_runtime.trace_dir).expanduser(),
        conversations_dir=conversation_dir,
        conversations_db=conversation_dir / "conversations.db",
        deferred_cleanup_db=agent_runtime_dir / "logs_cleanup_queue.db",
        task_orchestration_db=agent_runtime_dir / "task_orchestration.db",
        orchestrator_logs_dir=Path(config.agent_runtime.orchestrator_log_dir).expanduser(),
    )


def controlled_log_database_paths(paths: LogsStorePaths | None = None) -> tuple[Path, ...]:
    """Single-file stores permitted for maintenance; HTTP traces use whole-shard retirement."""
    paths = paths or log_store_paths_from_config()
    return (
        paths.communication_db,
        paths.chat_bubbles_db,
        paths.resolved_conversations_db,
        paths.context_compression_db,
        paths.focus_context_db,
        paths.resolved_task_orchestration_db,
        paths.terminal_db,
    )


def run_pending_log_compactions_at_startup(
    paths: LogsStorePaths | None = None,
    *,
    controlled_paths: tuple[Path, ...] | None = None,
) -> list[dict[str, Any]]:
    """Run pending compact-copy swaps before Runtime repositories are constructed."""
    if controlled_paths is None:
        paths = paths or log_store_paths_from_config()
        controlled_paths = controlled_log_database_paths(paths)
    results = run_pending_sqlite_compactions(controlled_paths)
    for result in results:
        logger.info(
            "SQLite pending log compaction startup result: store_id=%s status=%s error_code=%s",
            result.get("store_id"),
            result.get("status"),
            result.get("error_code"),
        )
    return results


def _normalize_lifecycle_filters(lifecycle_filters: Iterable[str]) -> tuple[str, ...]:
    filters = tuple(dict.fromkeys(str(item) for item in lifecycle_filters if str(item).strip()))
    if not filters:
        raise ValueError("请选择至少一个生命周期过滤条件。")
    unsupported = sorted(set(filters) - SUPPORTED_LIFECYCLE_FILTERS)
    if unsupported:
        raise ValueError("不支持的生命周期过滤条件: " + ", ".join(unsupported))
    return filters


def _normalize_categories(categories: Iterable[str]) -> tuple[str, ...]:
    selected = tuple(dict.fromkeys(str(item) for item in categories if str(item).strip()))
    if not selected:
        raise ValueError("请选择至少一个日志清理类别。")
    unsupported = sorted(set(selected) - set(CATEGORY_LABELS))
    if unsupported:
        raise ValueError("不支持的日志清理类别: " + ", ".join(unsupported))
    return selected


def _normalize_manual_categories(categories: Iterable[str]) -> tuple[str, ...]:
    selected = _normalize_categories(categories)
    disallowed = sorted(set(selected) - MANUAL_CLEANUP_CATEGORIES)
    if disallowed:
        labels = ", ".join(CATEGORY_LABELS.get(item, item) for item in disallowed)
        raise ValueError(
            f"类别 {labels} 已由后台生命周期延迟队列或容量水位自动清理，手动清理仅支持 Chat Bubbles。"
        )
    return selected


def _normalize_cleanup_mode(mode: str) -> str:
    normalized = str(mode).strip()
    if normalized not in {CLEANUP_MODE_PREVIEW, CLEANUP_MODE_EXECUTE}:
        raise ValueError(f"不支持的日志清理任务模式: {mode}")
    return normalized


def _normalize_space_release_mode(mode: str | None) -> str:
    normalized = str(mode or SPACE_RELEASE_MODE_LOGICAL_ONLY).strip()
    if normalized not in SUPPORTED_SPACE_RELEASE_MODES:
        raise ValueError(f"不支持的数据删除空间释放模式: {mode}")
    return normalized


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _datetime_to_iso(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _task_only_where(scope: CleanupScope, task_column: str) -> tuple[str, list[Any]]:
    if not scope.task_ids:
        return "0 = 1", []
    values = sorted(scope.task_ids)
    return f"{task_column} IN ({_placeholders(values)})", list(values)


def _task_scene_where(
    scope: CleanupScope,
    *,
    task_column: str,
    scene_column: str,
) -> tuple[str, list[Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if scope.task_ids:
        task_values = sorted(scope.task_ids)
        clauses.append(f"{task_column} IN ({_placeholders(task_values)})")
        params.extend(task_values)
    if scope.scene_ids:
        scene_values = sorted(scope.scene_ids)
        clauses.append(f"{scene_column} IN ({_placeholders(scene_values)})")
        params.extend(scene_values)
    if not clauses:
        return "0 = 1", []
    return "(" + " OR ".join(clauses) + ")", params


def _placeholders(values: Iterable[Any]) -> str:
    return ", ".join("?" for _ in values)
