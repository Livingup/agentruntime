"""Workspace Git status watcher, debounce scheduler, and targeted SSE pusher."""
from __future__ import annotations

import asyncio
from collections.abc import Callable
from contextlib import suppress
from pathlib import Path
import threading
import time
from typing import TYPE_CHECKING, Any

from agent_runtime.communication.north_gateway.communication_contracts import CommunicationGateway
from agent_runtime.file_io import FileIoGateway
from agent_runtime.file_tools.workspace_rest_adapter import (
    WorkspaceGitStatusResponse,
    _normalise_path_for_compare,
    _read_workspace_git_status_with_file_io,
    _resolve_workspace_directory_with_file_io,
)
from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry

if TYPE_CHECKING:
    from agent_runtime.scene.scene_session_registry import SceneSessionRegistry

COMMUNICATION_SSE_WORKSPACE_GIT_STATUS_UPDATED_EVENT_TYPE = "communication.workspace_git_status_updated"


def _normalize_compare_path(raw_path: str | Path) -> str:
    candidate = Path(raw_path).expanduser()
    try:
        resolved = candidate.resolve()
    except OSError:
        resolved = candidate
    return _normalise_path_for_compare(resolved)


def _is_same_or_within(candidate_norm: str, workspace_norm: str) -> bool:
    return bool(candidate_norm and workspace_norm) and (
        candidate_norm == workspace_norm or candidate_norm.startswith(f"{workspace_norm}/")
    )


def _git_status_fingerprint(status: WorkspaceGitStatusResponse) -> tuple[Any, ...]:
    repos = tuple(
        (
            _normalize_compare_path(repo.repository_path),
            repo.relative_path,
            repo.branch,
            repo.dirty,
            repo.display_text,
            repo.reason,
        )
        for repo in status.repositories
    )
    return (
        _normalize_compare_path(status.workspace_path),
        status.is_git_repository_root,
        status.branch,
        status.dirty,
        status.display_text,
        status.reason,
        status.scan_truncated,
        repos,
    )


class WorkspaceGitStatusService:
    """Own workspace Git status queries, write-triggered debounced refreshes, and SSE pushes."""

    def __init__(
        self,
        *,
        file_io_service: FileIoGateway,
        communication_gateway: CommunicationGateway | None = None,
        scene_session_registry_getter: Callable[[], SceneSessionRegistry | None] | None = None,
        sweep_interval_seconds: float = 45.0,
        debounce_seconds: float = 1.5,
    ) -> None:
        self._file_io = file_io_service
        self._communication_gateway = communication_gateway
        self._scene_session_registry_getter = scene_session_registry_getter
        self._sweep_interval_seconds = max(0.05, float(sweep_interval_seconds))
        self._debounce_seconds = max(0.0, float(debounce_seconds))
        self._lock = threading.RLock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._stopped = False
        self._sweep_task: asyncio.Task[None] | None = None
        self._debounce_handles: dict[str, asyncio.TimerHandle] = {}
        self._refresh_tasks: dict[str, asyncio.Task[None]] = {}
        self._last_published_fingerprints: dict[str, tuple[Any, ...]] = {}
        self._last_seen_active_workspace_keys: set[str] = set()

    def start(self) -> None:
        """Start the low-frequency periodic sweep for active client workspaces."""
        loop = asyncio.get_running_loop()
        with self._lock:
            self._stopped = False
            self._loop = loop
            if self._sweep_task is not None and not self._sweep_task.done():
                return
            self._sweep_task = get_runtime_task_registry().create_task(
                self._sweep_loop(),
                task_name="workspace-git-status-sweep",
                owner_type="workspace",
                owner_id="workspace-git-status",
                task_class="workspace_git_status",
            )

    async def aclose(self) -> None:
        """Cancel timers, periodic sweep, and in-flight refresh tasks safely."""
        with self._lock:
            self._stopped = True
            handles = list(self._debounce_handles.values())
            self._debounce_handles.clear()
            tasks: list[asyncio.Task[None]] = []
            if self._sweep_task is not None:
                tasks.append(self._sweep_task)
                self._sweep_task = None
            tasks.extend(self._refresh_tasks.values())
            self._refresh_tasks.clear()

        for handle in handles:
            handle.cancel()

        registry = get_runtime_task_registry()
        for task in tasks:
            if not task.done():
                registry.cancel(
                    task,
                    message="workspace git status service shutdown",
                    diagnostic_context={"component": "workspace_git_status", "phase": "shutdown"},
                )
        for task in tasks:
            with suppress(Exception, asyncio.CancelledError):
                await task

    async def aget_workspace_git_status(
        self,
        root: Path,
        *,
        force_refresh: bool = False,
    ) -> WorkspaceGitStatusResponse:
        """Collect workspace Git status (optionally bypassing the short TTL cache) and seed fingerprint."""
        status = await _read_workspace_git_status_with_file_io(
            self._file_io,
            root,
            force_refresh=force_refresh,
        )
        ws_key = _normalize_compare_path(root)
        with self._lock:
            if not force_refresh:
                self._last_published_fingerprints.setdefault(ws_key, _git_status_fingerprint(status))
        return status

    def notify_workspace_mutated(self, path_or_workspace: str | Path) -> None:
        """Schedule a debounced Git status refresh for active workspaces matching the mutated path."""
        active_groups = self._active_workspace_groups()
        if not active_groups:
            return
        candidate_norm = _normalize_compare_path(path_or_workspace)
        matched_workspaces: list[str] = []
        for ws_key, (workspace_path, _scene_ids) in active_groups.items():
            if _is_same_or_within(candidate_norm, ws_key) or _is_same_or_within(ws_key, candidate_norm):
                matched_workspaces.append(workspace_path)
        if not matched_workspaces:
            return

        with self._lock:
            if self._stopped:
                return
            loop = self._loop
            if loop is None:
                try:
                    loop = asyncio.get_running_loop()
                    self._loop = loop
                except RuntimeError:
                    return

        for workspace_path in matched_workspaces:
            try:
                running_loop = asyncio.get_running_loop()
            except RuntimeError:
                running_loop = None
            if running_loop is loop:
                self._schedule_debounced_refresh_on_loop(workspace_path)
            else:
                with suppress(RuntimeError):
                    loop.call_soon_threadsafe(self._schedule_debounced_refresh_on_loop, workspace_path)

    def _active_workspace_groups(self) -> dict[str, tuple[str, list[str]]]:
        getter = self._scene_session_registry_getter
        registry = getter() if getter is not None else None
        if registry is None:
            return {}
        groups: dict[str, tuple[str, list[str]]] = {}
        for session in registry.list_sessions():
            if session.active_client_count <= 0 or not session.workspace_path:
                continue
            ws_key = _normalize_compare_path(session.workspace_path)
            existing = groups.get(ws_key)
            if existing is None:
                groups[ws_key] = (session.workspace_path, [session.scene_id])
            elif session.scene_id not in existing[1]:
                existing[1].append(session.scene_id)
        return groups

    def _schedule_debounced_refresh_on_loop(self, workspace_path: str) -> None:
        ws_key = _normalize_compare_path(workspace_path)
        with self._lock:
            if self._stopped or self._loop is None:
                return
            previous = self._debounce_handles.pop(ws_key, None)
            if previous is not None:
                previous.cancel()
            if self._debounce_seconds <= 0.0:
                self._start_refresh_task_locked(ws_key, workspace_path)
                return
            handle = self._loop.call_later(
                self._debounce_seconds,
                self._on_debounce_timer,
                ws_key,
                workspace_path,
            )
            self._debounce_handles[ws_key] = handle

    def _on_debounce_timer(self, ws_key: str, workspace_path: str) -> None:
        with self._lock:
            self._debounce_handles.pop(ws_key, None)
            if self._stopped:
                return
            self._start_refresh_task_locked(ws_key, workspace_path)

    def _start_refresh_task_locked(self, ws_key: str, workspace_path: str) -> None:
        existing = self._refresh_tasks.get(ws_key)
        if existing is not None and not existing.done():
            return

        async def _runner() -> None:
            try:
                await self._refresh_and_push_workspace(ws_key, workspace_path, force_refresh=True)
            finally:
                with self._lock:
                    if self._refresh_tasks.get(ws_key) is asyncio.current_task():
                        self._refresh_tasks.pop(ws_key, None)

        task = get_runtime_task_registry().create_task(
            _runner(),
            task_name=f"workspace-git-status-refresh-{ws_key[-24:]}",
            owner_type="workspace",
            owner_id=workspace_path,
            task_class="workspace_git_status",
        )
        self._refresh_tasks[ws_key] = task

    async def _sweep_loop(self) -> None:
        current_task = asyncio.current_task()
        registry = get_runtime_task_registry()
        while not self._stopped:
            await asyncio.sleep(self._sweep_interval_seconds)
            if self._stopped:
                return
            if current_task is not None:
                registry.mark_progress(current_task)
            await self.sweep_once()
            if current_task is not None:
                registry.mark_progress(current_task)

    async def sweep_once(self) -> None:
        """Scan active client workspaces once and push diffs only to affected scene streams."""
        active_groups = self._active_workspace_groups()
        with self._lock:
            stale_keys = self._last_seen_active_workspace_keys - set(active_groups.keys())
            for stale_key in stale_keys:
                self._last_published_fingerprints.pop(stale_key, None)
            self._last_seen_active_workspace_keys = set(active_groups.keys())

        for ws_key, (workspace_path, _scene_ids) in active_groups.items():
            if self._stopped:
                return
            with suppress(Exception):
                await self._refresh_and_push_workspace(ws_key, workspace_path, force_refresh=True)

    async def _refresh_and_push_workspace(
        self,
        ws_key: str,
        workspace_path: str,
        *,
        force_refresh: bool = True,
    ) -> bool:
        try:
            root = await _resolve_workspace_directory_with_file_io(
                self._file_io,
                workspace_path,
                caller_id="workspace.git_status.watch",
            )
        except Exception:
            return False

        status = await _read_workspace_git_status_with_file_io(
            self._file_io,
            root,
            force_refresh=force_refresh,
        )
        fingerprint = _git_status_fingerprint(status)
        active_groups = self._active_workspace_groups()
        group = active_groups.get(ws_key)
        target_scene_ids = group[1] if group is not None else []

        with self._lock:
            previous = self._last_published_fingerprints.get(ws_key)
            if previous == fingerprint:
                return False
            self._last_published_fingerprints[ws_key] = fingerprint

        if not target_scene_ids or self._communication_gateway is None:
            return False

        stream_ids = [f"stream-scene-{scene_id}" for scene_id in target_scene_ids]
        delivered = self._communication_gateway.broadcast_ephemeral(
            event_type=COMMUNICATION_SSE_WORKSPACE_GIT_STATUS_UPDATED_EVENT_TYPE,
            payload=status.model_dump(mode="json"),
            stream_ids=stream_ids,
        )
        return delivered > 0
