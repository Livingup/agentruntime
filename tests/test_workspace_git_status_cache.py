"""工作区 /git-status 短 TTL 响应缓存回归测试。"""
from __future__ import annotations

import subprocess
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path

import pytest
from fastapi import HTTPException

from agent_runtime.file_tools import workspace_rest_adapter as adapter


@pytest.fixture(autouse=True)
def isolated_git_caches(monkeypatch):
    monkeypatch.setattr(adapter, "_git_status_response_cache", {})
    monkeypatch.setattr(adapter, "_git_repository_discovery_cache", {})
    monkeypatch.setattr(adapter, "_git_status_in_flight", {})


def _init_repo(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        ["git", "init", "-q"],
        cwd=path,
        capture_output=True,
        check=True,
    )


def test_git_status_response_cache_hits_within_ttl_and_refreshes_after_expiry(
    tmp_path: Path, monkeypatch
) -> None:
    """回归：TTL 内重复轮询必须直接命中缓存，TTL 过期后重新采集。"""
    repo1 = tmp_path / "repo1"
    repo2 = tmp_path / "repo2"
    _init_repo(repo1)
    _init_repo(repo2)

    monkeypatch.setattr(adapter, "_git_status_response_cache", {})
    monkeypatch.setattr(adapter, "_git_repository_discovery_cache", {})

    calls: list[Path] = []
    original = adapter._read_git_repository_status

    def spy(root: Path, repository_path: Path):
        calls.append(repository_path)
        return original(root, repository_path)

    monkeypatch.setattr(adapter, "_read_git_repository_status", spy)

    first = adapter._read_workspace_git_status(tmp_path)
    assert len(first.repositories) == 2
    assert len(calls) == 2, "首次采集应逐仓库执行一次 git 状态读取"

    # TTL 内重复轮询：直接命中缓存，零 git 子进程
    second = adapter._read_workspace_git_status(tmp_path)
    assert second == first
    assert len(calls) == 2, "TTL 内重复读取不得重新采集"

    # TTL 视为已过期（负值与 time.monotonic 的时钟粒度解耦，必判定过期）：重新采集
    monkeypatch.setattr(adapter, "_GIT_STATUS_RESPONSE_CACHE_TTL_SECONDS", -1.0)
    third = adapter._read_workspace_git_status(tmp_path)
    assert len(calls) == 4, "TTL 过期后必须重新采集"
    assert len(third.repositories) == 2


@pytest.mark.parametrize("fail", [False, True])
def test_concurrent_refresh_is_shared_and_failure_can_retry(tmp_path, monkeypatch, fail):
    owner_started = threading.Event()
    followers_waiting = threading.Event()
    release = threading.Event()
    lock = threading.Lock()
    wait_count = 0
    collect_count = 0
    expected = adapter.WorkspaceGitStatusResponse(workspace_path=str(tmp_path))

    class ObservedFuture(Future):
        def result(self, timeout=None):
            nonlocal wait_count
            with lock:
                wait_count += 1
                if wait_count == 3:
                    followers_waiting.set()
            return super().result(timeout=timeout)

    def collect(root):
        nonlocal collect_count
        collect_count += 1
        owner_started.set()
        assert release.wait(5)
        if fail:
            raise RuntimeError("collection failed")
        return expected

    monkeypatch.setattr(adapter, "Future", ObservedFuture)
    monkeypatch.setattr(adapter, "_collect_workspace_git_status", collect)
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = [pool.submit(adapter._read_workspace_git_status, tmp_path)]
        assert owner_started.wait(5)
        results.extend(pool.submit(adapter._read_workspace_git_status, tmp_path) for _ in range(3))
        try:
            assert followers_waiting.wait(5)
        finally:
            release.set()
        for result in results:
            if fail:
                with pytest.raises(RuntimeError, match="collection failed"):
                    result.result(timeout=5)
            else:
                assert result.result(timeout=5) is expected

    assert collect_count == 1
    assert adapter._git_status_in_flight == {}
    assert len(adapter._git_status_response_cache) == (0 if fail else 1)
    monkeypatch.setattr(adapter, "_collect_workspace_git_status", lambda root: expected)
    assert adapter._read_workspace_git_status(tmp_path) is expected


def test_independent_workspaces_collect_without_holding_cache_lock(tmp_path, monkeypatch):
    both_collecting = threading.Barrier(2)

    def collect(root):
        both_collecting.wait(timeout=5)
        return adapter.WorkspaceGitStatusResponse(workspace_path=str(root))

    monkeypatch.setattr(adapter, "_collect_workspace_git_status", collect)
    roots = [tmp_path / "first", tmp_path / "second"]
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(adapter._read_workspace_git_status, root) for root in roots]
        assert [future.result(timeout=10).workspace_path for future in futures] == [str(root) for root in roots]
    assert adapter._git_status_in_flight == {}


def test_shared_owner_timeout_error_is_not_relabelled_as_wait_timeout(tmp_path):
    owner = Future()
    owner.set_exception(TimeoutError("collector fault"))
    adapter._git_status_in_flight[adapter._normalise_path_for_compare(tmp_path)] = owner
    with pytest.raises(TimeoutError, match="collector fault"):
        adapter._read_workspace_git_status(tmp_path)


def test_shared_wait_timeout_does_not_cancel_or_duplicate_owner(tmp_path, monkeypatch):
    owner = Future()
    key = adapter._normalise_path_for_compare(tmp_path)
    adapter._git_status_in_flight[key] = owner
    monkeypatch.setattr(adapter, "_GIT_STATUS_SHARED_WAIT_SECONDS", 0.0)
    with pytest.raises(HTTPException) as error:
        adapter._read_workspace_git_status(tmp_path)
    assert error.value.status_code == 503
    assert error.value.headers == {"Retry-After": "1"}
    assert adapter._git_status_in_flight[key] is owner
    assert not owner.cancelled()
    expected = adapter.WorkspaceGitStatusResponse(workspace_path=str(tmp_path))
    owner.set_result(expected)
    assert adapter._read_workspace_git_status(tmp_path) is expected


def test_in_flight_bound_keeps_existing_and_warm_cache_available(tmp_path, monkeypatch):
    monkeypatch.setattr(adapter, "_GIT_STATUS_MAX_IN_FLIGHT_WORKSPACES", 1)
    adapter._git_status_in_flight["busy"] = Future()
    with pytest.raises(HTTPException) as error:
        adapter._read_workspace_git_status(tmp_path / "cold")
    assert error.value.status_code == 503
    assert len(adapter._git_status_in_flight) == 1
    warm = tmp_path / "warm"
    expected = adapter.WorkspaceGitStatusResponse(workspace_path=str(warm))
    adapter._git_status_response_cache[adapter._normalise_path_for_compare(warm)] = (time.monotonic(), expected)
    assert adapter._read_workspace_git_status(warm) is expected


def test_git_discovery_prunes_build_output_directories_case_insensitively(tmp_path: Path) -> None:
    (tmp_path / ".git").mkdir()
    (tmp_path / "app" / ".git").mkdir(parents=True)
    for ignored_name in ("Build-Resources", "Release", "build", "dist", "node_modules"):
        (tmp_path / ignored_name / "nested" / ".git").mkdir(parents=True)

    discovered, truncated = adapter._discover_git_repositories(tmp_path)

    assert truncated is False
    assert set(discovered) == {tmp_path, tmp_path / "app"}


@pytest.mark.asyncio
async def test_prompt_git_scan_prunes_build_outputs_across_sync_and_file_io(tmp_path: Path) -> None:
    import os
    from agent_runtime.agent.agent_execution_engine import _is_git_directory
    from agent_runtime.file_io.file_io_factory import FileIoFactory
    from agent_runtime.prompt_template.prompt_variables import GIT_SCAN_PRUNE_DIRS, discover_git_roots_under

    (tmp_path / "repo" / ".git").mkdir(parents=True)
    for ignored_name in ("build-resources", "release", "build", "dist"):
        (tmp_path / ignored_name / "sub" / ".git").mkdir(parents=True)
    if os.name == "nt":
        (tmp_path / "Build-Resources" / "win" / ".git").mkdir(parents=True)

    assert discover_git_roots_under(tmp_path) == [str(tmp_path / "repo")]

    async with FileIoFactory.create() as files:
        found: list[str] = []
        async for batch in files.iter_dir(tmp_path, predicate=_is_git_directory, prune_dir_names=GIT_SCAN_PRUNE_DIRS):
            found.extend(str(Path(entry.path).parent) for entry in batch)
    assert found == [str(tmp_path / "repo")]


def test_read_git_repository_status_uses_single_call_for_unborn_committed_and_detached(
    tmp_path: Path, monkeypatch
) -> None:
    def _git(repo: Path, *args: str) -> str:
        completed = subprocess.run(["git", "-C", str(repo), *args], capture_output=True, check=True, text=True)
        return completed.stdout.strip()

    def _tracked_calls(repo: Path):
        recorded: list[tuple[str, ...]] = []
        real_run_git = adapter._run_git

        def spy(root: Path, *args: str):
            recorded.append(args)
            return real_run_git(root, *args)

        monkeypatch.setattr(adapter, "_run_git", spy)
        result = adapter._read_git_repository_status(tmp_path, repo)
        monkeypatch.setattr(adapter, "_run_git", real_run_git)
        assert recorded == [("--no-optional-locks", "status", "--porcelain=v2", "--branch")]
        return result

    repo = tmp_path / "repo"
    _init_repo(repo)
    _git(repo, "config", "user.name", "Test User")
    _git(repo, "config", "user.email", "test@example.com")

    unborn_clean = _tracked_calls(repo)
    assert unborn_clean.branch is not None
    assert unborn_clean.dirty is False
    assert unborn_clean.display_text == unborn_clean.branch
    assert unborn_clean.reason is None

    (repo / "untracked.txt").write_text("hello", encoding="utf-8")
    unborn_dirty = _tracked_calls(repo)
    assert unborn_dirty.dirty is True
    assert unborn_dirty.display_text == f"{unborn_dirty.branch}*"

    _git(repo, "add", "untracked.txt")
    _git(repo, "commit", "-m", "initial")
    committed_clean = _tracked_calls(repo)
    assert committed_clean.branch == unborn_clean.branch
    assert committed_clean.dirty is False
    assert committed_clean.display_text == committed_clean.branch

    (repo / "untracked.txt").write_text("changed", encoding="utf-8")
    committed_dirty = _tracked_calls(repo)
    assert committed_dirty.dirty is True
    assert committed_dirty.display_text == f"{committed_dirty.branch}*"

    _git(repo, "checkout", "--quiet", "--detach", "HEAD")
    head_sha = _git(repo, "rev-parse", "--short", "HEAD")
    detached_dirty = _tracked_calls(repo)
    assert detached_dirty.branch is None
    assert detached_dirty.dirty is True
    assert detached_dirty.reason == "detached_head"
    assert detached_dirty.display_text.startswith(f"HEAD@{head_sha[:7]}")
    assert detached_dirty.display_text.endswith("*")


def test_read_git_repository_status_fallbacks_when_porcelain_v2_fails(tmp_path: Path, monkeypatch) -> None:
    (tmp_path / ".git").mkdir()
    (tmp_path / ".git" / "HEAD").write_text("ref: refs/heads/main\n", encoding="utf-8")
    responses = iter([
        (False, ""),
        (True, "main"),
    ])
    calls: list[tuple[str, ...]] = []

    def fake_run_git(root: Path, *args: str):
        calls.append(args)
        return next(responses)

    monkeypatch.setattr(adapter, "_run_git", fake_run_git)
    result = adapter._read_git_repository_status(tmp_path, tmp_path)

    assert result.branch == "main"
    assert result.dirty is False
    assert result.display_text == "main"
    assert result.reason == "dirty_status_unavailable"
    assert calls == [
        ("--no-optional-locks", "status", "--porcelain=v2", "--branch"),
        ("branch", "--show-current"),
    ]


def test_read_git_repository_status_skips_subprocess_on_invalid_git_marker(tmp_path: Path, monkeypatch) -> None:
    fake_repo = tmp_path / "fake-repo"
    (fake_repo / ".git").mkdir(parents=True)  # Missing HEAD file -> invalid git marker.
    calls: list[tuple[str, ...]] = []
    monkeypatch.setattr(adapter, "_run_git", lambda _root, *args: calls.append(args) or (True, ""))
    result = adapter._read_git_repository_status(tmp_path, fake_repo)
    assert calls == []
    assert result.display_text == "unknown"
    assert result.reason == "not_git_repository_root"


def test_git_discovery_skips_windows_directory_junctions_and_deduplicates_canonical_paths(
    tmp_path: Path,
) -> None:
    import os
    from agent_runtime.prompt_template.prompt_variables import discover_git_roots_under

    real_repo = tmp_path / "real-repo"
    (real_repo / ".git").mkdir(parents=True)
    link_parent = tmp_path / "tmp"
    link_parent.mkdir(parents=True)
    linked_repo = link_parent / "linked-repo"

    if os.name == "nt":
        subprocess.run(
            ["cmd", "/d", "/c", "mklink", "/J", str(linked_repo), str(real_repo)],
            check=True,
            capture_output=True,
        )
    else:
        os.symlink(real_repo, linked_repo)

    try:
        discovered, truncated = adapter._discover_git_repositories(tmp_path)
        assert truncated is False
        assert discovered == [real_repo]

        deduped = adapter._sort_repository_paths(tmp_path, [linked_repo, real_repo])
        assert deduped == [real_repo]

        assert discover_git_roots_under(tmp_path) == [str(real_repo)]
    finally:
        if os.name == "nt":
            if linked_repo.exists():
                os.rmdir(linked_repo)
        elif linked_repo.is_symlink():
            linked_repo.unlink()


@pytest.mark.asyncio
async def test_workspace_git_status_service_debounces_diffs_and_pushes_to_active_scenes(
    tmp_path: Path, monkeypatch
) -> None:
    import asyncio
    from agent_runtime.communication.communication_service import CommunicationService
    from agent_runtime.communication.event_hub import InMemoryCommunicationEventHub
    from agent_runtime.communication.infrastructure.sqlite_communication_repository import (
        SqliteCommunicationRepository,
    )
    from agent_runtime.communication.north_gateway.communication_gateway_impl import CommunicationGatewayImpl
    from agent_runtime.file_io.file_io_factory import FileIoFactory
    from agent_runtime.file_tools.workspace_git_status_service import (
        COMMUNICATION_SSE_WORKSPACE_GIT_STATUS_UPDATED_EVENT_TYPE,
        WorkspaceGitStatusService,
    )
    from agent_runtime.scene.scene_session_registry import SceneSessionRegistry
    from agent_runtime.sqlite_engine import SqliteEngineFactory

    monkeypatch.setattr(adapter, "_git_status_response_cache", {})
    monkeypatch.setattr(adapter, "_git_repository_discovery_cache", {})

    ws_a = tmp_path / "ws-a"
    ws_b = tmp_path / "ws-b"
    _init_repo(ws_a)
    _init_repo(ws_b)

    sql = SqliteEngineFactory.create()
    comm_service = CommunicationService(
        SqliteCommunicationRepository(lambda: tmp_path / "comm-db", sqlite_engine=sql),
        InMemoryCommunicationEventHub(),
        storage_mode="memory",
    )
    await comm_service.acreate_stream(topic="scene", stream_id="stream-scene-scene-a")
    await comm_service.acreate_stream(topic="scene", stream_id="stream-scene-scene-b")
    comm_gateway = CommunicationGatewayImpl(comm_service)

    registry = SceneSessionRegistry(on_expired=lambda _s: None)
    registry.open_session("scene-a", str(ws_a), client_session_id="client-a")
    registry.open_session("scene-b", str(ws_b), client_session_id="client-b")

    queue_a: list = []
    queue_b: list = []

    async def _collect(stream_id: str, sink: list) -> None:
        async for msg in comm_gateway.subscribe_messages(stream_id, after_seq=0):
            sink.append(msg)

    sub_a = asyncio.create_task(_collect("stream-scene-scene-a", queue_a))
    sub_b = asyncio.create_task(_collect("stream-scene-scene-b", queue_b))
    await asyncio.sleep(0.05)

    files = FileIoFactory.create()
    service = WorkspaceGitStatusService(
        file_io_service=files,
        communication_gateway=comm_gateway,
        scene_session_registry_getter=lambda: registry,
        sweep_interval_seconds=60.0,
        debounce_seconds=0.05,
    )
    service.start()
    try:
        # Initial REST loads seed fingerprints without emitting duplicate SSE events.
        initial_a = await service.aget_workspace_git_status(ws_a)
        initial_b = await service.aget_workspace_git_status(ws_b)
        assert initial_a.dirty is False
        assert initial_b.dirty is False
        await service.sweep_once()
        await asyncio.sleep(0.05)
        assert queue_a == []
        assert queue_b == []

        # Create a file inside ws_a and notify rapidly twice -> coalesced into one diff push to scene-a only.
        (ws_a / "changed.txt").write_text("hello", encoding="utf-8")
        service.notify_workspace_mutated(ws_a / "changed.txt")
        service.notify_workspace_mutated(ws_a / "changed.txt")

        deadline = time.monotonic() + 3.0
        while not queue_a and time.monotonic() < deadline:
            await asyncio.sleep(0.05)

        assert len(queue_a) == 1
        assert queue_a[0].seq == 0
        assert queue_a[0].type == COMMUNICATION_SSE_WORKSPACE_GIT_STATUS_UPDATED_EVENT_TYPE
        assert queue_a[0].payload["dirty"] is True
        assert queue_b == []

        # Repeat sweep when nothing changed -> zero additional pushes.
        await service.sweep_once()
        await asyncio.sleep(0.05)
        assert len(queue_a) == 1
        assert queue_b == []
    finally:
        sub_a.cancel()
        sub_b.cancel()
        await asyncio.gather(sub_a, sub_b, return_exceptions=True)
        await service.aclose()
        await files.aclose()
        await sql.aclose()


@pytest.mark.asyncio
async def test_file_io_iter_dir_does_not_descend_into_windows_directory_junction(
    tmp_path: Path,
) -> None:
    import os
    from agent_runtime.agent.agent_execution_engine import _is_git_directory
    from agent_runtime.file_io.file_io_factory import FileIoFactory
    from agent_runtime.prompt_template.prompt_variables import GIT_SCAN_PRUNE_DIRS

    real_repo = tmp_path / "real-repo"
    (real_repo / ".git").mkdir(parents=True)
    link_parent = tmp_path / "tmp"
    link_parent.mkdir(parents=True)
    linked_repo = link_parent / "linked-repo"

    if os.name == "nt":
        subprocess.run(
            ["cmd", "/d", "/c", "mklink", "/J", str(linked_repo), str(real_repo)],
            check=True,
            capture_output=True,
        )
    else:
        os.symlink(real_repo, linked_repo)

    try:
        async with FileIoFactory.create() as files:
            found: list[str] = []
            async for batch in files.iter_dir(
                tmp_path,
                predicate=_is_git_directory,
                prune_dir_names=GIT_SCAN_PRUNE_DIRS,
            ):
                found.extend(str(Path(entry.path).parent) for entry in batch)
        assert found == [str(real_repo)]
    finally:
        if os.name == "nt":
            if linked_repo.exists():
                os.rmdir(linked_repo)
        elif linked_repo.is_symlink():
            linked_repo.unlink()


@pytest.mark.asyncio
async def test_workspace_git_status_service_debounces_diffs_and_pushes_to_active_scenes(
    tmp_path: Path, monkeypatch
) -> None:
    import asyncio
    from agent_runtime.communication.communication_service import CommunicationService
    from agent_runtime.communication.event_hub import InMemoryCommunicationEventHub
    from agent_runtime.communication.infrastructure.sqlite_communication_repository import (
        SqliteCommunicationRepository,
    )
    from agent_runtime.communication.north_gateway.communication_gateway_impl import CommunicationGatewayImpl
    from agent_runtime.file_io.file_io_factory import FileIoFactory
    from agent_runtime.file_tools.workspace_git_status_service import (
        COMMUNICATION_SSE_WORKSPACE_GIT_STATUS_UPDATED_EVENT_TYPE,
        WorkspaceGitStatusService,
    )
    from agent_runtime.scene.scene_session_registry import SceneSessionRegistry
    from agent_runtime.sqlite_engine import SqliteEngineFactory

    monkeypatch.setattr(adapter, "_git_status_response_cache", {})
    monkeypatch.setattr(adapter, "_git_repository_discovery_cache", {})

    ws_a = tmp_path / "ws-a"
    ws_b = tmp_path / "ws-b"
    _init_repo(ws_a)
    _init_repo(ws_b)

    sql = SqliteEngineFactory.create()
    comm_service = CommunicationService(
        SqliteCommunicationRepository(lambda: tmp_path / "comm-db", sqlite_engine=sql),
        InMemoryCommunicationEventHub(),
        storage_mode="memory",
    )
    await comm_service.acreate_stream(topic="scene", stream_id="stream-scene-scene-a")
    await comm_service.acreate_stream(topic="scene", stream_id="stream-scene-scene-b")
    comm_gateway = CommunicationGatewayImpl(comm_service)

    registry = SceneSessionRegistry(on_expired=lambda _s: None)
    registry.open_session("scene-a", str(ws_a), client_session_id="client-a")
    registry.open_session("scene-b", str(ws_b), client_session_id="client-b")

    queue_a: list = []
    queue_b: list = []

    async def _collect(stream_id: str, sink: list) -> None:
        async for msg in comm_gateway.subscribe_messages(stream_id, after_seq=0):
            sink.append(msg)

    sub_a = asyncio.create_task(_collect("stream-scene-scene-a", queue_a))
    sub_b = asyncio.create_task(_collect("stream-scene-scene-b", queue_b))
    await asyncio.sleep(0.05)

    files = FileIoFactory.create()
    service = WorkspaceGitStatusService(
        file_io_service=files,
        communication_gateway=comm_gateway,
        scene_session_registry_getter=lambda: registry,
        sweep_interval_seconds=60.0,
        debounce_seconds=0.05,
    )
    service.start()
    try:
        # Initial REST loads seed fingerprints without emitting duplicate SSE events.
        initial_a = await service.aget_workspace_git_status(ws_a)
        initial_b = await service.aget_workspace_git_status(ws_b)
        assert initial_a.dirty is False
        assert initial_b.dirty is False
        await service.sweep_once()
        await asyncio.sleep(0.05)
        assert queue_a == []
        assert queue_b == []

        # Create a file inside ws_a and notify rapidly twice -> coalesced into one diff push to scene-a only.
        (ws_a / "changed.txt").write_text("hello", encoding="utf-8")
        service.notify_workspace_mutated(ws_a / "changed.txt")
        service.notify_workspace_mutated(ws_a / "changed.txt")

        deadline = time.monotonic() + 3.0
        while not queue_a and time.monotonic() < deadline:
            await asyncio.sleep(0.05)

        assert len(queue_a) == 1
        assert queue_a[0].seq == 0
        assert queue_a[0].type == COMMUNICATION_SSE_WORKSPACE_GIT_STATUS_UPDATED_EVENT_TYPE
        assert queue_a[0].payload["dirty"] is True
        assert queue_b == []

        # Repeat sweep when nothing changed -> zero additional pushes.
        await service.sweep_once()
        await asyncio.sleep(0.05)
        assert len(queue_a) == 1
        assert queue_b == []
    finally:
        sub_a.cancel()
        sub_b.cancel()
        await asyncio.gather(sub_a, sub_b, return_exceptions=True)
        await service.aclose()
        await files.aclose()
        await sql.aclose()


@pytest.mark.asyncio
async def test_workspace_git_status_sweep_loop_marks_progress(tmp_path: Path, monkeypatch) -> None:
    import asyncio
    from agent_runtime.file_io.file_io_factory import FileIoFactory
    from agent_runtime.file_tools.workspace_git_status_service import WorkspaceGitStatusService
    from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry

    files = FileIoFactory.create()
    registry = get_runtime_task_registry()
    progress_calls: list[object] = []
    original_mark = registry.mark_progress

    def spy_mark(task, *, diagnostic_context=None):
        progress_calls.append(task)
        return original_mark(task, diagnostic_context=diagnostic_context)

    monkeypatch.setattr(registry, "mark_progress", spy_mark)
    service = WorkspaceGitStatusService(
        file_io_service=files,
        sweep_interval_seconds=0.05,
        debounce_seconds=0.02,
    )
    service.start()
    try:
        deadline = time.monotonic() + 2.0
        while len(progress_calls) < 2 and time.monotonic() < deadline:
            await asyncio.sleep(0.05)
        assert len(progress_calls) >= 2
    finally:
        await service.aclose()
        await files.aclose()
