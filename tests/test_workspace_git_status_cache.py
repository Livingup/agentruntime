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
