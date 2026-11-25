from __future__ import annotations

import asyncio
import threading

import pytest
from fastapi import HTTPException

from agent_runtime.file_io import FileIoFactory
from agent_runtime.file_tools import workspace_path_locks as locks, workspace_rest_adapter
from agent_runtime.file_tools.workspace_rest_adapter import (
    WorkspaceMemorySaveRequest,
    _list_workspace_memory,
    _read_workspace_memory,
    _resolve_agent_memory_file,
    _save_memory_with_file_io,
    _sha256_hex,
)


def save_request(root, agent_id, text, digest):
    return WorkspaceMemorySaveRequest(workspace_path=str(root), agent_id=agent_id, content=text, expected_sha256=digest)


def save_once(root, agent_id, text, digest):
    async def run():
        async with FileIoFactory.create() as fio:
            return await _save_memory_with_file_io(fio, save_request(root, agent_id, text, digest))
    return asyncio.run(run())


def test_workspace_memory_lists_reads_and_saves_controlled_memory_files(tmp_path):
    memory_file = tmp_path / ".spread-ai" / "memory" / "Development" / "memory.md"
    memory_file.parent.mkdir(parents=True)
    memory_file.write_text("old memory", encoding="utf-8")

    listing = _list_workspace_memory(tmp_path)

    assert listing.memory_root_exists is True
    assert [entry.agent_id for entry in listing.entries] == ["Development"]
    assert listing.entries[0].relative_path == ".spread-ai/memory/Development/memory.md"
    assert listing.entries[0].summary == "old memory"

    content = _read_workspace_memory(tmp_path, "Development")
    assert content.content == "old memory"
    assert content.content_sha256 == _sha256_hex(b"old memory")
    assert content.summary == "old memory"

    saved = save_once(tmp_path, "Development", "new memory", content.content_sha256)

    assert saved.status == "saved"
    assert saved.content_sha256 == _sha256_hex(b"new memory")
    assert saved.summary == "new memory"
    assert memory_file.read_text(encoding="utf-8") == "new memory"


def test_workspace_memory_returns_empty_when_memory_root_missing(tmp_path):
    listing = _list_workspace_memory(tmp_path)

    assert listing.memory_root_exists is False
    assert listing.entries == []


def test_workspace_memory_rejects_stale_sha(tmp_path):
    memory_file = tmp_path / ".spread-ai" / "memory" / "Development" / "memory.md"
    memory_file.parent.mkdir(parents=True)
    memory_file.write_text("fresh", encoding="utf-8")

    with pytest.raises(HTTPException) as exc_info:
        save_once(tmp_path, "Development", "overwrite", _sha256_hex(b"stale"))

    assert exc_info.value.status_code == 409
    assert memory_file.read_text(encoding="utf-8") == "fresh"


@pytest.mark.parametrize(
    "agent_id",
    [
        "../Development",
        "Development/memory.md",
        "Development\\memory.md",
        "C:/Development",
        "..",
        "Development..escape",
    ],
)
def test_workspace_memory_rejects_agent_id_path_injection(tmp_path, agent_id):
    memory_file = tmp_path / ".spread-ai" / "memory" / "Development" / "memory.md"
    memory_file.parent.mkdir(parents=True)
    memory_file.write_text("memory", encoding="utf-8")

    with pytest.raises(HTTPException) as exc_info:
        _resolve_agent_memory_file(tmp_path, agent_id, require_exists=True)

    assert exc_info.value.status_code == 400


def test_workspace_memory_ignores_non_memory_files_and_nested_files(tmp_path):
    root = tmp_path / ".spread-ai" / "memory"
    (root / "Development").mkdir(parents=True)
    (root / "Development" / "notes.md").write_text("ignore", encoding="utf-8")
    (root / "Nested" / "inner").mkdir(parents=True)
    (root / "Nested" / "inner" / "memory.md").write_text("ignore", encoding="utf-8")

    listing = _list_workspace_memory(tmp_path)

    assert listing.memory_root_exists is True
    assert listing.entries == []


def test_workspace_memory_save_same_hash_allows_only_one_writer(tmp_path, monkeypatch):
    memory_file = tmp_path / ".spread-ai" / "memory" / "Development" / "memory.md"
    memory_file.parent.mkdir(parents=True)
    memory_file.write_bytes(b"old")
    digest = _sha256_hex(b"old")
    from agent_runtime.file_io.infrastructure import point_store
    registry = locks.WorkspacePathLockRegistry()
    monkeypatch.setattr(locks, '_workspace_path_lock_registry', registry)
    first_entered, release_first = threading.Event(), threading.Event()
    replace = point_store._replace_with_windows_retry
    threads = []

    def controlled_replace(*args):
        threads.append(threading.current_thread().name)
        first_entered.set()
        assert release_first.wait(8)
        return replace(*args)

    monkeypatch.setattr(point_store, '_replace_with_windows_retry', controlled_replace)

    async def run():
        async with FileIoFactory.create() as fio:
            def save(text):
                return asyncio.create_task(_save_memory_with_file_io(fio, save_request(tmp_path, 'Development', text, digest)))
            tasks = [save('first')]
            try:
                async with asyncio.timeout(3):
                    while not first_entered.is_set():
                        await asyncio.sleep(.002)
                tasks.append(save('second'))
                async with asyncio.timeout(3):
                    while registry.snapshot()['active_writes'] != 2:
                        await asyncio.sleep(.002)
                assert not tasks[1].done()
                release_first.set()
                assert (await tasks[0]).status == 'saved'
                with pytest.raises(HTTPException) as caught:
                    await tasks[1]
                assert caught.value.status_code == 409
                assert fio.telemetry.snapshot().point_write_cas_conflict_total == 1
            finally:
                release_first.set()
                await asyncio.gather(*tasks, return_exceptions=True)

    asyncio.run(run())
    assert len(threads) == 1 and threads[0].startswith('fio-fast')
    assert registry.snapshot()['active_writes'] == registry.snapshot()['references'] == 0
    assert memory_file.read_text(encoding='utf-8') == 'first'


def test_rest_memory_waiter_leaves_request_worker_free_and_observes_old_sha(tmp_path, monkeypatch):
    import asyncio
    import anyio.to_thread
    import httpx
    from fastapi import FastAPI
    from agent_runtime.file_tools import workspace_path_locks as locks
    from agent_runtime.infrastructure.runtime_resource_stages import ResourceStageSubscription

    registry = locks.WorkspacePathLockRegistry()
    monkeypatch.setattr(locks, '_workspace_path_lock_registry', registry)
    root = tmp_path / '.spread-ai' / 'memory'
    for who in ('A', 'B'):
        (root / who).mkdir(parents=True)
        (root / who / 'memory.md').write_bytes(b'old')
    app = FastAPI()
    fio = FileIoFactory.create()
    app.include_router(workspace_rest_adapter.create_workspace_router(file_io_service=fio))

    async def run():
        limit = anyio.to_thread.current_default_thread_limiter()
        original = limit.total_tokens
        limit.total_tokens = 1
        a_path = root / 'A' / 'memory.md'
        writer = registry.lease(a_path).acquire()
        tasks = []
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://fixture') as client:
            def save(who):
                task = asyncio.create_task(client.post('/memory/save', json=dict(workspace_path=str(tmp_path),
                    agent_id=who, content='mine', expected_sha256=_sha256_hex(b'old'))))
                tasks.append(task)
                return task
            try:
                a = save('A')
                async with asyncio.timeout(2):
                    while registry.snapshot()['active_writes'] < 2:
                        await asyncio.sleep(.002)
                b = save('B')
                done, _ = await asyncio.wait([b], timeout=1.5)
                assert b in done, 'an unrelated REST save was stuck behind the waiting request'
                assert b.result().status_code == 200 and not a.done()
                stages = sub.snapshot()['stages']
                assert stages['workspace.path_wait']['active'] == 1
                assert stages['workspace.rest_save_prepare']['finished'] == 2
                assert stages['workspace.rest_save_work']['finished'] == 1
                assert stages['workspace.write_work']['finished'] == 0
                a_path.write_bytes(b'prior-writer')
                writer.release()
                assert (await a).status_code == 409
            finally:
                writer.release()
                limit.total_tokens = original
                await asyncio.gather(*tasks, return_exceptions=True)
    async def exercise():
        async with fio:
            await run()
    sub = ResourceStageSubscription()
    try:
        asyncio.run(exercise())
        assert sub.snapshot()['stages']['workspace.rest_save_work']['failed'] == 1
    finally:
        sub.detach()
    assert registry.snapshot()['active_writes'] == 0
    assert (root / 'A' / 'memory.md').read_bytes() == b'prior-writer'
    assert (root / 'B' / 'memory.md').read_bytes() == b'mine'


@pytest.mark.parametrize('claimed', [False, True], ids=['before-worker-claim', 'after-worker-claim'])
def test_cancel_rest_save_obeys_physical_handoff(tmp_path, monkeypatch, claimed):
    from agent_runtime.file_io.infrastructure import point_store
    target = tmp_path / '.spread-ai' / 'memory' / 'A' / 'memory.md'
    target.parent.mkdir(parents=True)
    target.write_bytes(b'old')
    registry = locks.WorkspacePathLockRegistry()
    monkeypatch.setattr(locks, '_workspace_path_lock_registry', registry)
    entered, release = threading.Event(), threading.Event()
    site = '_replace_with_windows_retry' if claimed else 'resolve_path'
    original = getattr(point_store, site)

    def gate(*args, **kwargs):
        assert threading.current_thread().name.startswith('fio-fast')
        entered.set()
        assert release.wait(8), 'test did not release the physical worker'
        return original(*args, **kwargs)

    monkeypatch.setattr(point_store, site, gate)

    async def until(predicate):
        async with asyncio.timeout(3):
            while not predicate():
                await asyncio.sleep(.002)

    async def run():
        async with FileIoFactory.create() as fio:
            save = asyncio.create_task(_save_memory_with_file_io(fio, save_request(tmp_path, 'A', 'new', _sha256_hex(b'old'))))
            tasks = [save]
            try:
                await until(entered.is_set)
                read_barrier = asyncio.create_task(locks.await_workspace_write_visibility())
                tasks.append(read_barrier)
                await until(lambda: bool(registry._visible_waiters))
                save.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(save, 2)
                assert registry.snapshot()['active_writes'] == int(claimed)
                if claimed:
                    assert not read_barrier.done()
                else:
                    await asyncio.wait_for(asyncio.shield(read_barrier), 2)
                assert target.read_bytes() == b'old'
                release.set()
                await asyncio.wait_for(read_barrier, 3)
            finally:
                release.set()
                await asyncio.gather(*tasks, return_exceptions=True)
    asyncio.run(run())
    assert target.read_bytes() == (b'new' if claimed else b'old')
    assert registry.snapshot()['references'] == registry.snapshot()['active_writes'] == 0
    assert not list(target.parent.glob('*.tmp'))


def test_strict_sync_failure_preserves_bytes_and_returns_500(tmp_path, monkeypatch):
    from agent_runtime.file_io.infrastructure import point_store
    target = tmp_path / '.spread-ai' / 'memory' / 'A' / 'memory.md'
    target.parent.mkdir(parents=True)
    target.write_bytes(b'old')
    registry = locks.WorkspacePathLockRegistry()
    monkeypatch.setattr(locks, '_workspace_path_lock_registry', registry)
    def fail_sync(fd):
        raise OSError('injected staging sync failure')
    monkeypatch.setattr(point_store, '_sync_fd', fail_sync)
    with pytest.raises(HTTPException) as exc:
        save_once(tmp_path, 'A', 'new', _sha256_hex(b'old'))
    assert exc.value.status_code == 500
    assert target.read_bytes() == b'old' and not list(target.parent.glob('*.tmp'))
    assert registry.snapshot()['references'] == registry.snapshot()['active_writes'] == 0
