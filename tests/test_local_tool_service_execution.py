import asyncio
import logging
import threading

import pytest

from agent_runtime.infrastructure.asyncio_diagnostics import (
    BlockingPool,
    blocking_scheduler_health_snapshot,
    configure_blocking_pool,
    monitored_to_thread,
    shutdown_blocking_executors,
)
from agent_runtime.tool.local_tool_definition import LocalToolDefinition
from agent_runtime.tool.local_tool_factory import LocalToolFactory
from agent_runtime.tool.local_tool_service import LocalToolService
from agent_runtime.tool.tool_execution_models import BaseToolResult


class _Repository:
    def __init__(self, tool_def: LocalToolDefinition) -> None:
        self._tool_def = tool_def

    def list_all(self):
        return [self._tool_def]

    def get_by_name(self, tool_name: str) -> LocalToolDefinition:
        if tool_name != self._tool_def.tool_name:
            raise KeyError(tool_name)
        return self._tool_def


class _SchemaCache:
    def get_all_schemas(self, _tool_def):
        return {}


def _service(tool_def: LocalToolDefinition) -> LocalToolService:
    return LocalToolService(_Repository(tool_def), _SchemaCache())


def test_direct_sync_tool_remains_inline_and_redacts_raw_params_from_logs(caplog: pytest.LogCaptureFixture) -> None:
    caller_thread = threading.current_thread().name

    def direct_tool(secret: str) -> str:
        return f"{threading.current_thread().name}:{secret}"

    service = _service(
        LocalToolDefinition(
            tool_name="direct_tool",
            description="Direct sync test tool.",
            fn=direct_tool,
        )
    )

    async def run_case() -> BaseToolResult:
        with caplog.at_level(logging.INFO, logger="agent_runtime.tool.local_tool_service"):
            return await service.execute_tool("direct_tool", {"secret": "raw-secret-value"})

    result = asyncio.run(run_case())

    assert result.success is True
    assert result.output == f"{caller_thread}:raw-secret-value"
    assert "raw-secret-value" not in caplog.text
    assert "param_keys=['secret']" in caplog.text
    assert "param_key_count=1" in caplog.text


def test_blocking_sync_tool_uses_declared_blocking_pool() -> None:
    pool_name = "unit_local_tool_blocking"
    configure_blocking_pool(
        pool_name,
        max_workers=1,
        isolated=True,
        thread_name_prefix="test-local-tool",
        max_pending=2,
    )
    try:
        def blocking_tool() -> str:
            return threading.current_thread().name

        service = _service(
            LocalToolDefinition(
                tool_name="blocking_tool",
                description="Blocking sync test tool.",
                fn=blocking_tool,
                execution_mode="blocking",
                blocking_pool=pool_name,
                blocking_operation="unit.local_tool.blocking",
            )
        )

        result = asyncio.run(service.execute_tool("blocking_tool", {}))

        assert result.success is True
        assert result.output.startswith("test-local-tool")
    finally:
        shutdown_blocking_executors(wait=True, cancel_futures=True)


def test_async_tool_remains_await_native_even_when_direct() -> None:
    async def async_tool() -> str:
        await asyncio.sleep(0)
        return "async-result"

    service = _service(
        LocalToolDefinition(
            tool_name="async_tool",
            description="Async test tool.",
            fn=async_tool,
        )
    )

    result = asyncio.run(service.execute_tool("async_tool", {}))

    assert result.success is True
    assert result.output == "async-result"


def test_blocking_pool_overload_waits_and_tool_eventually_executes() -> None:
    pool_name = "unit_local_tool_overload"
    configure_blocking_pool(
        pool_name,
        max_workers=1,
        isolated=True,
        thread_name_prefix="test-local-tool-overload",
        max_pending=1,
    )
    release_worker = threading.Event()
    first_started = threading.Event()
    tool_started = threading.Event()

    def slow_work(label: str) -> str:
        first_started.set()
        release_worker.wait(timeout=5)
        return label

    def waiting_tool() -> str:
        tool_started.set()
        return "executed-after-wait"

    service = _service(
        LocalToolDefinition(
            tool_name="waiting_tool",
            description="Waiting blocking sync test tool.",
            fn=waiting_tool,
            execution_mode="blocking",
            blocking_pool=pool_name,
            blocking_operation="unit.local_tool.waiting",
        )
    )

    async def run_case() -> BaseToolResult:
        first = asyncio.create_task(
            monitored_to_thread(
                slow_work,
                "first",
                operation="unit.local_tool.fill_pool",
                caller="test_blocking_pool_overload_waits_and_tool_eventually_executes",
                pool=pool_name,
            )
        )
        while not first_started.is_set():
            await asyncio.sleep(0.01)
        queued = asyncio.create_task(
            monitored_to_thread(
                slow_work,
                "queued",
                operation="unit.local_tool.fill_pool",
                caller="test_blocking_pool_overload_waits_and_tool_eventually_executes",
                pool=pool_name,
            )
        )
        while blocking_scheduler_health_snapshot()["pools"][pool_name]["pending"] < 1:
            await asyncio.sleep(0.01)
        waiting = asyncio.create_task(service.execute_tool("waiting_tool", {}))
        await asyncio.sleep(0.05)

        assert waiting.done() is False
        assert tool_started.is_set() is False

        release_worker.set()
        assert await first == "first"
        assert await queued == "queued"
        return await waiting

    try:
        result = asyncio.run(run_case())
    finally:
        release_worker.set()
        shutdown_blocking_executors(wait=True, cancel_futures=True)

    assert tool_started.is_set() is True
    assert result.success is True
    assert result.error_code is None
    assert result.output == "executed-after-wait"


def test_actual_file_tools_are_registered_as_explicit_blocking_tools() -> None:
    gateway = LocalToolFactory.create()

    expected_operations = {
        "file_read": "tool.file.read",
        "file_read_line_slice": "tool.file.read_line_slice",
        "context_document_discover": "tool.file.context_document_discover",
        "directory_explore": "tool.file.directory_explore",
        "file_name_search": "tool.file.name_search",
        "text_search": "tool.file.text_search",
        "file_modify": "tool.file.modify",
        "file_create": "tool.file.create",
        "file_delete": "tool.file.delete",
        "file_move": "tool.file.move",
    }

    for tool_name, operation in expected_operations.items():
        tool_def = gateway._service._repo.get_by_name(tool_name)  # noqa: SLF001
        assert tool_def.category == "business"
        assert tool_def.always_enabled is False
        assert tool_def.execution_mode == "blocking"
        assert tool_def.blocking_pool == BlockingPool.FILE_RESOURCE
        assert tool_def.blocking_operation == operation

    for tool_name in ("web_search", "read_url_context", "generate_image"):
        tool_def = gateway._service._repo.get_by_name(tool_name)  # noqa: SLF001
        assert tool_def.category == "business"
        assert tool_def.always_enabled is False
        assert tool_def.execution_mode == "direct"
        assert tool_def.blocking_pool is None
        assert tool_def.blocking_operation is None

    for tool_name in (
        "mcp_get_service_detail",
        "mcp_list_resources",
        "mcp_read_resource",
        "mcp_get_tool_detail",
        "mcp_call_tool",
        "create_subagent",
        "send_agent_message",
        "get_agent_status",
        "end_subagent",
        "list_subagents",
    ):
        tool_def = gateway._service._repo.get_by_name(tool_name)  # noqa: SLF001
        assert tool_def.category == "system"
        assert tool_def.always_enabled is True

    for tool_name in ("message_user", "pause_task"):
        tool_def = gateway._service._repo.get_by_name(tool_name)  # noqa: SLF001
        assert tool_def.category == "lifecycle"
        assert tool_def.always_enabled is True

    for tool_name in ("end_task", "fail_task"):
        tool_def = gateway._service._repo.get_by_name(tool_name)  # noqa: SLF001
        assert tool_def.category == "business"
        assert tool_def.always_enabled is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('kind', 'backend'),
    [
        ('file_name_search', 'ripgrep'),
        ('file_name_search', 'python'),
        ('context_document_discover', None),
    ],
)
async def test_recursive_discovery_leaves_short_worker_free(tmp_path, monkeypatch, kind, backend):
    from agent_runtime.file_io import FileIoConfig, FileIoFactory, PoolConfig
    from agent_runtime.file_tools import file_tools as tools
    from agent_runtime.infrastructure import asyncio_diagnostics as diag
    from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

    if kind == 'file_name_search':
        if backend == 'python':
            monkeypatch.setattr(tools, '_resolve_ripgrep_path', lambda: None)
        elif tools._resolve_ripgrep_path() is None:
            pytest.skip('real rg not installed')

    root = tmp_path / 'tree'
    nested = root / 'sub' / 'AGENTS.md'
    nested.parent.mkdir(parents=True)
    nested.write_bytes(b'nested')
    receipt = tmp_path / 'other' / 'small.txt'
    receipt.parent.mkdir()
    receipt.write_bytes(b'other agent')
    entered, release = asyncio.Event(), threading.Event()
    loop = asyncio.get_running_loop()
    if kind == 'file_name_search':
        build_match = tools._build_name_search_match
        def hold_after_match(entry):
            if entry == nested:
                loop.call_soon_threadsafe(entered.set)
                assert release.wait(12), 'watchdog: recursive scan still held'
            return build_match(entry)
        monkeypatch.setattr(tools, '_build_name_search_match', hold_after_match)
    else:
        original = tools._iter_entries
        def hold_after_discovery(*args, **kwargs):
            for entry in original(*args, **kwargs):
                if entry == nested:
                    loop.call_soon_threadsafe(entered.set)
                    assert release.wait(12), 'watchdog: recursive scan still held'
                yield entry
        monkeypatch.setattr(tools, '_iter_entries', hold_after_discovery)
    pool = BlockingPool.FILE_RESOURCE
    old = diag._default_pool_configs()[pool]
    configure_blocking_pool(pool, max_workers=1, max_pending=2, isolated=True, thread_name_prefix='short-file')
    files = FileIoFactory.create(FileIoConfig(pools=PoolConfig(scan_max_workers=1, scan_max_pending=1)))
    gw = LocalToolFactory.create(file_io_service=files)
    params = {'search_root': str(root), 'name_query': 'AGENTS', 'respect_gitignore': False} if kind == 'file_name_search' else {'project_root': str(root)}
    a = asyncio.create_task(gw.execute_tool(ToolExecuteRequest(kind, {'problem_id': 'p', **params}, agent_instance_id='scan-A')))
    try:
        await asyncio.wait_for(entered.wait(), 5)
        response = await asyncio.wait_for(gw.execute_tool(ToolExecuteRequest('directory_explore',
            {'problem_id': 'p', 'directory_path': str(receipt.parent), 'respect_gitignore': False}, agent_instance_id='short-B')), 2)
        assert response.success and not a.done() and not release.is_set()
        item, = response.output['entries']
        assert (item['path'], item['size_bytes']) == (str(receipt), len(b'other agent'))
        assert files.telemetry.snapshot().pools['file-scan'].active_workers == 1
        release.set()
        answer = await asyncio.wait_for(a, 5)
        assert answer.success
        if kind == 'file_name_search':
            assert answer.output['backend'] == backend
            paths = [m['path'] for m in answer.output['matches']]
        else:
            paths = answer.output['documents']
        assert paths == [str(nested)]
    finally:
        release.set()
        await asyncio.gather(a, return_exceptions=True)
        await files.aclose()
        shutdown_blocking_executors(wait=True, cancel_futures=True)
        configure_blocking_pool(pool, max_workers=old.max_workers, max_pending=old.max_pending,
                                isolated=old.isolated, thread_name_prefix=old.thread_name_prefix)


@pytest.mark.asyncio
async def test_recursive_discovery_policy_and_pagination(tmp_path):
    from agent_runtime.file_io import FileIoFactory, PathPolicyViolationError, RootSandboxPathPolicy
    from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

    root = tmp_path / 'allowed'
    denied = root / 'private'
    for folder in (root, root / '.hidden', denied, root / 'visible'):
        folder.mkdir(parents=True, exist_ok=True)
        (folder / 'AGENTS.md').write_bytes(b'doc')
    class Filtered(RootSandboxPathPolicy):
        def validate_path(self, raw_path, resolved_path, operation):
            super().validate_path(raw_path, resolved_path, operation)
            if resolved_path == denied or denied in resolved_path.parents:
                raise PathPolicyViolationError(str(raw_path), 'denied subtree')
    files = FileIoFactory.create(path_policy=Filtered([root]))
    host, standalone = LocalToolFactory.create(file_io_service=files), LocalToolFactory.create()
    async def invoke(gw, kind, **params):
        return await gw.execute_tool(ToolExecuteRequest(kind, {'problem_id': 'p', **params}))
    try:
        request = dict(search_root=str(root), name_query='agents', extensions=['.md'], max_results=1, respect_gitignore=False)
        one = await invoke(host, 'file_name_search', **request)
        two = await invoke(host, 'file_name_search', **request, offset=1)
        assert one.success and two.success
        assert [page.output['matches'][0]['path'] for page in (one, two)] == [str(root / 'AGENTS.md'), str(root / 'visible' / 'AGENTS.md')]
        assert one.output['next_offset'] == 1 and not two.output['has_more']
        docs = await invoke(host, 'context_document_discover', project_root=str(root))
        assert docs.success and docs.output['documents'] == [str(folder / 'AGENTS.md') for folder in (root, root / '.hidden', root / 'visible')]
        for kind, args in [('context_document_discover', {'project_root': str(denied)}),
                           ('file_name_search', dict(request, search_root=str(denied)))]:
            assert (await invoke(host, kind, **args)).error_code == 'PathPolicyViolationError'
            assert (await invoke(standalone, kind, **args)).success
        await files.aclose()
        assert (await invoke(host, 'file_name_search', **request)).error_code == 'FileIoClosedError'
    finally:
        await files.aclose()


@pytest.mark.asyncio
async def test_tiny_create_commits_while_large_create_is_encoding(tmp_path, monkeypatch):
    from agent_runtime.file_io import FileIoFactory
    from agent_runtime.file_tools import file_edit_tools as edits
    from agent_runtime.infrastructure import asyncio_diagnostics as diag
    from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

    loop = asyncio.get_running_loop()
    started, release = asyncio.Event(), threading.Event()
    encode = edits._create_payload
    def slow_large_payload(request):
        result = encode(request)
        if request.file_path == 'large.txt':
            assert threading.current_thread().name.startswith('encode-contrast')
            loop.call_soon_threadsafe(started.set)
            assert release.wait(12), 'large encoder watchdog'
        return result
    monkeypatch.setattr(edits, '_create_payload', slow_large_payload)
    pool = BlockingPool.CPU_RENDER
    old = diag._default_pool_configs()[pool]
    configure_blocking_pool(pool, max_workers=1, max_pending=2, isolated=True, thread_name_prefix='encode-contrast')
    files = FileIoFactory.create()
    gw = LocalToolFactory.create(file_io_service=files)
    async def create(name, content):
        return await gw.execute_tool(ToolExecuteRequest('file_create', {'project_root': str(tmp_path),
            'problem_id': 'p', 'file_path': name, 'content_lines': [content]}, agent_instance_id=name))
    a = asyncio.create_task(create('large.txt', 'x' * 65536))
    try:
        await asyncio.wait_for(started.wait(), 4)
        b = await asyncio.wait_for(create('tiny.txt', '好'), 2)
        assert b.success and not a.done() and not release.is_set()
        assert (tmp_path / 'tiny.txt').read_bytes() == '好\n'.encode()
        release.set()
        assert (await asyncio.wait_for(a, 5)).success and (tmp_path / 'large.txt').stat().st_size == 65537
    finally:
        release.set()
        await asyncio.gather(a, return_exceptions=True)
        await files.aclose()
        shutdown_blocking_executors(wait=True, cancel_futures=True)
        configure_blocking_pool(pool, max_workers=old.max_workers, max_pending=old.max_pending,
                                isolated=old.isolated, thread_name_prefix=old.thread_name_prefix)


@pytest.mark.asyncio
async def test_point_create_commits_while_public_file_worker_is_occupied(tmp_path, monkeypatch):
    import hashlib
    from pathlib import Path
    from agent_runtime.file_io import FileIoFactory
    from agent_runtime.infrastructure import asyncio_diagnostics as diag
    from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

    busy = tmp_path / 'listing'
    busy.mkdir()
    (busy / 'listed.txt').write_bytes(b'x')
    target = tmp_path / 'new-folder' / 'created.txt'
    entered, release = asyncio.Event(), threading.Event()
    loop = asyncio.get_running_loop()
    iterdir = Path.iterdir
    def hold_listing(path):
        for entry in iterdir(path):
            if path == busy:
                loop.call_soon_threadsafe(entered.set)
                assert release.wait(12), 'watchdog: listing still held'
            yield entry
    monkeypatch.setattr(Path, 'iterdir', hold_listing)
    pool = BlockingPool.FILE_RESOURCE
    old = diag._default_pool_configs()[pool]
    configure_blocking_pool(pool, max_workers=1, max_pending=2, isolated=True, thread_name_prefix='public-file')
    files = FileIoFactory.create()
    gw = LocalToolFactory.create(file_io_service=files)
    # Only the standalone compatibility gateway uses the public worker for this listing.
    legacy = LocalToolFactory.create()
    a = asyncio.create_task(legacy.execute_tool(ToolExecuteRequest('directory_explore',
        {'problem_id': 'p', 'directory_path': str(busy), 'respect_gitignore': False}, agent_instance_id='listing-A')))
    try:
        await asyncio.wait_for(entered.wait(), 5)
        b = await asyncio.wait_for(gw.execute_tool(ToolExecuteRequest('file_create',
            {'problem_id': 'p', 'project_root': str(tmp_path), 'file_path': 'new-folder/created.txt',
             'content_lines': ['independent', 'commit'], 'line_ending': 'CRLF'}, agent_instance_id='create-B')), 2)
        assert not a.done() and not release.is_set()
        assert b.success and b.output['created'] and b.output['created_parent_directory_count'] == 1
        data = target.read_bytes()
        assert data == b'independent\r\ncommit\r\n' and b.output['new_content_sha256'] == hashlib.sha256(data).hexdigest()
        release.set()
        result = await asyncio.wait_for(a, 5)
        assert result.success and result.output['entries'][0]['size_bytes'] == 1
    finally:
        release.set()
        await asyncio.gather(a, return_exceptions=True)
        await files.aclose()
        shutdown_blocking_executors(wait=True, cancel_futures=True)
        configure_blocking_pool(pool, max_workers=old.max_workers, max_pending=old.max_pending,
                                isolated=old.isolated, thread_name_prefix=old.thread_name_prefix)


@pytest.mark.asyncio
async def test_host_point_create_policy_preview_and_overwrite(tmp_path):
    import hashlib
    from agent_runtime.file_io import FileIoFactory, PathPolicyViolationError, RootSandboxPathPolicy
    from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

    denied = tmp_path / 'denied.txt'
    denied.write_bytes(b'keep')
    class Filtered(RootSandboxPathPolicy):
        def validate_path(self, raw_path, resolved_path, operation):
            super().validate_path(raw_path, resolved_path, operation)
            if resolved_path == denied and operation == 'atomic_write':
                raise PathPolicyViolationError(str(raw_path), 'create denied')

    files = FileIoFactory.create(path_policy=Filtered([tmp_path]))
    gw = LocalToolFactory.create(file_io_service=files)
    async def create(path, **options):
        return await gw.execute_tool(ToolExecuteRequest('file_create',
            {'problem_id': 'p', 'project_root': str(tmp_path), 'file_path': path, 'content_lines': ['é'], **options},
            agent_instance_id='point-create'))
    try:
        for mode in ({}, {'overwrite': True}, {'dry_run': True}, {'overwrite': True, 'dry_run': True}):
            assert (await create(denied.name, **mode)).error_code == 'PathPolicyViolationError'
        assert denied.read_bytes() == b'keep'
        assert (await create('.git/blocked')).error_code == 'GitDirectoryModificationDenied'
        assert (await create('missing/child', create_parent_directories=False)).error_code == 'ParentDirectoryNotFound'
        assert not (tmp_path / 'missing').exists()
        target = tmp_path / 'nested' / 'result.txt'
        base = dict(encoding='utf-16', final_newline=False)
        plan = await create('nested/result.txt', dry_run=True, **base)
        assert plan.success and plan.output['would_create'] and plan.output['created_parent_directory_count'] == 1
        assert not target.parent.exists()
        made = await create(str(target), **base)
        data = 'é'.encode('utf-16')
        digest = hashlib.sha256(data).hexdigest()
        assert made.success and made.output['new_content_sha256'] == plan.output['new_content_sha256'] == digest
        assert target.read_bytes() == data
        assert (await create(str(target))).error_code == 'FileAlreadyExists'
        assert (await create(str(target), overwrite=True)).error_code == 'ExpectedHashRequiredForOverwrite'
        target.write_bytes(b'old')  # Plain UTF-8 can be overwritten; replace the binary UTF-16 fixture.
        old = hashlib.sha256(b'old').hexdigest()
        assert (await create(str(target), overwrite=True, expected_content_sha256='bad')).error_code == 'InvalidExpectedHash'
        stale = await create(str(target), overwrite=True, expected_content_sha256='0' * 64)
        assert stale.error_code == 'HashMismatch' and stale.output['current_content_sha256'] == old
        kwargs = dict(overwrite=True, expected_content_sha256='sha256:' + old.upper())
        preview = await create(str(target), dry_run=True, **kwargs)
        assert preview.success and preview.output['would_overwrite'] and target.read_bytes() == b'old'
        saved = await create(str(target), **kwargs)
        assert saved.success and saved.output['overwritten'] and not saved.output['created']
        assert saved.output['old_content_sha256'] == old and saved.output['new_content_sha256'] == preview.output['new_content_sha256']
        assert target.read_bytes() == 'é\n'.encode()
        target.write_bytes(b'b\x00in')
        for dry in (True, False):
            binary = await create(str(target), overwrite=True, expected_content_sha256='0' * 64, dry_run=dry)
            assert binary.error_code == 'BinaryFileNotEditable' and target.read_bytes() == b'b\x00in'
        await files.aclose()
        assert (await create('closed.txt')).error_code == 'FileIoClosedError'
        assert not (tmp_path / 'closed.txt').exists()
    finally:
        await files.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize('claimed', [False, True], ids=['before-claim', 'after-claim'])
async def test_cancel_point_create_and_competing_standalone_lease(tmp_path, monkeypatch, claimed):
    from agent_runtime.file_io import FileIoFactory
    from agent_runtime.file_io.infrastructure import point_store
    from agent_runtime.file_tools import workspace_path_locks as locks
    from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

    registry = locks.WorkspacePathLockRegistry()
    monkeypatch.setattr(locks, '_workspace_path_lock_registry', registry)
    files = FileIoFactory.create()
    host, peer = LocalToolFactory.create(file_io_service=files), LocalToolFactory.create()
    target = tmp_path / 'shared.txt'
    entered, release = asyncio.Event(), threading.Event()
    loop = asyncio.get_running_loop()
    owner = point_store if claimed else point_store.PointStore
    site = '_sync_fd' if claimed else '_atomic_write_sync'
    real = getattr(owner, site)
    def gated(*args, **kwargs):
        assert threading.current_thread().name.startswith('fio-fast')
        loop.call_soon_threadsafe(entered.set)
        assert release.wait(12), 'physical write watchdog'
        return real(*args, **kwargs)
    monkeypatch.setattr(owner, site, gated)
    jobs = []
    def start(gw, label):
        task = asyncio.create_task(gw.execute_tool(ToolExecuteRequest('file_create',
            {'problem_id': 'p', 'project_root': str(tmp_path), 'file_path': target.name, 'content_lines': [label]},
            agent_instance_id=label)))
        jobs.append(task)
        return task
    async def until(pred):
        async with asyncio.timeout(3):
            while not pred():
                await asyncio.sleep(.002)
    try:
        a = start(host, 'host-A')
        await asyncio.wait_for(entered.wait(), 5)
        abandoned = start(peer, 'cancelled-waiter')
        await until(lambda: registry.snapshot()['active_writes'] == 2)
        abandoned.cancel()
        with pytest.raises(asyncio.CancelledError):
            await abandoned
        assert registry.snapshot()['active_writes'] == 1
        a.cancel()
        a.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(a, 2)
        assert registry.snapshot()['active_writes'] == int(claimed) and not target.exists()
        b = start(peer, 'peer-B')
        if claimed:
            await until(lambda: registry.snapshot()['active_writes'] == 2)
            assert not b.done() and not target.exists()
            release.set()
            assert (await asyncio.wait_for(b, 4)).error_code == 'FileAlreadyExists'
        else:
            assert (await asyncio.wait_for(b, 4)).success and not release.is_set()
            release.set()
    finally:
        release.set()
        await asyncio.gather(*jobs, return_exceptions=True)
        await files.aclose()
    assert target.read_bytes() == (b'host-A\n' if claimed else b'peer-B\n')
    assert list(tmp_path.iterdir()) == [target]
    assert registry.snapshot()['active_writes'] == registry.snapshot()['references'] == 0


@pytest.mark.asyncio
async def test_host_100_callers_get_own_file_receipts_before_unrelated_commit(tmp_path, monkeypatch):
    from collections import Counter
    from hashlib import sha256
    from time import perf_counter
    from agent_runtime.file_io import BaseTelemetryObserver, FileIoFactory
    from agent_runtime.file_io.infrastructure import point_store
    from agent_runtime.file_tools import workspace_path_locks as locks
    from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

    callers = [f'agent-{i:03}' for i in range(100)]
    for who in callers:
        (tmp_path / who).mkdir()
    hot = tmp_path / 'hot.txt'
    hot.write_bytes(b'old\n')
    old_hash = sha256(b'old\n').hexdigest()
    loop = asyncio.get_running_loop()
    entered, release = asyncio.Event(), threading.Event()
    replace = point_store.replace_file

    def hold_publish(src, dst):
        if dst == hot:
            assert threading.current_thread().name.startswith('fio-fast')
            assert src.read_bytes() == b'first\n'
            loop.call_soon_threadsafe(entered.set)
            assert release.wait(45), 'watchdog: hot commit never released'
        return replace(src, dst)

    monkeypatch.setattr(point_store, 'replace_file', hold_publish)
    registry = locks.WorkspacePathLockRegistry()
    monkeypatch.setattr(locks, '_workspace_path_lock_registry', registry)
    finished = Counter()

    class Receipts(BaseTelemetryObserver):
        def on_span_finished(self, span):
            if span.operation in ('point.atomic_write', 'bulk.scan_file'):
                finished[span.caller_id, span.trace_id, span.operation, span.status] += 1

    async with FileIoFactory.create(observers=[Receipts()]) as files:
        gateway = LocalToolFactory.create(file_io_service=files)
        scan = files.telemetry.snapshot().pools['file-scan']
        # The test submits every write at once. Do not mistake a legitimately full read
        # queue on a slower filesystem for dependence on the held writer.
        read_slots = asyncio.Semaphore(scan.max_workers + scan.max_pending)
        test_read_waits = 0

        def call(who, name, **params):
            return gateway.execute_tool(ToolExecuteRequest(
                name, {'problem_id': f'p:{who}', **params}, agent_instance_id=who,
                task_id=f'task:{who}', conversation_id=f'conversation:{who}',
                trace_id=f'{who}:{name}', request_id=f'req:{who}:{name}'))

        def overwrite(who):
            return call(who, 'file_create', project_root=str(tmp_path), file_path=hot.name,
                        overwrite=True, expected_content_sha256=old_hash, content_lines=[who])

        async def independent(who, start):
            nonlocal test_read_waits
            root = tmp_path / who
            target = root / 'receipt.txt'  # Same basename across all 100 workspaces.
            line = f'独立回执:{who}'
            digest = sha256((line + '\n').encode()).hexdigest()
            made = await call(who, 'file_create', project_root=str(root), file_path=target.name, content_lines=[line])
            assert made.success, (who, made.error_code, made.error_message)
            assert made.output['created'] and made.output['file_path'] == str(target)
            assert made.output['new_content_sha256'] == digest
            assert (made.metadata['agent_instance_id'], made.metadata['task_id'], made.metadata['request_id']) == (
                who, f'task:{who}', f'req:{who}:file_create')
            if read_slots.locked():
                test_read_waits += 1
            async with read_slots:
                read = await call(who, 'file_read', files=[dict(file_path=str(target), ranges=[dict(start_line=1, line_count=1)])])
            assert read.success, (who, read.output)
            item, = read.output['files']
            assert (item['file_path'], item['content_sha256'], item['total_lines'], item['segments'][0]['lines']) == (
                str(target), digest, 1, [line])
            return (perf_counter() - start) * 1000

        tasks = []

        def run(coro):
            task = asyncio.create_task(coro)
            tasks.append(task)
            return task

        try:
            async with asyncio.timeout(35):
                first = run(overwrite('first'))
                await entered.wait()
                stale = run(overwrite('stale'))
                while registry.snapshot()['active_writes'] != 2:
                    await asyncio.sleep(.002)
                start = perf_counter()
                times = sorted(await asyncio.gather(*(run(independent(who, start)) for who in callers)))
                assert not release.is_set() and not first.done() and not stale.done()
                assert hot.read_bytes() == b'old\n' and registry.snapshot()['active_writes'] == 2
                held, = files.telemetry.list_stuck_operations(0)
                assert (held.caller_id, held.operation, held.trace_id, held.phase) == (
                    'first', 'point.atomic_write', 'first:file_create', 'executing')
                routes = [('file_create', 'point.atomic_write'), ('file_read', 'bulk.scan_file')]
                assert finished == Counter((who, f'{who}:{tool}', operation, 'ok')
                                           for who in callers for tool, operation in routes)
                release.set()
                a, contender = await asyncio.gather(first, stale)
                assert a.success and a.output['new_content_sha256'] == sha256(b'first\n').hexdigest()
                assert contender.error_code == 'HashMismatch' and hot.read_bytes() == b'first\n'
        finally:
            release.set()
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

        snap = files.telemetry.snapshot()
        assert snap.inflight_count == snap.point_active_path_locks == 0
        assert snap.point_write_cas_conflict_total == 1
        for pool in snap.pools.values():
            assert pool.waiting_count == pool.pending_count == pool.active_workers == 0
            assert pool.rejected_total == pool.timeout_total == 0
        state = registry.snapshot()
        assert state['tracked_paths'] == state['references'] == state['active_writes'] == 0
        assert not list(tmp_path.rglob('*.tmp'))
        print(f'HOST_FILE_FANOUT verified_pairs={len(times)} fast_workers={snap.pools["file-fast"].max_workers} '
              f'scan_workers={scan.max_workers} test_read_waits={test_read_waits} '
              f'wave_ms={times[-1]:.2f} p95_ms={times[94]:.2f} conflicts=1 drained=true')


@pytest.mark.asyncio
@pytest.mark.parametrize('nested', [False, True], ids=['sorting-root', 'counting-child'])
async def test_wide_directory_leaves_unrelated_short_work_free(tmp_path, monkeypatch, nested):
    from hashlib import sha256
    from pathlib import Path
    from agent_runtime.file_io import FileIoConfig, FileIoFactory, PoolConfig
    from agent_runtime.infrastructure import asyncio_diagnostics as diag
    from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

    root = tmp_path / 'listing'
    wide = root / 'wide' if nested else root
    wide.mkdir(parents=True)
    for i in reversed(range(80)):
        (wide / f'{i:03}.txt').write_bytes(bytes([i]))
    short = tmp_path / 'small'
    short.mkdir()
    receipt = short / 'receipt.txt'
    receipt.write_bytes(b'unrelated result')
    removed = tmp_path / 'delete-me.txt'
    removed.write_bytes(b'bye')
    entered, release = asyncio.Event(), threading.Event()
    loop = asyncio.get_running_loop()
    iterdir = Path.iterdir
    observed = []

    def hold_after_real_entries(path):
        for n, child in enumerate(iterdir(path), 1):
            if path == wide and n == 40:
                observed.append(threading.current_thread().name)
                loop.call_soon_threadsafe(entered.set)
                assert release.wait(12), 'wide listing watchdog'
            yield child

    monkeypatch.setattr(Path, 'iterdir', hold_after_real_entries)
    pool = BlockingPool.FILE_RESOURCE
    old = diag._default_pool_configs()[pool]
    configure_blocking_pool(pool, max_workers=1, max_pending=2, isolated=True, thread_name_prefix='public-file')
    files = FileIoFactory.create(FileIoConfig(pools=PoolConfig(scan_max_workers=1, scan_max_pending=2)))
    gateway = LocalToolFactory.create(file_io_service=files)

    def call(who, tool, **params):
        return gateway.execute_tool(ToolExecuteRequest(tool, {'problem_id': who, **params}, agent_instance_id=who))

    a = asyncio.create_task(call('directory-A', 'directory_explore', directory_path=str(root),
                                 max_entries=1, respect_gitignore=False))
    try:
        await asyncio.wait_for(entered.wait(), 5)
        expected = sha256(b'bye').hexdigest()
        deleted = await asyncio.wait_for(call('delete-B', 'file_delete', project_root=str(tmp_path),
            file_path=removed.name, reason='remove test fixture', expected_content_sha256=expected), 2)
        assert deleted.success and deleted.output['deleted'] and deleted.output['old_content_sha256'] == expected
        assert not removed.exists()
        result = await asyncio.wait_for(call('small-C', 'directory_explore', directory_path=str(short)), 3)
        assert result.success and not a.done() and not release.is_set()
        item, = result.output['entries']
        assert (item['path'], item['size_bytes']) == (str(receipt), len(b'unrelated result'))
        assert len(observed) == 1 and observed[0].startswith('fio-scan')
        release.set()
        full = await asyncio.wait_for(a, 5)
        assert full.success and full.output['truncated'] is (not nested)
        first, = full.output['entries']
        if nested:
            assert (first['path'], first['child_count']) == (str(wide), 80)
        else:
            assert (first['path'], first['size_bytes']) == (str(wide / '000.txt'), 1)
    finally:
        release.set()
        await asyncio.gather(a, return_exceptions=True)
        await files.aclose()
        shutdown_blocking_executors(wait=True, cancel_futures=True)
        configure_blocking_pool(pool, max_workers=old.max_workers, max_pending=old.max_pending,
                                isolated=old.isolated, thread_name_prefix=old.thread_name_prefix)


@pytest.mark.asyncio
@pytest.mark.parametrize('padding', [0, 80], ids=['small', 'wide'])
async def test_directory_policy_before_listing_limits_and_child_counts(tmp_path, padding):
    from agent_runtime.file_io import FileIoFactory, PathPolicyViolationError, RootSandboxPathPolicy
    from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

    branch = tmp_path / 'a-dir'
    branch.mkdir()
    blocked = tmp_path / '.denied'
    blocked.mkdir()
    secret = branch / 'unlisted'
    secret.touch()
    (branch / '.hidden').touch()
    (tmp_path / 'last.txt').write_bytes(b'last')
    for i in range(padding):
        (branch / f'ordinary{i}').touch()

    class Restricted(RootSandboxPathPolicy):
        def validate_path(self, raw, resolved, operation):
            super().validate_path(raw, resolved, operation)
            if operation == 'scan_path' and (resolved in (blocked, secret) or blocked in resolved.parents):
                raise PathPolicyViolationError(str(raw), 'not part of this view')

    async with FileIoFactory.create(path_policy=Restricted([tmp_path])) as files:
        gateway = LocalToolFactory.create(file_io_service=files)
        def listing(path, **params):
            return gateway.execute_tool(ToolExecuteRequest('directory_explore', dict(problem_id='p',
                directory_path=str(path), respect_gitignore=False, **params)))
        answer = await listing(tmp_path, max_entries=2)
        assert answer.success and not answer.output['truncated'] and not answer.output['excluded']
        directory, text = answer.output['entries']
        assert (directory['path'], directory['child_count']) == (str(branch), padding + 1)
        assert (text['path'], text['size_bytes']) == (str(tmp_path / 'last.txt'), 4)
        denied = await listing(blocked, depth=0)
        assert not denied.success and denied.error_code == 'PathPolicyViolationError'


@pytest.mark.asyncio
async def test_small_git_listing_returns_while_scan_is_held(tmp_path, monkeypatch):
    import os
    import shutil
    import subprocess
    from agent_runtime.file_io import CallContext, FileIoConfig, FileIoFactory, PoolConfig
    from agent_runtime.subprocess_utils import hidden_subprocess_kwargs
    from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

    if not shutil.which('git'):
        pytest.skip('requires local Git')
    # The private repository uses no real configuration or index entries.
    monkeypatch.setenv('GIT_CONFIG_NOSYSTEM', '1')
    monkeypatch.setenv('GIT_CONFIG_GLOBAL', os.devnull)
    subprocess.run(['git', 'init', '-q', str(tmp_path)], check=True, timeout=5, **hidden_subprocess_kwargs())
    (tmp_path / '.gitignore').write_text('*.skip\nignored-dir/\n', encoding='utf-8')
    root = tmp_path / 'small'
    root.mkdir()
    (root / 'é space.skip').write_bytes(b'ignored')
    (root / 'ignored-dir').mkdir()
    (root / 'z.txt').write_bytes(b'payload')
    (root / 'folder').mkdir()
    (root / 'folder' / 'child.skip').write_bytes(b'excluded below')
    (root / 'folder' / 'a.txt').write_bytes(b'child')
    (root / '.hidden').touch()
    entered, release = asyncio.Event(), threading.Event()
    loop = asyncio.get_running_loop()
    def hold(path, check):
        assert path.is_dir()
        loop.call_soon_threadsafe(entered.set)
        assert release.wait(12), 'scan fixture watchdog'

    cfg = FileIoConfig(pools=PoolConfig(scan_max_workers=1, scan_max_pending=1))
    async with FileIoFactory.create(cfg) as files:
        host = LocalToolFactory.create(file_io_service=files)
        standalone = LocalToolFactory.create()
        def listing(gw, **params):
            return gw.execute_tool(ToolExecuteRequest('directory_explore', dict(
                problem_id='p', directory_path=str(root), **params)))
        # Compare every field, including reasons, counts, order, warnings and names with spaces.
        controls = [({}, await listing(standalone)), ({'depth': 2}, await listing(standalone, depth=2))]
        assert all(result.success for _, result in controls)
        assert [row['path'] for row in controls[0][1].output['entries']] == [str(root / 'folder'), str(root / 'z.txt')]
        a = asyncio.create_task(files.scan_path(tmp_path, hold, ctx=CallContext(caller_id='scan-A')))
        try:
            await asyncio.wait_for(entered.wait(), 4)
            for params, control in controls:
                answer = await asyncio.wait_for(listing(host, **params), 3)
                assert answer.success and answer.output == control.output
                assert not a.done() and not release.is_set()
            assert files.telemetry.snapshot().pools['file-scan'].active_workers == 1
        finally:
            release.set()
            await asyncio.gather(a, return_exceptions=True)


@pytest.mark.asyncio
async def test_small_git_busy_slots_and_running_cancellation(tmp_path, monkeypatch):
    from agent_runtime.file_io import FileIoFactory
    from agent_runtime.file_tools import file_tools as tools
    from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

    dirs = [tmp_path / f'd{i}' for i in range(3)]
    for i, path in enumerate(dirs):
        path.mkdir()
        (path / 'receipt').write_bytes(bytes(i + 1))
    started = [asyncio.Event(), asyncio.Event()]
    release = asyncio.Event()
    calls = []
    async def held_answers(query):
        i = dirs.index(query.root)
        calls.append(i)
        assert i < 2, 'the third caller must not start another opportunistic lookup'
        started[i].set()
        await asyncio.wait_for(release.wait(), 10)
        return None
    monkeypatch.setattr(tools, '_short_ignore_answers', held_answers)
    async with FileIoFactory.create() as files:
        gateway = LocalToolFactory.create(file_io_service=files)
        def listing(i):
            return gateway.execute_tool(ToolExecuteRequest('directory_explore', dict(
                problem_id='p', directory_path=str(dirs[i])), agent_instance_id=f'git-{i}'))
        jobs = [asyncio.create_task(listing(i)) for i in range(2)]
        try:
            await asyncio.wait_for(asyncio.gather(*(x.wait() for x in started)), 4)
            jobs[0].cancel()
            await asyncio.sleep(0)
            jobs[0].cancel()
            third = await asyncio.wait_for(listing(2), 3)
            assert third.success and third.output['entries'][0]['size_bytes'] == 3
            assert sorted(calls) == [0, 1] and not any(job.done() for job in jobs)
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await jobs[0]
            assert (await jobs[1]).output['entries'][0]['size_bytes'] == 2
            assert (await listing(0)).success and calls[-1] == 0
        finally:
            release.set()
            await asyncio.gather(*jobs, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize('preview', [False, True], ids=['delete', 'preview'])
async def test_small_delete_finishes_while_large_digest_is_held(tmp_path, monkeypatch, preview):
    from hashlib import sha256
    from agent_runtime.file_io import FileIoFactory, FileIoConfig, PoolConfig
    from agent_runtime.file_io.infrastructure import point_store
    from agent_runtime.file_tools import file_edit_tools as edits
    from agent_runtime.infrastructure import asyncio_diagnostics as diag
    from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

    large = tmp_path / 'large.bin'
    small = tmp_path / 'small.bin'
    data = bytes(range(256)) * 4096
    large.write_bytes(data)
    small.write_bytes(b'independent')
    entered, release = asyncio.Event(), threading.Event()
    loop = asyncio.get_running_loop()
    def gate(fn):
        def checked(path, *args, **kwargs):
            digest = fn(path, *args, **kwargs)
            if path == large:
                assert digest == sha256(data).hexdigest()
                loop.call_soon_threadsafe(entered.set)
                assert release.wait(12), 'large digest watchdog'
            return digest
        return checked
    monkeypatch.setattr(edits, '_sha256_file', gate(edits._sha256_file))
    monkeypatch.setattr(point_store, '_compute_file_sha256', gate(point_store._compute_file_sha256))
    pool = BlockingPool.FILE_RESOURCE
    old = diag._default_pool_configs()[pool]
    configure_blocking_pool(pool, max_workers=1, max_pending=2, isolated=True, thread_name_prefix='delete-legacy')
    cfg = FileIoConfig(pools=PoolConfig(fast_max_workers=1, scan_max_workers=1))
    try:
        async with FileIoFactory.create(cfg) as files:
            gateway = LocalToolFactory.create(file_io_service=files)
            def delete(path, expected, **params):
                return gateway.execute_tool(ToolExecuteRequest('file_delete', dict(problem_id='p', project_root=str(tmp_path),
                    file_path=path.name, reason='remove fixture', expected_content_sha256=expected, **params),
                    agent_instance_id=path.stem))
            expected = sha256(data).hexdigest()
            a = asyncio.create_task(delete(large, expected, dry_run=preview))
            try:
                await asyncio.wait_for(entered.wait(), 4)
                small_sha = sha256(b'independent').hexdigest()
                b = await asyncio.wait_for(delete(small, small_sha), 2)
                assert b.success and b.output['deleted'] and b.output['old_content_sha256'] == small_sha
                assert not small.exists() and large.exists() and not a.done() and not release.is_set()
                release.set()
                receipt = await asyncio.wait_for(a, 4)
                assert receipt.success and receipt.output['old_content_sha256'] == expected
                assert receipt.output['would_delete'] is preview and receipt.output['deleted'] is (not preview)
                assert large.exists() is preview
            finally:
                release.set()
                await asyncio.gather(a, return_exceptions=True)
    finally:
        shutdown_blocking_executors(wait=True, cancel_futures=True)
        configure_blocking_pool(pool, max_workers=old.max_workers, max_pending=old.max_pending,
                                isolated=old.isolated, thread_name_prefix=old.thread_name_prefix)


@pytest.mark.asyncio
async def test_host_versioned_delete_policy_and_receipts(tmp_path):
    from hashlib import sha256
    from agent_runtime.file_io import FileIoFactory, RootSandboxPathPolicy, PathPolicyViolationError
    from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

    target, denied = tmp_path / 'binary', tmp_path / 'denied'
    target.write_bytes(b'\x00\xff'); denied.write_bytes(b'keep')
    actual = sha256(target.read_bytes()).hexdigest()
    class Policy(RootSandboxPathPolicy):
        def validate_path(self, raw, resolved, operation):
            super().validate_path(raw, resolved, operation)
            if (resolved == denied and operation == 'atomic_delete') or operation == 'atomic_write':
                raise PathPolicyViolationError(str(raw), 'denied operation')
    async with FileIoFactory.create(path_policy=Policy([tmp_path])) as files:
        gw = LocalToolFactory.create(file_io_service=files)
        async def call(path, **options):
            return await gw.execute_tool(ToolExecuteRequest('file_delete', dict(problem_id='p',
                project_root=str(tmp_path), file_path=path, reason='fixture', **options), agent_instance_id='owner'))
        for preview in (True, False):
            assert (await call(denied.name, dry_run=preview)).error_code == 'PathPolicyViolationError'
            assert (await call('.', dry_run=preview)).error_code == 'DirectoryDeletionDenied'
            assert (await call('.git/data', dry_run=preview)).error_code == 'GitDirectoryModificationDenied'
            assert (await call('missing', dry_run=preview)).error_code == 'PathNotFound'
            assert (await call(target.name, expected_content_sha256='bad', dry_run=preview)).error_code == 'InvalidExpectedHash'
            stale = 'sha256:' + 'A' * 64
            conflict = await call(target.name, dry_run=preview, expected_content_sha256=stale)
            assert conflict.error_code == 'HashMismatch'
            assert (conflict.output['current_content_sha256'], conflict.output['expected_content_sha256']) == (actual, stale)
            assert denied.read_bytes() == b'keep' and target.read_bytes() == b'\x00\xff'
        for expected in ('   ', 'sha256:' + actual.upper()):
            plan = await call(target.name, dry_run=True, expected_content_sha256=expected)
            assert plan.success and plan.output['would_delete'] and not plan.output['deleted']
            assert plan.output['old_content_sha256'] == actual and target.exists()
        removed = await call(target.name)
        assert removed.success and removed.output['old_content_sha256'] == actual and not target.exists()
        assert removed.metadata['reason'] == 'fixture' and removed.metadata['agent_instance_id'] == 'owner'


@pytest.mark.asyncio
@pytest.mark.parametrize('claimed', [False, True], ids=['withdrawn', 'physical-owner'])
async def test_cancel_versioned_delete_preserves_same_path_lease(tmp_path, monkeypatch, claimed):
    from agent_runtime.file_io import FileIoConfig, FileIoFactory, PoolConfig
    from agent_runtime.file_io.infrastructure import point_store
    from agent_runtime.file_tools import workspace_path_locks as locks
    from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

    registry = locks.WorkspacePathLockRegistry()
    monkeypatch.setattr(locks, '_workspace_path_lock_registry', registry)
    target = tmp_path / 'hot.bin'
    target.write_bytes(b'x' * 65536)
    other = tmp_path / 'unrelated.bin'
    other.write_bytes(b'delete me')
    loop = asyncio.get_running_loop()
    entered, release = asyncio.Event(), threading.Event()
    owner = point_store if claimed else point_store.PointStore
    site = '_compute_file_sha256' if claimed else '_versioned_delete_sync'
    original = getattr(owner, site)
    def gated(*args, **kwargs):
        if threading.current_thread().name.startswith('fio-scan'):
            value = original(*args, **kwargs) if claimed else None
            loop.call_soon_threadsafe(entered.set)
            assert release.wait(12), 'delete cancellation watchdog'
            if claimed:
                return value
        return original(*args, **kwargs)
    monkeypatch.setattr(owner, site, gated)
    async def until(condition):
        async with asyncio.timeout(4):
            while not condition():
                await asyncio.sleep(.002)
    async with FileIoFactory.create(FileIoConfig(pools=PoolConfig(fast_max_workers=1, scan_max_workers=1))) as files:
        host, peer = LocalToolFactory.create(file_io_service=files), LocalToolFactory.create()
        def call(gw, path, who):
            return gw.execute_tool(ToolExecuteRequest('file_delete', dict(problem_id='p', project_root=str(tmp_path),
                file_path=path.name, reason=who), agent_instance_id=who))
        jobs = []
        def start(gw, path, who):
            job = asyncio.create_task(call(gw, path, who)); jobs.append(job); return job
        try:
            a = start(host, target, 'active')
            await asyncio.wait_for(entered.wait(), 5)
            w = start(peer, target, 'withdrawn')
            await until(lambda: registry.snapshot()['active_writes'] == 2)
            w.cancel()
            with pytest.raises(asyncio.CancelledError):
                await w
            a.cancel(); a.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(a, 2)
            assert registry.snapshot()['active_writes'] == int(claimed) and target.exists()
            if claimed:
                assert files.telemetry.snapshot().pools['file-scan'].active_workers == 1
            assert (await asyncio.wait_for(call(host, other, 'independent'), 2)).success and not other.exists()
            b = start(peer, target, 'peer')
            if claimed:
                await until(lambda: registry.snapshot()['active_writes'] == 2)
                assert target.exists() and not b.done()
                release.set()
                assert (await asyncio.wait_for(b, 4)).error_code == 'NotAFile'
            else:
                assert (await asyncio.wait_for(b, 4)).success and not release.is_set()
                # If the cancelled worker wakes later it must not touch this replacement.
                target.write_bytes(b'new occupant')
        finally:
            release.set()
            await asyncio.gather(*jobs, return_exceptions=True)
        await until(lambda: files.telemetry.snapshot().pools['file-scan'].active_workers == 0)
        assert not target.exists() if claimed else target.read_bytes() == b'new occupant'
        assert registry.snapshot()['active_writes'] == registry.snapshot()['references'] == 0


@pytest.mark.asyncio
async def test_versioned_delete_growth_restarts_on_scan_with_full_digest(tmp_path, monkeypatch):
    from hashlib import sha256
    from contextlib import contextmanager
    from agent_runtime.file_io import FileIoFactory, VersionedDeleteOptions
    from agent_runtime.file_io.infrastructure import point_store

    target = tmp_path / 'growth'
    target.write_bytes(b'x')
    final = b'new!' * 4096
    observed = []
    real_open = point_store._open_read_shared
    @contextmanager
    def instrument(path, **kwargs):
        fast = threading.current_thread().name.startswith('fio-fast')
        if fast:
            target.write_bytes(final)  # initial stat said small; the descriptor now sees the growth.
        with real_open(path, **kwargs) as handle:
            class Reader:
                def read(self, count):
                    observed.append(count)
                    return handle.read(count)
            yield Reader() if fast else handle
    monkeypatch.setattr(point_store, '_open_read_shared', instrument)
    claims = []
    @contextmanager
    def scope(path):
        claims.append(threading.current_thread().name)
        yield
    async with FileIoFactory.create() as files:
        result = await files.atomic_delete(target, options=VersionedDeleteOptions(worker_scope=scope))
        assert result.deleted and not target.exists() and result.old_sha256 == sha256(final).hexdigest()
        assert observed == [4097] and len(claims) == 1 and claims[0].startswith('fio-scan')


@pytest.mark.asyncio
@pytest.mark.parametrize('stage', ['exact-match', 'net-diff'])
async def test_small_modify_commits_while_large_exact_match_is_held(tmp_path, monkeypatch, stage):
    from hashlib import sha256
    from agent_runtime.file_io import FileIoConfig, FileIoFactory, PoolConfig
    from agent_runtime.file_tools import file_edit_tools as edits
    from agent_runtime.focus_context import file_modify_cache as cache
    from agent_runtime.infrastructure import asyncio_diagnostics as diag
    from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

    large, small = tmp_path / 'large.txt', tmp_path / 'tiny.txt'
    before = b'padding\r\n' * 32768 + b'large-before\r\n'
    after = before.replace(b'large-before', b'large-after')
    large.write_bytes(before)
    small.write_bytes(b'small-before\n')
    entered, release = asyncio.Event(), threading.Event()
    loop = asyncio.get_running_loop()
    real_match = edits._resolve_edit_match
    def held_match(lines, edit):
        spans = real_match(lines, edit)
        if edit.feature_desc == 'large-marker':
            assert spans == [32768]
            loop.call_soon_threadsafe(entered.set)
            assert release.wait(12), 'large edit watchdog'
        return spans
    if stage == 'exact-match':
        monkeypatch.setattr(edits, '_resolve_edit_match', held_match)
    else:
        real_diff = cache.make_unified_diff
        def held_diff(baseline, written, path):
            diff = real_diff(baseline, written, path)
            if path == large.as_posix():
                assert 'large-after' in diff and large.read_bytes() == after
                loop.call_soon_threadsafe(entered.set)
                assert release.wait(12), 'post-commit diff watchdog'
            return diff
        monkeypatch.setattr(cache, 'make_unified_diff', held_diff)
    pool = BlockingPool.FILE_RESOURCE
    old = diag._default_pool_configs()[pool]
    workers = 1 if stage == 'exact-match' else 2
    configure_blocking_pool(pool, max_workers=workers, max_pending=2, isolated=True, thread_name_prefix='modify-legacy')
    try:
        async with FileIoFactory.create(FileIoConfig(pools=PoolConfig(fast_max_workers=1, scan_max_workers=1))) as files:
            gateway = LocalToolFactory.create(file_io_service=files)
            def modify(path, name, original):
                return gateway.execute_tool(ToolExecuteRequest('file_modify', dict(problem_id='p', project_root=str(tmp_path),
                    file_path=path.name, expected_content_sha256=sha256(original).hexdigest(), edits=[dict(
                        feature_desc=name+'-marker', search_lines=[name+'-before'], replace_lines=[name+'-after'])]),
                    agent_instance_id=name))
            a = asyncio.create_task(modify(large, 'large', before))
            try:
                await asyncio.wait_for(entered.wait(), 5)
                b = await asyncio.wait_for(modify(small, 'small', b'small-before\n'), 2)
                assert b.success and b.output['written'] and b.output['new_content_sha256'] == sha256(b'small-after\n').hexdigest()
                assert small.read_bytes() == b'small-after\n' and not a.done()
                assert large.read_bytes() == (before if stage == 'exact-match' else after)
                release.set()
                receipt = await asyncio.wait_for(a, 5)
                assert receipt.success and receipt.output['written'] and receipt.output['new_content_sha256'] == sha256(after).hexdigest()
                assert large.read_bytes() == after
            finally:
                release.set()
                await asyncio.gather(a, return_exceptions=True)
    finally:
        shutdown_blocking_executors(wait=True, cancel_futures=True)
        configure_blocking_pool(pool, max_workers=old.max_workers, max_pending=old.max_pending,
                                isolated=old.isolated, thread_name_prefix=old.thread_name_prefix)


@pytest.mark.asyncio
async def test_small_modify_with_large_segment_baseline_keeps_point_worker_free(tmp_path, monkeypatch):
    from hashlib import sha256
    from agent_runtime.file_io import FileIoConfig, FileIoFactory, PoolConfig
    from agent_runtime.focus_context import file_modify_cache as cache
    from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

    a, b = tmp_path / 'history.txt', tmp_path / 'independent.txt'
    initial = 'a' * 65536
    a.write_bytes(initial.encode()); b.write_bytes(b'independent')
    conv, other = str(a), str(b)
    loop, entered, release = asyncio.get_running_loop(), asyncio.Event(), threading.Event()
    cache.open_segment_file_modify_cache(conv, 'p', 's')
    try:
        async with FileIoFactory.create(FileIoConfig(pools=PoolConfig(fast_max_workers=1, scan_max_workers=1))) as files:
            gateway = LocalToolFactory.create(file_io_service=files)
            def edit(path, search, replacement, req_id):
                return gateway.execute_tool(ToolExecuteRequest('file_modify', dict(problem_id='p', call_id=req_id,
                    project_root=str(tmp_path), file_path=path.name, edits=[dict(feature_desc='edit',
                    search_lines=[search], replace_lines=[replacement])]), request_id=req_id,
                    conversation_id=str(path), agent_instance_id=req_id))
            first = await edit(a, initial, 'tiny', 'shrink')
            assert first.success and a.read_bytes() == b'tiny'
            real_diff = cache.make_unified_diff
            def gate(before, written, path):
                diff = real_diff(before, written, path)
                if path == a.as_posix():
                    assert before == initial and written == 'next' and a.read_bytes() == b'next'
                    loop.call_soon_threadsafe(entered.set)
                    assert release.wait(12), 'historical baseline watchdog'
                return diff
            monkeypatch.setattr(cache, 'make_unified_diff', gate)
            active = asyncio.create_task(edit(a, 'tiny', 'next', 'repeat'))
            try:
                await asyncio.wait_for(entered.wait(), 5)
                independent = await asyncio.wait_for(edit(b, 'independent', 'done', 'other'), 2)
                assert independent.success and independent.output['new_content_sha256'] == sha256(b'done').hexdigest()
                assert b.read_bytes() == b'done' and not active.done()
                release.set()
                assert (await asyncio.wait_for(active, 4)).success
                frozen = cache.freeze_segment_file_modify_cache(conv, 'p', 's')
                entry, = frozen.mergeable_entries
                assert entry.source_tool_use_ids == ('shrink', 'repeat') and entry.write_count == 2
                assert '-'+initial in entry.net_diff and '+next' in entry.net_diff
            finally:
                release.set()
                await asyncio.gather(active, return_exceptions=True)
    finally:
        cache.clear_conversation_file_modify_cache(conv)
        cache.clear_conversation_file_modify_cache(other)


def _host_edit(gw, target, old, new, **params):
    from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest
    return gw.execute_tool(ToolExecuteRequest('file_modify', dict(problem_id='p', project_root=str(target.parent),
        file_path=target.name, edits=[dict(feature_desc='replace line', search_lines=[old], replace_lines=[new])],
        **params), agent_instance_id=target.name, conversation_id=str(target)))


@pytest.mark.asyncio
async def test_host_modify_authorization_version_preview_and_encoding(tmp_path, monkeypatch):
    from hashlib import sha256
    from agent_runtime.file_io import FileIoFactory, RootSandboxPathPolicy, PathPolicyViolationError
    from agent_runtime.focus_context import file_modify_cache as cache

    target = tmp_path / 'normal'
    old, final = '头\r\n旧'.encode('gbk'), '头\r\n新'.encode('gbk')
    target.write_bytes(old)
    denied = {tmp_path/'no-read': 'read', tmp_path/'no-write': 'atomic_write'}
    for path in denied:
        path.write_bytes(old)
    class Policy(RootSandboxPathPolicy):
        def validate_path(self, raw, resolved, operation):
            super().validate_path(raw, resolved, operation)
            if denied.get(resolved) == operation:
                raise PathPolicyViolationError(str(raw), operation)
    recorded = []
    real = cache.record_file_modify_diff
    def observe(**kw):
        real(**kw); recorded.append(kw)
    monkeypatch.setattr(cache, 'record_file_modify_diff', observe)
    digest = sha256(old).hexdigest()
    async with FileIoFactory.create(path_policy=Policy([tmp_path])) as files:
        gw = LocalToolFactory.create(file_io_service=files)
        for preview in (False, True):
            for path in denied:
                assert (await _host_edit(gw, path, '旧', '新', dry_run=preview)).error_code == 'PathPolicyViolationError'
                assert path.read_bytes() == old
            assert (await _host_edit(gw, target, '旧', '新', dry_run=preview, expected_content_sha256='bad')).error_code == 'InvalidExpectedHash'
            stale = 'SHA256:'+'A'*64
            outcome = await _host_edit(gw, target, '旧', '新', dry_run=preview, expected_content_sha256=stale)
            assert outcome.error_code == 'HashMismatch'
            assert (outcome.output['current_content_sha256'], outcome.output['expected_content_sha256']) == (digest, stale)
        preview = await _host_edit(gw, target, '旧', '新', dry_run=True, expected_content_sha256='  ')
        assert preview.success and preview.output['would_modify'] and not preview.output['written']
        assert preview.output['new_content_sha256'] == sha256(final).hexdigest()
        no_op = await _host_edit(gw, target, '旧', '旧')
        assert no_op.success and not no_op.output['modified'] and not no_op.output['written']
        assert target.read_bytes() == old and not recorded
        assert (await files.read(target)).data == old
        changed = await _host_edit(gw, target, '旧', '新', expected_content_sha256='SHA256:'+digest.upper())
        assert changed.success and changed.output['written'] and changed.output['old_content_sha256'] == digest
        assert target.read_bytes() == final and (await files.read(target)).data == final
        assert [(r['before_content'],r['written_content']) for r in recorded] == [('头\r\n旧','头\r\n新')]
        cache.clear_conversation_file_modify_cache(str(target))


@pytest.mark.asyncio
async def test_host_modify_growth_and_binary_prefix_stay_bounded(tmp_path, monkeypatch):
    from contextlib import contextmanager
    from hashlib import sha256
    from agent_runtime.file_io import FileIoFactory
    from agent_runtime.file_io.infrastructure import point_store

    target, binary = tmp_path/'growing', tmp_path/'binary'
    target.write_bytes(b'x'); binary.write_bytes(b'\x00' * 65536)
    grown = b'pad\n'*2048 + b'marker\n'
    sizes = []
    real_open = point_store._open_read_shared
    @contextmanager
    def growth(path, **kw):
        fast = threading.current_thread().name.startswith('fio-fast')
        if path == target and fast:
            target.write_bytes(grown)  # stat was tiny; a real descriptor now sees the complete new file.
        with real_open(path, **kw) as handle:
            class Probe:
                def read(self, size=-1):
                    sizes.append((path, fast, size))
                    return handle.read(size)
                def seek(self, pos):
                    return handle.seek(pos)
            yield Probe()
    monkeypatch.setattr(point_store, '_open_read_shared', growth)
    async with FileIoFactory.create() as files:
        gw = LocalToolFactory.create(file_io_service=files)
        result = await _host_edit(gw, target, 'marker', 'changed', expected_content_sha256=sha256(grown).hexdigest())
        assert result.success and result.output['old_content_sha256'] == sha256(grown).hexdigest()
        assert target.read_bytes() == grown.replace(b'marker', b'changed')
        assert (await _host_edit(gw, binary, 'marker', 'changed')).error_code == 'BinaryFileNotEditable'
        assert sizes == [(target, True, 4097), (target, False, 4096), (target, False, -1), (binary, False, 4096)]


@pytest.mark.asyncio
async def test_host_modify_rechecks_after_staging_before_replace(tmp_path, monkeypatch):
    from agent_runtime.file_io import FileIoFactory
    from agent_runtime.file_io.infrastructure import point_store
    from agent_runtime.focus_context import file_modify_cache as cache

    target = tmp_path/'file.txt'; target.write_bytes(b'old')
    synced = point_store._sync_fd
    def external_change(fd):
        synced(fd)
        target.write_bytes(b'new external occupant')
    def no_record(**kw):
        pytest.fail('stale plan must not record a committed diff')
    monkeypatch.setattr(point_store, '_sync_fd', external_change)
    monkeypatch.setattr(cache, 'record_file_modify_diff', no_record)
    async with FileIoFactory.create() as files:
        gw = LocalToolFactory.create(file_io_service=files)
        result = await _host_edit(gw, target, 'old', 'our write')
        assert not result.success and result.error_code == 'HashMismatch'
        assert target.read_bytes() == b'new external occupant' and not list(tmp_path.glob('.*.fio.*.tmp'))
        assert files.telemetry.snapshot().point_active_path_locks == 0


@pytest.mark.asyncio
@pytest.mark.parametrize('claimed', [False, True], ids=['withdrawn', 'physical-owner'])
async def test_host_modify_cancellation_follows_physical_owner(tmp_path, monkeypatch, claimed):
    from hashlib import sha256
    from agent_runtime.file_io import FileIoConfig, FileIoFactory, PoolConfig
    from agent_runtime.file_io.infrastructure import point_store
    from agent_runtime.file_tools import workspace_path_locks as locks
    from agent_runtime.focus_context import file_modify_cache as cache

    target, other = tmp_path/'shared', tmp_path/'independent'
    data = b'padding\n' * 4096 + b'old'
    target.write_bytes(data); other.write_bytes(b'other')
    digest = sha256(data).hexdigest()
    loop, entered, release = asyncio.get_running_loop(), asyncio.Event(), threading.Event()
    reg = locks.WorkspacePathLockRegistry()
    monkeypatch.setattr(locks, '_workspace_path_lock_registry', reg)
    owner, site = ((cache, 'make_unified_diff') if claimed else (point_store.PointStore, '_update_sync'))
    original = getattr(owner, site)
    def gate(*args, **kw):
        if threading.current_thread().name.startswith('fio-scan'):
            value = original(*args, **kw) if claimed else None
            if claimed:
                assert target.read_bytes() == data[:-3] + b'active' and '+active' in value
            loop.call_soon_threadsafe(entered.set)
            assert release.wait(12), 'modify cancellation watchdog'
            if claimed:
                return value
        return original(*args, **kw)
    monkeypatch.setattr(owner, site, gate)
    async def until(condition):
        async with asyncio.timeout(4):
            while not condition():
                await asyncio.sleep(.002)
    async with FileIoFactory.create(FileIoConfig(pools=PoolConfig(fast_max_workers=1, scan_max_workers=1))) as files:
        host, peer = LocalToolFactory.create(file_io_service=files), LocalToolFactory.create()
        def same(gw, value):
            return _host_edit(gw, target, 'old', value, expected_content_sha256=digest)
        a = asyncio.create_task(same(host, 'active')); jobs = [a]
        try:
            await asyncio.wait_for(entered.wait(), 5)
            a.cancel(); a.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(a, 2)
            assert reg.snapshot()['active_writes'] == int(claimed)
            b = asyncio.create_task(same(peer, 'peer')); jobs.append(b)
            if claimed:
                await until(lambda: reg.snapshot()['active_writes'] == 2)
                assert not b.done() and files.telemetry.snapshot().pools['file-scan'].active_workers == 1
            else:
                assert (await asyncio.wait_for(b, 3)).success and target.read_bytes() == data[:-3] + b'peer'
            independent = await asyncio.wait_for(_host_edit(host, other, 'other', 'independent'), 2)
            assert independent.success and other.read_bytes() == b'independent' and not release.is_set()
            release.set()
            if claimed:
                assert (await asyncio.wait_for(b, 3)).error_code == 'HashMismatch'
        finally:
            release.set()
            await asyncio.gather(*jobs, return_exceptions=True)
        await until(lambda: not files.telemetry.snapshot().pools['file-scan'].active_workers)
        assert target.read_bytes() == data[:-3] + (b'active' if claimed else b'peer')
        assert not reg.snapshot()['references'] and not reg.snapshot()['active_writes']
        cache.clear_conversation_file_modify_cache(str(target))
        cache.clear_conversation_file_modify_cache(str(other))
