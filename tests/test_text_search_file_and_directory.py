from __future__ import annotations

import asyncio
from pathlib import Path
import shutil
import threading
from unittest.mock import patch

import pytest

from agent_runtime.file_tools.file_tools import TextSearchRequest, text_search


def _write(path: Path, content: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    return path


def _request(search_root: str | Path, query: str = "needle", **kwargs) -> TextSearchRequest:
    payload = {
        "search_root": str(search_root),
        "query": query,
        "regex": False,
        "case_sensitive": False,
        "extensions": [],
        "path_globs": [],
        "limit": 50,
        "offset": 0,
        "exclude_names": [],
        "include_hidden": False,
        "respect_gitignore": False,
    }
    payload.update(kwargs)
    return TextSearchRequest(problem_id="P1", **payload)


def test_directory_mode_finds_matches_across_files(tmp_path: Path) -> None:
    _write(tmp_path / "a.txt", "alpha needle one\n")
    _write(tmp_path / "b.py", "beta needle two\n")
    _write(tmp_path / "c.md", "no match here\n")

    result = text_search(_request(tmp_path, "needle"))

    assert result.success is True
    assert result.output["search_target_type"] == "directory"
    assert result.output["search_root"] == str(tmp_path.resolve())
    lines = {(match["path"], match["line"]) for match in result.output["matches"]}
    assert any(path.endswith("a.txt") and "needle one" in line for path, line in lines)
    assert any(path.endswith("b.py") and "needle two" in line for path, line in lines)
    assert all(Path(path).is_absolute() for path, _ in lines)


def test_directory_mode_respects_extensions_and_path_globs(tmp_path: Path) -> None:
    _write(tmp_path / "keep.py", "needle keep\n")
    _write(tmp_path / "drop.txt", "needle drop\n")
    _write(tmp_path / "nested" / "keep.py", "needle nested\n")

    result = text_search(
        _request(
            tmp_path,
            "needle",
            extensions=["py"],
            path_globs=["nested/*"],
        )
    )

    assert result.success is True
    assert result.output["search_target_type"] == "directory"
    assert len(result.output["matches"]) == 1
    assert result.output["matches"][0]["path"].endswith(str(Path("nested") / "keep.py")) or result.output["matches"][0]["path"].endswith("nested/keep.py") or result.output["matches"][0]["path"].endswith("nested\\keep.py")
    assert "needle nested" in result.output["matches"][0]["line"]


def test_file_mode_multi_line_hits_and_no_hit(tmp_path: Path) -> None:
    target = _write(tmp_path / "notes.txt", "needle line1\nplain\nneedle line3\n")

    hits = text_search(_request(target, "needle"))
    assert hits.success is True
    assert hits.output["search_target_type"] == "file"
    assert hits.output["search_root"] == str(target.resolve())
    assert [match["line_number"] for match in hits.output["matches"]] == [1, 3]
    assert all(match["path"] == str(target.resolve()) for match in hits.output["matches"])

    misses = text_search(_request(target, "absent-token"))
    assert misses.success is True
    assert misses.output["search_target_type"] == "file"
    assert misses.output["matches"] == []
    assert misses.output["has_more"] is False
    assert misses.output["next_offset"] is None


def test_file_mode_is_not_not_a_directory(tmp_path: Path) -> None:
    target = _write(tmp_path / "single.txt", "needle\n")
    result = text_search(_request(target, "needle"))
    assert result.success is True
    assert result.error_code is None or result.error_code != "NotADirectory"
    assert result.output["search_target_type"] == "file"


def test_file_mode_ignores_directory_candidate_filters(tmp_path: Path) -> None:
    # 扩展名/path_globs/exclude_names/include_hidden 在文件模式必须 no-op，不能排除显式文件。
    target = _write(tmp_path / ".hidden-data.dat", "needle in hidden dat\n")

    result = text_search(
        _request(
            target,
            "needle",
            extensions=["py"],
            path_globs=["**/*.py"],
            exclude_names=[".hidden-data.dat", "hidden-data.dat"],
            include_hidden=False,
            respect_gitignore=True,
        )
    )

    assert result.success is True
    assert result.output["search_target_type"] == "file"
    assert len(result.output["matches"]) == 1
    assert result.output["matches"][0]["path"] == str(target.resolve())
    assert "needle in hidden dat" in result.output["matches"][0]["line"]


def test_file_mode_limit_offset_pagination(tmp_path: Path) -> None:
    content = "".join(f"needle {index}\n" for index in range(1, 6))
    target = _write(tmp_path / "paged.txt", content)

    page1 = text_search(_request(target, "needle", limit=2, offset=0))
    assert page1.success is True
    assert [match["line_number"] for match in page1.output["matches"]] == [1, 2]
    assert page1.output["has_more"] is True
    assert page1.output["next_offset"] == 2
    assert page1.output["returned_count"] == 2

    page2 = text_search(_request(target, "needle", limit=2, offset=2))
    assert [match["line_number"] for match in page2.output["matches"]] == [3, 4]
    assert page2.output["has_more"] is True
    assert page2.output["next_offset"] == 4

    page3 = text_search(_request(target, "needle", limit=2, offset=4))
    assert [match["line_number"] for match in page3.output["matches"]] == [5]
    assert page3.output["has_more"] is False
    assert page3.output["next_offset"] is None

    # 分页窗口无重复命中
    all_lines = [
        match["line"]
        for page in (page1, page2, page3)
        for match in page.output["matches"]
    ]
    assert all_lines == ["needle 1", "needle 2", "needle 3", "needle 4", "needle 5"]


def test_invalid_regex_returns_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    target = _write(tmp_path / "regex.txt", "abc\n")
    monkeypatch.setattr("agent_runtime.file_tools.file_tools.shutil.which", lambda _name: None)

    result = text_search(_request(target, "(", regex=True))
    assert result.success is False
    assert result.error_code == "InvalidRegex"


def test_path_not_found(tmp_path: Path) -> None:
    missing = tmp_path / "missing-dir" / "nope.txt"
    result = text_search(_request(missing, "needle"))
    assert result.success is False
    assert result.error_code == "PathNotFound"
    assert "搜索路径不存在" in (result.error_message or "")


def test_python_file_fallback_when_rg_unavailable(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    target = _write(tmp_path / "fallback.txt", "needle fallback\n")
    monkeypatch.setattr("agent_runtime.file_tools.file_tools.shutil.which", lambda _name: None)

    result = text_search(_request(target, "needle"))
    assert result.success is True
    assert result.output["backend"] == "python"
    assert result.output["search_target_type"] == "file"
    assert len(result.output["matches"]) == 1
    assert result.output["matches"][0]["path"] == str(target.resolve())


def test_python_binary_file_is_skipped(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    target = tmp_path / "blob.bin"
    target.write_bytes(b"hello\x00needle\x00world")
    monkeypatch.setattr("agent_runtime.file_tools.file_tools.shutil.which", lambda _name: None)

    result = text_search(_request(target, "needle"))
    assert result.success is True
    assert result.output["backend"] == "python"
    assert result.output["search_target_type"] == "file"
    assert result.output["matches"] == []
    assert result.output["skipped_count"] == 1
    assert result.output["skipped_files"][0]["path"] == str(target.resolve())
    assert result.output["skipped_files"][0]["reason"] == "binary_file"


def test_file_mode_uses_ripgrep_when_available(tmp_path: Path) -> None:
    import shutil

    if shutil.which("rg") is None:
        pytest.skip("rg not available")

    target = _write(tmp_path / "rg-file.txt", "needle via ripgrep\n")
    result = text_search(_request(target, "needle"))
    assert result.success is True
    assert result.output["backend"] == "ripgrep"
    assert result.output["search_target_type"] == "file"
    assert len(result.output["matches"]) == 1
    assert result.output["matches"][0]["path"] == str(target.resolve())


def test_not_searchable_path_for_non_file_non_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # 用 mock 模拟 exists=True 但既非 file 也非 dir（如特殊设备节点）。
    fake = tmp_path / "special"
    fake.write_text("x", encoding="utf-8")

    class _FakePath:
        def __init__(self, _value: str):
            self._value = str(fake.resolve())

        def expanduser(self):
            return self

        def resolve(self):
            return self

        def exists(self):
            return True

        def is_file(self):
            return False

        def is_dir(self):
            return False

        def __str__(self):
            return self._value

    monkeypatch.setattr("agent_runtime.file_tools.file_tools.Path", _FakePath)
    result = text_search(_request(fake, "needle"))
    assert result.success is False
    assert result.error_code == "NotSearchablePath"


@pytest.mark.asyncio
@pytest.mark.parametrize('backend', ['ripgrep', 'python'])
async def test_host_search_does_not_occupy_short_file_worker(tmp_path, monkeypatch, backend):
    from agent_runtime.file_io import FileIoConfig, FileIoFactory, PoolConfig
    from agent_runtime.file_tools import file_tools as tools
    from agent_runtime.infrastructure import asyncio_diagnostics as diag
    from agent_runtime.tool.local_tool_factory import LocalToolFactory
    from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

    if backend == 'ripgrep' and shutil.which('rg') is None:
        pytest.skip('real rg not installed')
    if backend == 'python':
        monkeypatch.setattr(tools.shutil, 'which', lambda _: None)
    slow = _write(tmp_path / 'slow' / 'a.txt', 'needle in A\n')
    receipt = _write(tmp_path / 'short' / 'b.txt', 'B returned before A\n')
    entered, release = asyncio.Event(), threading.Event()
    loop = asyncio.get_running_loop()
    make_match = tools._build_text_search_match
    observed = []
    def hold_at_match(path, *args):
        match = make_match(path, *args)
        if path == slow:
            observed.append(threading.current_thread().name)
            loop.call_soon_threadsafe(entered.set)
            assert release.wait(12), 'watchdog: search never released'
        return match
    monkeypatch.setattr(tools, '_build_text_search_match', hold_at_match)
    pool = diag.BlockingPool.FILE_RESOURCE
    old = diag._default_pool_configs()[pool]
    diag.configure_blocking_pool(pool, max_workers=1, max_pending=2, isolated=True,
                                 thread_name_prefix='short-file-contrast')
    files = FileIoFactory.create(FileIoConfig(pools=PoolConfig(scan_max_workers=1, scan_max_pending=2)))
    gw = LocalToolFactory.create(file_io_service=files)
    task = asyncio.create_task(gw.execute_tool(ToolExecuteRequest(tool_name='text_search',
        params=_request(slow.parent).model_dump())))
    try:
        await asyncio.wait_for(entered.wait(), 5)
        listing = await asyncio.wait_for(gw.execute_tool(ToolExecuteRequest(tool_name='directory_explore',
            params={'problem_id': 'B', 'directory_path': str(receipt.parent), 'respect_gitignore': False})), 2)
        assert listing.success and not task.done() and not release.is_set()
        item, = listing.output['entries']
        assert (item['path'], item['size_bytes']) == (str(receipt), receipt.stat().st_size)
        assert observed[0].startswith('fio-scan')
        release.set()
        answer = await asyncio.wait_for(task, 5)
        assert answer.success and answer.output['backend'] == backend
        assert [m['line'] for m in answer.output['matches']] == ['needle in A']
    finally:
        release.set()
        await asyncio.gather(task, return_exceptions=True)
        await files.aclose()
        diag.shutdown_blocking_executors(wait=True, cancel_futures=True)
        diag.configure_blocking_pool(pool, max_workers=old.max_workers, max_pending=old.max_pending,
                                     isolated=old.isolated, thread_name_prefix=old.thread_name_prefix)


@pytest.mark.asyncio
async def test_host_search_queue_and_physical_completion(tmp_path, monkeypatch):
    from agent_runtime.file_io import FileIoConfig, FileIoFactory, PoolConfig
    from agent_runtime.file_tools import file_tools as tools
    from agent_runtime.tool.local_tool_factory import LocalToolFactory
    from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

    files = FileIoFactory.create(FileIoConfig(pools=PoolConfig(scan_max_workers=1, scan_max_pending=1)))
    gw = LocalToolFactory.create(file_io_service=files)
    paths = {key: _write(tmp_path / key, f'needle {key}\n') for key in ('held', 'never', 'overflow', 'next')}
    monkeypatch.setattr(tools.shutil, 'which', lambda _: None)
    entered, release = asyncio.Event(), threading.Event()
    loop = asyncio.get_running_loop()
    make_match = tools._build_text_search_match
    touched = []
    def hold(path, *args):
        touched.append(path.name)
        if path == paths['held']:
            loop.call_soon_threadsafe(entered.set)
            assert release.wait(12), 'watchdog: held search not released'
        return make_match(path, *args)
    monkeypatch.setattr(tools, '_build_text_search_match', hold)
    tasks = []
    def start(key):
        task = asyncio.create_task(gw.execute_tool(ToolExecuteRequest(
            tool_name='text_search', params=_request(paths[key]).model_dump())))
        tasks.append(task)
        return task
    async def queued():
        async with asyncio.timeout(3):
            while files.telemetry.snapshot().pools['file-scan'].waiting_count != 1:
                await asyncio.sleep(.002)
    try:
        async with asyncio.timeout(10):
            running = start('held')
            await entered.wait()
            waiting = start('never')
            await queued()
            for _ in range(2):
                running.cancel()
                await asyncio.sleep(0)
            snap = files.telemetry.snapshot().pools['file-scan']
            assert (snap.active_workers, snap.waiting_count) == (1, 1)
            overflow = await start('overflow')
            assert not overflow.success and overflow.error_code == 'BackpressureRejectedError'
            waiting.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiting
            following = start('next')
            await queued()
            assert touched == ['held']
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await running
            answer = await following
            assert answer.success and answer.output['matches'][0]['line'] == 'needle next'
        assert touched == ['held', 'next']
        snap = files.telemetry.snapshot()
        assert snap.pools['file-scan'].pending_count == snap.pools['file-scan'].active_workers == snap.inflight_count == 0
    finally:
        release.set()
        await asyncio.gather(*tasks, return_exceptions=True)
        await files.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize('backend', ['python', 'ripgrep'])
async def test_host_directory_search_respects_its_own_policy_and_result_contract(tmp_path, monkeypatch, backend):
    if backend == 'python':
        monkeypatch.setattr('agent_runtime.file_tools.file_tools.shutil.which', lambda _: None)
    elif shutil.which('rg') is None:
        pytest.skip('real rg not installed')
    from agent_runtime.file_io import FileIoFactory, PathPolicyViolationError, RootSandboxPathPolicy
    from agent_runtime.tool.local_tool_factory import LocalToolFactory
    from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

    root = tmp_path / 'allowed'
    public = _write(root / 'good.txt', 'before\nneedle first\nneedle second\nafter\n')
    denied = _write(root / 'omit.txt', 'needle denied\n')
    other = _write(tmp_path / 'other.txt', 'needle outside\n')
    class Filtered(RootSandboxPathPolicy):
        def validate_path(self, raw_path, resolved_path, operation):
            super().validate_path(raw_path, resolved_path, operation)
            if resolved_path == denied:
                raise PathPolicyViolationError(str(raw_path), 'excluded by test policy')
    files = FileIoFactory.create(path_policy=Filtered([root]))
    local = LocalToolFactory.create(file_io_service=files)
    peer = LocalToolFactory.create()
    async def run(gw, path, **options):
        return await gw.execute_tool(ToolExecuteRequest(tool_name='text_search', params=_request(path, **options).model_dump()))
    try:
        result = await run(local, root, limit=1, offset=1, context_lines=1)
        assert result.success and result.output['backend'] == backend
        match, = result.output['matches']
        assert (match['path'], match['line_number'], match['context_after'][0]['line']) == (str(public), 3, 'after')
        assert not result.output['has_more']
        for path in (other, denied):
            assert (await run(local, path)).error_code == 'PathPolicyViolationError'
            assert (await run(peer, path)).success
        single = await run(local, public, extensions=['md'], limit=1)
        assert single.success and single.output['has_more'] and single.output['next_offset'] == 1
        await files.aclose()
        assert (await run(local, root)).error_code == 'FileIoClosedError'
        assert (await run(peer, root)).success
    finally:
        await files.aclose()


@pytest.mark.parametrize('shape', ['many_short', 'one_giant'])
def test_context_memory_depends_on_selected_lines_not_input_size(tmp_path, shape):
    import tracemalloc
    from agent_runtime.file_tools import file_tools as tools

    path = tmp_path / 'large.txt'
    block = (b'a' * 127 + b'\n') * 1024 if shape == 'many_short' else b'a' * (128 * 1024)
    with path.open('wb') as stream:
        stream.write(b'before\nneedle\n')
        for _ in range(64):
            stream.write(block)
    matches = [{'path': str(path), 'line_number': 2}]
    tracemalloc.start()
    try:
        tools._attach_text_search_context(matches, 1)
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert matches[0]['context_before'] == [{'line_number': 1, 'line': 'before'}]
    following, = matches[0]['context_after']
    if shape == 'many_short':
        assert following == {'line_number': 3, 'line': 'a' * 127}
    else:
        assert following == {'line_number': 3, 'line_fragment': 'a' * 500, 'line_notice': tools.TEXT_SEARCH_LINE_NOTICE}
    assert peak < 2 * 1024 * 1024, f'{shape}: peak {peak} bytes for a two-line window'


def test_context_windows_retry_on_invalid_tail_and_preserve_overlap(tmp_path):
    from agent_runtime.file_tools import file_tools as tools

    path = tmp_path / 'legacy.txt'
    # The first 4 lines can be decoded as UTF-8, but the tail cannot. The chosen
    # encoding must still match the old full-file strict decode, not a prefix guess.
    path.write_bytes(b'needle\r\n\xc2\xa9\r\nneedle\r\n\r\n' + b'x' * 140000 + b'\r\n\xd6\xd0')
    matches = [{'path': str(path), 'line_number': n} for n in (1, 3, 6)]
    tools._attach_text_search_context(matches, 2)
    decoded = b'\xc2\xa9'.decode('gbk')
    assert matches[0]['context_before'] == []
    assert matches[0]['context_after'] == [{'line_number': 2, 'line': decoded}, {'line_number': 3, 'line': 'needle'}]
    assert matches[1]['context_before'][1] == {'line_number': 2, 'line': decoded}
    assert matches[1]['context_after'][0] == {'line_number': 4, 'line': ''}
    assert matches[1]['context_after'][1]['line_fragment'] == 'x' * 500
    assert matches[2]['context_before'] == matches[1]['context_after'] and matches[2]['context_after'] == []
