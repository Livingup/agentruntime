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
    monkeypatch.setattr("agent_runtime.file_tools.file_tools._resolve_ripgrep_path", lambda: None)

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
    monkeypatch.setattr("agent_runtime.file_tools.file_tools._resolve_ripgrep_path", lambda: None)

    result = text_search(_request(target, "needle"))
    assert result.success is True
    assert result.output["backend"] == "python"
    assert result.output["search_target_type"] == "file"
    assert len(result.output["matches"]) == 1
    assert result.output["matches"][0]["path"] == str(target.resolve())


def test_python_binary_file_is_skipped(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    target = tmp_path / "blob.bin"
    target.write_bytes(b"hello\x00needle\x00world")
    monkeypatch.setattr("agent_runtime.file_tools.file_tools._resolve_ripgrep_path", lambda: None)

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

    if backend == 'ripgrep' and tools._resolve_ripgrep_path() is None:
        pytest.skip('real rg not installed')
    if backend == 'python':
        monkeypatch.setattr(tools, '_resolve_ripgrep_path', lambda: None)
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
    from agent_runtime.file_tools import file_tools as tools
    if backend == 'python':
        monkeypatch.setattr(tools, '_resolve_ripgrep_path', lambda: None)
    elif tools._resolve_ripgrep_path() is None:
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


def test_resolve_ripgrep_path_precedence(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import os
    import sys
    from agent_runtime.file_tools import file_tools as tools

    rg_name = "rg.exe" if os.name == "nt" else "rg"
    env_rg = _write(tmp_path / "env" / rg_name, "env")
    meipass_rg = _write(tmp_path / "meipass" / "bin" / rg_name, "meipass")
    scripts_rg = _write(tmp_path / "scripts" / rg_name, "scripts")
    path_rg = _write(tmp_path / "path" / rg_name, "path")
    if os.name != "nt":
        for p in (env_rg, meipass_rg, scripts_rg, path_rg):
            p.chmod(0o755)

    monkeypatch.setattr(tools.shutil, "which", lambda _name: str(path_rg))
    monkeypatch.setattr(tools.sysconfig, "get_path", lambda _key: str(scripts_rg.parent))
    monkeypatch.setattr(tools.sys, "executable", str(scripts_rg.parent / "python"))
    monkeypatch.setattr(tools.sys, "prefix", str(tmp_path / "empty-prefix"))
    monkeypatch.delenv("SPREAD_AI_RIPGREP_PATH", raising=False)
    monkeypatch.delattr(sys, "_MEIPASS", raising=False)

    assert Path(tools._resolve_ripgrep_path()) == scripts_rg.resolve()

    monkeypatch.setattr(sys, "_MEIPASS", str(tmp_path / "meipass"), raising=False)
    assert Path(tools._resolve_ripgrep_path()) == meipass_rg.resolve()

    monkeypatch.setenv("SPREAD_AI_RIPGREP_PATH", str(env_rg))
    assert Path(tools._resolve_ripgrep_path()) == env_rg.resolve()

    monkeypatch.delenv("SPREAD_AI_RIPGREP_PATH", raising=False)
    monkeypatch.delattr(sys, "_MEIPASS", raising=False)
    monkeypatch.setattr(tools.sysconfig, "get_path", lambda _key: str(tmp_path / "missing-scripts"))
    monkeypatch.setattr(tools.sys, "executable", str(tmp_path / "missing-scripts" / "python"))
    assert tools._resolve_ripgrep_path() == str(path_rg)


def test_build_desktop_runtime_bundles_ripgrep(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import importlib.util
    import sys

    script_path = Path(__file__).resolve().parents[1] / "scripts" / "build_desktop_runtime.py"
    spec = importlib.util.spec_from_file_location("build_desktop_runtime_test", script_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    rg_name = "rg.exe" if sys.platform == "win32" else "rg"
    fake_rg = _write(tmp_path / "scripts" / rg_name, "rg")
    if sys.platform != "win32":
        fake_rg.chmod(0o755)
    monkeypatch.setenv("SPREAD_AI_RIPGREP_PATH", str(fake_rg))
    located = module._locate_ripgrep_binary()
    assert located == fake_rg.resolve()

    repo_root = tmp_path / "repo"
    cmd = module.build_pyinstaller_command(repo_root, tmp_path / "out", tmp_path / "build", located)
    sep = ";" if sys.platform == "win32" else ":"
    idx = cmd.index("--add-binary")
    assert cmd[idx + 1] == f"{fake_rg.resolve()}{sep}bin"

    monkeypatch.delenv("SPREAD_AI_RIPGREP_PATH", raising=False)
    monkeypatch.setattr(module.sysconfig, "get_path", lambda _key: str(tmp_path / "none"))
    monkeypatch.setattr(module.sys, "executable", str(tmp_path / "none" / "python"))
    monkeypatch.setattr(module.sys, "prefix", str(tmp_path / "none-prefix"))
    monkeypatch.setattr(module.shutil, "which", lambda _name: None)
    monkeypatch.setattr(module.sys, "argv", ["build_desktop_runtime.py", "--output", str(tmp_path / "out")])
    with pytest.raises(SystemExit):
        module.main()


def test_text_search_pushes_globs_and_excludes_before_exclusions_win(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from agent_runtime.file_tools import file_tools as tools

    if tools._resolve_ripgrep_path() is None:
        pytest.skip("real rg not installed")

    _write(tmp_path / "nested" / "keep.py", "needle keep\n")
    _write(tmp_path / "nested" / "node_modules" / "skip.py", "needle excluded nested\n")
    _write(tmp_path / "node_modules" / "skip.py", "needle excluded root\n")

    captured_commands: list[list[str]] = []
    real_run = tools._run_rg_batch

    def spy_run(command: list[str], cwd: Path, consume, *, restricted: bool, timeout: float):
        captured_commands.append(list(command))
        return real_run(command, cwd, consume, restricted=restricted, timeout=timeout)

    monkeypatch.setattr(tools, "_run_rg_batch", spy_run)
    result = text_search(
        _request(
            tmp_path,
            "needle",
            extensions=["py"],
            path_globs=["nested/*"],
            exclude_names=["node_modules"],
        )
    )
    assert result.success is True
    assert [m["line"] for m in result.output["matches"]] == ["needle keep"]
    assert len(captured_commands) == 1
    cmd = captured_commands[0]
    assert "--iglob" not in cmd
    glob_values = [cmd[i + 1] for i, token in enumerate(cmd) if token == "--glob"]
    assert glob_values[0] == "[nN][eE][sS][tT][eE][dD]/**/*.[pP][yY]"
    assert "!node_modules" in glob_values and "!**/node_modules/**" in glob_values
    assert "!**/.git/**" in glob_values
    assert glob_values.index("[nN][eE][sS][tT][eE][dD]/**/*.[pP][yY]") < glob_values.index("!node_modules")


@pytest.mark.parametrize("backend", ["ripgrep", "python"])
def test_text_search_edge_case_parity_across_backends(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, backend: str) -> None:
    from agent_runtime.file_tools import file_tools as tools

    if backend == "ripgrep" and tools._resolve_ripgrep_path() is None:
        pytest.skip("real rg not installed")
    if backend == "python":
        monkeypatch.setattr(tools, "_resolve_ripgrep_path", lambda: None)

    _write(tmp_path / "nested" / "sub" / "deep.py", "needle deep\n")
    _write(tmp_path / "nested" / "UPPER.PY", "needle upper\n")
    _write(tmp_path / "a" / "x" / "b.py", "needle slash-glob\n")
    _write(tmp_path / "node_modules" / "bad.py", "needle nm-root\n")
    _write(tmp_path / "nested" / "node_modules" / "bad.py", "needle nm-nested\n")
    _write(tmp_path / "[tmp]" / "meta.py", "needle meta-excl\n")

    # 1. path_globs=["nested/*"] in Python fnmatch crosses `/`, and UPPER.PY matches ext="py" even if case_sensitive=True
    res1 = text_search(
        _request(
            tmp_path,
            "needle",
            extensions=["py"],
            path_globs=["nested/*"],
            exclude_names=["node_modules"],
            case_sensitive=True,
        )
    )
    assert res1.success and res1.output["backend"] == backend
    assert {Path(m["path"]).relative_to(tmp_path).as_posix() for m in res1.output["matches"]} == {
        "nested/UPPER.PY",
        "nested/sub/deep.py",
    }

    # 2. Glob with wildcard before slash (`a*b.py`) matches `a/x/b.py` in fnmatch and must not be dropped by rg pushdown
    res2 = text_search(_request(tmp_path, "needle", path_globs=["a*b.py"]))
    assert res2.success and res2.output["backend"] == backend
    assert [Path(m["path"]).relative_to(tmp_path).as_posix() for m in res2.output["matches"]] == ["a/x/b.py"]

    # 3. exclude_names containing glob metacharacters (`[tmp]`) is still excluded cleanly
    res3 = text_search(_request(tmp_path, "needle", exclude_names=["[tmp]", "node_modules"]))
    assert res3.success and res3.output["backend"] == backend
    paths3 = {Path(m["path"]).relative_to(tmp_path).as_posix() for m in res3.output["matches"]}
    assert "[tmp]/meta.py" not in paths3
    assert "node_modules/bad.py" not in paths3


@pytest.mark.parametrize("backend", ["ripgrep", "python"])
def test_file_name_search_backends_filters_and_pagination(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, backend: str) -> None:
    from agent_runtime.file_tools import file_tools as tools
    from agent_runtime.file_tools.file_tools import FileNameSearchRequest, file_name_search

    if backend == "ripgrep" and tools._resolve_ripgrep_path() is None:
        pytest.skip("real rg not installed")
    if backend == "python":
        monkeypatch.setattr(tools, "_resolve_ripgrep_path", lambda: None)

    _write(tmp_path / "src" / "alpha_one.py", "a")
    _write(tmp_path / "src" / "sub" / "ALPHA_TWO.PY", "aa")
    _write(tmp_path / "src" / "sub" / "alpha_skip.txt", "aaa")
    _write(tmp_path / "node_modules" / "alpha_ignored.py", "ignored")
    _write(tmp_path / ".hidden" / "alpha_hidden.py", "hidden")
    (tmp_path / "alpha_dir").mkdir()

    # File search: pagination + extension + name_query + exclude_names + include_hidden
    page1 = file_name_search(
        FileNameSearchRequest(
            problem_id="P1",
            search_root=str(tmp_path),
            name_query="alpha",
            extensions=["py"],
            exclude_names=["node_modules"],
            max_results=1,
            offset=0,
            respect_gitignore=False,
        )
    )
    page2 = file_name_search(
        FileNameSearchRequest(
            problem_id="P1",
            search_root=str(tmp_path),
            name_query="alpha",
            extensions=["py"],
            exclude_names=["node_modules"],
            max_results=1,
            offset=1,
            respect_gitignore=False,
        )
    )
    assert page1.success and page2.success
    assert page1.output["backend"] == backend and page2.output["backend"] == backend
    assert page1.output["has_more"] is True and page1.output["next_offset"] == 1
    assert page2.output["has_more"] is False and page2.output["next_offset"] is None
    combined = {
        Path(m["path"]).relative_to(tmp_path).as_posix()
        for page in (page1, page2)
        for m in page.output["matches"]
    }
    assert combined == {"src/alpha_one.py", "src/sub/ALPHA_TWO.PY"}
    assert all(m["type"] == "file" and m["size_bytes"] > 0 for p in (page1, page2) for m in p.output["matches"])

    # Regex + glob_pattern + include_hidden
    res_regex = file_name_search(
        FileNameSearchRequest(
            problem_id="P1",
            search_root=str(tmp_path),
            regex_pattern=r"^alpha_(one|hidden)\.py$",
            glob_pattern="src/*",
            include_hidden=True,
            respect_gitignore=False,
        )
    )
    assert res_regex.success and res_regex.output["backend"] == backend
    assert [Path(m["path"]).relative_to(tmp_path).as_posix() for m in res_regex.output["matches"]] == [
        "src/alpha_one.py"
    ]

    # directory / any stay on python even when rg is present
    dir_res = file_name_search(
        FileNameSearchRequest(
            problem_id="P1",
            search_root=str(tmp_path),
            name_query="alpha",
            entry_type="any",
            respect_gitignore=False,
        )
    )
    assert dir_res.success and dir_res.output["backend"] == "python"
    dir_paths = {Path(m["path"]).relative_to(tmp_path).as_posix() for m in dir_res.output["matches"]}
    assert "alpha_dir" in dir_paths and "src/alpha_one.py" in dir_paths


def test_file_name_search_rg_failure_falls_back_and_timeout_errors(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from agent_runtime.file_tools import file_tools as tools
    from agent_runtime.file_tools.file_tools import FileNameSearchRequest, file_name_search

    _write(tmp_path / "a.py", "1")
    _write(tmp_path / "b.py", "2")
    monkeypatch.setattr(tools, "_resolve_ripgrep_path", lambda: "rg")

    def failing_stream(command, cwd, consume, *, timeout):
        consume("./a.py")
        return 2, "error", False

    monkeypatch.setattr(tools, "_run_rg_files_stream", failing_stream)
    res = file_name_search(FileNameSearchRequest(problem_id="P1", search_root=str(tmp_path), extensions=["py"]))
    assert res.success and res.output["backend"] == "python"
    assert {Path(m["path"]).name for m in res.output["matches"]} == {"a.py", "b.py"}

    monkeypatch.setattr(tools, "_run_rg_files_stream", lambda *args, **kwargs: (0, "", True))
    timed_out = file_name_search(FileNameSearchRequest(problem_id="P1", search_root=str(tmp_path), extensions=["py"]))
    assert not timed_out.success and timed_out.error_code == "RipgrepSearchTimeout"
