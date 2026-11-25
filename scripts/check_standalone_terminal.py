"""Local PTY component check: python -I -B scripts/check_standalone_terminal.py.

Uses a temporary working directory, the platform's integrated shell and fixed commands only.
"""

from __future__ import annotations

import asyncio
import re
import sys
import tempfile
import threading
from pathlib import Path


async def _check(cwd: str) -> None:
    import psutil

    from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry
    from agent_runtime.terminal.standalone import open_terminal

    before = get_runtime_task_registry().snapshot()
    caller_tasks = asyncio.all_tasks()
    windows = sys.platform == "win32"
    class BodyError(Exception):
        pass

    processes = []
    for exceptional in (False, True):
        results: list[tuple[str, int | None, str | None, str]] = []
        exits = []
        done = asyncio.Event()
        ready = asyncio.Event()

        async def on_finished(command_id, exit_code, error, status):
            results.append((command_id, exit_code, error, status))
            done.set()

        async def on_ready(_terminal_id):
            ready.set()

        async def on_exit(code, error):
            exits.append((code, error))

        try:
            async with open_terminal(cwd=cwd, on_command_finished=on_finished,
                                     on_shell_ready=on_ready, on_exit=on_exit) as term:
                assert ready.is_set()
                pid = None
                buckets: dict[str, str] = {}
                for n in (6, 11):
                    ready.clear()
                    done.clear()
                    command_id = f"arithmetic-{n}"
                    # Command echo contains an expression, not the computed answer or PID.
                    command = (f'"PTY-${{PID}}:$({n}*7):END"' if windows else
                               f'printf "PTY-%s:%s:END\\n" "$$" "$(({n}*7))"')
                    async def capture(stream, text, key=command_id):
                        assert stream == 'pty'
                        buckets[key] = (buckets.get(key, '') + text)[-8192:]
                    await term.start_command(command_id, command, on_output=capture, timeout_ms=5000)
                    await asyncio.wait_for(done.wait(), timeout=10)
                    await asyncio.wait_for(ready.wait(), timeout=6)
                    assert results[-1] == (command_id, 0, None, "completed"), results
                    match = re.search(rf"PTY-(\d+):{n*7}:END", buckets[command_id])
                    assert match, buckets
                    assert pid is None or pid == int(match[1]), "command did not reuse its shell"
                    pid = int(match[1])
                assert len(results) == 2, results
                assert f"PTY-{pid}:77:END" not in buckets['arithmetic-6'], buckets
                assert f"PTY-{pid}:42:END" not in buckets['arithmetic-11'], buckets
                proc = psutil.Process(pid)
                assert proc.is_running()
                processes.append(proc)
                assert get_runtime_task_registry().snapshot() == before
                if exceptional:
                    raise BodyError
        except BodyError:
            assert exceptional
        assert len(exits) == 1, exits
        assert not proc.is_running(), "shell survived close"
        try:
            await term.write_input("\r")
        except KeyError:
            pass
        else:
            raise AssertionError("closed shell still accepts input")
    assert not (asyncio.all_tasks() - caller_tasks)
    assert not [t for t in threading.enumerate() if t.name.startswith('pty-local-')]
    host = sorted(name for name in sys.modules if name.startswith('agent_runtime.')
                  and name.split('.')[1] not in {'terminal', 'infrastructure'})
    assert not host, host
    assert 'agent_runtime.terminal.terminal_factory' not in sys.modules
    assert 'agent_runtime.terminal.terminal_service' not in sys.modules
    assert not any(p.is_running() for p in processes)
    print(f"PTY ({sys.platform}): 2 real shells, 2 consecutive commands each, all 4 results isolated; "
          "normal/exception exits, remaining shells=0 tasks=0 private workers=0, host imports=0")


if __name__ == '__main__':
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
    with tempfile.TemporaryDirectory(prefix='local-pty-check-') as tmp:
        asyncio.run(asyncio.wait_for(_check(tmp), timeout=60))
