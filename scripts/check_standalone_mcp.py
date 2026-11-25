"""Local stdio component check: python -I -B scripts/check_standalone_mcp.py.

No Runtime server, catalog, workspace or external MCP endpoint. The child command is fixed.
"""

from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path


def _fixture() -> None:
    from mcp.server.fastmcp import FastMCP

    server = FastMCP("standalone-arithmetic")

    @server.tool()
    def double(value: int) -> str:
        """Return the local fixture PID and twice the supplied value."""
        return f"{os.getpid()}:{2 * value}"

    server.run(transport="stdio")


async def _check() -> None:
    import psutil

    from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry
    from agent_runtime.mcp.mcp_client.standalone import McpServiceDefinition, StdioTransportConfig, open_mcp_session

    definition = McpServiceDefinition(
        service_id="local-arithmetic", name="Local arithmetic",
        transport=StdioTransportConfig(sys.executable, ["-I", "-B", str(Path(__file__).resolve()), "--fixture"]),
    )
    global_registry = get_runtime_task_registry()
    before = global_registry.snapshot()
    caller_tasks = asyncio.all_tasks()
    async def probe(session, value: int):
        result = await session.call_tool("double", {"value": value})
        assert not result.is_error, result
        pid, answer = map(int, result.content.split(":"))
        assert pid != os.getpid() and answer == 2 * value
        process = psutil.Process(pid)
        assert process.is_running()
        return process

    class ExpectedExit(Exception):
        pass

    async with open_mcp_session(definition) as outer:
        assert outer.capabilities.server_name == "standalone-arithmetic"
        assert [tool.name for tool in await outer.list_tools()] == ["double"]
        outer_process = await probe(outer, 21)
        try:
            async with open_mcp_session(definition) as inner:
                inner_process = await probe(inner, 5)
                assert inner_process.pid != outer_process.pid
                raise ExpectedExit
        except ExpectedExit:
            pass
        assert not inner_process.is_running(), "exceptional exit left a fixture child alive"
        assert (await probe(outer, 11)).pid == outer_process.pid, "closing inner interrupted outer"
        assert global_registry.snapshot() == before, "standalone tasks escaped into the host registry"
    assert not outer_process.is_running(), "normal exit left a fixture child alive"
    try:
        await outer.list_tools()
    except ConnectionError:
        pass
    else:
        raise AssertionError("closed scope still usable")
    assert not (asyncio.all_tasks() - caller_tasks), "standalone asyncio task outlived its scope"
    host = sorted(name for name in sys.modules if name.startswith("agent_runtime.")
                  and name.split(".")[1] not in {"infrastructure", "mcp"})
    assert not host, host
    assert "agent_runtime.mcp.mcp_client.mcp_metadata_cache" not in sys.modules
    assert "agent_runtime.mcp.mcp_client.mcp_client_factory" not in sys.modules
    print("MCP stdio: 2 local child processes, 3 arithmetic calls, normal/exceptional exits; "
          "remaining children=0 tasks=0, host registry unchanged, host imports=0")


if __name__ == "__main__":
    if sys.argv[1:] == ["--fixture"]:
        _fixture()
    elif sys.argv[1:]:
        raise SystemExit("this check takes no arguments")
    else:
        sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
        asyncio.run(asyncio.wait_for(_check(), timeout=60))
