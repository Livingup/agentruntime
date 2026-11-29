# -*- coding: utf-8 -*-
from __future__ import annotations

import ast
import asyncio
import json
from pathlib import Path
import threading
from types import SimpleNamespace
from datetime import datetime, timezone

from fastapi.testclient import TestClient

from agent_runtime.agent.agent_execution_engine import (
    AgentExecutionEngine,
    AgentExecutionRequest,
    _PauseTimeoutHandle,
)
from agent_runtime.agent.agent_instance import PendingUserMessageAttachment
from agent_runtime.agent.agent_runtime_service import AgentRuntimeService
from agent_runtime.agent.file_input_policy import validate_agent_instance_file_input_allowed
from agent_runtime.agent.infrastructure.in_memory_agent_runtime_repository import (
    InMemoryAgentRuntimeRepository,
)
from agent_runtime.config import ConfigRegistry
from agent_runtime.conversation_message.message.models import Conversation
from agent_runtime.file_resource.models import (
    FileResourceArchive,
    ImageResourceMetadata,
    InMemoryFileResourceArchiveRepository,
)
from agent_runtime.file_resource.service import FileResourceService
from agent_runtime.frontend_debug import frontend_debug_tool
from agent_runtime.frontend_debug.frontend_debug_tool import frontend_debug_open
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool
from agent_runtime.infrastructure.runtime_perf_probes import (
    BlockingPoolPerfProbe,
    EventHubPerfProbe,
)
from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry
from agent_runtime.perf_monitor import PerfHealthState, PerfHub
from agent_runtime.server import create_app
from agent_runtime.subagent import subagent_tool
from agent_runtime.subagent.subagent_tool import get_agent_status, list_subagents
from agent_runtime.tool.local_tool_factory import LocalToolFactory
from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest
from agent_runtime.tool.tool_decorator import (
    get_tool_blocking_operation,
    get_tool_blocking_pool,
    get_tool_execution_mode,
)


def _extract_imported_modules(py_file: Path) -> set[str]:
    tree = ast.parse(py_file.read_text(encoding="utf-8-sig"), filename=str(py_file))
    modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                modules.add(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module:
            modules.add(node.module)
    return modules


def _write_test_runtime_config(config_path: Path, data_root: Path) -> None:
    root = data_root.resolve().as_posix()
    config_path.write_text(
        "\n".join(
            [
                "agent_runtime_service:",
                '  service_instance_name: "agent-runtime-test"',
                '  service_environment: "test"',
                '  service_host: "127.0.0.1"',
                "  service_port: 8000",
                "file_resource_service:",
                "  file_resource_batch_limit: 20",
                f'  local_resource_storage_root_path: "{root}/file-resource"',
                "conversation_repository:",
                f'  data_dir: "{root}/conversations"',
                "agent_runtime:",
                '  repository_type: "sqlite"',
                f'  data_dir: "{root}/agent-runtime"',
                f'  trace_dir: "{root}/agent-traces"',
                "communication:",
                '  storage_mode: "memory"',
                f'  data_dir: "{root}/communication"',
                "scene:",
                f'  scenes_db_path: "{root}/scene/scene.db"',
                f'  recent_workspaces_path: "{root}/recent-workspaces.json"',
                "prompt_template:",
                f'  snippets_dir: "{root}/prompt-snippets"',
                "skill_service:",
                f'  skills_dir: "{root}/skills"',
                f'  settings_dir: "{root}/skill"',
                "mcp_client:",
                f'  config_dir: "{root}/mcp-servers"',
                "agent_definition:",
                f'  definitions_dir: "{root}/agents"',
                "llm_model_registry:",
                f'  registry_dir: "{root}/llm-model-registry"',
                "cloud_user_config_database:",
                "  enabled: false",
                '  backend: "local"',
                f'  bootstrap_data_dir: "{root}/cloud-user-config"',
                "codex_oauth:",
                f'  data_dir: "{root}/louyi-codex"',
                "llm_http_trace:",
                "  enabled: true",
                f'  data_dir: "{root}/llm-http-traces"',
                "context_compression:",
                f'  archive_data_dir: "{root}/context-compression"',
                "terminal:",
                f'  data_dir: "{root}/terminal"',
                "lacp:",
                f'  data_dir: "{root}/lacp"',
            ]
        ),
        encoding="utf-8",
    )


def test_runtime_perf_probes_boundary_and_recovery() -> None:
    base_dir = Path(__file__).resolve().parents[1] / "src" / "agent_runtime"
    probe_file = base_dir / "infrastructure" / "runtime_perf_probes.py"
    probe_imports = _extract_imported_modules(probe_file)
    assert not any("perf_monitor.infrastructure" in mod for mod in probe_imports)
    forbidden_upper = (
        "agent_runtime.agent",
        "agent_runtime.communication",
        "agent_runtime.file_resource",
        "agent_runtime.tool",
        "agent_runtime.subagent",
        "agent_runtime.frontend_debug",
        "agent_runtime.llm_client",
        "agent_runtime.mcp",
        "agent_runtime.scene",
        "agent_runtime.terminal",
        "agent_runtime.workspace",
        "agent_runtime.auth",
        "agent_runtime.logs_management",
        "agent_runtime.cloud_user_config",
    )
    assert not any(mod.startswith(forbidden_upper) for mod in probe_imports)
    for perf_file in (base_dir / "perf_monitor").rglob("*.py"):
        assert not any("runtime_perf_probes" in mod for mod in _extract_imported_modules(perf_file))

    blocking_state: dict[str, object] = {
        "pools": {
            f"pool_{idx}": {
                "active": 0,
                "pending": 0,
                "waiting": 0,
                "rejected": 0,
                "overloaded": 2 if idx == 0 else 0,
                "admission_timeouts": 0,
                "max_pending": 64,
                "max_waiters": 64,
                "queue_wait_ms": {"p50_ms": 1.0, "p95_ms": 2.0, "max_ms": 4.0, "sample_count": 3},
                "exec_duration_ms": {"p50_ms": 5.0, "p95_ms": 9.0, "max_ms": 12.0, "sample_count": 3},
                "admission_wait_ms": {"p50_ms": 0.2, "p95_ms": 0.4, "max_ms": 0.6, "sample_count": 3},
            }
            for idx in range(25)
        },
        "active_calls_count": 0,
        "recent_slow_blocking_calls": [],
        "stuck_or_slow_in_flight": [],
    }
    blocking_probe = BlockingPoolPerfProbe(snapshot_provider=lambda: blocking_state)
    snap1 = blocking_probe.collect_snapshot()
    assert snap1.health_state == PerfHealthState.OVERLOADED
    assert snap1.gauges["overloaded_delta"] == 2
    assert len(snap1.details["pools"]) == 16
    assert snap1.stage_latencies["exec_duration_ms"].count == 75

    snap2 = blocking_probe.collect_snapshot()
    assert snap2.health_state == PerfHealthState.HEALTHY
    assert snap2.gauges["overloaded_delta"] == 0

    blocking_state["pools"]["pool_0"]["waiting"] = 2  # type: ignore[index]
    blocking_state["stuck_or_slow_in_flight"] = [
        {
            "blocking_call_id": "call-1",
            "pool_name": "db_core",
            "operation": "db.query",
            "phase": "executing",
            "elapsed_ms": 1500.0,
            "worker_thread_name": "db-core-1",
            "caller": "test",
        }
    ]
    snap3 = blocking_probe.collect_snapshot()
    assert snap3.health_state == PerfHealthState.DEGRADED
    assert len(snap3.stuck_operations) == 1
    assert snap3.stuck_operations[0].target_hint == "db_core"

    hub_state: dict[str, object] = {
        "active_stream_count": 2,
        "total_subscribers": 3,
        "max_subscriber_queue_size": 10,
        "subscriber_queue_capacity": 1000,
        "overflow_disconnect_count": 1,
        "congested_streams": [],
        "publish_to_yield_ms": {
            "stream-1": {"p50_ms": 1.5, "p95_ms": 4.0, "max_ms": 7.0, "sample_count": 4},
        },
    }
    event_hub_probe = EventHubPerfProbe(snapshot_provider=lambda: hub_state)
    hub_snap1 = event_hub_probe.collect_snapshot()
    assert hub_snap1.health_state == PerfHealthState.OVERLOADED
    assert hub_snap1.gauges["overflow_disconnect_delta"] == 1
    assert hub_snap1.stage_latencies["publish_to_yield_ms"].count == 4

    hub_snap2 = event_hub_probe.collect_snapshot()
    assert hub_snap2.health_state == PerfHealthState.HEALTHY
    assert hub_snap2.gauges["overflow_disconnect_delta"] == 0

    hub_state["max_subscriber_queue_size"] = 800
    hub_state["congested_streams"] = [{"stream_id": f"s-{i}", "queue_depth": 800} for i in range(15)]
    hub_snap3 = event_hub_probe.collect_snapshot()
    assert hub_snap3.health_state == PerfHealthState.DEGRADED
    assert len(hub_snap3.details["congested_streams"]) == 10


def test_server_lifespan_mounts_perf_hub_and_isolates_test_log(tmp_path: Path, monkeypatch) -> None:
    data_root = tmp_path / "data"
    decoy_root = tmp_path / "decoy-data-root"
    config_path = tmp_path / "agent_runtime.yaml"
    _write_test_runtime_config(config_path, data_root)

    monkeypatch.delenv("SPREAD_AI_BACKEND_PERF_LOG", raising=False)
    monkeypatch.delenv("SPREAD_AI_DESKTOP_BACKEND_STDERR_LOG", raising=False)
    monkeypatch.setenv("SPREAD_AI_DATA_ROOT", str(decoy_root))

    expected_log = (data_root / "logs" / "backend-performance.jsonl").resolve()

    try:
        ConfigRegistry.reset()
        ConfigRegistry.load(str(config_path), watch=False)
        app = create_app()
        perf_hub = app.state.perf_monitor_hub
        assert isinstance(perf_hub, PerfHub)
        assert set(perf_hub.list_probes()) >= {"blocking_pool", "event_hub", "event_loop"}
        assert perf_hub.config.writer.log_path == expected_log

        with TestClient(app) as client:
            health = client.get("/api/health")
            assert health.status_code == 200
            assert 'resource_stages' not in health.json()['concurrency']
            route = next(r.endpoint for r in app.routes if r.path == '/api/runtime-diagnostics/concurrency')
            assert 'resource_stages' not in route(detail=False)
            detail = route(detail=True)['resource_stages']
            assert detail['available'] and detail['terminal_capacity']['reserved'] == 0
            assert client.get('/api/runtime-diagnostics/concurrency?detail=true').status_code != 200
            snap = perf_hub.emit_periodic_sample()
            assert {'resource_stages', 'blocking_pool', 'event_hub', 'event_loop'} <= set(snap.probes)
            assert perf_hub.flush(timeout_seconds=5.0) is True

        assert expected_log.exists()
        assert not (decoy_root / "logs" / "backend-performance.jsonl").exists()
        lines = [json.loads(line) for line in expected_log.read_text(encoding="utf-8").splitlines() if line.strip()]
        assert lines
        assert all(item["schema_version"] == 1 and item["source"] == "backend" for item in lines)
        assert any(item["release"] == "test" and item["mode"] == "runtime" for item in lines)
        row = next(r for r in lines if r['name'] == 'resource_stages.summary' and r['context']['available'])
        assert row['stats']['stage_latencies']['terminal.ready_wait']['count'] == 0
        assert row['stats']['gauges']['workspace.path_wait.active'] == 0
        assert row['context']['terminal_capacity']['reserved'] == 0
        assert perf_hub._closed is True
        remaining = [
            task
            for task in get_runtime_task_registry().snapshot(include_completed=False)["tasks"]
            if task["owner_type"] == "perf_monitor"
        ]
        assert remaining == []
    finally:
        ConfigRegistry.reset()


def test_factory_message_caller_handles_only_refused_branch(tmp_path: Path, monkeypatch) -> None:
    """Use the real application wiring and local stream; control only LASP's admission result."""
    import pytest
    from agent_runtime.agent.agent_execution_factory import AgentExecutionFactory
    from agent_runtime.communication.north_gateway.communication_contracts import CreateCommunicationStreamRequest
    from agent_runtime.communication.runtime_event_publisher import RuntimeCommunicationContext, RuntimeEventNotAccepted
    from agent_runtime.lasp_client.client import LaspClient
    from agent_runtime.tool.tool_execution_models import BaseToolResult, FrontendMessage

    data = tmp_path / 'data'
    monkeypatch.setenv('SPREAD_AI_DATA_ROOT', str(data))
    config_path = tmp_path / 'runtime.yaml'
    _write_test_runtime_config(config_path, data)
    engines = []
    create = AgentExecutionFactory.create
    def capture_engine(**kwargs):
        engine = create(**kwargs)
        engines.append(engine)
        return engine
    monkeypatch.setattr(AgentExecutionFactory, 'create', staticmethod(capture_engine))
    attempts, recoveries = [], []
    async def controlled_admission(self, *, runtime_instance_id, event_type, payload, correlation_id):
        assert runtime_instance_id == 'managed-test'
        attempts.append(correlation_id)
        async def retry():
            recoveries.append(correlation_id)
            return correlation_id == 'transient'
        raise RuntimeEventNotAccepted('controlled refusal', retry=retry)
    monkeypatch.setattr(LaspClient, 'tracks_runtime_instance', lambda self, key: key == 'managed-test')
    monkeypatch.setattr(LaspClient, 'handle_runtime_event', controlled_admission)

    async def exercise():
        engine, = engines
        context = RuntimeCommunicationContext(
            stream_id='partial-fanout', actor_type='agent_instance', actor_id='managed-test',
            metadata={'agent_instance_id': 'managed-test'},
        )
        gateway = engine._communication_gateway
        await gateway.aensure_stream(CreateCommunicationStreamRequest(topic='agent.task', stream_id=context.stream_id))
        result = BaseToolResult(frontend_message=FrontendMessage(text='visible'), metadata={'lifecycle_action': 'notify'})
        await engine._publish_tool_frontend_message(result, 'transient', context)
        with pytest.raises(RuntimeEventNotAccepted, match='controlled refusal'):
            await engine._publish_tool_frontend_message(result, 'persistent', context)
        history = await gateway.alist_messages(context.stream_id)
        assert [(m.type, m.correlation_id) for m in history] == [
            ('agent.lifecycle.message', 'transient'), ('agent.lifecycle.message', 'persistent'),
        ]
        assert attempts == recoveries == ['transient', 'persistent']

    try:
        ConfigRegistry.load(str(config_path), watch=False)
        with TestClient(create_app()) as web:
            web.portal.call(exercise)
    finally:
        ConfigRegistry.reset()


def test_agent_does_not_import_lasp_client() -> None:
    root = Path(__file__).resolve().parents[1] / 'src' / 'agent_runtime' / 'agent'
    for path in root.rglob('*.py'):
        for node in ast.walk(ast.parse(path.read_text(encoding='utf-8-sig'))):
            if isinstance(node, ast.Import):
                imported = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                imported = [f'{node.module or ""}.{alias.name}' for alias in node.names]
            else:
                continue
            assert all('lasp_client' not in name.split('.') for name in imported), path


def test_file_resource_metadata_batch_and_file_input_policy_offloading() -> None:
    repo = InMemoryFileResourceArchiveRepository()
    archive = FileResourceArchive.create_new(
        resource_id="res-1",
        resource_content_hash="a" * 64,
        resource_category="image",
        resource_mime_type="image/png",
        resource_size_in_bytes=2048,
        local_storage_path="/nonexistent/res-1.png",
        object_storage_url="",
        resource_metadata=ImageResourceMetadata(image_width=120, image_height=80),
    )
    repo.save_archive(archive)

    class _NoDiskReadStorage:
        def read_resource_content(self, _path: str) -> bytes:
            raise AssertionError("get_resource_metadata_batch must not read disk content")

    class _NoopObjectStorage:
        pass

    service = FileResourceService(
        archive_repository=repo,
        local_storage=_NoDiskReadStorage(),  # type: ignore[arg-type]
        object_storage_gateway=_NoopObjectStorage(),  # type: ignore[arg-type]
    )

    batch = service.get_resource_metadata_batch(["res-1", "missing"])
    assert len(batch) == 2
    assert batch[0] is not None
    assert batch[0].resource_base64_content == ""
    assert batch[0].resource_size_in_bytes == 2048
    assert isinstance(batch[0].resource_metadata, ImageResourceMetadata)
    assert batch[0].resource_metadata.image_width == 120
    assert batch[1] is None

    metadata_threads: list[int] = []

    class _RecordingMetadataService:
        def get_resource_metadata_batch(self, resource_ids: list[str]):
            metadata_threads.append(threading.get_ident())
            return service.get_resource_metadata_batch(resource_ids)

    legacy_threads: list[int] = []

    class _LegacyStubService:
        def get_resources(self, resource_ids: list[str]):
            legacy_threads.append(threading.get_ident())
            return [
                SimpleNamespace(
                    resource_size_in_bytes=1024,
                    resource_metadata=ImageResourceMetadata(image_width=10, image_height=10),
                )
                for _ in resource_ids
            ]

    async def _run() -> int:
        loop_thread_id = threading.get_ident()
        instance = SimpleNamespace(conversation_id=None, pending_user_messages=())
        attachment = PendingUserMessageAttachment(kind="image", resource_id="res-1", name="img.png")
        await validate_agent_instance_file_input_allowed(
            instance=instance,
            new_attachments=(attachment,),
            conversation_repository=None,
            file_resource_service=_RecordingMetadataService(),
        )
        await validate_agent_instance_file_input_allowed(
            instance=instance,
            new_attachments=(attachment,),
            conversation_repository=None,
            file_resource_service=_LegacyStubService(),
        )
        return loop_thread_id

    loop_tid = asyncio.run(_run())
    assert metadata_threads and all(tid != loop_tid for tid in metadata_threads)
    assert legacy_threads and all(tid != loop_tid for tid in legacy_threads)


def test_subagent_read_tools_blocking_pool_and_offloop_execution(monkeypatch) -> None:
    assert get_tool_execution_mode(get_agent_status) == "blocking"
    assert get_tool_blocking_pool(get_agent_status) == BlockingPool.DB_CORE
    assert get_tool_blocking_operation(get_agent_status) == "tool.subagent.get_agent_status"

    assert get_tool_execution_mode(list_subagents) == "blocking"
    assert get_tool_blocking_pool(list_subagents) == BlockingPool.DB_CORE
    assert get_tool_blocking_operation(list_subagents) == "tool.subagent.list_subagents"

    observed_threads: list[tuple[str, int]] = []

    class _FakeSubagentRuntime:
        def get_agent_status(self, *, requester_instance_id: str, target_instance_id: str):
            observed_threads.append(("get_agent_status", threading.get_ident()))
            return {"agent_instance_id": target_instance_id, "requester": requester_instance_id, "status": "running"}

        def list_subagents(self, parent_instance_id: str):
            observed_threads.append(("list_subagents", threading.get_ident()))
            return [{"child_agent_instance_id": f"child-of-{parent_instance_id}", "status": "paused"}]

    monkeypatch.setattr(subagent_tool, "get_subagent_runtime", lambda: _FakeSubagentRuntime())
    gateway = LocalToolFactory.create()

    async def _run() -> int:
        loop_tid = threading.get_ident()
        res_status = await gateway.execute_tool(
            ToolExecuteRequest(
                tool_name="get_agent_status",
                params={"problem_id": "p1", "call_id": "c1", "agent_instance_id": "inst-child"},
                agent_instance_id="inst-parent",
            )
        )
        res_list = await gateway.execute_tool(
            ToolExecuteRequest(
                tool_name="list_subagents",
                params={"problem_id": "p1", "call_id": "c2"},
                agent_instance_id="inst-parent",
            )
        )
        assert res_status.success is True
        assert res_status.output["status"] == "running"
        assert res_list.success is True
        assert res_list.output["subagents"][0]["child_agent_instance_id"] == "child-of-inst-parent"
        return loop_tid

    loop_tid = asyncio.run(_run())
    assert len(observed_threads) == 2
    assert all(tid != loop_tid for _, tid in observed_threads)


def test_frontend_debug_open_blocking_pool_and_offloop_execution(monkeypatch) -> None:
    assert get_tool_execution_mode(frontend_debug_open) == "blocking"
    assert get_tool_blocking_pool(frontend_debug_open) == BlockingPool.NETWORK
    assert get_tool_blocking_operation(frontend_debug_open) == "tool.frontend_debug.open"

    observed_threads: list[int] = []

    class _FakeFrontendDebugGateway:
        def create_session(self, request):
            observed_threads.append(threading.get_ident())
            return SimpleNamespace(
                session_id="dbg-1",
                session_name=request.session_name,
                target_url=request.target_url,
                proxy_base_url="http://127.0.0.1:9001",
                debug_url="http://127.0.0.1:9001/?debug=1",
                status="active",
                communication_stream_id=request.communication_stream_id,
            )

    monkeypatch.setattr(frontend_debug_tool.FrontendDebugFactory, "create", staticmethod(lambda: _FakeFrontendDebugGateway()))
    gateway = LocalToolFactory.create()

    async def _run() -> int:
        loop_tid = threading.get_ident()
        result = await gateway.execute_tool(
            ToolExecuteRequest(
                tool_name="frontend_debug_open",
                params={"problem_id": "p1", "call_id": "c1", "target_url": "http://localhost:5173/"},
                task_id="task-1",
                agent_instance_id="inst-1",
                communication_stream_id="stream-1",
            )
        )
        assert result.success is True
        assert result.output["session_id"] == "dbg-1"
        return loop_tid

    loop_tid = asyncio.run(_run())
    assert len(observed_threads) == 1
    assert observed_threads[0] != loop_tid


def test_pause_timeout_registered_and_cancelled_via_runtime_task_registry() -> None:
    class _NoopTraceRecorder:
        def start_trace(self, _identity) -> str:
            return "trace.md"

        def record_event(self, *_args, **_kwargs) -> None:
            pass

    class _NoopEventPublisher:
        async def publish(self, *_args, **_kwargs) -> None:
            pass

    class _NoopLoopLogger:
        def record_instance_event(self, **_kwargs) -> None:
            pass

    class _StubAgentDefGateway:
        def get_agent_definition(self, _agent_id: str):
            return SimpleNamespace(id="agent-timeout", available_sub_agent_ids=(), tool_ids=(), skill_ids=(), mcp_tools=())

    class _StubLlmRegistryGateway:
        def resolve_provider_model(self, _p: str, _b: str):
            return SimpleNamespace(provider_id="p", binding_id="b", model_id="m", model_alias="m")

    class _StubConvRepo:
        def __init__(self) -> None:
            self._conv = Conversation(id="conv-1", general_system_prompt_template_id="runtime.general")

        async def get(self, _cid: str):
            return self._conv

        async def save(self, conv: Conversation) -> None:
            self._conv = conv

    engine = AgentExecutionEngine(
        runtime_gateway=AgentRuntimeService(InMemoryAgentRuntimeRepository()),
        agent_definition_gateway=_StubAgentDefGateway(),
        llm_registry_gateway=_StubLlmRegistryGateway(),
        conversation_repository=_StubConvRepo(),
        prompt_snippet_gateway=SimpleNamespace(),
        local_tool_gateway=SimpleNamespace(list_tools=lambda **_k: []),
        mcp_client_gateway=None,
        skill_gateway=None,
        llm_request_service=SimpleNamespace(),
        tool_dispatcher=SimpleNamespace(),
        trace_recorder=_NoopTraceRecorder(),
        event_publisher=_NoopEventPublisher(),
        execution_loop_logger=_NoopLoopLogger(),
    )

    request = AgentExecutionRequest.from_text(
        thread_id="thread-1",
        current_working_directory="G:/project/agent",
        agent_definition_id="agent-timeout",
        llm_provider_id="p",
        llm_model_binding_id="b",
        user_text="hi",
        task_id="task-pause-test",
        root_instance_id="inst-pause-test",
        conversation_id="conv-1",
        communication_stream_id="stream-1",
    )

    async def _run() -> None:
        registry = get_runtime_task_registry()
        handle = engine._schedule_pause_timeout(
            task_id="task-pause-test",
            instance_id="inst-pause-test",
            conversation_id="conv-1",
            timeout_seconds=30.0,
            request=request,
            communication_context=SimpleNamespace(stream_id="stream-1"),
        )
        assert handle is not None
        active = registry.snapshot(include_completed=False)["tasks"]
        matching = [
            item
            for item in active
            if item["owner_type"] == "agent_execution_engine"
            and item["owner_id"] == "inst-pause-test"
            and item["task_class"] == "pause_timeout"
        ]
        assert len(matching) == 1
        released = engine._release_pause_timeout_handle("inst-pause-test", reason="test_cleanup")
        assert released is handle
        await asyncio.gather(handle.task, return_exceptions=True)

        remaining = [
            item
            for item in registry.snapshot(include_completed=False)["tasks"]
            if item["owner_type"] == "agent_execution_engine"
            and item["owner_id"] == "inst-pause-test"
            and item["task_class"] == "pause_timeout"
        ]
        assert remaining == []

        class _StubHandleTask:
            def __init__(self) -> None:
                self.cancelled = False

            def done(self) -> bool:
                return False

            def cancel(self) -> None:
                self.cancelled = True

        stub_task = _StubHandleTask()
        engine._pause_timeout_handles["inst-stub"] = _PauseTimeoutHandle(
            token="tok-stub",
            task=stub_task,  # type: ignore[arg-type]
            task_id="task-stub",
            instance_id="inst-stub",
            conversation_id="conv-1",
            deadline=datetime.now(timezone.utc),
            timeout_seconds=5.0,
            communication_stream_id="stream-1",
            request=request,
        )
        engine._release_pause_timeout_handle("inst-stub", reason="stub_cleanup")
        assert stub_task.cancelled is True

    asyncio.run(_run())
