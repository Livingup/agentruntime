# -*- coding: utf-8 -*-
from __future__ import annotations

import asyncio
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

from fastapi import FastAPI
from fastapi.testclient import TestClient

from agent_runtime import file_io as file_io_pkg
from agent_runtime import sqlite_engine as sqlite_engine_pkg
from agent_runtime.agent.agent_execution_factory import AgentExecutionFactory
from agent_runtime.agent.agent_instance import (
    AGENT_INSTANCE_STATUS_READY,
    AGENT_INSTANCE_STATUS_RUNNING,
    AgentInstance,
)
from agent_runtime.agent.agent_runtime_factory import AgentRuntimeFactory
from agent_runtime.agent.agent_runtime_service import AgentRuntimeService
from agent_runtime.agent.agent_task import AGENT_TASK_STATUS_COMPLETED, AgentTask
from agent_runtime.agent.infrastructure.sqlite_agent_runtime_repository import (
    SqliteAgentRuntimeRepository,
)
from agent_runtime.agent.north_gateway.agent_runtime_contracts import (
    AttachSceneRequest,
    CreateChildAgentInstanceRequest,
    CreateTaskWithRootAgentInstanceRequest,
    DetachSceneRequest,
)
from agent_runtime.agent.north_gateway.agent_runtime_gateway_impl import (
    AgentRuntimeGatewayImpl,
)
from agent_runtime.agent.north_gateway.agent_runtime_rest_adapter import (
    create_agent_runtime_router,
)
from agent_runtime.agent.task_completion import (
    AgentTaskCompletionCoordinator,
    TaskOperationGate,
)
from agent_runtime.communication.runtime_event_publisher import RuntimeCommunicationContext
from agent_runtime.config import ConfigRegistry
from agent_runtime.conversation_message.infrastructure.in_memory_conversation_repository import (
    InMemoryConversationRepository,
)
from agent_runtime.conversation_message.message.models import (
    AssistantMessage,
    Conversation,
    TextPart,
    ToolMessage,
    ToolResultPart,
    ToolUsePart,
    UserMessage,
)
from agent_runtime.focus_context.draft_editor import DraftEditor
from agent_runtime.focus_context.focus_service import FocusContextService
from agent_runtime.focus_context.infrastructure.sqlite_focus_context_repository import (
    SqliteFocusContextRepository,
)
from agent_runtime.focus_context.inner_brain_runner import InnerBrainRunner
from agent_runtime.focus_context.job_scheduler import FocusJobScheduler
from agent_runtime.focus_context.models import FocusState, Problem
from agent_runtime.focus_context.snapshot_builder import build_snapshot, render_snapshot
from agent_runtime.infrastructure.sqlite_maintenance import get_sqlite_maintenance_coordinator
from agent_runtime.llm_client.llm_request_models import LlmPromptResponse
from agent_runtime.server import create_app
from agent_runtime.sqlite_engine import (
    DatabaseTier,
    MaintenanceLeasePort,
    SqliteEngineFactory,
)
from agent_runtime.tool.local_tool_factory import LocalToolFactory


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


def _sample_conversation() -> Conversation:
    conv = Conversation(id="conv-sqe", general_system_prompt_template_id="runtime.general")
    conv.append_message(UserMessage(content=[TextPart(text="investigate bug")]))

    c_focus = ToolUsePart(name="focus", input={"title": "bug"}, tool_use_id="call_focus")
    m_focus = AssistantMessage(content=[c_focus], source_provider="openai_responses")
    conv.append_message(m_focus)
    conv.append_message(
        ToolMessage(results=[ToolResultPart(tool_use_id="call_focus", output=(TextPart("ok"),), is_error=False)])
    )

    c_read = ToolUsePart(name="file_read", input={"problem_id": "P1", "path": "a.py"}, tool_use_id="call_read")
    m_read = AssistantMessage(content=[c_read], source_provider="openai_responses")
    conv.append_message(m_read)
    conv.append_message(
        ToolMessage(
            results=[ToolResultPart(tool_use_id="call_read", output=(TextPart("line 1\nline 2"),), is_error=False)]
        )
    )

    c_resolve = ToolUsePart(
        name="resolve",
        input={"problem_id": "P1", "outcome": "solved", "conclusion": "done"},
        tool_use_id="call_resolve",
    )
    m_resolve = AssistantMessage(content=[c_resolve], source_provider="openai_responses")
    conv.append_message(m_resolve)
    conv.append_message(
        ToolMessage(results=[ToolResultPart(tool_use_id="call_resolve", output=(TextPart("resolved"),), is_error=False)])
    )

    conv.state.focus_state = FocusState(
        problems=(
            Problem(
                problem_id="P1",
                title="bug",
                state="closed",
                outcome="solved",
                compaction="pending",
                focus_message_id=m_focus.message_id,
                resolve_message_id=m_resolve.message_id,
            ),
        )
    ).to_dict()
    return conv


class _TrackingLease(MaintenanceLeasePort):
    def __init__(self) -> None:
        self.calls = 0

    @contextmanager
    def operation_lease(self, db_path: Path):
        self.calls += 1
        del db_path
        yield


def test_zero_global_singleton_in_layer0_sdks() -> None:
    src_root = Path(__file__).resolve().parents[1] / "src" / "agent_runtime"
    assert not (src_root / "file_io" / "shared_service.py").exists()
    assert not (src_root / "sqlite_engine" / "shared_service.py").exists()
    for pkg in (file_io_pkg, sqlite_engine_pkg):
        assert not any(name.startswith("get_shared_") or name.startswith("reset_shared_") for name in dir(pkg))


def test_focus_context_repository_runs_fully_on_sqlite_engine_without_direct_conn(tmp_path: Path) -> None:
    async def _run() -> None:
        lease = _TrackingLease()
        engine = SqliteEngineFactory.create(maintenance_lease=lease)
        try:
            repo = SqliteFocusContextRepository(tmp_path, sqlite_engine=engine)
            assert repo._conn is None
            assert repo._db is not None
            assert "focus_context" in engine.list_databases()
            assert engine.get_profile("focus_context").tier == DatabaseTier.HOT

            # Re-registering on the exact same engine & db_path (bootstrap -> full mode rebuild) reuses handle.
            repo_rebuilt = SqliteFocusContextRepository(tmp_path, sqlite_engine=engine)
            assert repo_rebuilt._db is not None
            assert repo_rebuilt._db.db_id == repo._db.db_id

            # Empty read before any write initializes schema safely.
            assert await repo.alist_jobs() == []

            job = await repo.acreate_job(
                conversation_id="conv-sqe",
                problem_id="P1",
                task_id="task-sqe",
                agent_instance_id="agent-sqe",
                scene_id="scene-1",
            )
            same_job = await repo.acreate_job(
                conversation_id="conv-sqe",
                problem_id="P1",
                task_id="task-sqe",
                agent_instance_id="agent-sqe",
                scene_id="scene-1",
            )
            assert same_job.job_id == job.job_id

            fetched = await repo.aget_job(job.job_id)
            assert fetched == job
            assert len(await repo.alist_jobs("conv-sqe")) == 1
            assert [j.job_id for j in await repo.aget_runnable_jobs()] == [job.job_id]

            conv = _sample_conversation()
            snapshot = build_snapshot(conv, "P1")
            await repo.asave_snapshot(job.job_id, snapshot, "prov/bind/model")
            assert (await repo.aget_job(job.job_id)).status == "running"
            loaded_snap = await repo.aload_snapshot(job.job_id)
            assert loaded_snap is not None
            assert render_snapshot(loaded_snap) == render_snapshot(snapshot)

            await repo.aappend_edit_log(job, 1, "submit_read_extraction", {"action": "skip"}, {"success": True})
            await repo.aappend_t2_edit_log(
                t2_id="t2-1",
                conversation_id="conv-sqe",
                request_round=0,
                tool_name="__t2_start__",
                tool_arguments={},
                result={"initial_tokens": 1000},
            )
            t2_logs = await repo.alist_t2_edit_log(t2_id="t2-1", conversation_id="conv-sqe")
            assert len(t2_logs) == 1 and t2_logs[0]["tool_name"] == "__t2_start__"

            await repo.arequeue_running_on_startup()
            requeued = await repo.aget_job(job.job_id)
            assert requeued.attempt == 1 and requeued.status == "queued"

            editor = DraftEditor(snapshot, job.job_id)
            editor.write_digest("read check done")
            patch = editor.commit()
            await repo.asave_patch(patch)
            ready = await repo.alist_ready_patches("conv-sqe")
            assert [p.patch_id for p in ready] == [patch.patch_id]

            await repo.amark_applied([patch])
            assert (await repo.aget_job(job.job_id)).status == "applied"
            assert await repo.alist_ready_patches("conv-sqe") == []

            await repo.aupdate_job(job.job_id, "failed", "synthetic error")
            assert (await repo.aget_job(job.job_id)).error == "synthetic error"

            await repo.aclose()
            assert engine._closed is False
            assert lease.calls > 0
            snap = engine.telemetry.snapshot()
            assert snap.databases["focus_context"].writes_total > 0
            assert snap.databases["focus_context"].reads_total > 0
        finally:
            await engine.aclose()

    asyncio.run(_run())


def test_focus_context_service_and_scheduler_async_flow_on_sqlite_engine(tmp_path: Path) -> None:
    async def _run() -> None:
        engine = SqliteEngineFactory.create()
        try:
            repo = SqliteFocusContextRepository(tmp_path / "focus", sqlite_engine=engine)
            conversations = InMemoryConversationRepository()
            events = SimpleNamespace(publish=AsyncMock())

            async def fake_send(request):
                del request
                part = ToolUsePart(
                    name="submit_read_extraction",
                    input={
                        "action": "replace",
                        "read_summary": "extracted line 2",
                        "retained_resource_ids": [],
                        "reason": "kept essentials",
                    },
                    tool_use_id="sub_t1",
                )
                return LlmPromptResponse(
                    assistant_message=AssistantMessage(content=[part], source_provider="openai_responses"),
                    raw_response={},
                )

            runner = InnerBrainRunner(
                llm_request_service=SimpleNamespace(send_prompt=fake_send),
                local_tool_gateway=LocalToolFactory.create(),
                llm_registry_gateway=None,
                runtime_gateway=None,
                settings_repository=None,
                repository=repo,
            )
            # Rebind resolve_model to avoid full registry lookup in isolated test.
            runner.resolve_model = lambda job: SimpleNamespace(
                api_format="openai_responses",
                provider_id="p",
                binding_id="b",
                model_id="m",
            )

            service = FocusContextService(
                repository=repo,
                conversation_repository=conversations,
                event_publisher=events,
            )
            scheduler = FocusJobScheduler(
                repository=repo,
                conversation_repository=conversations,
                runner=runner,
                service=service,
            )
            service.scheduler = scheduler

            conv = _sample_conversation()
            await conversations.create(
                conv,
                task_id="task-sqe",
                thread_id="thread-sqe",
                agent_id="def-sqe",
                agent_instance_id="agent-sqe",
            )
            ctx = RuntimeCommunicationContext(
                stream_id="stream-agent-task-task-sqe",
                metadata={"task_id": "task-sqe", "agent_instance_id": "agent-sqe"},
            )
            await service.on_batch_saved(conv, ctx)
            await scheduler.wait_for_conversation_jobs(conv.id)

            jobs = await repo.alist_jobs(conv.id)
            assert len(jobs) == 1 and jobs[0].status == "ready"

            conv.messages.append(AssistantMessage(content=[TextPart(text="next")], source_provider="openai_responses"))
            await conversations.save(conv)
            await service.apply_ready_patches(conv, ctx)
            assert (await repo.aget_job(jobs[0].job_id)).status == "applied"
            view = await service.get_view(task_id="task-sqe", agent_instance_id="agent-sqe", conversation_id=conv.id)
            assert view["problems"][0]["compaction"] == "applied"

            await scheduler.recover_on_startup()
            await scheduler.close()
            assert repo._conn is None
            assert engine._closed is False
        finally:
            await engine.aclose()

    asyncio.run(_run())


def test_sqlite_agent_runtime_repository_hot_tier_crud_batching_and_concurrency(tmp_path: Path) -> None:
    async def _run() -> None:
        lease = _TrackingLease()
        engine = SqliteEngineFactory.create(maintenance_lease=lease)
        try:
            repo = SqliteAgentRuntimeRepository(tmp_path, sqlite_engine=engine)
            assert repo._conn is None
            assert repo._db is not None
            assert "agent_runtime" in engine.list_databases()
            assert engine.get_profile("agent_runtime").tier == DatabaseTier.HOT

            # Same engine & db_path reuse existing database handle without conflict.
            repo_rebuilt = SqliteAgentRuntimeRepository(tmp_path, sqlite_engine=engine)
            assert repo_rebuilt._db is not None
            assert repo_rebuilt._db.db_id == repo._db.db_id

            # Empty read before any write initializes schema safely.
            assert await repo.alist_tasks() == []

            service = AgentRuntimeService(repo)
            t1, root = await service.acreate_task_with_root_agent_instance(
                task_id="task-1",
                root_instance_id="inst-root",
                thread_id="thread-1",
                current_working_directory=str(tmp_path),
                agent_definition_id="coding",
                llm_provider_id="prov-1",
                llm_model_binding_id="bind-1",
                scene_id="scene-rt",
            )
            _t1, child, _rel = await service.acreate_child_agent_instance(
                task_id=t1.task_id,
                parent_instance_id=root.instance_id,
                child_instance_id="inst-child",
                thread_id="thread-c1",
                current_working_directory=str(tmp_path),
                agent_definition_id="sub-coding",
                llm_provider_id="prov-1",
                llm_model_binding_id="bind-1",
            )
            assert await repo.acontains_task(t1.task_id) is True
            assert await repo.acontains_agent_instance(child.instance_id) is True
            assert len(await repo.alist_agent_instances_by_task(t1.task_id)) == 2
            assert len(await repo.alist_agent_instances_by_thread("thread-c1")) == 1

            # Concurrent arun_write_transaction enqueues lose zero messages.
            await asyncio.gather(
                *[
                    service.aenqueue_agent_instance_user_message(
                        root.instance_id,
                        user_text=f"msg-{i}",
                        client_message_id=f"cm-{i}",
                    )
                    for i in range(12)
                ]
            )
            updated_root = await repo.aget_agent_instance(root.instance_id)
            assert updated_root is not None
            assert len(updated_root.pending_user_messages) == 12
            drained_inst, drained = await service.adrain_agent_instance_user_messages(root.instance_id)
            assert len(drained) == 12
            assert len(drained_inst.pending_user_messages) == 0

            # Complete scene task (releases child & deletes child row), then prepare next task
            # so root_agent_instance moves its task_id onto task-2 while task-1 still references root.
            await service.acomplete_scene_task_and_reset_root_agent_instance(t1.task_id, root.instance_id)
            assert await repo.aget_agent_instance(child.instance_id) is None
            t2, moved_root = await service.aprepare_scene_root_agent_instance_for_new_task(root.instance_id)
            assert moved_root.task_id == t2.task_id

            scene_tasks = await repo.alist_tasks_by_scene_id("scene-rt")
            all_tasks = await repo.alist_tasks()
            assert len(scene_tasks) == 2
            assert len(all_tasks) == 2
            by_id = {task.task_id: task for task in scene_tasks}
            # Historical terminal task still retains surviving root instance & excludes deleted child.
            assert by_id[t1.task_id].agent_instance_ids == (root.instance_id,)
            assert by_id[t1.task_id].parent_child_relations == ()
            assert by_id[t2.task_id].agent_instance_ids == (root.instance_id,)

            # Direct asave/aget/adelete roundtrip on standalone instance.
            temp_inst = AgentInstance(
                instance_id="inst-temp",
                task_id=t2.task_id,
                thread_id="thread-temp",
                current_working_directory=str(tmp_path),
                agent_definition_id="temp",
                llm_provider_id="prov-1",
                llm_model_binding_id="bind-1",
                conversation_id=None,
                trace_id="trace-temp",
            )
            await repo.asave_agent_instance(temp_inst)
            assert await repo.aget_agent_instance("inst-temp") is not None
            await repo.adelete_agent_instance("inst-temp")
            assert await repo.aget_agent_instance("inst-temp") is None

            # Sync worker-thread reads + startup reset interop without leaking handles.
            await service.astart_agent_instance(root.instance_id)
            sync_read_inst = await asyncio.to_thread(repo.get_agent_instance, root.instance_id)
            sync_scene_tasks = await asyncio.to_thread(repo.list_tasks_by_scene_id, "scene-rt")
            assert sync_read_inst is not None and sync_read_inst.status == AGENT_INSTANCE_STATUS_RUNNING
            assert len(sync_scene_tasks) == 2
            recovered = await repo.areset_runtime_state()
            assert recovered > 0
            assert (await repo.aget_agent_instance(root.instance_id)).status == AGENT_INSTANCE_STATUS_READY

            await repo.aclose()
            assert engine._closed is False
            assert lease.calls > 0
            snap = engine.telemetry.snapshot()
            assert snap.databases["agent_runtime"].writes_total > 0
            assert snap.databases["agent_runtime"].reads_total > 0
        finally:
            await engine.aclose()

    asyncio.run(_run())


def test_agent_runtime_service_and_gateway_async_lifecycle_and_observer_on_loop(tmp_path: Path) -> None:
    class _LoopCheckingObserver:
        def __init__(self, expected_loop: asyncio.AbstractEventLoop) -> None:
            self.expected_loop = expected_loop
            self.created: list[tuple[str, str]] = []
            self.activated: list[tuple[str, str]] = []
            self.released: list[str] = []

        def on_agent_instance_created(self, instance_id: str, agent_definition_id: str) -> None:
            assert asyncio.get_running_loop() is self.expected_loop
            self.created.append((instance_id, agent_definition_id))

        def on_agent_instance_activated(self, instance_id: str, agent_definition_id: str) -> None:
            assert asyncio.get_running_loop() is self.expected_loop
            self.activated.append((instance_id, agent_definition_id))

        def on_agent_instance_released(self, instance_ids) -> None:
            assert asyncio.get_running_loop() is self.expected_loop
            self.released.extend(instance_ids)

    class _FakeSceneGateway:
        def get_scene(self, workspace_path: str, scene_id: str):
            return SimpleNamespace(
                scene_id=scene_id,
                workspace_path=workspace_path,
                bound_agent_definition_id="def-main",
                status="active",
            )

    async def _run() -> None:
        engine = SqliteEngineFactory.create()
        try:
            repo = SqliteAgentRuntimeRepository(tmp_path, sqlite_engine=engine)
            observer = _LoopCheckingObserver(asyncio.get_running_loop())
            service = AgentRuntimeService(repo)
            gateway = AgentRuntimeGatewayImpl(service, scene_gateway=_FakeSceneGateway())
            gateway.set_agent_instance_lifecycle_observer(observer)

            resp1 = await gateway.aattach_scene(
                "scene-life",
                AttachSceneRequest(
                    workspace_path=str(tmp_path),
                    fallback_llm_provider_id="prov-1",
                    fallback_llm_model_binding_id="bind-1",
                ),
            )
            assert resp1.mode == "created"
            assert observer.created == [(resp1.instance.instance_id, "def-main")]
            assert (await gateway.aget_agent_instance(resp1.instance.instance_id)).instance_id == resp1.instance.instance_id

            resp2 = await gateway.aattach_scene(
                "scene-life",
                AttachSceneRequest(workspace_path=str(tmp_path)),
            )
            assert resp2.mode == "resumed"
            assert observer.activated == [(resp1.instance.instance_id, "def-main")]

            _task, child, _rel = await gateway.acreate_child_agent_instance(
                CreateChildAgentInstanceRequest(
                    task_id=resp1.task.task_id,
                    parent_instance_id=resp1.instance.instance_id,
                    child_instance_id="child-life",
                    thread_id="thread-child",
                    current_working_directory=str(tmp_path),
                    agent_definition_id="def-sub",
                    llm_provider_id="prov-1",
                    llm_model_binding_id="bind-1",
                )
            )
            assert (resp1.instance.instance_id, "def-main") in observer.created
            assert ("child-life", "def-sub") in observer.created
            assert len(await gateway.alist_unreleased_child_agent_instances(resp1.instance.instance_id)) == 1

            await gateway.arelease_child_agent_instance(
                resp1.instance.instance_id,
                child.instance_id,
                reason="done",
            )
            assert observer.released == ["child-life"]
            assert await repo.aget_agent_instance("child-life") is None

            await gateway.astart_task(resp1.task.task_id)
            await gateway.astart_agent_instance(resp1.instance.instance_id)
            await gateway.abind_agent_instance_conversation(resp1.instance.instance_id, "conv-1")
            await gateway.apause_agent_instance(resp1.instance.instance_id)
            await gateway.apause_task(resp1.task.task_id)

            detached = await gateway.adetach_scene(
                "scene-life",
                DetachSceneRequest(workspace_path=str(tmp_path)),
            )
            assert detached.cancelled_task_count == 1
            assert (await gateway.aget_task(resp1.task.task_id)).is_terminal is True

            next_task, reused = await gateway.aprepare_scene_root_agent_instance_for_new_task(
                resp1.instance.instance_id
            )
            assert next_task.task_id != resp1.task.task_id
            assert reused.conversation_id is None
        finally:
            await engine.aclose()

    asyncio.run(_run())


def test_task_completion_and_rest_adapter_async_on_sqlite_engine(tmp_path: Path) -> None:
    class _NoopTraceRecorder:
        def start_trace(self, _identity) -> Path:
            return tmp_path / "trace.md"

        def record_event(self, *_args, **_kwargs) -> None:
            pass

        def record_completed(self, _path) -> None:
            pass

    async def _run() -> None:
        engine = SqliteEngineFactory.create()
        try:
            repo = SqliteAgentRuntimeRepository(tmp_path, sqlite_engine=engine)
            service = AgentRuntimeService(repo)
            gateway = AgentRuntimeGatewayImpl(
                service,
                scene_gateway=SimpleNamespace(
                    get_scene=lambda ws, sid: SimpleNamespace(
                        scene_id=sid,
                        workspace_path=ws,
                        bound_agent_definition_id="def-root",
                        status="active",
                    )
                ),
            )
            events = SimpleNamespace(publish=AsyncMock())
            deleted_terminals: list[str] = []

            async def _delete_terms(task_id: str) -> None:
                deleted_terminals.append(task_id)

            coordinator = AgentTaskCompletionCoordinator(
                runtime_gateway=gateway,
                trace_recorder=_NoopTraceRecorder(),
                event_publisher=events,
                operation_gate=TaskOperationGate(),
                delete_task_terminals=_delete_terms,
                is_instance_active=lambda _iid: False,
                release_pause_timeout=lambda *_a, **_k: None,
            )
            task, inst = await gateway.acreate_task_with_root_agent_instance(
                CreateTaskWithRootAgentInstanceRequest(
                    task_id="task-rest",
                    root_instance_id="inst-rest",
                    thread_id="thread-rest",
                    current_working_directory=str(tmp_path),
                    agent_definition_id="def-root",
                    llm_provider_id="prov-1",
                    llm_model_binding_id="bind-1",
                    scene_id="scene-rest",
                )
            )
            await gateway.astart_task(task.task_id)
            completion = await coordinator.complete_current_scene_task("scene-rest")
            assert completion.outcome == "completed"
            assert deleted_terminals == ["task-rest"]
            assert (await gateway.aget_task("task-rest")).status == AGENT_TASK_STATUS_COMPLETED

            app = FastAPI()
            fake_engine = SimpleNamespace(
                complete_current_scene_task=coordinator.complete_current_scene_task,
                ainterrupt_agent_instance=AsyncMock(
                    return_value=SimpleNamespace(
                        status="not_running",
                        task_id="task-rest",
                        instance_id=inst.instance_id,
                        conversation_id=None,
                        interrupt_requested=False,
                        reason="test",
                    )
                ),
            )
            app.include_router(
                create_agent_runtime_router(
                    gateway=gateway,
                    execution_engine=fake_engine,  # type: ignore[arg-type]
                ),
                prefix="/api/agent-runtime",
            )
            with TestClient(app) as client:
                r_task = client.get("/api/agent-runtime/tasks/task-rest")
                assert r_task.status_code == 200
                assert r_task.json()["status"] == AGENT_TASK_STATUS_COMPLETED

                r_inst = client.get(f"/api/agent-runtime/instances/{inst.instance_id}")
                assert r_inst.status_code == 200
                assert r_inst.json()["status"] == AGENT_INSTANCE_STATUS_READY

                r_int = client.post(
                    f"/api/agent-runtime/instances/{inst.instance_id}/interrupt",
                    json={"reason": "test"},
                )
                assert r_int.status_code == 202
                fake_engine.ainterrupt_agent_instance.assert_awaited_once()

                r_stop = client.post(
                    "/api/agent-runtime/scenes/scene-rest/stop",
                    json={"workspace_path": str(tmp_path)},
                )
                assert r_stop.status_code == 200
                assert r_stop.json()["cancelled_task_count"] == 0
        finally:
            await engine.aclose()

    asyncio.run(_run())


def test_server_lifespan_mounts_sqlite_engine_and_perf_adapter(tmp_path: Path, monkeypatch) -> None:
    from agent_runtime.chat_bubble.chat_bubble_factory import ChatBubbleFactory
    from agent_runtime.communication.communication_factory import CommunicationFactory
    from agent_runtime.file_io import FileIoFactory
    from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry
    from agent_runtime.llm_http_trace.llm_http_trace_factory import LlmHttpTraceFactory
    from agent_runtime.terminal.terminal_factory import TerminalFactory

    data_root = tmp_path / "data"
    config_path = tmp_path / "agent_runtime.yaml"
    _write_test_runtime_config(config_path, data_root)

    monkeypatch.delenv("SPREAD_AI_BACKEND_PERF_LOG", raising=False)
    monkeypatch.delenv("SPREAD_AI_DESKTOP_BACKEND_STDERR_LOG", raising=False)
    monkeypatch.setenv("SPREAD_AI_DATA_ROOT", str(data_root))

    try:
        LlmHttpTraceFactory.reset()
        TerminalFactory.reset()
        AgentRuntimeFactory.reset()
        ChatBubbleFactory.reset()
        CommunicationFactory.reset()
        ConfigRegistry.reset()
        ConfigRegistry.load(str(config_path), watch=False)

        expected_hot_dbs = {
            "focus_context",
            "agent_runtime",
            "conversations",
            "chat_bubbles",
            "communication",
            "terminal",
        }

        # Case 1: create_app owns sqlite_engine & file_io_service and cleans both up on lifespan exit.
        app = create_app()
        perf_hub = app.state.perf_monitor_hub
        sqlite_engine = app.state.sqlite_engine
        file_io_service = app.state.file_io_service

        assert sqlite_engine._maintenance_lease is get_sqlite_maintenance_coordinator()
        assert expected_hot_dbs <= set(sqlite_engine.list_databases())
        for db_name in expected_hot_dbs:
            assert sqlite_engine.get_profile(db_name).tier == DatabaseTier.HOT
        assert not (data_root / "communication" / "communication.db").exists()
        assert not list((data_root / 'llm-http-traces').glob('*.db'))
        assert not (data_root / "terminal" / "terminal.db").exists()
        assert {"sqlite", "file_io", "blocking_pool", "event_hub", "event_loop"} <= set(perf_hub.list_probes())

        auth_path = data_root / 'agent-runtime' / 'runtime_auth.sqlite3'
        assert 'runtime_auth' not in sqlite_engine.list_databases() and not auth_path.exists()
        with TestClient(app) as client:
            health = client.get('/api/health')
            assert health.status_code == 200
            assert set(health.json()) == {'status', 'event_loop', 'network', 'event_hub', 'runtime_tasks',
                                          'llm_runtime_event_publish', 'concurrency'}
            assert 'runtime_auth' not in sqlite_engine.list_databases() and not auth_path.exists()
            assert client.get('/api/auth/status').json()['bootstrap_required'] is True
            auth_db = sqlite_engine.get_database('runtime_auth')
            assert auth_db.profile.tier == DatabaseTier.HOT and auth_db.profile.resolved_path == auth_path.resolve()
            created = client.post('/api/auth/bootstrap', json={'username': 'local-test', 'password': 'RuntimeTest12!'})
            assert created.status_code == 200
            bearer = {'Authorization': 'Bearer ' + created.json()['access_token']}
            before = auth_db.metrics_snapshot().writes_total
            assert client.get('/api/auth/status').json()['configured'] is True
            assert auth_db.metrics_snapshot().writes_total == before
            assert client.get('/api/auth/me', headers=bearer).json()['authenticated'] is True
            assert auth_db.metrics_snapshot().writes_total == before
            assert client.post('/api/auth/logout', headers=bearer).status_code == 204
            assert auth_db.metrics_snapshot().writes_total == before + 1
            assert client.get('/api/auth/me', headers=bearer).json()['code'] == 'auth_session_revoked'
            snap = perf_hub.emit_periodic_sample()
            assert "sqlite" in snap.probes
            for db_name in expected_hot_dbs:
                assert db_name in snap.probes["sqlite"].details["databases"]
            assert not (data_root / "communication" / "communication.db").exists()
            assert not list((data_root / 'llm-http-traces').glob('*.db'))
            assert not (data_root / "terminal" / "terminal.db").exists()
            active_task_names = {
                task_snap["task_name"]
                for task_snap in get_runtime_task_registry().snapshot(include_completed=False)["tasks"]
            }
            assert "sqlite-wal-checkpoint-service" not in active_task_names

        assert "sqlite" not in perf_hub.list_probes()
        assert "file_io" not in perf_hub.list_probes()
        assert perf_hub._closed is True
        assert sqlite_engine._closed is True
        assert file_io_service.is_closed is True

        # Case 1b: back-to-back create_app() detects closed prior engine and rebinds cleanly.
        app_next = create_app()
        try:
            assert app_next.state.sqlite_engine is not sqlite_engine
            assert not app_next.state.sqlite_engine.is_closed
            assert expected_hot_dbs <= set(app_next.state.sqlite_engine.list_databases())
            with TestClient(app_next) as client_next:
                assert client_next.get("/api/health").status_code == 200
                assert client_next.get('/api/auth/status').json()['configured'] is True
                assert client_next.get('/api/auth/me', headers=bearer).json()['code'] == 'auth_session_revoked'
        finally:
            assert app_next.state.sqlite_engine.is_closed is True

        # Case 2: externally injected services stay alive across TestClient lifespan.
        ext_fio = FileIoFactory.create()
        ext_sqe = SqliteEngineFactory.create(maintenance_lease=get_sqlite_maintenance_coordinator())
        try:
            ext_app = create_app(file_io_service=ext_fio, sqlite_engine=ext_sqe)
            assert ext_app.state.file_io_service is ext_fio
            assert ext_app.state.sqlite_engine is ext_sqe
            with TestClient(ext_app) as client:
                assert client.get("/api/health").status_code == 200
                assert client.get('/api/auth/status').json()['configured'] is True
                assert ext_sqe.get_profile('runtime_auth').tier == DatabaseTier.HOT
            assert ext_fio.is_closed is False
            assert ext_sqe._closed is False
        finally:
            asyncio.run(ext_sqe.aclose())
            asyncio.run(ext_fio.aclose())
    finally:
        TerminalFactory.reset()
        LlmHttpTraceFactory.reset()
        ChatBubbleFactory.reset()
        CommunicationFactory.reset()
        AgentRuntimeFactory.reset()
        ConfigRegistry.reset()


def test_sqlite_conversation_repository_hot_tier_and_file_io_adoption(tmp_path: Path) -> None:
    import sqlite3
    import pytest
    from agent_runtime.conversation_message.infrastructure.sqlite_conversation_repository import (
        SqliteConversationRepository,
    )
    from agent_runtime.file_io import FileIoFactory

    async def _run() -> None:
        lease = _TrackingLease()
        engine = SqliteEngineFactory.create(maintenance_lease=lease)
        fio = FileIoFactory.create()
        try:
            conv_dir = tmp_path / "conversations"
            repo = SqliteConversationRepository(conv_dir, sqlite_engine=engine, file_io_service=fio)
            assert repo._conn is None
            assert repo._db is not None
            assert "conversations" in engine.list_databases()
            assert engine.get_profile("conversations").tier == DatabaseTier.HOT

            # Same engine & db_path reuse handle cleanly.
            repo_reused = SqliteConversationRepository(conv_dir, sqlite_engine=engine, file_io_service=fio)
            assert repo_reused._db is not None
            assert repo_reused._db.db_id == repo._db.db_id

            # Empty reads before any write initialize schema cleanly.
            assert await repo.list_metadata() == []
            assert await repo.list_by_task("task-missing") == []
            assert await repo.has_pending_tool_results("conv-missing") is False

            conv = Conversation(
                id="conv-1c",
                general_system_prompt_template_id="runtime.general",
                tool_ids=("file_read",),
                messages=[UserMessage(message_id="msg-u1", content=[TextPart("hello")])],
            )
            await repo.create(
                conv,
                task_id="task-1c",
                thread_id="thread-1c",
                agent_id="def-1c",
                agent_instance_id="inst-1c",
            )
            msg_path = conv_dir / "messages" / "task-1c" / "conv-1c.jsonl"
            log_path = conv_dir / "messages_log" / "task-1c" / "conv-1c.jsonl"
            assert msg_path.exists() and log_path.exists()
            before_stat = msg_path.stat()
            before_log = log_path.read_text(encoding="utf-8")

            # Unchanged save preserves exact file inode & mtime (zero I/O).
            await repo.save(conv)
            unchanged_stat = msg_path.stat()
            assert (unchanged_stat.st_ino, unchanged_stat.st_mtime_ns) == (before_stat.st_ino, before_stat.st_mtime_ns)
            assert log_path.read_text(encoding="utf-8") == before_log

            # Tail append uses file_io.append_bytes and invalidates read cache so get() returns new msg.
            conv.messages.append(AssistantMessage(message_id="msg-a1", content=[TextPart("reply")], source_provider="openai_responses"))
            await repo.save(conv)
            loaded = await repo.get("conv-1c")
            assert [m.message_id for m in loaded.messages] == ["msg-u1", "msg-a1"]

            # append_message rejects duplicate message_id.
            with pytest.raises(ValueError, match="Duplicate"):
                await repo.append_message("conv-1c", AssistantMessage(message_id="msg-a1", content=[TextPart("dup")], source_provider="openai_responses"))

            # Mutating content of an already-logged message_id raises ValueError WITHOUT updating SQLite metadata.
            conv_mutated = Conversation(
                id="conv-1c",
                general_system_prompt_template_id="runtime.changed",
                tool_ids=("file_read",),
                messages=[
                    UserMessage(message_id="msg-u1", content=[TextPart("tampered")]),
                    AssistantMessage(message_id="msg-a1", content=[TextPart("reply")], source_provider="openai_responses"),
                ],
            )
            with pytest.raises(ValueError, match="Message identity reused"):
                await repo.save(conv_mutated)
            assert (await repo.get("conv-1c")).general_system_prompt_template_id == "runtime.general"

            # History shrink / rewrite triggers file_io.atomic_write cleanly.
            conv_shrunk = Conversation(
                id="conv-1c",
                general_system_prompt_template_id="runtime.general",
                tool_ids=("file_read",),
                messages=[loaded.messages[1]],
            )
            await repo.save(conv_shrunk)
            assert [m.message_id for m in (await repo.get("conv-1c")).messages] == ["msg-a1"]

            # State, provider_state, pending_tool_results, and hierarchy queries.
            conv_shrunk.state.image_count = 3
            await repo.save_state("conv-1c", conv_shrunk.state)
            await repo.save_provider_state("conv-1c", "openai_responses", {"cursor": 99})
            pending_part = ToolResultPart(tool_use_id="call-1", is_error=False, output=(TextPart("out"),))
            await repo.save_pending_tool_result("conv-1c", 0, pending_part)
            assert await repo.has_pending_tool_results("conv-1c") is True
            assert len(await repo.list_pending_tool_results("conv-1c", 0)) == 1
            await repo.clear_pending_tool_results("conv-1c", 0)
            assert await repo.has_pending_tool_results("conv-1c") is False

            reloaded = await repo.get("conv-1c")
            assert reloaded.state.image_count == 3
            assert reloaded.provider_state == {"openai_responses": {"cursor": 99}}
            assert await repo.list_by_task("task-1c") == ["conv-1c"]
            assert await repo.list_by_thread("thread-1c") == ["conv-1c"]
            assert await repo.list_by_agent("def-1c") == ["conv-1c"]
            assert await repo.list_by_agent_instance("inst-1c") == ["conv-1c"]
            assert len(await repo.list_metadata()) == 1

            # File I/O accounts bytes per conversation bucket, unlike the SQLite caller.
            fio_snap = fio.telemetry.snapshot()
            caller = repo._fio_ctx("conv-1c").caller_id
            assert caller.startswith("conversation_repository:")
            assert any(c.caller_id == caller and c.total_bytes > 0 for c in fio_snap.top_callers_by_bytes)

            # SQLite write failure leaves both messages_log and active messages.jsonl untouched.
            log_snapshot_before_fail = log_path.read_text(encoding="utf-8")
            orig_run_write_tx = repo._run_write_tx

            async def _fail_write_tx(*args, **kwargs):
                raise OSError("simulated sqlite failure")

            repo._run_write_tx = _fail_write_tx  # type: ignore[method-assign]
            try:
                conv_failed_save = Conversation(
                    id="conv-1c",
                    general_system_prompt_template_id="runtime.general",
                    tool_ids=("file_read",),
                    messages=list(reloaded.messages)
                    + [
                        AssistantMessage(
                            message_id="msg-a-fail",
                            content=[TextPart("should not persist")],
                            source_provider="openai_responses",
                        )
                    ],
                )
                with pytest.raises(OSError, match="simulated sqlite failure"):
                    await repo.save(conv_failed_save)
            finally:
                repo._run_write_tx = orig_run_write_tx  # type: ignore[method-assign]
            assert log_path.read_text(encoding="utf-8") == log_snapshot_before_fail
            assert [m.message_id for m in (await repo.get("conv-1c")).messages] == ["msg-a1"]

            # delete() removes active messages.jsonl (preserving audit messages_log) and cascades all child SQLite tables.
            await repo.delete("conv-1c")
            assert not msg_path.exists()
            assert log_path.exists()
            with pytest.raises(KeyError):
                await repo.get("conv-1c")
            with sqlite3.connect(str(conv_dir / "conversations.db")) as check_conn:
                for table in ("conversations", "conversation_state", "provider_state", "pending_tool_results", "conversation_configuration"):
                    assert check_conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0

            # 20-conversation concurrent stress across sqlite_engine + file_io.
            async def _exercise_one(idx: int) -> str:
                cid = f"conv-stress-{idx}"
                c = Conversation(
                    id=cid,
                    general_system_prompt_template_id="runtime.general",
                    messages=[UserMessage(message_id=f"u-{idx}-0", content=[TextPart(f"hi {idx}")])],
                )
                await repo.create(c, task_id=f"task-s-{idx}", thread_id="th-s", agent_id="ag-s", agent_instance_id=f"inst-s-{idx}")
                await repo.append_message(cid, AssistantMessage(message_id=f"a-{idx}-1", content=[TextPart(f"ok {idx}")], source_provider="openai_responses"))
                await repo.save_pending_tool_result(cid, 1, ToolResultPart(tool_use_id=f"call-{idx}", is_error=False, output=(TextPart("done"),)))
                got = await repo.get(cid)
                assert len(got.messages) == 2
                await repo.clear_pending_tool_results(cid, 1)
                return cid

            results = await asyncio.gather(*(_exercise_one(i) for i in range(20)))
            assert len(results) == 20
            assert len(await repo.list_metadata()) == 20
            await repo.aclose()
            assert engine.is_closed is False
            assert fio.is_closed is False
        finally:
            await engine.aclose()
            await fio.aclose()

    asyncio.run(_run())


def test_openai_responses_compact_awaits_conversation_save(tmp_path: Path, monkeypatch) -> None:
    from unittest.mock import MagicMock
    from agent_runtime.agent.agent_execution_engine import AgentExecutionEngine
    from agent_runtime.agent.execution_loop_logger import NoopAgentExecutionLoopLogger
    from agent_runtime.conversation_message.infrastructure.sqlite_conversation_repository import (
        SqliteConversationRepository,
    )
    from agent_runtime.file_io import FileIoFactory
    from agent_runtime.llm_model_registry.llm_model_registry_service import ResolvedLlmProviderModel
    from agent_runtime.llm_model_registry.llm_provider_definition import LlmRetryPolicy

    async def _run() -> None:
        engine_db = SqliteEngineFactory.create()
        fio = FileIoFactory.create()
        try:
            conv_repo = SqliteConversationRepository(tmp_path / "conv", sqlite_engine=engine_db, file_io_service=fio)
            msgs = []
            for i in range(1, 13):
                msgs.append(UserMessage(message_id=f"u-{i}", content=[TextPart(f"req {i}")]))
                msgs.append(AssistantMessage(message_id=f"a-{i}", content=[TextPart(f"ans {i}")], source_provider="openai_responses"))
            conv = Conversation(
                id="conv-compact-await",
                general_system_prompt_template_id="runtime.general",
                messages=msgs,
            )
            conv.state.last_context_usage = {"context_window_used_tokens": 5000, "recorded_message_count": len(msgs)}
            await conv_repo.create(
                conv,
                task_id="task-compact",
                thread_id="thread-compact",
                agent_id="def-compact",
                agent_instance_id="inst-compact",
            )

            async def _fake_compact(*, to_compress_messages, preserved_messages, conversation, **kwargs):
                del to_compress_messages, kwargs
                from agent_runtime.conversation_message.message.models import CompactionMessage

                conversation.messages = [
                    CompactionMessage(
                        content=[TextPart("compacted")],
                        source_provider="openai_responses",
                        raw={"type": "compaction", "encrypted_content": "enc"},
                    )
                ] + list(preserved_messages)
                return conversation

            monkeypatch.setattr(
                "agent_runtime.agent.openai_responses_compactor.execute_openai_responses_compaction",
                _fake_compact,
            )

            exec_engine = AgentExecutionEngine(
                runtime_gateway=MagicMock(),
                agent_definition_gateway=MagicMock(),
                llm_registry_gateway=MagicMock(),
                conversation_repository=conv_repo,
                prompt_snippet_gateway=MagicMock(),
                local_tool_gateway=MagicMock(),
                mcp_client_gateway=None,
                skill_gateway=MagicMock(),
                llm_request_service=MagicMock(),
                tool_dispatcher=MagicMock(),
                trace_recorder=MagicMock(),
                communication_gateway=MagicMock(),
                event_publisher=SimpleNamespace(publish=AsyncMock()),
                focus_service=None,
                execution_loop_logger=NoopAgentExecutionLoopLogger(),
            )
            model = ResolvedLlmProviderModel(
                provider_id="p1",
                binding_id="b1",
                model_id="m1",
                model_alias="m1",
                api_format="openai_responses",
                sdk_platform="openai",
                api_base_url="https://example.test/v1",
                custom_headers={},
                api_keys=(),
                retry=LlmRetryPolicy(max_retries_per_key=1, initial_delay_seconds=0),
                tool_choice=None,
                thinking=None,
                custom_request_params=None,
                max_output_tokens=100,
                context_window=10000,
                compression_threshold=1000,
                supports_tool_calling=True,
                supports_structured_output=True,
                supported_input_modalities=("text",),
            )
            inst = AgentInstance(
                instance_id="inst-compact",
                task_id="task-compact",
                thread_id="thread-compact",
                current_working_directory=str(tmp_path),
                agent_definition_id="def-compact",
                llm_provider_id="p1",
                llm_model_binding_id="b1",
                trace_id="trace-compact",
                status=AGENT_INSTANCE_STATUS_READY,
                conversation_id="conv-compact-await",
            )
            await exec_engine._maybe_trigger_openai_responses_compact(
                instance=inst,
                conversation=conv,
                resolved_model=model,
                communication_context=RuntimeCommunicationContext(stream_id="stream-agent-task-task-compact"),
                task_id="task-compact",
            )
            reloaded = await conv_repo.get("conv-compact-await")
            assert reloaded.messages[0].TYPE == "compaction"
            assert len(reloaded.messages) < len(msgs)
        finally:
            await engine_db.aclose()
            await fio.aclose()

    asyncio.run(_run())


def test_sqlite_chat_bubble_repository_and_service_hot_tier_adoption(tmp_path: Path) -> None:
    from agent_runtime.chat_bubble.chat_bubble_message import (
        CHAT_BUBBLE_ROLE_USER,
        CHAT_BUBBLE_STATUS_COMPLETED,
        CHAT_BUBBLE_STATUS_STREAMING,
    )
    from agent_runtime.chat_bubble.chat_bubble_service import ChatBubbleService
    from agent_runtime.chat_bubble.infrastructure.sqlite_chat_bubble_repository import (
        SqliteChatBubbleRepository,
    )

    async def _run() -> None:
        lease = _TrackingLease()
        engine = SqliteEngineFactory.create(maintenance_lease=lease)
        try:
            data_dir = tmp_path / "chat-bubbles"
            repo = SqliteChatBubbleRepository(lambda: data_dir, sqlite_engine=engine)
            service = ChatBubbleService(repo)
            assert "chat_bubbles" in engine.list_databases()
            assert engine.get_profile("chat_bubbles").tier == DatabaseTier.HOT

            assert await service.alist_scene_messages("scene-bubble") == []

            created = await asyncio.gather(
                *(
                    service.acreate_message(
                        scene_id="scene-bubble",
                        role=CHAT_BUBBLE_ROLE_USER,
                        text=f"msg-{idx}",
                        client_message_id=f"client-{idx}",
                        status=CHAT_BUBBLE_STATUS_STREAMING if idx == 0 else CHAT_BUBBLE_STATUS_COMPLETED,
                    )
                    for idx in range(10)
                )
            )
            assert len(created) == 10
            assert sorted(item.sort_order for item in created) == list(range(1, 11))

            duplicate = await service.acreate_message(
                scene_id="scene-bubble",
                bubble_id=created[0].bubble_id,
                role=CHAT_BUBBLE_ROLE_USER,
                text="msg-0-replayed",
                client_message_id="client-0",
            )
            assert duplicate.bubble_id == created[0].bubble_id
            assert duplicate.sort_order == created[0].sort_order
            assert len(await service.alist_scene_messages("scene-bubble", limit=50)) == 10

            patched = await service.apatch_message(
                scene_id="scene-bubble",
                bubble_id=created[0].bubble_id,
                status=CHAT_BUBBLE_STATUS_COMPLETED,
                text="patched-0",
            )
            assert patched.status == CHAT_BUBBLE_STATUS_COMPLETED
            assert patched.text == "patched-0"

            assert await service.adelete_message(scene_id="scene-bubble", bubble_id=created[1].bubble_id) is True
            assert await service.adelete_message(scene_id="scene-bubble", bubble_id="missing") is False
            remaining = await service.alist_scene_messages("scene-bubble", limit=50)
            assert len(remaining) == 9
            assert lease.calls > 0

            plan = await engine.get_database("chat_bubbles").query_all(
                "EXPLAIN QUERY PLAN SELECT * FROM chat_bubble_messages WHERE scene_id=? AND agent_instance_id=? ORDER BY sort_order ASC LIMIT ?",
                ("scene-bubble", "agent-1", 50),
            )
            plan_text = " ".join(str(row[-1]) for row in plan.rows)
            assert "idx_chat_bubble_scene_agent_sort" in plan_text
            assert "USE TEMP B-TREE FOR ORDER BY" not in plan_text.upper()

            # Sync fallback on engine-backed repo leaves no stray _conn.
            assert len(repo.list_scene_messages("scene-bubble", limit=50)) == 9
            assert getattr(repo, "_conn", None) is None

            # Standalone sync fallback (sqlite_engine=None) reads the same persisted state and closes cleanly.
            repo_sync = SqliteChatBubbleRepository(lambda: data_dir)
            try:
                assert len(repo_sync.list_scene_messages("scene-bubble", limit=50)) == 9
            finally:
                repo_sync.close()
                assert getattr(repo_sync, "_conn", None) is None
        finally:
            await engine.aclose()

    asyncio.run(_run())

    # REST routes use async ChatBubbleService path cleanly inside TestClient.
    rest_lease = _TrackingLease()
    engine_rest = SqliteEngineFactory.create(maintenance_lease=rest_lease)
    try:
        rest_repo = SqliteChatBubbleRepository(lambda: tmp_path / "chat-bubbles-rest", sqlite_engine=engine_rest)
        rest_service = ChatBubbleService(rest_repo)
        app = FastAPI()
        app.include_router(
            create_agent_runtime_router(
                gateway=SimpleNamespace(),  # type: ignore[arg-type]
                chat_bubble_service=rest_service,
            ),
            prefix="/api/agent-runtime",
        )
        with TestClient(app) as client:
            r_post = client.post(
                "/api/agent-runtime/scenes/scene-rest-b/chat-bubbles",
                json={"role": "user", "text": "hello rest", "status": "streaming"},
            )
            assert r_post.status_code == 201
            bubble_id = r_post.json()["bubble_id"]

            r_get = client.get("/api/agent-runtime/scenes/scene-rest-b/chat-bubbles")
            assert r_get.status_code == 200
            assert [m["bubble_id"] for m in r_get.json()["messages"]] == [bubble_id]

            r_patch = client.patch(
                f"/api/agent-runtime/scenes/scene-rest-b/chat-bubbles/{bubble_id}",
                json={"status": "completed", "text": "hello updated"},
            )
            assert r_patch.status_code == 200
            assert r_patch.json()["text"] == "hello updated"

            r_del = client.delete(f"/api/agent-runtime/scenes/scene-rest-b/chat-bubbles/{bubble_id}")
            assert r_del.status_code == 204
            assert client.get("/api/agent-runtime/scenes/scene-rest-b/chat-bubbles").json()["messages"] == []
        assert rest_lease.calls > 0
    finally:
        asyncio.run(engine_rest.aclose())


def test_sqlite_communication_repository_and_service_hot_tier_adoption(tmp_path: Path) -> None:
    from agent_runtime.communication.communication_service import CommunicationService
    from agent_runtime.communication.event_hub import InMemoryCommunicationEventHub
    from agent_runtime.communication.infrastructure.sqlite_communication_repository import (
        SqliteCommunicationRepository,
    )
    from agent_runtime.communication.north_gateway.communication_gateway_impl import (
        CommunicationGatewayImpl,
    )
    from agent_runtime.communication.north_gateway.communication_rest_adapter import (
        create_communication_router,
    )

    async def _run() -> None:
        lease = _TrackingLease()
        engine = SqliteEngineFactory.create(maintenance_lease=lease)
        try:
            idle_dir = tmp_path / "comm-idle"
            idle_repo = SqliteCommunicationRepository(lambda: idle_dir, sqlite_engine=engine)
            assert "communication" in engine.list_databases()
            assert engine.get_profile("communication").tier == DatabaseTier.HOT
            assert not (idle_dir / "communication.db").exists()

            mem_service = CommunicationService(
                idle_repo,
                InMemoryCommunicationEventHub(),
                storage_mode="memory",
            )
            await mem_service.acreate_stream(stream_id="stream-mem", topic="agent.scene", owner_id="def-1")
            await mem_service.publish_message(
                stream_id="stream-mem",
                message_type="agent.event",
                payload={"ok": True},
                metadata={"agent_instance_id": "inst-mem"},
            )
            assert not (idle_dir / "communication.db").exists()

            active_dir = tmp_path / "comm-active"
            repo = SqliteCommunicationRepository(lambda: active_dir, sqlite_engine=engine)
            service = CommunicationService(repo, InMemoryCommunicationEventHub(), storage_mode="sqlite")

            try:
                await service.aget_stream("missing-stream")
            except KeyError:
                pass
            else:
                raise AssertionError("Expected KeyError for missing communication stream")

            created = await service.acreate_stream(
                stream_id="stream-sqe",
                topic="agent.scene",
                owner_id="def-1",
                metadata={"scene_id": "scene-1"},
            )
            assert created.stream_id == "stream-sqe"
            assert (active_dir / "communication.db").exists()

            published = await asyncio.gather(
                *(
                    service.publish_message(
                        stream_id="stream-sqe",
                        message_type="agent.event",
                        payload={"idx": idx},
                        metadata={"agent_instance_id": "inst-1"},
                    )
                    for idx in range(6)
                )
            )
            assert sorted(msg.seq for msg in published) == [1, 2, 3, 4, 5, 6]

            tail = await service.alist_messages("stream-sqe", after_seq=3, limit=10)
            assert [msg.seq for msg in tail] == [4, 5, 6]
            latest = await service.alist_latest_messages("stream-sqe", limit=2)
            assert [msg.seq for msg in latest] == [5, 6]

            observed: list[int] = []

            async def _consume() -> None:
                async for item in service.subscribe_messages("stream-sqe", after_seq=4):
                    observed.append(item.seq)
                    if len(observed) >= 3:
                        break

            consumer_task = asyncio.create_task(_consume())
            await asyncio.sleep(0.02)
            await service.publish_message(
                stream_id="stream-sqe",
                message_type="agent.event",
                payload={"idx": 99},
                metadata={"agent_instance_id": "inst-1"},
            )
            await asyncio.wait_for(consumer_task, timeout=2.0)
            assert observed == [5, 6, 7]

            closed = await service.aclose_stream("stream-sqe")
            assert closed.status == "closed"

            # Fresh service (empty cache) reloads closed stream + seq=7 from sqlite_engine.
            fresh_service = CommunicationService(repo, InMemoryCommunicationEventHub(), storage_mode="sqlite")
            reloaded = await fresh_service.aget_stream("stream-sqe")
            assert reloaded.status == "closed"
            diag = await fresh_service.aget_stream_diagnostics("stream-sqe")
            assert diag["latest_seq"] == 7
            assert lease.calls > 0

            # Sync fallback on engine-backed repo leaves no stray _conn.
            assert [m.seq for m in repo.list_messages("stream-sqe", after_seq=0, limit=20)] == [
                1, 2, 3, 4, 5, 6, 7,
            ]
            assert getattr(repo, "_conn", None) is None

            # Standalone sync fallback (sqlite_engine=None) reads all persisted messages and closes cleanly.
            repo_sync = SqliteCommunicationRepository(lambda: active_dir)
            try:
                assert [m.seq for m in repo_sync.list_messages("stream-sqe", after_seq=0, limit=20)] == [
                    1, 2, 3, 4, 5, 6, 7,
                ]
            finally:
                repo_sync.close()
                assert getattr(repo_sync, "_conn", None) is None
        finally:
            await engine.aclose()

    asyncio.run(_run())

    # REST routes use async CommunicationGatewayImpl path cleanly inside TestClient.
    rest_lease = _TrackingLease()
    engine_rest = SqliteEngineFactory.create(maintenance_lease=rest_lease)
    try:
        rest_repo = SqliteCommunicationRepository(lambda: tmp_path / "comm-rest", sqlite_engine=engine_rest)
        rest_service = CommunicationService(rest_repo, InMemoryCommunicationEventHub(), storage_mode="sqlite")
        rest_gateway = CommunicationGatewayImpl(rest_service)
        app = FastAPI()
        app.include_router(create_communication_router(rest_gateway), prefix="/api/communication")
        with TestClient(app) as client:
            r_create = client.post(
                "/api/communication/streams",
                json={"stream_id": "stream-rest", "topic": "agent.scene", "owner_id": "def-rest"},
            )
            assert r_create.status_code == 201
            assert client.get("/api/communication/streams/stream-rest").status_code == 200
            r_msgs = client.get("/api/communication/streams/stream-rest/messages")
            assert r_msgs.status_code == 200
            assert r_msgs.json() == []
            r_close = client.post("/api/communication/streams/stream-rest/close")
            assert r_close.status_code == 200
            assert r_close.json()["status"] == "closed"
        assert rest_lease.calls > 0
    finally:
        asyncio.run(engine_rest.aclose())


def test_hot_writer_nowait_sync_bridge_and_on_complete(tmp_path: Path) -> None:
    import sqlite3
    import threading
    import pytest
    from agent_runtime.sqlite_engine.sqlite_engine_config import (
        DatabaseProfile,
        SqliteEngineConfig,
        WriterConfig,
    )

    lease = _TrackingLease()
    engine = SqliteEngineFactory.create(
        SqliteEngineConfig(writer=WriterConfig(max_pending_writes=4, buffered_flush_interval_ms=50)),
        maintenance_lease=lease,
    )
    try:
        db_path = tmp_path / "nowait.db"
        handle = engine.register_database(
            DatabaseProfile(
                db_id="nowait_test",
                path=db_path,
                tier=DatabaseTier.HOT,
                schema_initializer=lambda conn: conn.execute(
                    "CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, val TEXT NOT NULL)"
                ),
            )
        )

        # Idle flush_sync short-circuits without creating file or starting writer thread.
        assert handle.flush_sync() == 0
        assert handle.writer_running is False
        assert not db_path.exists()

        callbacks: list[tuple[int, bool, BaseException | None]] = []
        cb_lock = threading.Lock()

        def _worker() -> None:
            for idx in range(3):
                ack = handle.enqueue_write_nowait(
                    "INSERT INTO items(id, val) VALUES (?, ?)",
                    (idx, f"v-{idx}"),
                    on_complete=lambda ok, exc, i=idx: _record_cb(i, ok, exc),
                )
                assert ack.accepted is True and ack.dropped is False

        def _record_cb(idx: int, ok: bool, exc: BaseException | None) -> None:
            with cb_lock:
                callbacks.append((idx, ok, exc))

        worker_thread = threading.Thread(target=_worker)
        worker_thread.start()
        worker_thread.join()

        flushed_epoch = handle.flush_sync()
        assert flushed_epoch >= 3
        assert handle.writer_running is True
        assert db_path.exists()
        assert sorted(callbacks) == [(0, True, None), (1, True, None), (2, True, None)]

        # write_transaction_sync executes atomically on writer thread and returns (val, receipt).
        val, receipt = handle.write_transaction_sync(
            lambda conn: conn.execute("SELECT COUNT(*) FROM items").fetchone()[0]
        )
        assert val == 3
        assert receipt.write_epoch > flushed_epoch

        # Reject self-reentrancy and honor bounded queue backpressure cleanly.
        entered = threading.Event()
        release = threading.Event()
        reentrant_errors: list[BaseException] = []

        def _blocking_tx(conn: sqlite3.Connection) -> str:
            del conn
            entered.set()
            try:
                handle.write_transaction_sync(lambda c: None)
            except BaseException as exc:
                reentrant_errors.append(exc)
            try:
                handle.flush_sync()
            except BaseException as exc:
                reentrant_errors.append(exc)
            assert release.wait(timeout=5.0)
            return "released"

        blocker_result: list[str] = []
        blocker_thread = threading.Thread(
            target=lambda: blocker_result.append(handle.write_transaction_sync(_blocking_tx)[0])
        )
        blocker_thread.start()
        assert entered.wait(timeout=5.0)

        for idx in range(10, 14):
            ack = handle.enqueue_write_nowait("INSERT INTO items(id, val) VALUES (?, ?)", (idx, f"q-{idx}"))
            assert ack.accepted is True and ack.dropped is False

        dropped_ack = handle.enqueue_write_nowait("INSERT INTO items(id, val) VALUES (?, ?)", (99, "overflow"))
        assert dropped_ack.accepted is False
        assert dropped_ack.dropped is True
        assert dropped_ack.dropped_reason == "write_queue_full"

        release.set()
        blocker_thread.join(timeout=5.0)
        assert blocker_result == ["released"]
        assert len(reentrant_errors) == 2
        assert all(isinstance(err, RuntimeError) for err in reentrant_errors)

        handle.flush_sync()
        total, _ = handle.write_transaction_sync(
            lambda conn: conn.execute("SELECT COUNT(*) FROM items").fetchone()[0]
        )
        assert total == 7
        assert lease.calls > 0
        with pytest.raises(ValueError, match="Exactly one"):
            handle.enqueue_write_nowait()
    finally:
        asyncio.run(engine.aclose())


def test_sqlite_llm_http_trace_repository_and_rest_hot_tier_adoption(tmp_path: Path) -> None:
    import sqlite3
    import threading
    from datetime import datetime, timezone
    from agent_runtime.llm_http_trace.config import LlmHttpTraceConfig
    from agent_runtime.llm_http_trace.infrastructure.sqlite_llm_http_trace_repository import (
        SqliteLlmHttpTraceRepository,
    )
    from agent_runtime.llm_http_trace.models import LlmHttpTraceRecord
    from agent_runtime.llm_http_trace.north_gateway.llm_http_trace_rest_adapter import (
        create_llm_http_trace_router,
    )
    from agent_runtime.llm_http_trace.service import LlmHttpTraceService

    def _make_trace(
        rid: str,
        *,
        status: str = "started",
        body: str = '{"hello": "world"}',
        raw_req: str | None = '{"hello": "world"}',
        resp_body: str | None = None,
    ) -> LlmHttpTraceRecord:
        return LlmHttpTraceRecord(
            llm_request_id=rid,
            llm_call_id=f"call-{rid}",
            status=status,
            method="POST",
            url="https://api.invalid/v1/responses",
            request_headers={"content-type": "application/json"},
            request_body_text=body,
            request_body_bytes=len(body),
            request_body_truncated=False,
            started_at=datetime.now(timezone.utc),
            status_code=200 if status == "completed" else None,
            response_body_text=resp_body,
            response_body_bytes=len(resp_body or ""),
            raw_request_text=raw_req,
            raw_response_text=resp_body,
        )

    async def _run() -> None:
        lease = _TrackingLease()
        engine = SqliteEngineFactory.create(maintenance_lease=lease)
        try:
            trace_dir = tmp_path / "llm-http-traces"
            repo = SqliteLlmHttpTraceRepository(lambda: str(trace_dir), sqlite_engine=engine)
            assert repo._conn is None
            assert not engine.list_databases()
            assert not list(trace_dir.glob('*.db'))

            # Missing lookup & in-flight save_started stay 0-disk.
            assert await repo.aget("missing-id") is None
            assert repo.get("missing-id") is None
            assert not list(trace_dir.glob('*.db'))

            repo.save_started(_make_trace("req-inflight"))
            assert (await repo.aget("req-inflight")).status == "started"
            assert repo.get("req-inflight").status == "started"
            assert not list(trace_dir.glob('*.db'))

            # save_completed persists via sqlite_engine with raw==body NULL dedup + backfill.
            repo.save_started(_make_trace("req-dedup"))
            repo.save_completed(
                _make_trace(
                    "req-dedup",
                    status="completed",
                    body='{"x": 1}',
                    raw_req='{"x": 1}',
                    resp_body='{"ok": true}',
                )
            )
            repo.save_completed(_make_trace("req-latest", status="completed"))
            repo.save_failed(_make_trace("req-latest", status="failed", raw_req="POST /v1"))
            await repo.aflush()

            from contextlib import closing

            (active_id,) = engine.list_databases()
            (active_file,) = trace_dir.glob('llm_http_traces-*.db')
            assert repo._conn is None and engine.is_writer_running(active_id)
            assert engine.get_profile(active_id).tier == DatabaseTier.HOT
            assert engine.get_profile(active_id).resolved_path == active_file
            assert not (trace_dir / 'llm_http_traces.db').exists()
            with closing(sqlite3.connect(active_file.as_uri() + '?mode=ro', uri=True)) as conn:
                raw_col = conn.execute(
                    "SELECT raw_request_text FROM llm_http_traces WHERE llm_request_id = 'req-dedup'"
                ).fetchone()
                assert raw_col is not None and raw_col[0] is None
            backfilled = await repo.aget("req-dedup")
            assert backfilled is not None and backfilled.raw_request_text == '{"x": 1}'
            assert (await repo.aget("req-latest")).status == "failed"

            # Concurrent worker thread submissions survive aflush().
            def _thread_worker(ids: list[str]) -> None:
                for rid in ids:
                    repo.save_started(_make_trace(rid))
                    repo.save_completed(_make_trace(rid, status="completed", resp_body="ok"))

            rids = [f"req-conc-{i}" for i in range(24)]
            threads = [threading.Thread(target=_thread_worker, args=(rids[i::4],)) for i in range(4)]
            for th in threads:
                th.start()
            for th in threads:
                th.join()
            await repo.aflush()
            assert engine.list_databases() == (active_id,)
            for rid in rids:
                assert (await repo.aget(rid)).status == "completed"

            # aclose flushes remaining in-flight without closing shared engine.
            await repo.aclose()
            assert engine.is_closed is False
            assert active_id not in engine.list_databases()
            reopened = SqliteLlmHttpTraceRepository(lambda: str(trace_dir))
            try:
                assert (reopened.get("req-inflight")).status == "started"
            finally:
                reopened.close()
                assert reopened._conn is None
            assert lease.calls > 0
        finally:
            await engine.aclose()

    asyncio.run(_run())

    # Async REST GET /api/llm-http-traces/{llm_request_id} via TestClient.
    rest_lease = _TrackingLease()
    engine_rest = SqliteEngineFactory.create(maintenance_lease=rest_lease)
    try:
        rest_repo = SqliteLlmHttpTraceRepository(lambda: str(tmp_path / "llm-http-traces-rest"), sqlite_engine=engine_rest)
        rest_service = LlmHttpTraceService(rest_repo, LlmHttpTraceConfig(enabled=True, data_dir=str(tmp_path / "llm-http-traces-rest")))
        rest_repo.save_completed(_make_trace("req-rest", status="completed", resp_body='{"rest": true}'))
        rest_repo.flush()
        app = FastAPI()
        app.include_router(create_llm_http_trace_router(rest_service), prefix="/api/llm-http-traces")
        with TestClient(app) as client:
            assert client.get("/api/llm-http-traces/req-rest").status_code == 200
            assert client.get("/api/llm-http-traces/nonexistent").status_code == 404
        asyncio.run(rest_service.aclose())
        assert rest_lease.calls > 0
    finally:
        asyncio.run(engine_rest.aclose())


def test_sqlite_terminal_repository_service_and_rest_hot_tier_adoption(tmp_path: Path, monkeypatch) -> None:
    import sqlite3
    import pytest
    from agent_runtime.communication.communication_service import CommunicationService
    from agent_runtime.communication.event_hub import InMemoryCommunicationEventHub
    from agent_runtime.communication.infrastructure.sqlite_communication_repository import (
        SqliteCommunicationRepository,
    )
    from agent_runtime.communication.north_gateway.communication_gateway_impl import (
        CommunicationGatewayImpl,
    )
    from agent_runtime.sqlite_engine.sqlite_engine_models import WriteEnqueueAck
    from agent_runtime.terminal.infrastructure.sqlite_terminal_repository import (
        SqliteTerminalRepository,
        _TERMINAL_OUTPUT_LINE_RETENTION_LIMIT,
    )
    from agent_runtime.terminal.north_gateway.terminal_gateway_impl import TerminalGatewayImpl
    from agent_runtime.terminal.north_gateway.terminal_rest_adapter import create_terminal_router
    from agent_runtime.terminal.terminal import (
        TERMINAL_STATUS_BUSY,
        TERMINAL_STATUS_IDLE,
        TerminalInstance,
    )
    from agent_runtime.terminal.terminal_command import (
        TERMINAL_COMMAND_STATUS_FAILED,
        TerminalCommand,
    )
    from agent_runtime.terminal.terminal_errors import TerminalOutputPersistenceError
    from agent_runtime.terminal.terminal_service import TerminalRuntimeScope, TerminalRuntimeScopeResolver, TerminalService

    async def _run() -> None:
        lease = _TrackingLease()
        engine = SqliteEngineFactory.create(maintenance_lease=lease)
        try:
            term_dir = tmp_path / "terminal-hot"
            repo = SqliteTerminalRepository(lambda: str(term_dir), sqlite_engine=engine)
            assert repo._conn is None
            assert repo._writer_thread is None
            assert "terminal" in engine.list_databases()
            assert engine.get_profile("terminal").tier == DatabaseTier.HOT
            assert not (term_dir / "terminal.db").exists()

            # Cold reset_runtime_state leaves 0 disk files created.
            assert await repo.areset_runtime_state() == 0
            assert repo.reset_runtime_state() == 0
            assert not (term_dir / "terminal.db").exists()

            term = TerminalInstance(
                terminal_id="term-hot-1",
                owner_type="task",
                owner_id="task-hot-1",
                cwd=str(tmp_path),
                shell="powershell",
                metadata={"task_id": "task-hot-1", "agent_instance_id": "inst-hot-1"},
            )
            await repo.asave_terminal(term)
            cmd1 = TerminalCommand(
                command_id="cmd-1",
                terminal_id="term-hot-1",
                command_line="echo hello",
                actual_cwd=str(tmp_path),
                shell="powershell",
            )
            await repo.asave_command(cmd1)

            # Concurrent chunk appends preserve monotonic indices without legacy writer thread or _conn.
            indices = await asyncio.gather(
                *(
                    repo.aappend_output_chunk_auto(
                        terminal_id="term-hot-1",
                        command_id="cmd-1",
                        stream="stdout",
                        text=f"hot-line-{idx}\n",
                        byte_offset=idx * 12,
                    )
                    for idx in range(25)
                )
            )
            assert sorted(indices) == list(range(25))
            assert repo._writer_thread is None
            assert repo._conn is None

            listed = await repo.alist_output_chunks("term-hot-1", command_id="cmd-1", limit=100)
            assert [c.chunk_index for c in listed] == list(range(25))
            assert {c.chunk for c in listed} == {f"hot-line-{idx}\n" for idx in range(25)}

            # Search lane HEAVY (case-sensitive & insensitive) returns expected matches.
            found_ci = await repo.asearch_output_chunks("term-hot-1", "HOT-LINE-12", case_sensitive=False)
            assert len(found_ci) == 1 and found_ci[0].chunk == "hot-line-12\n"
            assert await repo.asearch_output_chunks("term-hot-1", "HOT-LINE-12", case_sensitive=True) == []

            # Warm reset_runtime_state resets busy/running rows cleanly via write_transaction_sync.
            await repo.asave_terminal(term.mark_busy("cmd-1", cwd=str(tmp_path)))
            assert repo.reset_runtime_state() >= 2
            assert (await repo.aget_terminal("term-hot-1")).status == TERMINAL_STATUS_IDLE
            assert (await repo.aget_command("cmd-1")).status == TERMINAL_COMMAND_STATUS_FAILED
            assert repo._conn is None

            # Failure retention invariant: pending retained on failure, command truth preserved, drains when recovered.
            cmd_fail = TerminalCommand(
                command_id="cmd-fail-retain",
                terminal_id="term-hot-1",
                command_line="echo fail-test",
                actual_cwd=str(tmp_path),
                shell="powershell",
            ).mark_running()
            await repo.asave_command(cmd_fail)
            handle = repo._ensure_registered_for_current_path()
            orig_enqueue_nowait = handle.enqueue_write_nowait
            orig_write_tx = handle.write_transaction

            def _dropping_enqueue(*_a, **_kw):
                return WriteEnqueueAck(
                    accepted=False,
                    dropped=True,
                    db_id=handle.db_id,
                    write_epoch=None,
                    dropped_reason="write_queue_full",
                )

            async def _failing_chunk_tx(fn, *, ctx=None, deadline_ms=None):
                if ctx is not None and ctx.operation_name == "terminal.flush_chunks_batch":
                    raise RuntimeError("injected hot_writer failure")
                return await orig_write_tx(fn, ctx=ctx, deadline_ms=deadline_ms)

            monkeypatch.setattr(handle, "enqueue_write_nowait", _dropping_enqueue)
            monkeypatch.setattr(handle, "write_transaction", _failing_chunk_tx)
            try:
                await repo.aappend_output_chunk_auto(
                    terminal_id="term-hot-1",
                    command_id="cmd-fail-retain",
                    stream="stdout",
                    text="retained-chunk\n",
                    byte_offset=0,
                )
                snap = repo.output_persistence_snapshot()
                assert snap["pending_count"] == 1
                assert snap["consecutive_failures"] > 0
                assert snap["last_error"]
                with pytest.raises(TerminalOutputPersistenceError):
                    await repo.alist_output_chunks("term-hot-1", command_id="cmd-fail-retain")

                completed_cmd = cmd_fail.complete(exit_code=0, stdout_bytes=15, stderr_bytes=0)
                await repo.asave_command(completed_cmd)
                saved_cmd = await repo.aget_command("cmd-fail-retain")
                assert saved_cmd is not None and saved_cmd.status == "completed" and saved_cmd.exit_code == 0
                assert repo.output_persistence_snapshot()["pending_count"] == 1
            finally:
                monkeypatch.setattr(handle, "enqueue_write_nowait", orig_enqueue_nowait)
                monkeypatch.setattr(handle, "write_transaction", orig_write_tx)

            recovered_chunks = await repo.alist_output_chunks("term-hot-1", command_id="cmd-fail-retain")
            assert [c.chunk for c in recovered_chunks] == ["retained-chunk\n"]
            recovered_snap = repo.output_persistence_snapshot()
            assert recovered_snap["pending_count"] == 0
            assert recovered_snap["last_error"] is None

            # Delete discards pending & clears DB rows with zero resurrection.
            await repo.aappend_output_chunk_auto(
                terminal_id="term-hot-1",
                command_id="cmd-fail-retain",
                stream="stdout",
                text="delete-me\n",
                byte_offset=15,
            )
            await repo.adelete_terminal_data("term-hot-1")
            await handle.flush()
            assert await repo.alist_output_chunks("term-hot-1") == []

            # Excess output lines (>5000 lines) pruned cleanly on asave_command.
            cmd_prune = TerminalCommand(
                command_id="cmd-prune",
                terminal_id="term-hot-1",
                command_line="seq 5100",
                actual_cwd=str(tmp_path),
                shell="powershell",
            )
            await repo.asave_command(cmd_prune)
            big_text = "".join(f"L-{i}\n" for i in range(_TERMINAL_OUTPUT_LINE_RETENTION_LIMIT + 50))
            await repo.aappend_output_chunk_auto(
                terminal_id="term-hot-1",
                command_id="cmd-prune",
                stream="stdout",
                text=big_text,
                byte_offset=0,
            )
            await repo.asave_command(cmd_prune.complete(exit_code=0, stdout_bytes=len(big_text), stderr_bytes=0))
            pruned_chunks = await repo.alist_output_chunks("term-hot-1", command_id="cmd-prune")
            total_lines = sum(len(c.chunk.splitlines()) for c in pruned_chunks)
            assert total_lines <= _TERMINAL_OUTPUT_LINE_RETENTION_LIMIT

            await repo.aclose()
            assert engine.is_closed is False
            assert lease.calls > 0
        finally:
            await engine.aclose()

    asyncio.run(_run())

    # Full TerminalService + TerminalGatewayImpl + async REST GET /{scene_id}/terminals + shutdown().
    rest_lease = _TrackingLease()
    engine_rest = SqliteEngineFactory.create(maintenance_lease=rest_lease)

    class _NoopProcessManager:
        async def start_terminal(self, *_a, **_kw) -> bool:
            return True

        async def start_command(self, *_a, **_kw) -> None:
            return None

        async def write_input(self, *_a, **_kw) -> int:
            return 0

        async def interrupt_terminal(self, *_a, **_kw) -> None:
            return None

        async def terminate_terminal(self, *_a, **_kw) -> None:
            return None

        async def shutdown(self) -> None:
            return None

    async def _run_service_and_rest() -> None:
        from agent_runtime.terminal.terminal_tool import TerminalListToolRequest, terminal_list
        from agent_runtime.tool.tool_execution_models import ToolRuntimeContext

        comm_service = CommunicationService(
            SqliteCommunicationRepository(lambda: tmp_path / "comm-idle-term", sqlite_engine=engine_rest),
            InMemoryCommunicationEventHub(),
            storage_mode="memory",
        )
        await comm_service.acreate_stream(
            topic='terminal-test', stream_id='stream-scene-scene-term',
            metadata={'scene_id': 'scene-term', 'workspace_path': str(tmp_path)},
        )
        comm_gw = CommunicationGatewayImpl(comm_service)
        repo_rest = SqliteTerminalRepository(lambda: str(tmp_path / "terminal-rest"), sqlite_engine=engine_rest)
        service_rest = TerminalService(
            repository=repo_rest,
            process_manager=_NoopProcessManager(),  # type: ignore[arg-type]
            scope_resolver=TerminalRuntimeScopeResolver(communication_gateway=comm_gw),
            communication_gateway=comm_gw,
            default_shell="powershell",
        )
        gw_rest = TerminalGatewayImpl(service_rest)
        scope = TerminalRuntimeScope(
            owner_type="scene",
            owner_id="scene-term",
            default_cwd=str(tmp_path),
            agent_instance_id="inst-term-1",
        )
        created = await service_rest.create_terminal(scope)
        assert created.terminal_id
        app = FastAPI()
        app.include_router(create_terminal_router(gw_rest), prefix="/api/terminals")
        with TestClient(app) as client:
            r_list = client.get(
                "/api/terminals/scene-term/terminals",
                params={"workspace_path": str(tmp_path), "agent_instance_id": "inst-term-1"},
            )
            assert r_list.status_code == 200
            assert [item["terminal_id"] for item in r_list.json()] == [created.terminal_id]
        monkeypatch.setattr("agent_runtime.terminal.terminal_tool.TerminalFactory.create", lambda: gw_rest)
        tool_res = await terminal_list(
            TerminalListToolRequest(problem_id="P1"),
            ToolRuntimeContext(
                task_id="task-term-1",
                agent_instance_id="inst-term-1",
                communication_stream_id="stream-scene-scene-term",
                current_working_directory=str(tmp_path),
                request_id="req-term-1",
                trace_id="trace-term-1",
            ),
        )
        assert tool_res.success is True
        assert [t["terminal_id"] for t in tool_res.output["terminals"]] == [created.terminal_id]
        await gw_rest.shutdown()
        assert engine_rest.is_closed is False

    try:
        asyncio.run(_run_service_and_rest())
        assert rest_lease.calls > 0
    finally:
        asyncio.run(engine_rest.aclose())
