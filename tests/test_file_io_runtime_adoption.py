# -*- coding: utf-8 -*-
from __future__ import annotations

import ast
import asyncio
import json
import logging
from pathlib import Path
import time

from fastapi.testclient import TestClient

from agent_runtime import file_io as file_io_pkg
from agent_runtime.agent.agent_trace_recorder import AgentTraceIdentity, AgentTraceRecorder
from agent_runtime.agent.execution_loop_logger import AgentExecutionLoopLogger
from agent_runtime.config import ConfigRegistry
from agent_runtime.file_io import (
    AppendChannelConfig,
    Durability,
    FileIoFactory,
)
from agent_runtime.logging_setup import _FileIoAppendErrorHandler, setup_runtime_logging
from agent_runtime.server import create_app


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


def test_file_io_has_no_global_singleton_and_supports_sync_flush(tmp_path: Path) -> None:
    file_io_dir = Path(__file__).resolve().parents[1] / "src" / "agent_runtime" / "file_io"
    assert not (file_io_dir / "shared_service.py").exists()
    assert not hasattr(file_io_pkg, "get_shared_file_io_service")
    assert not hasattr(file_io_pkg, "reset_shared_file_io_service")

    async def _run() -> None:
        svc = FileIoFactory.create()
        try:
            assert svc.is_closed is False
            target = tmp_path / "logs" / "sync-channel.log"
            channel = svc.open_append_channel_sync(
                target,
                AppendChannelConfig(
                    channel_id="test-sync-ch",
                    durability=Durability.BUFFERED,
                    flush_interval_ms=500,
                ),
            )
            assert "test-sync-ch" in svc.list_append_channels()

            channel.try_append(b"line-1\n")
            assert channel.flush_sync(sync=False, timeout_seconds=5.0) is True
            assert "line-1\n" in target.read_text(encoding="utf-8")

            channel.try_append(b"line-2\n")
            assert channel.flush_sync(sync=True, timeout_seconds=5.0) is True
            assert target.read_text(encoding="utf-8") == "line-1\nline-2\n"

            svc.close_append_channel_sync("test-sync-ch")
            assert "test-sync-ch" not in svc.list_append_channels()
        finally:
            await svc.aclose()
        assert svc.is_closed is True

    asyncio.run(_run())


def test_logging_setup_uses_file_io_append_channel_without_rotating_handler(tmp_path: Path, monkeypatch) -> None:
    logging_setup_path = Path(__file__).resolve().parents[1] / "src" / "agent_runtime" / "logging_setup.py"
    tree = ast.parse(logging_setup_path.read_text(encoding="utf-8"), filename=str(logging_setup_path))
    imported: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            imported.append(node.module)
            assert "RotatingFileHandler" not in [alias.name for alias in node.names]
        elif isinstance(node, ast.Import):
            imported.extend(alias.name for alias in node.names)
    assert "logging.handlers" not in imported

    error_log = tmp_path / "backend-error.log"

    async def _run() -> None:
        svc = FileIoFactory.create()
        try:
            root_logger, handler = setup_runtime_logging(
                log_level=logging.DEBUG,
                error_log_path=error_log,
                max_bytes=120,
                backup_count=2,
                file_io_service=svc,
            )
            try:
                assert isinstance(handler, _FileIoAppendErrorHandler)
                assert error_log.exists()

                test_logger = logging.getLogger("agent_runtime.adoption_test")
                test_logger.info("info-must-not-appear")
                test_logger.error("first error payload " + ("x" * 90))
                handler.flush()
                assert "info-must-not-appear" not in error_log.read_text(encoding="utf-8")

                test_logger.error("second error triggers rotation " + ("y" * 90))
                handler.flush()
                assert (tmp_path / "backend-error.log.1").exists()

                # Holding handler.lock during flush (mirroring logging.shutdown) must not deadlock.
                test_logger.error("lock-held-barrier")
                handler.acquire()
                try:
                    started = time.monotonic()
                    handler.flush()
                    elapsed = time.monotonic() - started
                finally:
                    handler.release()
                assert elapsed < 2.0
                assert "lock-held-barrier" in error_log.read_text(encoding="utf-8")

                # Verify injected file_io telemetry sees writes for this handler channel.
                snap = svc.telemetry.snapshot()
                assert handler._channel.channel_id in snap.append_channels
                assert snap.append_channels[handler._channel.channel_id].records_written_total >= 3

                # Finalizing guard must drop without error or touch.
                monkeypatch.setattr(handler, "_is_finalizing", lambda: True)
                assert handler.handle(
                    logging.LogRecord("agent_runtime.fin", logging.ERROR, __file__, 1, "finalizing-drop", (), None)
                ) is False
            finally:
                monkeypatch.setattr(handler, "_is_finalizing", lambda: False)
                root_logger.removeHandler(handler)
                handler.close()
        finally:
            await svc.aclose()

    asyncio.run(_run())


def test_execution_loop_logger_persists_snapshots_via_file_io_atomic_write(tmp_path: Path) -> None:
    async def _run() -> None:
        svc = FileIoFactory.create()
        try:
            loop_logger = AgentExecutionLoopLogger(
                lambda: tmp_path,
                retained_frame_count=3,
                persist_to_disk=True,
                file_io_service=svc,
            )
            loop_logger.start()
            try:
                frame_id = loop_logger.begin_frame(
                    task_id="task-file-io",
                    instance_id="inst-file-io",
                    loop_index=1,
                    conversation_id="conv-1",
                    stream_id="stream-1",
                )
                loop_logger.record_step(
                    instance_id="inst-file-io",
                    frame_id=frame_id,
                    stage="llm.request",
                    status="ok",
                    summary="step recorded",
                )
                loop_logger.end_frame(
                    instance_id="inst-file-io",
                    frame_id=frame_id,
                    outcome="continue",
                    summary="frame done",
                )
                await loop_logger.flush_all()
            finally:
                await loop_logger.stop()

            target = loop_logger.log_file_path_for_instance("inst-file-io")
            assert target.exists()
            data = json.loads(target.read_text(encoding="utf-8"))
            assert data["instance_id"] == "inst-file-io"
            assert data["frames"][0]["frame_id"] == frame_id

            snap = svc.telemetry.snapshot()
            assert snap.stage_latencies["os_syscall_exec_ms"].count >= 1
        finally:
            await svc.aclose()

        # Verify owned fallback instance also cleans up cleanly on stop() when no service is injected.
        owned_logger = AgentExecutionLoopLogger(
            lambda: tmp_path / "owned",
            retained_frame_count=2,
            persist_to_disk=True,
        )
        owned_logger.start()
        f2 = owned_logger.begin_frame(
            task_id="t-owned",
            instance_id="inst-owned",
            loop_index=1,
            conversation_id="c-owned",
            stream_id=None,
        )
        owned_logger.end_frame(instance_id="inst-owned", frame_id=f2, outcome="done", summary="ok")
        await owned_logger.flush_all()
        owned_svc = owned_logger._owned_file_io_service
        assert owned_svc is not None
        await owned_logger.stop()
        assert owned_svc.is_closed is True

    asyncio.run(_run())


def test_agent_trace_recorder_uses_file_io_channels_and_releases_on_terminal(tmp_path: Path) -> None:
    async def _run() -> None:
        svc = FileIoFactory.create()
        try:
            recorder = AgentTraceRecorder(
                lambda: tmp_path,
                enabled=True,
                file_io_service=svc,
                max_open_channels=2,
            )
            p1 = recorder.start_trace(AgentTraceIdentity("t1", "i1", "th1", "def", "tr1"))
            recorder.record_event(p1, "lazy.event", {"ok": True})
            recorder.flush()
            text1 = p1.read_text(encoding="utf-8")
            assert "# Agent Trace: def" in text1
            assert "lazy.event" in text1

            p2 = recorder.start_trace(AgentTraceIdentity("t2", "i2", "th2", "def", "tr2"))
            p3 = recorder.start_trace(AgentTraceIdentity("t3", "i3", "th3", "def", "tr3"))
            assert len(svc.list_append_channels()) <= 2

            recorder.record_completed(p2)
            recorder.record_failure(p3, "fatal test failure")
            recorder.close()

            assert "Agent 实例执行完成。" in p2.read_text(encoding="utf-8")
            assert "fatal test failure" in p3.read_text(encoding="utf-8")
            assert svc.list_append_channels() == ()
        finally:
            await svc.aclose()

    asyncio.run(_run())


def test_server_lifespan_attaches_file_io_service_and_perf_adapter(tmp_path: Path, monkeypatch) -> None:
    data_root = tmp_path / "data"
    config_path = tmp_path / "agent_runtime.yaml"
    _write_test_runtime_config(config_path, data_root)

    monkeypatch.delenv("SPREAD_AI_BACKEND_PERF_LOG", raising=False)
    monkeypatch.delenv("SPREAD_AI_DESKTOP_BACKEND_STDERR_LOG", raising=False)
    monkeypatch.setenv("SPREAD_AI_DATA_ROOT", str(data_root))

    try:
        ConfigRegistry.reset()
        ConfigRegistry.load(str(config_path), watch=False)

        # Case 1: externally injected FileIoService stays open across TestClient lifespan.
        external_fio = FileIoFactory.create()
        try:
            app = create_app(file_io_service=external_fio)
            perf_hub = app.state.perf_monitor_hub
            assert app.state.file_io_service is external_fio
            assert {"blocking_pool", "event_hub", "event_loop", "file_io"} <= set(perf_hub.list_probes())

            with TestClient(app) as client:
                assert client.get("/api/health").status_code == 200
                snap = perf_hub.emit_periodic_sample()
                assert "file_io" in snap.probes

            assert "file_io" not in perf_hub.list_probes()
            assert perf_hub._closed is True
            assert external_fio.is_closed is False
        finally:
            asyncio.run(external_fio.aclose())

        # Case 2: create_app-owned FileIoService is cleanly closed on TestClient exit.
        owned_app = create_app()
        owned_fio = owned_app.state.file_io_service
        with TestClient(owned_app) as client:
            assert client.get("/api/health").status_code == 200
            assert owned_fio.is_closed is False
        assert owned_fio.is_closed is True
    finally:
        ConfigRegistry.reset()
