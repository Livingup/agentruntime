from __future__ import annotations

import asyncio
import os
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from agent_runtime.agent.agent_runtime_service import AgentRuntimeService
from agent_runtime.agent.infrastructure.in_memory_agent_runtime_repository import InMemoryAgentRuntimeRepository
from agent_runtime.llm_http_trace.config import LlmHttpTraceConfig
from agent_runtime.llm_http_trace.infrastructure.sqlite_llm_http_trace_repository import SqliteLlmHttpTraceRepository
from agent_runtime.llm_http_trace.models import LlmHttpTraceRecord
from agent_runtime.llm_http_trace.north_gateway.llm_http_trace_rest_adapter import create_llm_http_trace_router
from agent_runtime.llm_http_trace.service import LlmHttpTraceService
from agent_runtime.logs_management.config import LogsRetentionConfig
from agent_runtime.logs_management.north_gateway.logs_management_rest_adapter import create_logs_management_router
from agent_runtime.logs_management.service import (
    CATEGORY_AGENT_EXECUTION_LOOP_LOG,
    CATEGORY_AGENT_TRACE_MARKDOWN,
    CATEGORY_CHAT_BUBBLES,
    CATEGORY_COMMUNICATION_MESSAGES,
    CATEGORY_CONTEXT_COMPRESSION_ARCHIVE,
    CATEGORY_CONVERSATIONS,
    CATEGORY_FOCUS_CONTEXT,
    CATEGORY_LLM_HTTP_TRACE,
    CATEGORY_ORCHESTRATOR_LOGS,
    CATEGORY_TASK_ORCHESTRATION,
    CATEGORY_TERMINAL_HISTORY,
    GOVERNANCE_AUTO_DIAGNOSTIC_LOG,
    GOVERNANCE_AUTO_EXECUTION_STATE,
    GOVERNANCE_MANUAL_USER_HISTORY,
    LIFECYCLE_ARCHIVED_SCENES,
    LIFECYCLE_ENDED_TASKS,
    LogsManagementService,
    LogsStorePaths,
    ORPHAN_LOOP_LOG_GRACE_SECONDS,
    ORPHAN_TRACE_DIR_GRACE_SECONDS,
    _next_scheduled_local_datetime,
    _orchestrator_log_filename,
    _should_run_misfire_catchup,
 )


def _connect(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    return sqlite3.connect(str(path))


def _paths(tmp_path: Path) -> LogsStorePaths:
    return LogsStorePaths(
        agent_runtime_db=tmp_path / "agent-runtime" / "agent_runtime.db",
        scene_db=tmp_path / "scene" / "scene.db",
        communication_db=tmp_path / "communication" / "communication.db",
        chat_bubbles_db=tmp_path / "agent-runtime" / "chat_bubbles.db",
        llm_http_trace_db=tmp_path / "llm-http-traces" / "llm_http_traces.db",
        context_compression_dir=tmp_path / "context-compression",
        context_compression_db=tmp_path / "context-compression" / "context_compression.db",
        focus_context_db=tmp_path / "conversations" / "focus_context.db",
        terminal_db=tmp_path / "terminal" / "terminal.db",
        agent_traces_dir=tmp_path / "agent-traces",
    )


def _seed_lifecycle(paths: LogsStorePaths) -> None:
    with _connect(paths.agent_runtime_db) as conn:
        conn.execute("CREATE TABLE agent_tasks (task_id TEXT PRIMARY KEY, status TEXT NOT NULL, scene_id TEXT)")
        conn.executemany(
            "INSERT INTO agent_tasks (task_id, status, scene_id) VALUES (?, ?, ?)",
            [
                ("task-completed", "completed", "scene-active"),
                ("task-cancelled", "cancelled", "scene-active"),
                ("task-active", "unfinished", "scene-active"),
                ("task-archived-scene", "unfinished", "scene-archived"),
            ],
        )
    with _connect(paths.scene_db) as conn:
        conn.execute("CREATE TABLE scenes (scene_id TEXT PRIMARY KEY, status TEXT NOT NULL)")
        conn.executemany(
            "INSERT INTO scenes (scene_id, status) VALUES (?, ?)",
            [("scene-active", "active"), ("scene-archived", "archived")],
        )


def _seed_logs(paths: LogsStorePaths) -> None:
    with _connect(paths.chat_bubbles_db) as conn:
        conn.execute("CREATE TABLE chat_bubble_messages (bubble_id TEXT PRIMARY KEY, task_id TEXT, scene_id TEXT)")
        conn.executemany(
            "INSERT INTO chat_bubble_messages (bubble_id, task_id, scene_id) VALUES (?, ?, ?)",
            [
                ("bubble-ended", "task-completed", "scene-active"),
                ("bubble-cancelled", "task-cancelled", "scene-active"),
                ("bubble-active", "task-active", "scene-active"),
                ("bubble-archived-scene", None, "scene-archived"),
            ],
        )
    with _connect(paths.communication_db) as conn:
        conn.execute("CREATE TABLE communication_messages (message_id TEXT PRIMARY KEY, stream_id TEXT NOT NULL, metadata TEXT NOT NULL)")
        conn.executemany(
            "INSERT INTO communication_messages (message_id, stream_id, metadata) VALUES (?, ?, ?)",
            [
                ("message-ended", "stream-scene-scene-active", '{"task_id":"task-completed"}'),
                ("message-cancelled", "stream-scene-scene-active", '{"task_id":"task-cancelled"}'),
                ("message-active", "stream-scene-scene-active", '{"task_id":"task-active"}'),
                ("message-archived-scene", "stream-scene-scene-archived", '{}'),
            ],
        )
    with _connect(paths.llm_http_trace_db) as conn:
        conn.execute("CREATE TABLE llm_http_traces (llm_request_id TEXT PRIMARY KEY, task_id TEXT)")
        conn.executemany(
            "INSERT INTO llm_http_traces (llm_request_id, task_id) VALUES (?, ?)",
            [
                ("trace-ended", "task-completed"),
                ("trace-cancelled", "task-cancelled"),
                ("trace-active", "task-active"),
                ("trace-archived-scene", "task-archived-scene"),
                ("trace-unlinked", None),
            ],
        )
    paths.context_compression_dir.mkdir(parents=True, exist_ok=True)
    summaries = paths.context_compression_dir / "summaries"
    snapshots = paths.context_compression_dir / "snapshots"
    summaries.mkdir(parents=True, exist_ok=True)
    snapshots.mkdir(parents=True, exist_ok=True)
    summary_ended = summaries / "job-ended.md"
    snapshot_ended = snapshots / "job-ended-before.jsonl"
    summary_active = summaries / "job-active.md"
    summary_ended.write_text("ended", encoding="utf-8")
    snapshot_ended.write_text("snapshot", encoding="utf-8")
    summary_active.write_text("active", encoding="utf-8")
    with _connect(paths.context_compression_db) as conn:
        conn.execute(
            """
            CREATE TABLE context_compression_jobs (
                job_id TEXT PRIMARY KEY,
                task_id TEXT NOT NULL,
                final_summary_path TEXT,
                before_messages_snapshot_path TEXT,
                after_messages_snapshot_path TEXT
            )
            """
        )
        conn.executemany(
            "INSERT INTO context_compression_jobs (job_id, task_id, final_summary_path, before_messages_snapshot_path, after_messages_snapshot_path) VALUES (?, ?, ?, ?, ?)",
            [
                ("job-ended", "task-completed", str(summary_ended), str(snapshot_ended), None),
                ("job-active", "task-active", str(summary_active), None, None),
            ],
        )
    with _connect(paths.terminal_db) as conn:
        conn.execute("CREATE TABLE terminals (terminal_id TEXT PRIMARY KEY, owner_type TEXT NOT NULL, owner_id TEXT NOT NULL, metadata_json TEXT NOT NULL)")
        conn.executemany(
            "INSERT INTO terminals (terminal_id, owner_type, owner_id, metadata_json) VALUES (?, ?, ?, ?)",
            [
                ("terminal-ended", "task", "task-completed", '{}'),
                ("terminal-active", "task", "task-active", '{}'),
                ("terminal-archived-scene", "scene", "scene-archived", '{}'),
            ],
        )


def _service(paths: LogsStorePaths) -> LogsManagementService:
    return LogsManagementService(paths_accessor=lambda: paths)


def _wait_for_cleanup_job(client: TestClient, job_id: str) -> dict:
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        response = client.get(f"/api/logs/cleanup/jobs/{job_id}")
        assert response.status_code == 200
        payload = response.json()
        if payload["status"] not in {"queued", "running"}:
            return payload
        time.sleep(0.05)
    raise AssertionError(f"日志清理任务未在预期时间内完成: {job_id}")


def test_manual_cleanup_deletes_only_selected_lifecycle_and_categories(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    _seed_lifecycle(paths)
    _seed_logs(paths)
    service = _service(paths)

    request = {
        "lifecycle_filters": [LIFECYCLE_ENDED_TASKS],
        "categories": [
            CATEGORY_COMMUNICATION_MESSAGES,
            CATEGORY_CHAT_BUBBLES,
            CATEGORY_LLM_HTTP_TRACE,
            CATEGORY_CONTEXT_COMPRESSION_ARCHIVE,
            CATEGORY_TERMINAL_HISTORY,
        ],
    }
    preview = service.preview_cleanup(**request)

    assert preview["total_matched_count"] == 6
    assert {item["category"]: item["matched_count"] for item in preview["category_results"]} == {
        CATEGORY_COMMUNICATION_MESSAGES: 2,
        CATEGORY_CHAT_BUBBLES: 2,
        CATEGORY_LLM_HTTP_TRACE: 0,
        CATEGORY_CONTEXT_COMPRESSION_ARCHIVE: 1,
        CATEGORY_TERMINAL_HISTORY: 1,
    }

    result = service.execute_cleanup(**request)
    assert result["total_deleted_count"] == preview["total_matched_count"]

    with _connect(paths.communication_db) as conn:
        remaining = {row[0] for row in conn.execute("SELECT message_id FROM communication_messages").fetchall()}
        assert remaining == {"message-active", "message-archived-scene"}
    with _connect(paths.chat_bubbles_db) as conn:
        remaining = {row[0] for row in conn.execute("SELECT bubble_id FROM chat_bubble_messages").fetchall()}
        assert remaining == {"bubble-active", "bubble-archived-scene"}
    with _connect(paths.llm_http_trace_db) as conn:
        remaining = {row[0] for row in conn.execute("SELECT llm_request_id FROM llm_http_traces").fetchall()}
        assert remaining == {"trace-ended", "trace-cancelled", "trace-active", "trace-archived-scene", "trace-unlinked"}
    with _connect(paths.context_compression_db) as conn:
        remaining = {row[0] for row in conn.execute("SELECT job_id FROM context_compression_jobs").fetchall()}
        assert remaining == {"job-active"}
    assert not (paths.context_compression_dir / "summaries" / "job-ended.md").exists()
    assert not (paths.context_compression_dir / "snapshots" / "job-ended-before.jsonl").exists()
    assert (paths.context_compression_dir / "summaries" / "job-active.md").exists()
    with _connect(paths.terminal_db) as conn:
        remaining = {row[0] for row in conn.execute("SELECT terminal_id FROM terminals").fetchall()}
        assert remaining == {"terminal-active", "terminal-archived-scene"}


def test_archived_scene_cleanup_matches_scene_scope_and_derives_scene_tasks(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    _seed_lifecycle(paths)
    _seed_logs(paths)
    service = _service(paths)

    result = service.execute_cleanup(
        lifecycle_filters=[LIFECYCLE_ARCHIVED_SCENES],
        categories=[CATEGORY_COMMUNICATION_MESSAGES, CATEGORY_CHAT_BUBBLES, CATEGORY_LLM_HTTP_TRACE, CATEGORY_TERMINAL_HISTORY],
    )

    assert result["scope"] == {"task_count": 1, "scene_count": 1}
    assert {item["category"]: item["deleted_count"] for item in result["category_results"]} == {
        CATEGORY_COMMUNICATION_MESSAGES: 1,
        CATEGORY_CHAT_BUBBLES: 1,
        CATEGORY_LLM_HTTP_TRACE: 0,
        CATEGORY_TERMINAL_HISTORY: 1,
    }
    with _connect(paths.communication_db) as conn:
        remaining = {row[0] for row in conn.execute("SELECT message_id FROM communication_messages").fetchall()}
        assert "message-archived-scene" not in remaining
        assert "message-active" in remaining
    with _connect(paths.llm_http_trace_db) as conn:
        remaining = {row[0] for row in conn.execute("SELECT llm_request_id FROM llm_http_traces").fetchall()}
        assert "trace-archived-scene" in remaining
        assert "trace-unlinked" in remaining


def test_cleanup_with_multiple_lifecycle_filters_uses_lifecycle_union(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    _seed_lifecycle(paths)
    _seed_logs(paths)

    with _connect(paths.agent_runtime_db) as conn:
        conn.execute(
            "INSERT INTO agent_tasks (task_id, status, scene_id) VALUES (?, ?, ?)",
            ("task-ended-archived-scene", "completed", "scene-archived"),
        )
    with _connect(paths.communication_db) as conn:
        conn.execute(
            "INSERT INTO communication_messages (message_id, stream_id, metadata) VALUES (?, ?, ?)",
            ("message-ended-archived-scene", "stream-scene-scene-archived", '{"task_id":"task-ended-archived-scene"}'),
        )
    with _connect(paths.chat_bubbles_db) as conn:
        conn.execute(
            "INSERT INTO chat_bubble_messages (bubble_id, task_id, scene_id) VALUES (?, ?, ?)",
            ("bubble-ended-archived-scene", "task-ended-archived-scene", "scene-archived"),
        )
    with _connect(paths.llm_http_trace_db) as conn:
        conn.execute(
            "INSERT INTO llm_http_traces (llm_request_id, task_id) VALUES (?, ?)",
            ("trace-ended-archived-scene", "task-ended-archived-scene"),
        )
    with _connect(paths.terminal_db) as conn:
        conn.execute(
            "INSERT INTO terminals (terminal_id, owner_type, owner_id, metadata_json) VALUES (?, ?, ?, ?)",
            ("terminal-ended-archived-scene", "task", "task-ended-archived-scene", '{}'),
        )

    service = _service(paths)
    result = service.execute_cleanup(
        lifecycle_filters=[LIFECYCLE_ENDED_TASKS, LIFECYCLE_ARCHIVED_SCENES],
        categories=[CATEGORY_COMMUNICATION_MESSAGES, CATEGORY_CHAT_BUBBLES, CATEGORY_LLM_HTTP_TRACE, CATEGORY_TERMINAL_HISTORY],
    )

    assert result["scope"] == {"task_count": 4, "scene_count": 1}
    assert {item["category"]: item["deleted_count"] for item in result["category_results"]} == {
        CATEGORY_COMMUNICATION_MESSAGES: 4,
        CATEGORY_CHAT_BUBBLES: 4,
        CATEGORY_LLM_HTTP_TRACE: 0,
        CATEGORY_TERMINAL_HISTORY: 3,
    }
    with _connect(paths.communication_db) as conn:
        remaining = {row[0] for row in conn.execute("SELECT message_id FROM communication_messages").fetchall()}
        assert remaining == {"message-active"}
    with _connect(paths.chat_bubbles_db) as conn:
        remaining = {row[0] for row in conn.execute("SELECT bubble_id FROM chat_bubble_messages").fetchall()}
        assert remaining == {"bubble-active"}
    with _connect(paths.llm_http_trace_db) as conn:
        remaining = {row[0] for row in conn.execute("SELECT llm_request_id FROM llm_http_traces").fetchall()}
        assert remaining == {"trace-active", "trace-unlinked", "trace-ended", "trace-cancelled",
                             "trace-archived-scene", "trace-ended-archived-scene"}
    with _connect(paths.terminal_db) as conn:
        remaining = {row[0] for row in conn.execute("SELECT terminal_id FROM terminals").fetchall()}
        assert remaining == {"terminal-active"}


def test_logs_workspace_rest_contracts_preserve_trace_lookup_and_cleanup_flow(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    _seed_lifecycle(paths)
    _seed_logs(paths)
    with _connect(paths.llm_http_trace_db) as conn:
        conn.execute("DROP TABLE llm_http_traces")

    trace_repository = SqliteLlmHttpTraceRepository(lambda: str(paths.llm_http_trace_db.parent))
    now = datetime.now(timezone.utc)
    trace_repository.save_completed(
        LlmHttpTraceRecord(
            llm_request_id="trace-contract",
            llm_call_id="call-contract",
            conversation_id=None,
            task_id="task-completed",
            instance_id=None,
            trace_id=None,
            provider_id="provider",
            binding_id=None,
            model_id="model",
            model_alias=None,
            api_format="openai",
            candidate_index=None,
            api_key_index=None,
            retry_index=None,
            attempt_count=1,
            status="completed",
            method="POST",
            url="https://example.invalid/v1/chat/completions",
            request_headers={},
            request_body_text="{}",
            request_body_bytes=2,
            request_body_truncated=False,
            status_code=200,
            response_headers={},
            response_body_text="{}",
            response_body_bytes=2,
            response_body_truncated=False,
            response_content_type="application/json",
            is_stream=False,
            sse_event_count=None,
            error_type=None,
            error_message=None,
            started_at=now,
            completed_at=now,
            duration_ms=1,
            raw_request_text=None,
            raw_response_text=None,
        )
    )
    trace_repository.close()

    logs_service = _service(paths)
    app = FastAPI()
    app.include_router(create_logs_management_router(logs_service), prefix="/api/logs")
    app.include_router(
        create_llm_http_trace_router(
            LlmHttpTraceService(
                SqliteLlmHttpTraceRepository(lambda: str(paths.llm_http_trace_db.parent)),
                LlmHttpTraceConfig(enabled=True, data_dir=str(paths.llm_http_trace_db.parent)),
            )
        ),
        prefix="/api/llm-http-traces",
    )
    try:
        with TestClient(app) as client:
            overview = client.get("/api/logs/overview")
            assert overview.status_code == 200
            overview_json = overview.json()
            assert {item["store_id"] for item in overview_json["items"]} == {
                CATEGORY_COMMUNICATION_MESSAGES,
                CATEGORY_CHAT_BUBBLES,
                CATEGORY_CONVERSATIONS,
                CATEGORY_LLM_HTTP_TRACE,
                CATEGORY_CONTEXT_COMPRESSION_ARCHIVE,
                CATEGORY_FOCUS_CONTEXT,
                CATEGORY_TASK_ORCHESTRATION,
                CATEGORY_TERMINAL_HISTORY,
                CATEGORY_AGENT_TRACE_MARKDOWN,
                CATEGORY_AGENT_EXECUTION_LOOP_LOG,
                CATEGORY_ORCHESTRATOR_LOGS,
            }
            by_id = {item["store_id"]: item for item in overview_json["items"]}
            assert by_id[CATEGORY_CHAT_BUBBLES]["governance_group"] == GOVERNANCE_MANUAL_USER_HISTORY
            assert by_id[CATEGORY_CONVERSATIONS]["governance_group"] == GOVERNANCE_AUTO_EXECUTION_STATE
            assert by_id[CATEGORY_TASK_ORCHESTRATION]["governance_group"] == GOVERNANCE_AUTO_EXECUTION_STATE
            assert by_id[CATEGORY_AGENT_TRACE_MARKDOWN]["governance_group"] == GOVERNANCE_AUTO_DIAGNOSTIC_LOG
            assert by_id[CATEGORY_ORCHESTRATOR_LOGS]["governance_group"] == GOVERNANCE_AUTO_DIAGNOSTIC_LOG
            assert overview_json["automation"]["schedule_time"] == "04:00"
            assert overview_json["total_size_bytes"] > 0

            caps = client.get("/api/logs/capabilities")
            assert caps.status_code == 200
            assert caps.json()["manual_cleanup_categories"] == [CATEGORY_CHAT_BUBBLES]

            trace = client.get("/api/llm-http-traces/trace-contract")
            assert trace.status_code == 200
            assert trace.json()["llm_request_id"] == "trace-contract"

            for auto_cat in (
                CATEGORY_COMMUNICATION_MESSAGES,
                CATEGORY_CONVERSATIONS,
                CATEGORY_FOCUS_CONTEXT,
                CATEGORY_TASK_ORCHESTRATION,
                CATEGORY_TERMINAL_HISTORY,
                CATEGORY_AGENT_TRACE_MARKDOWN,
                CATEGORY_AGENT_EXECUTION_LOOP_LOG,
                CATEGORY_ORCHESTRATOR_LOGS,
            ):
                rejected = client.post(
                    "/api/logs/cleanup/jobs",
                    json={
                        "mode": "preview",
                        "lifecycle_filters": [LIFECYCLE_ENDED_TASKS],
                        "categories": [auto_cat],
                    },
                )
                assert rejected.status_code == 400

            request = {
                "lifecycle_filters": [LIFECYCLE_ENDED_TASKS],
                "categories": [CATEGORY_CHAT_BUBBLES],
            }
            preview_job = client.post("/api/logs/cleanup/jobs", json={"mode": "preview", **request})
            assert preview_job.status_code == 202
            preview_jobs = client.get("/api/logs/cleanup/jobs?active_only=true")
            assert preview_jobs.status_code == 200
            assert preview_jobs.json()["items"] == []
            preview = _wait_for_cleanup_job(client, preview_job.json()["job_id"])
            assert preview["status"] == "succeeded"
            assert preview["result"]["total_matched_count"] == 2
            execute_job = client.post("/api/logs/cleanup/jobs", json={"mode": "execute", **request})
            assert execute_job.status_code == 202
            execute_jobs = client.get("/api/logs/cleanup/jobs?active_only=true")
            assert execute_jobs.status_code == 200
            assert execute_jobs.json()["active_count"] == 1
            assert execute_jobs.json()["items"][0]["job_id"] == execute_job.json()["job_id"]
            assert execute_jobs.json()["items"][0]["mode"] == "execute"
            execute = _wait_for_cleanup_job(client, execute_job.json()["job_id"])
            assert execute["status"] == "succeeded"
            assert execute["result"]["total_deleted_count"] == 2
            completed_execute_jobs = client.get("/api/logs/cleanup/jobs?active_only=true")
            assert completed_execute_jobs.status_code == 200
            assert completed_execute_jobs.json()["items"] == []
            assert "未完成" in completed_execute_jobs.json()["retention_note"]
            kept_trace = client.get("/api/llm-http-traces/trace-contract")
            assert kept_trace.status_code == 200
            assert kept_trace.json() == trace.json()
    finally:
        logs_service.close(wait=True)


def _seed_agent_traces(paths: LogsStorePaths) -> None:
    traces = paths.agent_traces_dir
    for task_id in ("task-completed", "task-cancelled", "task-active", "task-archived-scene"):
        task_dir = traces / task_id
        task_dir.mkdir(parents=True, exist_ok=True)
        (task_dir / "trace.md").write_text(f"trace for {task_id}", encoding="utf-8")
    loop_dir = traces / "agent-execution-loop"
    loop_dir.mkdir(parents=True, exist_ok=True)
    (loop_dir / "instance-ended.log").write_text("ended", encoding="utf-8")
    (loop_dir / "instance-active.log").write_text("active", encoding="utf-8")
    (loop_dir / "instance-archived-scene.log").write_text("archived", encoding="utf-8")
    (loop_dir / "orphan-new.log").write_text("new orphan", encoding="utf-8")
    with _connect(paths.agent_runtime_db) as conn:
        conn.execute("CREATE TABLE agent_instances (instance_id TEXT PRIMARY KEY, task_id TEXT)")
        conn.executemany(
            "INSERT INTO agent_instances (instance_id, task_id) VALUES (?, ?)",
            [
                ("instance-ended", "task-completed"),
                ("instance-active", "task-active"),
                ("instance-archived-scene", "task-archived-scene"),
            ],
        )


def _seed_aged_orphan_loop_log(paths: LogsStorePaths) -> Path:
    orphan = paths.agent_traces_dir / "agent-execution-loop" / "orphan-old.log"
    orphan.write_text("aged orphan", encoding="utf-8")
    aged = time.time() - ORPHAN_LOOP_LOG_GRACE_SECONDS - 3600
    os.utime(orphan, (aged, aged))
    return orphan


def test_new_file_categories_preview_matches_without_deleting(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    _seed_lifecycle(paths)
    _seed_agent_traces(paths)
    orphan_old = _seed_aged_orphan_loop_log(paths)
    service = _service(paths)

    preview = service.preview_cleanup(
        lifecycle_filters=[LIFECYCLE_ENDED_TASKS],
        categories=[CATEGORY_AGENT_TRACE_MARKDOWN, CATEGORY_AGENT_EXECUTION_LOOP_LOG],
    )

    assert {item["category"]: item["matched_count"] for item in preview["category_results"]} == {
        CATEGORY_AGENT_TRACE_MARKDOWN: 2,
        CATEGORY_AGENT_EXECUTION_LOOP_LOG: 2,
    }
    assert preview["total_deleted_count"] == 0
    assert (paths.agent_traces_dir / "task-completed" / "trace.md").exists()
    assert (paths.agent_traces_dir / "task-active" / "trace.md").exists()
    assert (paths.agent_traces_dir / "agent-execution-loop" / "instance-ended.log").exists()
    assert orphan_old.exists()


def test_agent_trace_markdown_execute_deletes_only_ended_task_dirs(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    _seed_lifecycle(paths)
    _seed_agent_traces(paths)
    service = _service(paths)

    result = service.execute_cleanup(
        lifecycle_filters=[LIFECYCLE_ENDED_TASKS],
        categories=[CATEGORY_AGENT_TRACE_MARKDOWN],
    )

    assert result["total_deleted_count"] == 2
    assert not (paths.agent_traces_dir / "task-completed").exists()
    assert not (paths.agent_traces_dir / "task-cancelled").exists()
    assert (paths.agent_traces_dir / "task-active" / "trace.md").exists()
    assert (paths.agent_traces_dir / "task-archived-scene" / "trace.md").exists()
    loop_dir = paths.agent_traces_dir / "agent-execution-loop"
    assert (loop_dir / "instance-ended.log").exists()
    assert (loop_dir / "instance-active.log").exists()


def test_execution_loop_log_execute_deletes_scope_and_aged_orphans_only(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    _seed_lifecycle(paths)
    _seed_agent_traces(paths)
    orphan_old = _seed_aged_orphan_loop_log(paths)
    service = _service(paths)

    result = service.execute_cleanup(
        lifecycle_filters=[LIFECYCLE_ENDED_TASKS],
        categories=[CATEGORY_AGENT_EXECUTION_LOOP_LOG],
    )

    assert result["total_deleted_count"] == 2
    loop_dir = paths.agent_traces_dir / "agent-execution-loop"
    assert not (loop_dir / "instance-ended.log").exists()
    assert not orphan_old.exists()
    # instance 行仍存在但 task 不在清理范围：文件必须保留。
    assert (loop_dir / "instance-archived-scene.log").exists()
    # 活跃任务实例与宽限窗内的孤儿：文件必须保留。
    assert (loop_dir / "instance-active.log").exists()
    assert (loop_dir / "orphan-new.log").exists()
    # loop 类别不得触碰 task 目录。
    assert (paths.agent_traces_dir / "task-completed" / "trace.md").exists()
    assert (paths.agent_traces_dir / "task-active" / "trace.md").exists()


def test_execution_loop_log_orphan_sweep_disabled_without_instances_table(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    _seed_lifecycle(paths)
    _seed_agent_traces(paths)
    orphan_old = _seed_aged_orphan_loop_log(paths)
    with _connect(paths.agent_runtime_db) as conn:
        conn.execute("DROP TABLE agent_instances")
    service = _service(paths)

    result = service.execute_cleanup(
        lifecycle_filters=[LIFECYCLE_ENDED_TASKS],
        categories=[CATEGORY_AGENT_EXECUTION_LOOP_LOG],
    )

    assert result["total_deleted_count"] == 0
    loop_dir = paths.agent_traces_dir / "agent-execution-loop"
    assert (loop_dir / "instance-ended.log").exists()
    assert orphan_old.exists()


def test_agent_trace_markdown_symlink_escape_rejected(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    _seed_lifecycle(paths)
    outside_dir = tmp_path / "outside"
    outside_dir.mkdir(parents=True, exist_ok=True)
    outside_file = outside_dir / "secret.md"
    outside_file.write_text("outside", encoding="utf-8")
    traces = paths.agent_traces_dir
    traces.mkdir(parents=True, exist_ok=True)
    try:
        os.symlink(outside_dir, traces / "task-completed", target_is_directory=True)
    except OSError:
        pytest.skip("当前环境无法创建符号链接，跳过越界用例")
    service = _service(paths)

    result = service.execute_cleanup(
        lifecycle_filters=[LIFECYCLE_ENDED_TASKS],
        categories=[CATEGORY_AGENT_TRACE_MARKDOWN],
    )

    assert result["total_deleted_count"] == 0
    assert outside_file.exists()


def test_file_only_categories_do_not_participate_in_space_release(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    _seed_lifecycle(paths)
    _seed_agent_traces(paths)
    service = _service(paths)

    result = service.execute_cleanup(
        lifecycle_filters=[LIFECYCLE_ENDED_TASKS],
        categories=[CATEGORY_AGENT_TRACE_MARKDOWN, CATEGORY_AGENT_EXECUTION_LOOP_LOG],
        space_release_mode="safe_physical_release",
    )

    assert result["total_deleted_count"] == 3
    assert result["space_release"]["stores"] == []
    assert result["space_release"]["eligible_store_count"] == 0
    assert result["space_release"]["status"] == "skipped_no_changes"


def _seed_focus_context(paths: LogsStorePaths) -> None:
    with _connect(paths.focus_context_db) as conn:
        conn.execute(
            """
            CREATE TABLE focus_jobs (
                created_order INTEGER PRIMARY KEY AUTOINCREMENT,
                job_id TEXT NOT NULL UNIQUE,
                conversation_id TEXT NOT NULL, problem_id TEXT NOT NULL, segment_id TEXT NOT NULL DEFAULT '',
                task_id TEXT NOT NULL, agent_instance_id TEXT NOT NULL, scene_id TEXT,
                status TEXT NOT NULL DEFAULT 'queued', attempt INTEGER NOT NULL DEFAULT 0, error TEXT
            )
            """
        )
        conn.execute("CREATE TABLE focus_snapshots (job_id TEXT PRIMARY KEY REFERENCES focus_jobs(job_id), payload TEXT NOT NULL)")
        conn.execute("CREATE TABLE focus_edit_log (seq INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL REFERENCES focus_jobs(job_id), attempt INTEGER NOT NULL, request_round INTEGER NOT NULL, tool_name TEXT NOT NULL, arguments TEXT NOT NULL, result TEXT NOT NULL)")
        conn.execute("CREATE TABLE focus_patches (patch_id TEXT PRIMARY KEY, job_id TEXT NOT NULL UNIQUE REFERENCES focus_jobs(job_id), status TEXT NOT NULL DEFAULT 'ready', payload TEXT NOT NULL, result_hashes TEXT NOT NULL)")
        conn.execute("CREATE TABLE focus_t2_edit_log (seq INTEGER PRIMARY KEY AUTOINCREMENT, t2_id TEXT NOT NULL, conversation_id TEXT NOT NULL, request_round INTEGER NOT NULL, tool_name TEXT NOT NULL, arguments TEXT NOT NULL, result TEXT NOT NULL)")
        rows = [
            # task-completed（终态任务）下的三个终态 job：应被清理。
            ("job-applied-done", "conv-1", "p-1", "", "task-completed", "inst-1", None, "applied"),
            ("job-failed-done", "conv-1", "p-2", "", "task-completed", "inst-1", None, "failed"),
            ("job-aborted-done", "conv-1", "p-3", "", "task-completed", "inst-1", None, "aborted"),
            # task-completed 下的活跃 job：必须保护。
            ("job-running-done", "conv-1", "p-4", "", "task-completed", "inst-1", None, "running"),
            ("job-queued-done", "conv-1", "p-5", "", "task-completed", "inst-1", None, "queued"),
            ("job-ready-done", "conv-1", "p-6", "", "task-completed", "inst-1", None, "ready"),
            # 终态 job 但 task-active 任务未结束：必须保护（task 终态门禁）。
            ("job-applied-active-task", "conv-2", "p-1", "", "task-active", "inst-2", None, "applied"),
        ]
        conn.executemany(
            "INSERT INTO focus_jobs (job_id, conversation_id, problem_id, segment_id, task_id, agent_instance_id, scene_id, status) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            rows,
        )
        conn.execute("INSERT INTO focus_snapshots VALUES ('job-applied-done', 'payload-1')")
        conn.execute("INSERT INTO focus_edit_log (job_id, attempt, request_round, tool_name, arguments, result) VALUES ('job-applied-done', 0, 1, 'focus', '{}', '{}')")
        conn.execute("INSERT INTO focus_patches (patch_id, job_id, status, payload, result_hashes) VALUES ('patch-1', 'job-applied-done', 'applied', '{}', '{}')")
        conn.execute("INSERT INTO focus_t2_edit_log (t2_id, conversation_id, request_round, tool_name, arguments, result) VALUES ('t2-1', 'conv-1', 1, 'edit', '{}', '{}')")


def test_focus_context_preview_does_not_delete(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    _seed_lifecycle(paths)
    _seed_focus_context(paths)
    service = _service(paths)

    result = service.preview_cleanup(
        lifecycle_filters=[LIFECYCLE_ENDED_TASKS],
        categories=[CATEGORY_FOCUS_CONTEXT],
    )

    assert result["total_matched_count"] == 3
    assert result["total_deleted_count"] == 0
    with _connect(paths.focus_context_db) as conn:
        assert conn.execute("SELECT COUNT(*) FROM focus_jobs").fetchone()[0] == 7
        assert conn.execute("SELECT COUNT(*) FROM focus_snapshots").fetchone()[0] == 1


def test_focus_context_execute_deletes_terminal_jobs_and_cascades(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    _seed_lifecycle(paths)
    _seed_focus_context(paths)
    service = _service(paths)

    result = service.execute_cleanup(
        lifecycle_filters=[LIFECYCLE_ENDED_TASKS],
        categories=[CATEGORY_FOCUS_CONTEXT],
    )

    assert result["total_deleted_count"] == 3
    with _connect(paths.focus_context_db) as conn:
        remaining_jobs = {row[0] for row in conn.execute("SELECT job_id FROM focus_jobs").fetchall()}
        assert remaining_jobs == {
            "job-running-done",
            "job-queued-done",
            "job-ready-done",
            "job-applied-active-task",
        }
        # 级联删除：终态 job 的快照/编辑日志/补丁链全部消失。
        assert conn.execute("SELECT COUNT(*) FROM focus_snapshots").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM focus_edit_log").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM focus_patches").fetchone()[0] == 0


def test_focus_context_in_overview_and_space_release(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    _seed_lifecycle(paths)
    _seed_focus_context(paths)
    service = _service(paths)

    overview = service.get_overview()
    focus_item = next(item for item in overview["items"] if item["store_id"] == CATEGORY_FOCUS_CONTEXT)
    assert focus_item["record_count"] == 7
    assert focus_item["available"] is True

    preview_release = service.preview_cleanup(
        lifecycle_filters=[LIFECYCLE_ENDED_TASKS],
        categories=[CATEGORY_FOCUS_CONTEXT],
        space_release_mode="safe_physical_release",
    )
    focus_store = next(
        item for item in preview_release["space_release"]["stores"] if item["store_id"] == CATEGORY_FOCUS_CONTEXT
    )
    assert focus_store["status"] == "preview_only"


def test_deferred_queue_grace_backfill_active_gate_and_conversations_cleanup(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    now_dt = datetime(2026, 12, 7, 4, 0, tzinfo=timezone.utc)
    now_ts = now_dt.timestamp()
    old_iso = datetime.fromtimestamp(now_ts - 48 * 3600, tz=timezone.utc).isoformat()
    recent_iso = datetime.fromtimestamp(now_ts - 2 * 3600, tz=timezone.utc).isoformat()

    with _connect(paths.agent_runtime_db) as conn:
        conn.execute(
            "CREATE TABLE agent_tasks (task_id TEXT PRIMARY KEY, status TEXT NOT NULL, scene_id TEXT, updated_at TEXT, completed_at TEXT)"
        )
        conn.execute("CREATE TABLE agent_instances (instance_id TEXT PRIMARY KEY, task_id TEXT)")
        conn.executemany(
            "INSERT INTO agent_tasks (task_id, status, scene_id, updated_at, completed_at) VALUES (?, ?, ?, ?, ?)",
            [
                ("task-enqueued-due", "completed", "scene-active", recent_iso, recent_iso),
                ("task-enqueued-grace", "completed", "scene-active", recent_iso, recent_iso),
                ("task-backfill-due", "completed", "scene-active", old_iso, old_iso),
                ("task-resumed-active", "unfinished", "scene-active", old_iso, None),
            ],
        )
    with _connect(paths.scene_db) as conn:
        conn.execute("CREATE TABLE scenes (scene_id TEXT PRIMARY KEY, status TEXT NOT NULL)")
        conn.execute("INSERT INTO scenes (scene_id, status) VALUES ('scene-active', 'active')")

    _seed_logs(paths)
    with _connect(paths.chat_bubbles_db) as conn:
        conn.execute(
            "INSERT INTO chat_bubble_messages (bubble_id, task_id, scene_id) VALUES (?, ?, ?)",
            ("bubble-must-stay", "task-enqueued-due", "scene-active"),
        )
    with _connect(paths.communication_db) as conn:
        conn.executemany(
            "INSERT INTO communication_messages (message_id, stream_id, metadata) VALUES (?, ?, ?)",
            [
                ("msg-due", "stream-scene-active", '{"task_id":"task-enqueued-due"}'),
                ("msg-grace", "stream-scene-active", '{"task_id":"task-enqueued-grace"}'),
                ("msg-resumed", "stream-scene-active", '{"task_id":"task-resumed-active"}'),
            ],
        )
    conv_dir = paths.resolved_conversations_dir
    msg_dir = conv_dir / "messages"
    log_dir = conv_dir / "messages_log"
    task_convs = [
        ("task-enqueued-due", "conv-due"),
        ("task-enqueued-grace", "conv-grace"),
        ("task-backfill-due", "conv-backfill"),
        ("task-resumed-active", "conv-resumed"),
    ]
    for tid, cid in task_convs:
        (msg_dir / tid).mkdir(parents=True, exist_ok=True)
        (log_dir / tid).mkdir(parents=True, exist_ok=True)
        (msg_dir / tid / f"{cid}.jsonl").write_text("{}\n", encoding="utf-8")
        (log_dir / tid / f"{cid}.jsonl").write_text("{}\n", encoding="utf-8")
    with _connect(paths.resolved_conversations_db) as conn:
        conn.execute("CREATE TABLE conversations (conversation_id TEXT PRIMARY KEY, task_id TEXT, scene_id TEXT)")
        conn.executemany(
            "INSERT INTO conversations (conversation_id, task_id, scene_id) VALUES (?, ?, ?)",
            [(cid, tid, "scene-active") for tid, cid in task_convs],
        )
    with _connect(paths.terminal_db) as conn:
        conn.execute("DROP TABLE IF EXISTS terminals")
        conn.execute("CREATE TABLE terminals (terminal_id TEXT PRIMARY KEY, owner_type TEXT NOT NULL, owner_id TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'active', metadata_json TEXT NOT NULL)")
        conn.executemany(
            "INSERT INTO terminals (terminal_id, owner_type, owner_id, status, metadata_json) VALUES (?, ?, ?, ?, ?)",
            [
                ("term-due", "task", "task-enqueued-due", "active", "{}"),
                ("term-tombstone", "task", "task-resumed-active", "deleted", "{}"),
                ("term-resumed-active", "task", "task-resumed-active", "active", "{}"),
            ],
        )

    async def run() -> None:
        retention_cfg = LogsRetentionConfig(
            enabled=True,
            schedule_hour=4,
            schedule_minute=0,
            execution_state_grace_seconds=24 * 3600,
        )
        service = LogsManagementService(
            paths_accessor=lambda: paths,
            retention_config_accessor=lambda: retention_cfg,
        )
        try:
            await service._deferred_store.aenqueue(
                "task", "task-enqueued-due", "task:completed", delete_after_at=now_ts - 60, now_ts=now_ts - 90000
            )
            await service._deferred_store.aenqueue(
                "task", "task-enqueued-grace", "task:completed", delete_after_at=now_ts + 3600, now_ts=now_ts - 3600
            )
            # Even if previously enqueued as completed, an unfinished/resumed task must NEVER be deleted.
            await service._deferred_store.aenqueue(
                "task", "task-resumed-active", "task:completed", delete_after_at=now_ts - 60, now_ts=now_ts - 90000
            )

            summary = await service.arun_scheduled_cleanup_pass(now=now_dt, record_run=True)
            assert summary["conversations_deleted"] == 2
            assert summary["conversation_files_deleted"] == 4
            assert summary["communication_messages_deleted"] >= 1
            assert summary["terminal_rows_deleted"] == 2  # term-due + term-tombstone

            overview = await service.aget_overview()
            assert overview["automation"]["last_run_status"] == "succeeded"
            # Only task-enqueued-grace stays pending in deferred queue
            assert overview["automation"]["pending_queue_count"] == 1
        finally:
            await service.aclose()

    asyncio.run(run())

    assert not (msg_dir / "task-enqueued-due").exists()
    assert not (log_dir / "task-enqueued-due").exists()
    assert not (msg_dir / "task-backfill-due").exists()
    assert (msg_dir / "task-enqueued-grace" / "conv-grace.jsonl").exists()
    assert (msg_dir / "task-resumed-active" / "conv-resumed.jsonl").exists()
    with _connect(paths.terminal_db) as conn:
        remaining_terms = {r[0] for r in conn.execute("SELECT terminal_id FROM terminals").fetchall()}
        assert remaining_terms == {"term-resumed-active"}
    with _connect(paths.chat_bubbles_db) as conn:
        remaining_bubbles = {r[0] for r in conn.execute("SELECT bubble_id FROM chat_bubble_messages").fetchall()}
        assert "bubble-must-stay" in remaining_bubbles


def test_agent_runtime_service_task_terminal_listener() -> None:
    events: list[tuple[str, str]] = []
    service = AgentRuntimeService(InMemoryAgentRuntimeRepository())
    remove = service.add_task_terminal_listener(lambda tid, st: events.append((tid, st)))

    task1, _ = service.create_task_with_root_agent_instance(
        task_id="t-sync-complete",
        thread_id="th-1",
        current_working_directory="D:/ws",
        agent_definition_id="def-1",
        llm_provider_id="prov-1",
        llm_model_binding_id="mod-1",
    )
    service.complete_task(task1.task_id)

    task2, _ = service.create_task_with_root_agent_instance(
        task_id="t-sync-fail",
        thread_id="th-2",
        current_working_directory="D:/ws",
        agent_definition_id="def-1",
        llm_provider_id="prov-1",
        llm_model_binding_id="mod-1",
    )
    service.fail_task(task2.task_id, "boom")

    task3, root3 = service.create_task_with_root_agent_instance(
        task_id="t-scene-async",
        thread_id="th-3",
        current_working_directory="D:/ws",
        agent_definition_id="def-1",
        llm_provider_id="prov-1",
        llm_model_binding_id="mod-1",
        scene_id="scene-1",
    )

    async def _run_async() -> None:
        await service.acomplete_scene_task_and_reset_root_agent_instance(task3.task_id, root3.instance_id)

    asyncio.run(_run_async())

    assert ("t-sync-complete", "completed") in events
    assert ("t-sync-fail", "failed") in events
    assert ("t-scene-async", "completed") in events

    remove()
    events.clear()
    task4, _ = service.create_task_with_root_agent_instance(
        task_id="t-after-remove",
        thread_id="th-4",
        current_working_directory="D:/ws",
        agent_definition_id="def-1",
        llm_provider_id="prov-1",
        llm_model_binding_id="mod-1",
    )
    service.complete_task(task4.task_id)
    assert events == []


def test_terminal_service_delete_notifies_callback() -> None:
    from agent_runtime.terminal.terminal import TerminalInstance
    from agent_runtime.terminal.terminal_service import TerminalRuntimeScope, TerminalRuntimeScopeResolver, TerminalService

    class _StubRepo:
        def __init__(self) -> None:
            self.terms: dict[str, TerminalInstance] = {}
        def save_terminal(self, t: TerminalInstance) -> TerminalInstance:
            self.terms[t.terminal_id] = t
            return t
        def delete_terminal_data(self, terminal_id: str) -> int:
            return 0
        def get_terminal(self, terminal_id: str) -> TerminalInstance | None:
            return self.terms.get(terminal_id)
        def list_terminals_by_task_id(self, task_id: str, *, include_deleted: bool = False):
            return [t for t in self.terms.values() if t.metadata.get("task_id") == task_id]

    class _StubProc:
        async def terminate_terminal(self, terminal_id: str) -> None:
            return None
        async def shutdown(self) -> None:
            return None

    repo = _StubRepo()
    repo.save_terminal(
        TerminalInstance(
            terminal_id="term-del-1",
            owner_type="scene",
            owner_id="scene-1",
            cwd="D:/ws",
            shell="powershell",
            metadata={"task_id": "task-1"},
        )
    )
    deleted_ids: list[str] = []
    service = TerminalService(
        repository=repo,
        process_manager=_StubProc(),
        scope_resolver=TerminalRuntimeScopeResolver(),
        on_terminal_deleted=deleted_ids.append,
    )
    scope = TerminalRuntimeScope(owner_type="scene", owner_id="scene-1", default_cwd="D:/ws", task_id="task-1")

    async def _run() -> None:
        await service.delete_terminal(scope, "term-del-1")
        await service.shutdown()

    asyncio.run(_run())
    assert deleted_ids == ["term-del-1"]


def test_scheduler_next_run_and_misfire_catchup_math() -> None:
    tz = timezone.utc
    before_four = datetime(2026, 12, 7, 3, 30, tzinfo=tz)
    after_four = datetime(2026, 12, 7, 4, 15, tzinfo=tz)

    assert _next_scheduled_local_datetime(before_four, 4, 0) == datetime(2026, 12, 7, 4, 0, tzinfo=tz)
    assert _next_scheduled_local_datetime(after_four, 4, 0) == datetime(2026, 12, 8, 4, 0, tzinfo=tz)

    assert _should_run_misfire_catchup(before_four, None, 4, 0) is False
    assert _should_run_misfire_catchup(after_four, None, 4, 0) is True
    assert _should_run_misfire_catchup(after_four, "2026-12-07", 4, 0) is False
    assert _should_run_misfire_catchup(after_four, "2026-12-06", 4, 0) is True
    # Before 04:00 today, but missed yesterday's run: catch up!
    assert _should_run_misfire_catchup(before_four, "2026-12-05", 4, 0) is True


def test_diagnostic_dual_watermark_and_age_pruning(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    _seed_lifecycle(paths)
    with _connect(paths.agent_runtime_db) as conn:
        conn.execute("CREATE TABLE agent_instances (instance_id TEXT PRIMARY KEY, task_id TEXT)")
        conn.executemany(
            "INSERT INTO agent_instances (instance_id, task_id) VALUES (?, ?)",
            [
                ("inst-end-1", "task-completed"),
                ("inst-end-2", "task-cancelled"),
                ("inst-active", "task-active"),
            ],
        )

    now_ts = time.time()
    # Two ended trace dirs (100B each) and one active trace dir (500B).
    # High watermark=150, low=80 -> oldest ended dir must be pruned, active dir protected!
    traces = paths.agent_traces_dir
    for name, age_s, size in (
        ("task-completed", 3600, 100),
        ("task-cancelled", 60, 100),
        ("task-active", 30 * 86400, 500),
    ):
        d = traces / name
        d.mkdir(parents=True, exist_ok=True)
        f = d / "trace.md"
        f.write_bytes(b"x" * size)
        ts = now_ts - age_s
        os.utime(f, (ts, ts))
        os.utime(d, (ts, ts))

    loop_dir = traces / "agent-execution-loop"
    loop_dir.mkdir(parents=True, exist_ok=True)
    for name, age_s, size in (
        ("inst-end-1.log", 20 * 86400, 50),  # over 14d age limit -> pruned
        ("inst-end-2.log", 60, 50),
        ("inst-active.log", 20 * 86400, 500),  # active -> protected even over 14d
    ):
        lf = loop_dir / name
        lf.write_bytes(b"y" * size)
        ts = now_ts - age_s
        os.utime(lf, (ts, ts))

    retention_cfg = LogsRetentionConfig(
        agent_trace_retention_days=14,
        agent_trace_high_watermark_bytes=150,
        agent_trace_low_watermark_bytes=80,
        loop_log_retention_days=14,
        loop_log_high_watermark_bytes=10_000,
        loop_log_low_watermark_bytes=5_000,
    )
    service = LogsManagementService(
        paths_accessor=lambda: paths,
        retention_config_accessor=lambda: retention_cfg,
    )

    async def _run() -> dict[str, int]:
        try:
            summary = await service.arun_scheduled_cleanup_pass(record_run=False)
            return summary
        finally:
            await service.aclose()

    summary = asyncio.run(_run())
    assert summary["agent_trace_files_deleted"] >= 1
    assert summary["loop_log_files_deleted"] == 1
    assert (traces / "task-active" / "trace.md").exists()
    assert not (loop_dir / "inst-end-1.log").exists()
    assert (loop_dir / "inst-end-2.log").exists()
    assert (loop_dir / "inst-active.log").exists()


def test_task_orchestration_and_orchestrator_logs_cleanup_and_dual_watermark(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    now_dt = datetime(2026, 12, 7, 4, 0, tzinfo=timezone.utc)
    now_ts = now_dt.timestamp()
    old_iso = datetime.fromtimestamp(now_ts - 48 * 3600, tz=timezone.utc).isoformat()
    recent_iso = datetime.fromtimestamp(now_ts - 2 * 3600, tz=timezone.utc).isoformat()
    long_ended_id = "TaskWithUpperAndSpecial:" + ("x" * 130)

    with _connect(paths.agent_runtime_db) as conn:
        conn.execute(
            "CREATE TABLE agent_tasks (task_id TEXT PRIMARY KEY, status TEXT NOT NULL, scene_id TEXT, updated_at TEXT, completed_at TEXT)"
        )
        conn.execute("CREATE TABLE agent_instances (instance_id TEXT PRIMARY KEY, task_id TEXT)")
        conn.executemany(
            "INSERT INTO agent_tasks (task_id, status, scene_id, updated_at, completed_at) VALUES (?, ?, ?, ?, ?)",
            [
                ("task-completed", "completed", "scene-1", old_iso, old_iso),
                ("task-cancelled", "cancelled", "scene-1", recent_iso, recent_iso),
                (long_ended_id, "completed", "scene-1", old_iso, old_iso),
                ("task-active", "unfinished", "scene-1", old_iso, None),
            ],
        )

    orch_db = paths.resolved_task_orchestration_db
    with _connect(orch_db) as conn:
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("CREATE TABLE task_charters (task_id TEXT PRIMARY KEY, goal TEXT NOT NULL)")
        conn.execute("CREATE TABLE task_tracks (task_id TEXT NOT NULL REFERENCES task_charters(task_id), track_id TEXT NOT NULL, PRIMARY KEY(task_id, track_id))")
        conn.execute("CREATE TABLE problem_nodes (task_id TEXT NOT NULL REFERENCES task_charters(task_id), node_id TEXT NOT NULL, PRIMARY KEY(task_id, node_id))")
        conn.execute("CREATE TABLE orchestration_events (seq INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL)")
        conn.execute("CREATE TABLE orchestration_digests (task_id TEXT PRIMARY KEY, payload TEXT NOT NULL)")
        conn.execute("CREATE TABLE orchestration_search_docs (task_id TEXT NOT NULL, entity_kind TEXT, entity_id TEXT)")
        has_fts = True
        try:
            conn.execute("CREATE VIRTUAL TABLE orchestration_fts USING fts5(task_id UNINDEXED, entity_kind UNINDEXED, entity_id UNINDEXED, body_text)")
        except sqlite3.OperationalError:
            has_fts = False

        for tid in ("task-completed", "task-cancelled", "task-active"):
            conn.execute("INSERT INTO task_charters VALUES (?, ?)", (tid, "goal"))
            conn.execute("INSERT INTO task_tracks VALUES (?, 'T1')", (tid,))
            conn.execute("INSERT INTO problem_nodes VALUES (?, ?)", (tid, f"node-{tid}"))
            conn.execute("INSERT INTO orchestration_events (task_id) VALUES (?)", (tid,))
            conn.execute("INSERT INTO orchestration_digests VALUES (?, '{}')", (tid,))
            conn.execute("INSERT INTO orchestration_search_docs VALUES (?, 'NODE', ?)", (tid, f"node-{tid}"))
            if has_fts:
                rowid = conn.execute("SELECT last_insert_rowid()").fetchone()[0]
                conn.execute("INSERT INTO orchestration_fts(rowid, task_id, entity_kind, entity_id, body_text) VALUES (?, ?, 'NODE', ?, ?)", (rowid, tid, f"node-{tid}", f"body-{tid}"))

    orch_dir = paths.resolved_orchestrator_logs_dir
    orch_dir.mkdir(parents=True, exist_ok=True)
    f_ended_old = orch_dir / "task-completed.md"
    f_ended_hash = orch_dir / _orchestrator_log_filename(long_ended_id)
    f_ended_recent = orch_dir / "task-cancelled.md"
    f_orphan_old = orch_dir / "orphan-gone.md"
    f_active = orch_dir / "task-active.md"

    for fp, age_s, size in (
        (f_ended_old, 2 * 3600, 120),
        (f_ended_hash, 3 * 3600, 120),
        (f_ended_recent, 60, 80),
        (f_orphan_old, ORPHAN_TRACE_DIR_GRACE_SECONDS + 3600, 120),
        (f_active, 30 * 86400, 300),
    ):
        fp.write_bytes(b"m" * size)
        ts = now_ts - age_s
        os.utime(fp, (ts, ts))

    retention_cfg = LogsRetentionConfig(
        orchestrator_log_retention_days=14,
        orchestrator_log_high_watermark_bytes=500,
        orchestrator_log_low_watermark_bytes=350,
    )
    service = LogsManagementService(
        paths_accessor=lambda: paths,
        retention_config_accessor=lambda: retention_cfg,
    )

    async def _run() -> dict[str, object]:
        try:
            overview = await service.aget_overview()
            summary = await service.arun_scheduled_cleanup_pass(now=now_dt, record_run=False)
            return {"overview": overview, "summary": summary}
        finally:
            await service.aclose()

    out = asyncio.run(_run())
    assert {item["store_id"] for item in out["overview"]["items"]} >= {
        CATEGORY_TASK_ORCHESTRATION,
        CATEGORY_ORCHESTRATOR_LOGS,
    }
    summary = out["summary"]
    assert summary["task_orchestration_deleted"] == 1
    assert summary["orchestrator_logs_deleted"] >= 3  # orphan-old + hashed/completed oldest trimmed below 350B
    assert f_active.exists()
    assert not f_orphan_old.exists()
    assert not f_ended_old.exists() or not f_ended_hash.exists()

    with _connect(orch_db) as conn:
        rem_charters = {r[0] for r in conn.execute("SELECT task_id FROM task_charters").fetchall()}
        assert rem_charters == {"task-cancelled", "task-active"}
        rem_tracks = {r[0] for r in conn.execute("SELECT task_id FROM task_tracks").fetchall()}
        assert rem_tracks == {"task-cancelled", "task-active"}
        rem_nodes = {r[0] for r in conn.execute("SELECT task_id FROM problem_nodes").fetchall()}
        assert rem_nodes == {"task-cancelled", "task-active"}
        rem_events = {r[0] for r in conn.execute("SELECT task_id FROM orchestration_events").fetchall()}
        assert rem_events == {"task-cancelled", "task-active"}


def test_conversation_orphan_dir_sweep_and_completed_queue_purge(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    now_dt = datetime(2026, 12, 7, 4, 0, tzinfo=timezone.utc)
    now_ts = now_dt.timestamp()
    recent_iso = datetime.fromtimestamp(now_ts - 300, tz=timezone.utc).isoformat()

    with _connect(paths.agent_runtime_db) as conn:
        conn.execute(
            "CREATE TABLE agent_tasks (task_id TEXT PRIMARY KEY, status TEXT NOT NULL, scene_id TEXT, updated_at TEXT)"
        )
        conn.execute("INSERT INTO agent_tasks VALUES ('task-known-active', 'unfinished', 'scene-1', ?)", (recent_iso,))

    conv_dir = paths.resolved_conversations_dir
    for sub in ("messages", "messages_log"):
        orphan_old = conv_dir / sub / "task-orphan-old"
        orphan_new = conv_dir / sub / "task-orphan-fresh"
        known = conv_dir / sub / "task-known-active"
        for d in (orphan_old, orphan_new, known):
            d.mkdir(parents=True, exist_ok=True)
            f = d / "c.jsonl"
            f.write_text("{}\n", encoding="utf-8")
        old_ts = now_ts - ORPHAN_TRACE_DIR_GRACE_SECONDS - 1800
        os.utime(orphan_old / "c.jsonl", (old_ts, old_ts))
        os.utime(orphan_old, (old_ts, old_ts))
        os.utime(known / "c.jsonl", (old_ts, old_ts))
        os.utime(known, (old_ts, old_ts))

    retention_cfg = LogsRetentionConfig(completed_queue_retention_days=30)
    service = LogsManagementService(
        paths_accessor=lambda: paths,
        retention_config_accessor=lambda: retention_cfg,
    )

    async def _run() -> tuple[dict[str, object], int]:
        try:
            old_ts = now_ts - 45 * 86400
            await service._deferred_store.aenqueue("task", "t-old-done", "task:completed", delete_after_at=old_ts, now_ts=old_ts)
            await service._deferred_store.amark_completed(["task:t-old-done"], now_ts=old_ts)
            await service._deferred_store.aenqueue("task", "t-recent-done", "task:completed", delete_after_at=now_ts - 60, now_ts=now_ts - 60)
            await service._deferred_store.amark_completed(["task:t-recent-done"], now_ts=now_ts - 60)

            summary = await service.arun_scheduled_cleanup_pass(now=now_dt, record_run=False)
            with _connect(paths.resolved_deferred_cleanup_db) as conn:
                rem = conn.execute("SELECT COUNT(*) FROM deferred_cleanup_queue").fetchone()[0]
            return summary, int(rem)
        finally:
            await service.aclose()

    summary, remaining_queue_rows = asyncio.run(_run())
    assert summary["conversation_orphan_files_deleted"] == 2
    assert summary["completed_queue_purged"] == 1
    assert remaining_queue_rows == 1
    assert not (conv_dir / "messages" / "task-orphan-old").exists()
    assert not (conv_dir / "messages_log" / "task-orphan-old").exists()
    assert (conv_dir / "messages" / "task-orphan-fresh" / "c.jsonl").exists()
    assert (conv_dir / "messages" / "task-known-active" / "c.jsonl").exists()


def test_auto_compaction_freelist_threshold_gate(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    now_dt = datetime(2026, 12, 7, 4, 0, tzinfo=timezone.utc)
    now_ts = now_dt.timestamp()
    old_iso = datetime.fromtimestamp(now_ts - 48 * 3600, tz=timezone.utc).isoformat()

    with _connect(paths.agent_runtime_db) as conn:
        conn.execute(
            "CREATE TABLE agent_tasks (task_id TEXT PRIMARY KEY, status TEXT NOT NULL, scene_id TEXT, updated_at TEXT)"
        )
        conn.execute("INSERT INTO agent_tasks VALUES ('task-completed', 'completed', 'scene-1', ?)", (old_iso,))

    # Build focus_context.db with large freelist (>50KB and >50% pages), and tiny communication.db (<threshold)
    with _connect(paths.focus_context_db) as conn:
        conn.execute("CREATE TABLE scratch (id INTEGER PRIMARY KEY, body TEXT)")
        conn.executemany("INSERT INTO scratch(body) VALUES (?)", [(("X" * 1024),) for _ in range(180)])
        conn.execute("DELETE FROM scratch WHERE id <= 150")
    with _connect(paths.communication_db) as conn:
        conn.execute("CREATE TABLE communication_messages (message_id TEXT PRIMARY KEY, stream_id TEXT, metadata TEXT)")
        conn.execute("INSERT INTO communication_messages VALUES ('m1', 's1', '{\"task_id\":\"task-completed\"}')")

    compacted_calls: list[str] = []

    class _FakeGateway:
        def maintain_store(self, *, store_id: str, db_path: Path) -> dict[str, object]:
            compacted_calls.append(store_id)
            return {"store_id": store_id, "status": "released", "reclaimed_size_bytes": 4096}

    retention_cfg = LogsRetentionConfig(
        auto_compact_enabled=True,
        auto_compact_min_freelist_bytes=32 * 1024,
        auto_compact_min_freelist_ratio=0.30,
    )
    service = LogsManagementService(
        paths_accessor=lambda: paths,
        maintenance_gateway=_FakeGateway(),
        retention_config_accessor=lambda: retention_cfg,
    )

    async def _run() -> dict[str, object]:
        try:
            return await service.arun_scheduled_cleanup_pass(now=now_dt, record_run=False)
        finally:
            await service.aclose()

    summary = asyncio.run(_run())
    assert compacted_calls == [CATEGORY_FOCUS_CONTEXT]
    assert summary["auto_compacted_stores"] == [CATEGORY_FOCUS_CONTEXT]
    assert summary["auto_compacted_reclaimed_bytes"] == 4096
