from __future__ import annotations

import os
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from agent_runtime.llm_http_trace.config import LlmHttpTraceConfig
from agent_runtime.llm_http_trace.infrastructure.sqlite_llm_http_trace_repository import SqliteLlmHttpTraceRepository
from agent_runtime.llm_http_trace.models import LlmHttpTraceRecord
from agent_runtime.llm_http_trace.north_gateway.llm_http_trace_rest_adapter import create_llm_http_trace_router
from agent_runtime.llm_http_trace.service import LlmHttpTraceService
from agent_runtime.logs_management.north_gateway.logs_management_rest_adapter import create_logs_management_router
from agent_runtime.logs_management.service import (
    CATEGORY_AGENT_EXECUTION_LOOP_LOG,
    CATEGORY_AGENT_TRACE_MARKDOWN,
    CATEGORY_CHAT_BUBBLES,
    CATEGORY_COMMUNICATION_MESSAGES,
    CATEGORY_CONTEXT_COMPRESSION_ARCHIVE,
    CATEGORY_FOCUS_CONTEXT,
    CATEGORY_LLM_HTTP_TRACE,
    CATEGORY_TERMINAL_HISTORY,
    LIFECYCLE_ARCHIVED_SCENES,
    LIFECYCLE_ENDED_TASKS,
    LogsManagementService,
    LogsStorePaths,
    ORPHAN_LOOP_LOG_GRACE_SECONDS,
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

    app = FastAPI()
    app.include_router(create_logs_management_router(_service(paths)), prefix="/api/logs")
    app.include_router(
        create_llm_http_trace_router(
            LlmHttpTraceService(
                SqliteLlmHttpTraceRepository(lambda: str(paths.llm_http_trace_db.parent)),
                LlmHttpTraceConfig(enabled=True, data_dir=str(paths.llm_http_trace_db.parent)),
            )
        ),
        prefix="/api/llm-http-traces",
    )
    client = TestClient(app)

    overview = client.get("/api/logs/overview")
    assert overview.status_code == 200
    assert {item["store_id"] for item in overview.json()["items"]} == {
        CATEGORY_COMMUNICATION_MESSAGES,
        CATEGORY_CHAT_BUBBLES,
        CATEGORY_LLM_HTTP_TRACE,
        CATEGORY_CONTEXT_COMPRESSION_ARCHIVE,
        CATEGORY_FOCUS_CONTEXT,
        CATEGORY_TERMINAL_HISTORY,
        CATEGORY_AGENT_TRACE_MARKDOWN,
        CATEGORY_AGENT_EXECUTION_LOOP_LOG,
    }
    assert overview.json()["total_size_bytes"] > 0
    trace = client.get("/api/llm-http-traces/trace-contract")
    assert trace.status_code == 200
    assert trace.json()["llm_request_id"] == "trace-contract"

    request = {
        "lifecycle_filters": [LIFECYCLE_ENDED_TASKS],
        "categories": [CATEGORY_COMMUNICATION_MESSAGES, CATEGORY_CHAT_BUBBLES],
    }
    preview_job = client.post("/api/logs/cleanup/jobs", json={"mode": "preview", **request})
    assert preview_job.status_code == 202
    preview_jobs = client.get("/api/logs/cleanup/jobs?active_only=true")
    assert preview_jobs.status_code == 200
    assert preview_jobs.json()["items"] == []
    preview = _wait_for_cleanup_job(client, preview_job.json()["job_id"])
    assert preview["status"] == "succeeded"
    assert preview["result"]["total_matched_count"] == 4
    execute_job = client.post("/api/logs/cleanup/jobs", json={"mode": "execute", **request})
    assert execute_job.status_code == 202
    execute_jobs = client.get("/api/logs/cleanup/jobs?active_only=true")
    assert execute_jobs.status_code == 200
    assert execute_jobs.json()["active_count"] == 1
    assert execute_jobs.json()["items"][0]["job_id"] == execute_job.json()["job_id"]
    assert execute_jobs.json()["items"][0]["mode"] == "execute"
    execute = _wait_for_cleanup_job(client, execute_job.json()["job_id"])
    assert execute["status"] == "succeeded"
    assert execute["result"]["total_deleted_count"] == preview["result"]["total_matched_count"]
    completed_execute_jobs = client.get("/api/logs/cleanup/jobs?active_only=true")
    assert completed_execute_jobs.status_code == 200
    assert completed_execute_jobs.json()["items"] == []
    assert "未完成" in completed_execute_jobs.json()["retention_note"]
    kept_trace = client.get("/api/llm-http-traces/trace-contract")
    assert kept_trace.status_code == 200
    assert kept_trace.json() == trace.json()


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
