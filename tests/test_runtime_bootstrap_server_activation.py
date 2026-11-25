# -*- coding: utf-8 -*-
from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import AsyncMock

from fastapi.testclient import TestClient

from agent_runtime.cloud_user_config.bootstrap_settings import CloudUserConfigBootstrapSettingsRepository
from agent_runtime.cloud_user_config.config import (
    CloudUserConfigDatabaseConfig,
    CloudUserConfigDatabasePoolConfig,
)
from agent_runtime.cloud_user_config.local_state import CloudUserConfigLocalStateRepository
from agent_runtime.config import ConfigRegistry, _cloud_user_config_database_key
from agent_runtime.server import create_app


def test_runtime_bootstrap_guard_promotes_same_process_after_durable_readiness(tmp_path: Path, monkeypatch) -> None:
    from agent_runtime import server
    from agent_runtime.sqlite_engine.infrastructure import read_pool
    from agent_runtime.cloud_user_config.postgres_store import PostgresUserConfigStore
    from agent_runtime.codex_oauth.service import CodexOAuthService
    from agent_runtime.image_generation.settings_repository import ImageGenerationSettingsRepository

    data_root = tmp_path / "data"
    monkeypatch.setenv('SPREAD_AI_DATA_ROOT', str(data_root))
    monkeypatch.setenv('SPREAD_AI_BACKEND_PERF_LOG', str(data_root / 'performance.jsonl'))
    monkeypatch.setattr(PostgresUserConfigStore, 'start_background_revision_polling', lambda *_: None)
    def unexpected(*args, **kwargs):
        raise AssertionError('unexpected database access outside the fixture')
    monkeypatch.setattr(PostgresUserConfigStore, '_connect', unexpected)
    monkeypatch.setattr(CodexOAuthService, 'ensure_builtin_provider', AsyncMock(return_value=None))
    PostgresUserConfigStore.reset_process_cache_for_tests()
    config_path = tmp_path / "agent_runtime.yaml"
    _write_runtime_config(config_path, data_root)

    try:
        ConfigRegistry.load(str(config_path), watch=False)
        app = create_app()
        assert ConfigRegistry.instance().active_cloud_database is None
        with TestClient(app) as client:
            unauthenticated_blocked = client.get("/api/prompt-snippets")
            assert unauthenticated_blocked.status_code == 401
            assert unauthenticated_blocked.json()["bootstrap_required"] is True

            auth_response = client.post(
                "/api/auth/bootstrap",
                json={
                    "username": "admin",
                    "password": "StrongerPassw0rd!",
                    "device_id": "pytest",
                    "client_kind": "pytest",
                },
            )
            assert auth_response.status_code == 200
            token = auth_response.json()["access_token"]
            auth_headers = {"Authorization": f"Bearer {token}"}

            with monkeypatch.context() as patch:
                entered, release, follower_authenticated = (threading.Event() for _ in range(3))
                reads, checked = [], []
                open_reader = read_pool.open_reader_connection
                auth = server._run_runtime_auth_operation

                def slow_read(profile):
                    conn = open_reader(profile)
                    if profile.resolved_path.name == 'cloud_user_config_bootstrap.db':
                        def trace(statement):
                            if statement.lstrip().upper().startswith('SELECT'):
                                reads.append((threading.get_ident(), threading.current_thread().name))
                                entered.set()
                                release.wait(8)
                        conn.set_trace_callback(trace)
                    return conn

                async def count_auth(request, operation, fn, *args, **kwargs):
                    result = await auth(request, operation, fn, *args, **kwargs)
                    if operation == 'runtime_auth.bootstrap.check_token':
                        checked.append(threading.get_ident())
                        if len(checked) == 2:
                            follower_authenticated.set()
                    return result
                patch.setattr(server, '_run_runtime_auth_operation', count_auth)
                patch.setattr(read_pool, 'open_reader_connection', slow_read)
                patch.setattr(CloudUserConfigBootstrapSettingsRepository, 'get_settings', unexpected)
                with ThreadPoolExecutor(max_workers=3) as pool:
                    first = pool.submit(client.get, '/api/prompt-snippets', headers=auth_headers)
                    try:
                        assert entered.wait(3), 'authenticated readiness did not enter the host SQLite reader'
                        second = pool.submit(client.get, '/api/prompt-snippets', headers=auth_headers)
                        health = pool.submit(client.get, '/api/health')
                        assert health.result(timeout=2).status_code == 200
                        auth_db = app.state.sqlite_engine.get_database('runtime_auth')
                        writes = auth_db.metrics_snapshot().writes_total
                        renewal = pool.submit(client.get, '/api/auth/me', headers=auth_headers).result(timeout=3)
                        assert renewal.status_code == 200 and renewal.json()['authenticated'] is True
                        assert auth_db.metrics_snapshot().writes_total == writes
                        assert follower_authenticated.wait(3)
                        assert not first.done() and not second.done()
                    finally:
                        release.set()
                    for request in (first, second):
                        blocked = request.result(timeout=3)
                        assert blocked.status_code == 503 and blocked.json()['bootstrap_required'] is True
                assert len(reads) == 1 and reads[0][0] not in checked
                assert reads[0][1].startswith('sqlite-read-')

            _persist_durable_bootstrap_state(data_root / "cloud-user-config")

            health = client.get("/api/health")
            assert health.status_code == 200

            promoted = client.get("/api/prompt-snippets", headers=auth_headers)
            assert promoted.status_code == 200, promoted.text
            registry = ConfigRegistry.instance()
            assert registry.active_cloud_database is registry.cloud_user_config_database
            assert registry.active_cloud_database.database == 'agent_runtime'
            settings = client.get('/api/runtime-bootstrap/database-settings', headers=auth_headers)
            assert settings.status_code == 200
            assert not settings.json()['active_at_start'] and settings.json()['effective_target_matches_saved']
            assert not settings.json()['restart_required']
            monkeypatch.setattr(CloudUserConfigBootstrapSettingsRepository, 'get_settings', unexpected)
            monkeypatch.setattr(CloudUserConfigLocalStateRepository, 'get_snapshot', unexpected)
            monkeypatch.setattr(ImageGenerationSettingsRepository, 'get_settings', unexpected)
            response = client.delete('/api/image-generation/llm-registry/execution-policies/in-use', headers=auth_headers)
            assert response.status_code == 409, response.text
            assert '图片生成设置' in response.json()['detail']
    finally:
        PostgresUserConfigStore.reset_process_cache_for_tests()
        ConfigRegistry.reset()


def _write_runtime_config(config_path: Path, data_root: Path) -> None:
    config_path.write_text(
        "\n".join(
            [
                "agent_runtime_service:",
                "  service_instance_name: \"test-runtime\"",
                "  service_environment: \"test\"",
                "  service_host: \"127.0.0.1\"",
                "  service_port: 8765",
                "file_resource_service:",
                "  file_resource_batch_limit: 100",
                f"  local_resource_storage_root_path: \"{(data_root / 'file-resources').as_posix()}\"",
                'communication:',
                '  storage_mode: "memory"',
                f'  data_dir: "{data_root.as_posix()}/communication"',
                'llm_http_trace:',
                f'  data_dir: "{data_root.as_posix()}/traces"',
                'terminal:',
                f'  data_dir: "{data_root.as_posix()}/terminal"',
                'scene:',
                f'  scenes_db_path: "{data_root.as_posix()}/scene/scenes.db"',
                f'  recent_workspaces_path: "{data_root.as_posix()}/recent.json"',
                'codex_oauth:',
                f'  data_dir: "{data_root.as_posix()}/oauth"',
                "conversation_repository:",
                f"  data_dir: \"{(data_root / 'conversation').as_posix()}\"",
                "prompt_template:",
                f"  snippets_dir: \"{(data_root / 'prompt-snippets').as_posix()}\"",
                "skill_service:",
                f'  settings_dir: "{data_root.as_posix()}/skill-settings"',
                f"  skills_dir: \"{(data_root / 'skills').as_posix()}\"",
                "agent_definition:",
                f"  definitions_dir: \"{(data_root / 'agents').as_posix()}\"",
                "agent_runtime:",
                "  repository_type: \"sqlite\"",
                f"  data_dir: \"{(data_root / 'agent-runtime').as_posix()}\"",
                f"  trace_dir: \"{(data_root / 'agent-traces').as_posix()}\"",
                "llm_model_registry:",
                f"  registry_dir: \"{(data_root / 'llm-model-registry').as_posix()}\"",
                "mcp_client:",
                f"  config_dir: \"{(data_root / 'mcp-servers').as_posix()}\"",
                "lacp:",
                "  enabled: false",
                f"  data_dir: \"{(data_root / 'lacp').as_posix()}\"",
                "context_compression:",
                f"  archive_data_dir: \"{(data_root / 'context-compression').as_posix()}\"",
                "cloud_user_config_database:",
                "  enabled: true",
                "  backend: \"postgresql\"",
                '  host: "127.0.0.1"',
                '  port: 9',
                "  database: \"agent_runtime\"",
                "  username: \"agent_runtime_client\"",
                "  password: \"\"",
                f"  bootstrap_data_dir: \"{(data_root / 'cloud-user-config').as_posix()}\"",
                "  sslmode: \"require\"",
                "  pool:",
                "    min_size: 1",
                "    max_size: 5",
                "    connect_timeout_seconds: 10",
            ]
        ),
        encoding="utf-8",
    )


def _persist_durable_bootstrap_state(bootstrap_data_dir: Path) -> None:
    cloud_config = CloudUserConfigDatabaseConfig(
        enabled=True,
        backend="postgresql",
        host='127.0.0.1',
        port=9,
        database="agent_runtime",
        username="agent_runtime_client",
        password="postgres-secret",
        sslmode="require",
        bootstrap_data_dir=str(bootstrap_data_dir),
        pool=CloudUserConfigDatabasePoolConfig(
            min_size=1,
            max_size=5,
            connect_timeout_seconds=10,
        ),
    )
    CloudUserConfigBootstrapSettingsRepository(
        lambda: str(bootstrap_data_dir),
    ).save_config(cloud_config)
    local_state = CloudUserConfigLocalStateRepository(lambda: str(bootstrap_data_dir))
    from agent_runtime.prompt_template.runtime_templates import builtin_templates
    items = {('prompt_snippet', name): {'name': name, 'text': text} for name, text in builtin_templates().items()}
    items['image_generation.runtime_settings', 'default'] = {'llm_policy_group_id': 'in-use'}
    local_state.save_snapshot(config_key=_cloud_user_config_database_key(cloud_config), revision=1, items=items)
    local_state.mark_object_storage_skipped()
