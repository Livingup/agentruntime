# -*- coding: utf-8 -*-
"""局域网访问开关：主配置 YAML 行级读写与待生效/已生效判定。"""
from __future__ import annotations

from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from agent_runtime.machine_network.north_gateway import lan_access_rest_adapter
from agent_runtime.machine_network.north_gateway.lan_access_rest_adapter import (
    create_lan_access_router,
)
from agent_runtime.machine_network.infrastructure.runtime_yaml_service_host_repository import (
    RuntimeYamlServiceHostRepository,
    resolve_service_host_token,
    resolve_service_port_token,
)
from agent_runtime.machine_network.lan_access_definition import (
    LAN_ACCESS_DISABLED_HOST,
    LAN_ACCESS_ENABLED_HOST,
)
from agent_runtime.machine_network.lan_access_service import LanAccessService


def _write_config(path: Path, host_line: str) -> None:
    path.write_text(
        '\n'.join(
            [
                '# 运行时主配置（测试夹具）',
                'agent_runtime_service:',
                '  service_instance_name: "agent-runtime-dev"',
                '  # 监听地址：127.0.0.1 仅本机，0.0.0.0 允许局域网',
                f'  {host_line}',
                '  service_port: 8000',
                '',
                'file_resource_service:',
                '  file_resource_batch_limit: 20',
                '',
            ]
        ),
        encoding='utf-8',
    )


def _repository(config_path: Path) -> RuntimeYamlServiceHostRepository:
    return RuntimeYamlServiceHostRepository(config_path_accessor=lambda: str(config_path))


def _service(config_path: Path, *, active_bind_host: str) -> LanAccessService:
    return LanAccessService(
        active_bind_host=active_bind_host,
        fallback_service_port=8000,
        repository=_repository(config_path),
    )


def test_read_entry_parses_host_and_port(tmp_path: Path) -> None:
    config_path = tmp_path / 'agent_runtime.yaml'
    _write_config(config_path, 'service_host: "127.0.0.1"')

    entry = _repository(config_path).read_entry()

    assert entry.host_token == '"127.0.0.1"'
    assert resolve_service_host_token(entry.host_token) == LAN_ACCESS_DISABLED_HOST
    assert resolve_service_port_token(entry.port_token) == 8000


def test_write_host_keeps_comments_and_other_sections(tmp_path: Path) -> None:
    config_path = tmp_path / 'agent_runtime.yaml'
    _write_config(config_path, 'service_host: "127.0.0.1"')

    _repository(config_path).write_host(LAN_ACCESS_ENABLED_HOST)
    text = config_path.read_text(encoding='utf-8')

    assert 'service_host: "0.0.0.0"' in text
    assert '# 监听地址：127.0.0.1 仅本机，0.0.0.0 允许局域网' in text
    assert 'service_instance_name: "agent-runtime-dev"' in text
    assert '  file_resource_batch_limit: 20' in text


def test_write_host_keeps_env_placeholder_default(tmp_path: Path) -> None:
    config_path = tmp_path / 'agent_runtime.yaml'
    _write_config(config_path, 'service_host: ${SPREAD_AI_SERVICE_HOST:-127.0.0.1}')

    entry = _repository(config_path).write_host(LAN_ACCESS_ENABLED_HOST)

    assert entry.host_token == '${SPREAD_AI_SERVICE_HOST:-0.0.0.0}'


def test_write_host_rejects_env_bound_without_default(tmp_path: Path) -> None:
    config_path = tmp_path / 'agent_runtime.yaml'
    _write_config(config_path, 'service_host: ${SPREAD_AI_SERVICE_HOST}')

    with pytest.raises(ValueError):
        _repository(config_path).write_host(LAN_ACCESS_ENABLED_HOST)


def test_missing_section_raises(tmp_path: Path) -> None:
    config_path = tmp_path / 'agent_runtime.yaml'
    config_path.write_text('conversation_repository:\n  data_dir: ~/.spread-ai\n', encoding='utf-8')

    with pytest.raises(ValueError):
        _repository(config_path).read_entry()


def test_service_reports_disabled_state(tmp_path: Path) -> None:
    config_path = tmp_path / 'agent_runtime.yaml'
    _write_config(config_path, 'service_host: "127.0.0.1"')

    settings = _service(config_path, active_bind_host=LAN_ACCESS_DISABLED_HOST).get_settings()

    assert settings.enabled is False
    assert settings.configured_host == LAN_ACCESS_DISABLED_HOST
    assert settings.restart_required is False
    assert settings.service_port == 8000


def test_service_reports_enabled_state_needing_restart(tmp_path: Path) -> None:
    config_path = tmp_path / 'agent_runtime.yaml'
    _write_config(config_path, 'service_host: "127.0.0.1"')
    service = _service(config_path, active_bind_host=LAN_ACCESS_DISABLED_HOST)

    settings = service.set_enabled(True)

    assert settings.enabled is True
    assert settings.configured_host == LAN_ACCESS_ENABLED_HOST
    assert settings.active_host == LAN_ACCESS_DISABLED_HOST
    assert settings.restart_required is True
    assert settings.service_port == 8000
    assert service.set_enabled(False).restart_required is False


def test_service_with_matching_bound_host_needs_no_restart(tmp_path: Path) -> None:
    config_path = tmp_path / 'agent_runtime.yaml'
    _write_config(config_path, 'service_host: "0.0.0.0"')

    settings = _service(config_path, active_bind_host=LAN_ACCESS_ENABLED_HOST).get_settings()

    assert settings.enabled is True
    assert settings.restart_required is False


def test_resolve_service_host_token_prefers_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv('SPREAD_AI_SERVICE_HOST', '0.0.0.0')

    assert resolve_service_host_token('${SPREAD_AI_SERVICE_HOST:-127.0.0.1}') == '0.0.0.0'
    monkeypatch.delenv('SPREAD_AI_SERVICE_HOST')
    assert resolve_service_host_token('${SPREAD_AI_SERVICE_HOST:-127.0.0.1}') == '127.0.0.1'
    assert resolve_service_host_token('"localhost"') == 'localhost'


def test_response_carries_no_lan_ip_guess(tmp_path: Path) -> None:
    config_path = tmp_path / 'agent_runtime.yaml'
    _write_config(config_path, 'service_host: "0.0.0.0"')

    settings = _service(config_path, active_bind_host=LAN_ACCESS_ENABLED_HOST).get_settings()

    # Runtime 无法确认哪张网卡对端可达，接口不得返回任何 IP 猜测。
    assert not hasattr(settings, 'access_urls')


def _rest_app(config_path: Path) -> FastAPI:
    service = _service(config_path, active_bind_host=LAN_ACCESS_DISABLED_HOST)
    app = FastAPI()
    app.include_router(create_lan_access_router(service), prefix='/api/machine-network')
    return app


def _patch_client_host(monkeypatch: pytest.MonkeyPatch, host: str) -> None:
    monkeypatch.setattr(
        lan_access_rest_adapter, 'request_client_host', lambda request: host,
    )


def test_rest_put_allows_loopback_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config_path = tmp_path / 'agent_runtime.yaml'
    _write_config(config_path, 'service_host: "127.0.0.1"')
    _patch_client_host(monkeypatch, '127.0.0.1')

    with TestClient(_rest_app(config_path), base_url='http://127.0.0.1:8000') as client:
        response = client.put('/api/machine-network/lan-access', json={'enabled': True})

    assert response.status_code == 200
    body = response.json()
    assert body['enabled'] is True
    assert body['configured_host'] == LAN_ACCESS_ENABLED_HOST
    assert body['active_host'] == LAN_ACCESS_DISABLED_HOST
    assert body['restart_required'] is True
    assert 'access_urls' not in body


def test_rest_put_rejects_lan_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config_path = tmp_path / 'agent_runtime.yaml'
    _write_config(config_path, 'service_host: "127.0.0.1"')
    _patch_client_host(monkeypatch, '192.168.2.40')

    with TestClient(_rest_app(config_path), base_url='http://192.168.2.15:8000') as client:
        response = client.put('/api/machine-network/lan-access', json={'enabled': True})

    assert response.status_code == 403


def test_rest_put_rejects_forwarded_remote_host(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config_path = tmp_path / 'agent_runtime.yaml'
    _write_config(config_path, 'service_host: "127.0.0.1"')
    _patch_client_host(monkeypatch, '127.0.0.1')

    with TestClient(_rest_app(config_path), base_url='http://chunjing.mindloop.chat:8443') as client:
        response = client.put('/api/machine-network/lan-access', json={'enabled': True})

    assert response.status_code == 403


def test_rest_get_allows_remote_host(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config_path = tmp_path / 'agent_runtime.yaml'
    _write_config(config_path, 'service_host: "127.0.0.1"')
    _patch_client_host(monkeypatch, '192.168.2.40')

    with TestClient(_rest_app(config_path), base_url='http://192.168.2.15:8000') as client:
        response = client.get('/api/machine-network/lan-access')

    assert response.status_code == 200
    assert response.json()['enabled'] is False


def test_rest_put_returns_400_for_env_bound_host(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config_path = tmp_path / 'agent_runtime.yaml'
    _write_config(config_path, 'service_host: ${SPREAD_AI_SERVICE_HOST}')
    monkeypatch.delenv('SPREAD_AI_SERVICE_HOST', raising=False)
    _patch_client_host(monkeypatch, '127.0.0.1')

    with TestClient(_rest_app(config_path), base_url='http://127.0.0.1:8000') as client:
        response = client.put('/api/machine-network/lan-access', json={'enabled': True})

    assert response.status_code == 400
