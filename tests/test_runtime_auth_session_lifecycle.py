import asyncio
import sqlite3
import threading
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from fastapi import FastAPI
from starlette.testclient import TestClient

from agent_runtime.auth.auth_service import (
    RuntimeAuthService,
    _hash_token,
)
from agent_runtime.auth.infrastructure.sqlite_auth_repository import SqliteRuntimeAuthRepository
from agent_runtime.auth.models import RuntimeAuthFailureReason
from agent_runtime.auth.north_gateway.auth_rest_adapter import create_runtime_auth_router


def _create_service(tmp_path: str) -> RuntimeAuthService:
    repository = SqliteRuntimeAuthRepository(lambda: str(tmp_path))
    return RuntimeAuthService(repository)


def test_session_renewal_extends_expires_at_by_30_days(tmp_path, monkeypatch) -> None:
    t0 = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    monkeypatch.setattr("agent_runtime.auth.auth_service._now", lambda: t0)

    service = _create_service(tmp_path)
    auth_session, token = service.bootstrap(
        username="admin",
        password="StrongerPassw0rd!",
        device_id="device-1",
        client_kind="desktop-web",
        user_agent="pytest",
    )
    initial_expires_at = datetime.fromisoformat(auth_session.session.expires_at)
    assert initial_expires_at == t0 + timedelta(days=30)

    # Advance clock by 10 days
    t1 = t0 + timedelta(days=10)
    monkeypatch.setattr("agent_runtime.auth.auth_service._now", lambda: t1)

    result = service.check_token(token, renew=True)
    assert result.session is not None
    assert result.failure_reason is None

    renewed_expires_at = datetime.fromisoformat(result.session.session.expires_at)
    assert renewed_expires_at == t1 + timedelta(days=30)

    # Verify repository in DB has updated expires_at
    db_session = service._repository.get_session_by_token_hash(_hash_token(token))
    assert db_session is not None
    assert datetime.fromisoformat(db_session.expires_at) == t1 + timedelta(days=30)


def test_session_renewal_capped_at_absolute_90_days(tmp_path, monkeypatch) -> None:
    t0 = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    monkeypatch.setattr("agent_runtime.auth.auth_service._now", lambda: t0)

    service = _create_service(tmp_path)
    _auth_session, token = service.bootstrap(
        username="admin",
        password="StrongerPassw0rd!",
        device_id="device-1",
        client_kind="desktop-web",
        user_agent="pytest",
    )

    # Keep session active at day 25 and day 50
    t_25 = t0 + timedelta(days=25)
    monkeypatch.setattr("agent_runtime.auth.auth_service._now", lambda: t_25)
    assert service.check_token(token, renew=True).session is not None

    t_50 = t0 + timedelta(days=50)
    monkeypatch.setattr("agent_runtime.auth.auth_service._now", lambda: t_50)
    assert service.check_token(token, renew=True).session is not None

    # Advance clock to day 75. 75d + 30d = 105d > 90d, so should be capped at 90d from created_at
    t_75 = t0 + timedelta(days=75)
    monkeypatch.setattr("agent_runtime.auth.auth_service._now", lambda: t_75)

    result = service.check_token(token, renew=True)
    assert result.session is not None
    capped_expires_at = datetime.fromisoformat(result.session.session.expires_at)
    assert capped_expires_at == t0 + timedelta(days=90)


def test_expired_session_returns_session_expired_and_does_not_resurrect(tmp_path, monkeypatch) -> None:
    t0 = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    monkeypatch.setattr("agent_runtime.auth.auth_service._now", lambda: t0)

    service = _create_service(tmp_path)
    auth_session, token = service.bootstrap(
        username="admin",
        password="StrongerPassw0rd!",
        device_id="device-1",
        client_kind="desktop-web",
        user_agent="pytest",
    )
    original_expires_at = auth_session.session.expires_at

    # Advance clock past expiration (day 31)
    t_31 = t0 + timedelta(days=31)
    monkeypatch.setattr("agent_runtime.auth.auth_service._now", lambda: t_31)

    result = service.check_token(token, renew=True)
    assert result.session is None
    assert result.failure_reason == RuntimeAuthFailureReason.SESSION_EXPIRED

    # Verify expires_at in SQLite was NOT updated
    db_session = service._repository.get_session_by_token_hash(_hash_token(token))
    assert db_session is not None
    assert db_session.expires_at == original_expires_at


def test_token_revoked_missing_and_invalid_reasons(tmp_path, monkeypatch) -> None:
    t0 = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    monkeypatch.setattr("agent_runtime.auth.auth_service._now", lambda: t0)

    service = _create_service(tmp_path)
    _auth_session, token = service.bootstrap(
        username="admin",
        password="StrongerPassw0rd!",
        device_id="device-1",
        client_kind="desktop-web",
        user_agent="pytest",
    )

    # Missing tokens
    assert service.check_token(None, renew=True).failure_reason == RuntimeAuthFailureReason.TOKEN_MISSING
    assert service.check_token("", renew=True).failure_reason == RuntimeAuthFailureReason.TOKEN_MISSING

    # Invalid token
    assert service.check_token("random-unknown-token", renew=True).failure_reason == RuntimeAuthFailureReason.TOKEN_INVALID

    # Revoked token
    assert service.revoke_token(token) is True
    assert service.check_token(token, renew=True).failure_reason == RuntimeAuthFailureReason.SESSION_REVOKED


def test_check_token_renew_false_does_not_touch_db(tmp_path, monkeypatch) -> None:
    t0 = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    monkeypatch.setattr("agent_runtime.auth.auth_service._now", lambda: t0)

    service = _create_service(tmp_path)
    auth_session, token = service.bootstrap(
        username="admin",
        password="StrongerPassw0rd!",
        device_id="device-1",
        client_kind="desktop-web",
        user_agent="pytest",
    )
    initial_last_seen = auth_session.session.last_seen_at
    initial_expires_at = auth_session.session.expires_at

    # Advance clock
    t1 = t0 + timedelta(days=5)
    monkeypatch.setattr("agent_runtime.auth.auth_service._now", lambda: t1)

    result = service.check_token(token, renew=False)
    assert result.session is not None
    assert result.failure_reason is None

    # DB records remain unchanged
    db_session = service._repository.get_session_by_token_hash(_hash_token(token))
    assert db_session is not None
    assert db_session.last_seen_at == initial_last_seen
    assert db_session.expires_at == initial_expires_at


def test_auth_me_endpoint_returns_code_when_unauthenticated_and_renewed_session(tmp_path, monkeypatch) -> None:
    t0 = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    monkeypatch.setattr("agent_runtime.auth.auth_service._now", lambda: t0)

    service = _create_service(tmp_path)
    _auth_session, token = service.bootstrap(
        username="admin",
        password="StrongerPassw0rd!",
        device_id="device-1",
        client_kind="desktop-web",
        user_agent="pytest",
    )

    app = FastAPI()
    app.include_router(create_runtime_auth_router(service), prefix="/api/auth")
    client = TestClient(app)

    # 1. Unauthenticated: missing token
    resp = client.get("/api/auth/me")
    assert resp.status_code == 200
    data = resp.json()
    assert data["authenticated"] is False
    assert data["code"] == "auth_token_missing"

    # 2. Authenticated: valid token at day 5
    t1 = t0 + timedelta(days=5)
    monkeypatch.setattr("agent_runtime.auth.auth_service._now", lambda: t1)

    resp = client.get("/api/auth/me", headers={"Authorization": f"Bearer {token}"})
    assert resp.status_code == 200
    data = resp.json()
    assert data["authenticated"] is True
    assert data["code"] is None
    expected_renewed_expires_at = (t1 + timedelta(days=30)).isoformat()
    assert data["session"]["expires_at"] == expected_renewed_expires_at

    # 3. Unauthenticated: expired token at day 36
    t_expired = t0 + timedelta(days=36)
    monkeypatch.setattr("agent_runtime.auth.auth_service._now", lambda: t_expired)

    resp = client.get("/api/auth/me", headers={"Authorization": f"Bearer {token}"})
    assert resp.status_code == 200
    data = resp.json()
    assert data["authenticated"] is False
    assert data["code"] == "auth_session_expired"


def test_auth_repository_initializes_once_and_closes_connections(tmp_path, monkeypatch) -> None:
    repository = SqliteRuntimeAuthRepository(lambda: str(tmp_path))
    connect = sqlite3.connect
    ensure_schema = repository._ensure_schema
    connections = []
    schema_calls = []

    def tracked_connect(*args, **kwargs):
        conn = connect(*args, **kwargs)
        connections.append(conn)
        return conn

    def tracked_schema(conn):
        schema_calls.append(conn)
        ensure_schema(conn)

    monkeypatch.setattr(sqlite3, "connect", tracked_connect)
    monkeypatch.setattr(repository, "_ensure_schema", tracked_schema)
    for _ in range(3):
        assert repository.has_accounts() is False
    assert len(schema_calls) == 1
    assert len(connections) == 3
    for conn in connections:
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            conn.execute("SELECT 1")


def test_auth_repository_failed_initialization_closes_and_retries(tmp_path, monkeypatch) -> None:
    repository = SqliteRuntimeAuthRepository(lambda: str(tmp_path))
    ensure_schema = repository._ensure_schema
    connections = []

    def flaky_schema(conn):
        connections.append(conn)
        if len(connections) == 1:
            raise RuntimeError("schema unavailable")
        ensure_schema(conn)

    monkeypatch.setattr(repository, "_ensure_schema", flaky_schema)
    with pytest.raises(RuntimeError, match="schema unavailable"):
        repository.has_accounts()
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        connections[0].execute("SELECT 1")
    assert repository.has_accounts() is False
    assert repository.has_accounts() is False
    assert len(connections) == 2


def test_auth_repository_initializes_changed_or_recreated_data_path(tmp_path, monkeypatch) -> None:
    data_dir = tmp_path / "first"
    repository = SqliteRuntimeAuthRepository(lambda: str(data_dir))
    ensure_schema = repository._ensure_schema
    initialized = []

    def tracked_schema(conn):
        initialized.append(data_dir)
        ensure_schema(conn)

    monkeypatch.setattr(repository, "_ensure_schema", tracked_schema)
    assert repository.has_accounts() is False
    assert repository.has_accounts() is False
    data_dir = tmp_path / "second"
    assert repository.has_accounts() is False
    assert repository.has_accounts() is False
    (data_dir / "runtime_auth.sqlite3").unlink()
    assert repository.has_accounts() is False
    assert len(initialized) == 3


def test_runtime_auth_operation_keeps_event_loop_responsive() -> None:
    from agent_runtime.server import _run_runtime_auth_operation

    entered = threading.Event()
    release = threading.Event()
    worker_threads = []
    request = SimpleNamespace(state=SimpleNamespace(network_trace_id="trace-auth-test"))

    def blocking_check(token, *, renew):
        worker_threads.append(threading.get_ident())
        entered.set()
        assert release.wait(3), "event loop did not release the worker"
        return (token, renew)

    async def scenario():
        loop_thread = threading.get_ident()
        task = asyncio.create_task(_run_runtime_auth_operation(
            request, "runtime_auth.test", blocking_check, "token", renew=False,
        ))
        try:
            for _ in range(200):
                if entered.is_set():
                    break
                await asyncio.sleep(0.005)
            assert entered.is_set()
            assert worker_threads == [worker_threads[0]]
            assert worker_threads[0] != loop_thread
            assert not task.done()
        finally:
            release.set()
            result = await task
        assert result == ("token", False)

    asyncio.run(scenario())
    assert request.state.runtime_request_phases_ms["runtime_auth.test"] >= 0


def test_runtime_auth_operation_preserves_errors_and_safe_diagnostics(monkeypatch) -> None:
    import agent_runtime.server as server
    from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool

    captured = {}
    request = SimpleNamespace(state=SimpleNamespace(network_trace_id="trace-auth-test"))

    async def failing_worker(func, *args, **kwargs):
        captured.update(kwargs)
        assert args == ("secret-token",)
        raise LookupError("auth database unavailable")

    monkeypatch.setattr(server, "monitored_to_thread", failing_worker)
    with pytest.raises(LookupError, match="auth database unavailable"):
        asyncio.run(server._run_runtime_auth_operation(
            request, "runtime_auth.test", lambda token: None, "secret-token", renew=False,
        ))
    assert captured["pool"] == BlockingPool.DB_CORE
    assert captured["renew"] is False
    assert captured["diagnostic_context"] == {
        "component": "runtime_auth", "trace_id": "trace-auth-test",
    }
    assert "secret-token" not in str(captured["diagnostic_context"])
    assert request.state.runtime_request_phases_ms["runtime_auth.test"] >= 0
