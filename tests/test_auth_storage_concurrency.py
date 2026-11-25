"""Repeatable storage-path baseline (not an HTTP or 100-Agent end-to-end test).

Run: python -m pytest -q -s tests/test_auth_storage_concurrency.py
Bursts reuse one valid device session, like ordinary API fan-out and guard polling.
Report latency/loop delay for comparison; machine speed is not a CI gate.
"""
import asyncio
import json
import math
import sqlite3
from datetime import datetime, timedelta, timezone
from time import perf_counter

import pytest

from agent_runtime.auth.auth_service import RuntimeAuthService
from agent_runtime.sqlite_engine import DatabaseTier, SqliteEngineFactory
from agent_runtime.auth.infrastructure.sqlite_auth_repository import SqliteRuntimeAuthRepository
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread


async def _burst(check, *, renew: bool, callers: int = 100) -> dict:
    start = asyncio.Event()
    done = asyncio.Event()
    lag_ms = []
    interval = 0.010

    async def heartbeat():
        while not done.is_set():
            tick = perf_counter()
            await asyncio.sleep(interval)
            lag_ms.append(max(0.0, perf_counter() - tick - interval) * 1000)

    async def one():
        await start.wait()
        t0 = perf_counter()
        checked = await check(renew)
        assert checked.failure_reason is None and checked.session is not None
        return 1000 * (perf_counter() - t0)

    probe = asyncio.create_task(heartbeat())
    try:
        requests = [asyncio.create_task(one()) for _ in range(callers)]
        await asyncio.sleep(0)
        t0 = perf_counter()
        start.set()
        elapsed = sorted(await asyncio.gather(*requests))
        wall = perf_counter() - t0
    finally:
        done.set()
        await probe
    return {
        'callers': callers, 'renew': renew, 'requests_per_s': round(callers / wall, 1),
        'p50_ms': round(elapsed[math.ceil(callers * .50) - 1], 2),
        'p95_ms': round(elapsed[math.ceil(callers * .95) - 1], 2),
        'p99_ms': round(elapsed[math.ceil(callers * .99) - 1], 2),
        'max_loop_lag_ms': round(max(lag_ms, default=0), 2),
    }


@pytest.fixture
def clock(monkeypatch):
    value = [datetime(2026, 1, 1, tzinfo=timezone.utc)]
    monkeypatch.setattr('agent_runtime.auth.auth_service._now', lambda: value[0])
    return value


async def _measure_windows(storage, clock, check, writes, original):
    assert (await check(False)).session == original  # warm the joined read, not a renewal
    start = clock[0]
    last_seen = start
    for elapsed, renew, expected in ((60, False, 0), (3599.999, True, 0), (3600, True, 1),
                                     (7199.999, True, 0), (7200, True, 1)):
        clock[0] = start + timedelta(seconds=elapsed)
        before = writes()
        metrics = await _burst(check, renew=renew)
        actual = writes() - before
        assert actual == expected
        verified = (await check(False)).session.session
        if expected:
            last_seen = clock[0]
        assert verified.session_id == original.session.session_id
        assert verified.last_seen_at == last_seen.isoformat()
        assert verified.expires_at == (last_seen + timedelta(days=30)).isoformat()
        print(json.dumps({'storage': storage, 'elapsed_s': elapsed, **metrics, 'renewal_writes': actual}))


def test_legacy_auth_storage_bursts(tmp_path, monkeypatch, clock):
    repo = SqliteRuntimeAuthRepository(lambda: str(tmp_path))
    service = RuntimeAuthService(repo)
    session, token = service.bootstrap(username='benchmark', password='BenchmarkPass1!',
                                       device_id='test-device', client_kind='web', user_agent=None)
    # Inspect statement kinds only: do not collect expanded statements or credentials.
    begin_count = update_count = 0
    original_connect = sqlite3.connect

    def trace(statement):
        nonlocal begin_count, update_count
        if statement == 'BEGIN IMMEDIATE':
            begin_count += 1
        elif statement.startswith('UPDATE runtime_device_sessions SET last_seen_at'):
            update_count += 1

    def connect(*args, **kwargs):
        conn = original_connect(*args, **kwargs)
        conn.set_trace_callback(trace)
        return conn

    monkeypatch.setattr(sqlite3, 'connect', connect)

    async def run():
        async def check(renew):
            return await monitored_to_thread(
                service.check_token, token, renew=renew, pool=BlockingPool.DB_CORE,
                caller='auth_benchmark', operation='runtime_auth.check_token',
            )

        await _measure_windows('legacy', clock, check, lambda: begin_count, session)
        assert update_count == begin_count == 2

    asyncio.run(run())


@pytest.mark.parametrize('tier', [DatabaseTier.COLD, DatabaseTier.HOT], ids=['cold', 'hot'])
def test_engine_auth_storage_bursts(tmp_path, tier, clock):
    async def run():
        engine = SqliteEngineFactory.create()
        try:
            repo = SqliteRuntimeAuthRepository(lambda: str(tmp_path), sqlite_engine=engine, tier=tier)
            service = RuntimeAuthService(repo)
            assert not engine.list_databases() and not (tmp_path / 'runtime_auth.sqlite3').exists()
            original, token = await service.abootstrap(username='benchmark', password='BenchmarkPass1!',
                                                       device_id='test-device', client_kind='web', user_agent=None)

            async def check(renew):
                return await service.acheck_token(token, renew=renew)

            db = engine.get_database('runtime_auth')
            assert db.profile.tier == tier
            await _measure_windows(tier.value, clock, check, lambda: db.metrics_snapshot().writes_total, original)
            assert await service.arevoke_token(token)
            assert (await check(False)).session is None
        finally:
            await engine.aclose()

    asyncio.run(run())
