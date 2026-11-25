"""Two independent tool dispatches, not two full Agent turns or a live server."""
import asyncio
import hashlib
import threading
from pathlib import Path
from unittest.mock import patch

import pytest

from agent_runtime.agent.tool_dispatch.tool_dispatcher import AgentToolDispatcher
from agent_runtime.agent_definition.agent_definition import AgentDefinition
from agent_runtime.agent_definition.agent_definition_factory import AgentDefinitionFactory
from agent_runtime.cloud_user_config.bootstrap_settings import CloudUserConfigBootstrapSettingsRepository as Bootstrap
from agent_runtime.cloud_user_config.local_state import CloudUserConfigLocalStateRepository
from agent_runtime.cloud_user_config.postgres_store import PostgresUserConfigStore as Store
from agent_runtime.config import ConfigRegistry
from agent_runtime.conversation_message.message.models import ToolUsePart
from agent_runtime.file_io import FileIoFactory
from agent_runtime.file_tools import file_tools
from agent_runtime.tool.local_tool_factory import LocalToolFactory
from test_runtime_bootstrap_server_activation import _persist_durable_bootstrap_state, _write_runtime_config


@pytest.mark.asyncio
@pytest.mark.parametrize('cancel_a', [False, True], ids=['finish-b-first', 'cancel-only-a'])
async def test_independent_file_result_while_dispatch_definition_read_is_held(tmp_path: Path, monkeypatch, cancel_a):
    data = tmp_path / 'data'
    monkeypatch.setenv('SPREAD_AI_DATA_ROOT', str(data))
    monkeypatch.setenv('SPREAD_AI_BACKEND_PERF_LOG', str(tmp_path / 'perf.jsonl'))
    config = tmp_path / 'runtime.yaml'
    _write_runtime_config(config, data)
    bootstrap = data / 'cloud-user-config'
    _persist_durable_bootstrap_state(bootstrap)
    state = CloudUserConfigLocalStateRepository(lambda: str(bootstrap))
    snapshot = state.get_snapshot(expected_config_key=None)
    definitions = {key: AgentDefinition(agent_id=key, tool_ids=('file_read',)) for key in ('A', 'B')}
    state.save_snapshot(config_key=snapshot.config_key, revision=2, items={
        **snapshot.items, **{('agent_definition', key): definition.to_dict() for key, definition in definitions.items()},
    })
    for key in definitions:
        (tmp_path / key).write_bytes(f'receipt-{key}'.encode('ascii'))

    loop = asyncio.get_running_loop()
    loop_thread = threading.get_ident()
    entered, worker_returned = asyncio.Event(), asyncio.Event()
    release, in_select, b_completed, watchdog_release = (
        threading.Event(), threading.Event(), threading.Event(), threading.Event()
    )
    select_threads, file_reads = [], []
    active = threading.local()
    get_payload, connect, read_file = Store.get_payload, Bootstrap._connect, file_tools._read_snapshot

    def watch_payload(store, namespace, item_id):
        if (namespace, item_id) != ('agent_definition', 'A'):
            return get_payload(store, namespace, item_id)
        active.hold = True
        try:
            return get_payload(store, namespace, item_id)
        finally:
            active.hold = False
            loop.call_soon_threadsafe(worker_returned.set)

    def watch_select(sql):
        if select_threads or not sql.lstrip().upper().startswith('SELECT'):
            return
        select_threads.append(threading.get_ident())
        in_select.set()
        loop.call_soon_threadsafe(entered.set)
        if not b_completed.wait(3):
            watchdog_release.set()
            release.set()
        else:
            release.wait(5)
        in_select.clear()

    def watch_connect(repo):
        conn = connect(repo)
        if getattr(active, 'hold', False):
            conn.set_trace_callback(watch_select)
        return conn

    def watch_file(request, path, stream):
        file_reads.append(path.name)
        return read_file(request, path, stream)

    Store.reset_process_cache_for_tests()
    ConfigRegistry.load(str(config), watch=False)
    files = FileIoFactory.create()
    tasks = []
    try:
        with patch.object(Store, '_connect', side_effect=AssertionError('unexpected PG connection')) as pg:
            assert ConfigRegistry.instance().cloud_user_config_database.is_postgresql_enabled
            registry = AgentDefinitionFactory.create()
            # Prove the guard can still read the local bootstrap even with the process snapshot warm.
            assert registry.get_agent_definition('A') == definitions['A']
            dispatcher = AgentToolDispatcher(local_tool_gateway=LocalToolFactory.create(file_io_service=files),
                                             agent_definition_gateway=registry)

            async def dispatch(key):
                if key == 'B':
                    await asyncio.wait_for(entered.wait(), 8)
                result = await dispatcher.dispatch_tool_call(agent_definition=definitions[key], tool_use=ToolUsePart(
                    tool_use_id=key, name='file_read', input={'problem_id': key, 'files': [{
                        'file_path': str(tmp_path / key), 'ranges': [{'start_line': 1, 'line_count': 1}],
                    }]},
                ))
                assert result.result_part.tool_use_id == key and result.tool_result.success
                row, = result.tool_result.output['files']
                assert row['segments'][0]['lines'] == [f'receipt-{key}']
                assert row['content_sha256'] == hashlib.sha256(f'receipt-{key}'.encode('ascii')).hexdigest()
                if key == 'B':
                    b_completed.set()
                return result

            with (patch.object(Store, 'get_payload', watch_payload), patch.object(Bootstrap, '_connect', watch_connect),
                  patch.object(file_tools, '_read_snapshot', watch_file)):
                a = asyncio.create_task(dispatch('A'))
                b = asyncio.create_task(dispatch('B'))
                tasks.extend((a, b))
                try:
                    await asyncio.wait_for(entered.wait(), 8)
                    result_b = await asyncio.wait_for(b, 5)
                    assert result_b.tool_result.success
                    assert in_select.is_set() and not release.is_set() and not a.done(), (
                        'B must return its own file result before A definition SELECT is released; '
                        f'SELECT on owner loop={select_threads == [loop_thread]}, '
                        f'watchdog released={watchdog_release.is_set()}'
                    )
                    assert select_threads != [loop_thread] and file_reads == ['B']
                    if cancel_a:
                        a.cancel()
                        with pytest.raises(asyncio.CancelledError):
                            await asyncio.wait_for(a, 3)
                        assert in_select.is_set() and not release.is_set()
                finally:
                    release.set()
                    await asyncio.gather(*tasks, return_exceptions=True)
                    if entered.is_set():
                        await asyncio.wait_for(worker_returned.wait(), 5)
                if not cancel_a:
                    await a
                assert file_reads == (['B'] if cancel_a else ['B', 'A'])
            pg.assert_not_called()
    finally:
        release.set()
        await files.aclose()
        Store.reset_process_cache_for_tests()
        ConfigRegistry.reset()
