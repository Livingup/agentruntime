"""Regression check for the two independent storage SDKs. No server, network or business data.

    python scripts/check_storage_sdk_isolation.py

Each child checks explicit source imports, then starts, exercises and closes its SDK
without the host. Only the last case explicitly imports a real host task registry.
Stdlib transitive imports (e.g. asyncio's use of logging) are not SDK dependencies.
"""
from __future__ import annotations

import ast
import asyncio
import importlib
import importlib.util
import json
import subprocess
import sys
from pathlib import Path

SRC = Path(__file__).resolve().parents[1] / 'src'
SDKS = ('file_io', 'sqlite_engine')


def require(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def check_imports(sdk):
    root = SRC / 'agent_runtime' / sdk
    namespace = f'agent_runtime.{sdk}'
    paths = sorted(root.rglob('*.py'))
    require(paths, f'no SDK sources at {root}')
    for path in paths:
        package = '.'.join(path.parent.relative_to(SRC).parts)
        for node in ast.walk(ast.parse(path.read_text(encoding='utf-8-sig'), filename=str(path))):
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom):
                name = '.' * node.level + (node.module or '')
                names = [importlib.util.resolve_name(name, package) if node.level else name]
            else:
                continue
            for name in names:
                top = name.split('.')[0]
                allowed = (name == namespace or name.startswith(namespace + '.')
                           or (top in sys.stdlib_module_names and top != 'logging'))
                require(allowed, f'{path.relative_to(SRC)}:{node.lineno} imports {name}')
    return len(paths)


def check_loaded(namespace):
    foreign = sorted(name for name in sys.modules if name.startswith('agent_runtime.')
                     and not (name == namespace or name.startswith(namespace + '.')))
    require(not foreign, f'{namespace} loaded other project modules: {foreign}')


class BrokenRegistry:
    """Fails even after seeing the actual handle; must never orphan or duplicate the worker."""
    def register_task(self, task, **metadata):
        self.registered = task
        raise RuntimeError('fixture: register failed')

    def cancel(self, task, **metadata):
        self.cancelled = task
        raise RuntimeError('fixture: cancel failed')


async def exercise(sdk):
    namespace = f'agent_runtime.{sdk}'
    count = check_imports(sdk)
    module = importlib.import_module(namespace)
    check_loaded(namespace)
    if sdk == 'file_io':
        create, config, telemetry, base = (module.FileIoFactory.create, module.FileIoConfig,
                                          module.TelemetryConfig, module.BaseTelemetryObserver)
        name = 'file-io-telemetry-push'
    else:
        create, config, telemetry, base = (module.SqliteEngineFactory.create, module.SqliteEngineConfig,
                                          module.SqliteTelemetryConfig, module.BaseSqliteTelemetryObserver)
        name = 'sqlite-engine-telemetry-push'

    def workers():
        return [task for task in asyncio.all_tasks() if task.get_name() == name]

    async def run(registry):
        delivered = asyncio.Event()
        class Observer(base):
            def on_metrics_snapshot(self, snapshot):
                delivered.set()

        service = create(config(telemetry=telemetry(push_interval_seconds=.01)),
                         observers=(Observer(),), push_task_registry=registry)
        try:
            service.start()
            handles = workers()
            require(len(handles) == 1, f'{sdk}: expected exactly one push worker')
            handle, = handles
            await asyncio.wait_for(delivered.wait(), timeout=3)
        finally:
            await asyncio.wait_for(service.aclose(), timeout=5)
        require(handle.cancelled() and not workers(), f'{sdk}: worker survived close')
        return handle, service.telemetry.snapshot().observer_error_total

    default = create()
    try:
        require(not workers(), f'{sdk}: push must remain opt-in')
    finally:
        await default.aclose()
    _, errors = await run(None)
    require(errors == 0, f'{sdk}: standalone push errors: {errors}')
    broken = BrokenRegistry()
    handle, errors = await run(broken)
    require(broken.registered is broken.cancelled is handle and errors == 2,
            f'{sdk}: faulty host did not stay isolated (errors={errors})')
    check_loaded(namespace)

    # Upward import is performed explicitly by this host, not by the SDK.
    from agent_runtime.infrastructure.runtime_task_registry import RuntimeTaskRegistry
    registry = RuntimeTaskRegistry()
    _, errors = await run(registry)
    snap = registry.snapshot()
    record, = snap['tasks']
    require(errors == 0 and snap['active_count'] == 0 and record['task_name'] == name
            and record['owner_type'] == sdk and record['owner_id'] == 'telemetry'
            and record['task_class'] == 'telemetry_push' and record['status'] == 'cancelled'
            and record['stop_requested'] and record['cancel_requested'],
            f'{sdk}: missing registration, terminal status or cancellation intent')
    print(json.dumps({'sdk': sdk, 'sources_checked': count, 'foreign_project_modules': 0,
                      'standalone_drained': True, 'injected_registry_faults_counted': 2,
                      'host_active_after_close': snap['active_count']}), flush=True)


if __name__ == '__main__':
    if len(sys.argv) == 1:
        for target in SDKS:
            subprocess.run([sys.executable, '-I', '-B', str(Path(__file__).resolve()), target],
                           check=True, timeout=30)
    elif len(sys.argv) == 2 and sys.argv[1] in SDKS:
        sys.path.insert(0, str(SRC))
        asyncio.run(exercise(sys.argv[1]))
    else:
        raise SystemExit('Usage: python scripts/check_storage_sdk_isolation.py')
