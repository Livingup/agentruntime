"""Host-owned, recoverable collection of terminal conversations' cloud objects."""
from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from contextlib import suppress

from agent_runtime.file_resource.service import FileResourceService
from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry

logger = logging.getLogger(__name__)
_PAGE = 64
_PARALLEL = 2
_POLL_SECONDS = 15.0


class FileResourceReclaimer:
    """The durable inputs are bindings, terminal task state and the local outbox.

    Notifications only shorten the next scan. Scan and dispatch run independently:
    a slow bucket cannot stop reconciliation or hold a scene operation gate.
    """

    def __init__(self, current: Callable[[], FileResourceService],
                 is_terminal: Callable[[str], Awaitable[bool]],
                 owner_of: Callable[[str], Awaitable[str | None]],
                 *,
                 orphan_grace_seconds: float = 300.0) -> None:
        self._current = current
        self._is_terminal = is_terminal
        self._owner_of = owner_of
        self._orphan_grace_seconds = max(0.0, float(orphan_grace_seconds))
        self._cursor = 0
        self._loop: asyncio.AbstractEventLoop | None = None
        self._workers: list[asyncio.Task] = []
        self._closing = False
        self._scan = asyncio.Event()
        self._dispatch = asyncio.Event()

    def notify(self, task_id: str, status: str) -> None:
        loop = self._loop
        if loop is not None and not self._closing:
            with suppress(RuntimeError):
                loop.call_soon_threadsafe(self._scan.set)

    def start(self) -> None:
        if self._workers:
            return
        self._loop = asyncio.get_running_loop()
        self._closing = False
        self._scan, self._dispatch = asyncio.Event(), asyncio.Event()
        for name, signal, step in (('scan', self._scan, self.scan_page),
                                   ('delete', self._dispatch, self.dispatch_batch)):
            self._workers.append(get_runtime_task_registry().create_task(
                self._run(signal, step), task_name=f'file-resource-reclaim-{name}',
                owner_type='server', owner_id='runtime_lifespan', task_class='file_resource_reclamation',
            ))

    def stop(self) -> None:
        self._closing = True
        self._scan.set()
        self._dispatch.set()

    async def aclose(self) -> None:
        self.stop()
        if self._workers:
            await asyncio.wait(self._workers)
        self._workers.clear()
        self._loop = None

    async def _run(self, signal: asyncio.Event, step: Callable[[], Awaitable[bool]]) -> None:
        while not self._closing:
            signal.clear()
            try:
                more = await step()
            except Exception as exc:
                logger.warning('文件回收批次失败 operation=%s error=%s', step.__name__, type(exc).__name__)
                more = False
            if not self._closing:
                with suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(signal.wait(), timeout=0.05 if more else _POLL_SECONDS)

    async def scan_page(self) -> bool:
        service = self._current()
        page = await service.areclamation_page(self._cursor, _PAGE)
        if not page:
            self._cursor = 0
            now = time.time()
            depth, _, _, _ = await service.ahandoff_unbound_deferred_archives(
                now - self._orphan_grace_seconds, now, _PAGE,
            )
            if depth:
                self._dispatch.set()
            return False
        terminal: dict[str, bool] = {}
        owners: dict[str, str] = {}
        unresolved: set[str] = set()
        eligible = []
        for rowid, cid, rid, task_id, released in page:
            if self._closing:
                return False
            if not released:
                if not task_id:
                    if cid not in owners and cid not in unresolved:
                        owner = await self._owner_of(cid)
                        if owner:
                            owners[cid] = owner
                        else:
                            unresolved.add(cid)
                    task_id = owners.get(cid)
                if not task_id:
                    continue
                if task_id not in terminal:
                    try:
                        terminal[task_id] = await self._is_terminal(task_id)
                    except KeyError:
                        terminal[task_id] = False
                if not terminal[task_id]:
                    continue
            eligible.append((rowid, cid, rid, task_id, released))
        if unresolved:
            logger.warning('文件回收跳过未知归属 conversation_count=%d', len(unresolved))
        full = False
        if eligible or owners:
            depth, age, blocked, full = await service.ahandoff_releases(eligible, owners, time.time())
            if depth:
                self._dispatch.set()
            log = logger.warning if full or blocked else logger.info
            log('文件回收交接 candidates=%d depth=%d oldest_seconds=%.1f blocked=%d full=%s',
                len(eligible), depth, age, blocked, full)
        # Advance even past active tasks. A new binding behind the cursor is seen next sweep.
        self._cursor = page[-1][0] if len(page) == _PAGE and not full else 0
        if self._cursor == 0:
            now = time.time()
            orphan_depth, _, _, _ = await service.ahandoff_unbound_deferred_archives(
                now - self._orphan_grace_seconds, now, _PAGE,
            )
            if orphan_depth:
                self._dispatch.set()
        return bool(self._cursor)

    async def dispatch_batch(self) -> bool:
        service = self._current()
        due = await service.adue_evictions(time.time(), _PARALLEL)
        if not due or self._closing:
            return False
        results = await asyncio.gather(*(service.aevict_version(rid, target) for rid, target in due),
                                       return_exceptions=True)
        for result in results:
            if isinstance(result, BaseException):
                logger.warning('文件回收领取或结算失败 error=%s', type(result).__name__)
        return len(due) == _PARALLEL and not any(isinstance(r, BaseException) for r in results)
