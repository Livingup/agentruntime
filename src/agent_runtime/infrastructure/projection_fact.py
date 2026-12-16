"""Durable source envelopes shared by the two business stores; never an SSE log."""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from weakref import WeakValueDictionary
from datetime import datetime
from typing import Any, Protocol

from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class ProjectionFact:
    key: str
    scene_id: str
    owner: str
    task_id: str
    conversation_id: str | None
    event: str
    created_at: str
    payload: dict[str, Any]
    root_id: str | None = None
    ordinal: int = field(default=0, compare=False)

    def __post_init__(self) -> None:
        if not all((self.key, self.scene_id, self.owner, self.task_id, self.event)):
            raise ValueError('Incomplete projection identity')
        datetime.fromisoformat(self.created_at)


class ProjectionSource(Protocol):
    async def pending_scenes(self, after: str, limit: int) -> list[str]: ...

    async def next_fact(self, scene_id: str | None = None) -> ProjectionFact | None: ...

    async def confirm_fact(self, fact: ProjectionFact) -> None: ...


class ProjectionRelay:
    """Drain committed domain events, not transport events. One reader per scene.

    Each source preserves transaction order. The source writer assigns an
    ordinal before commit, so a causally later write in another database
    cannot overtake its prerequisite after a restart or a wall-clock jump.
    """

    def __init__(self, project: Callable[[ProjectionFact], Awaitable[None]], *sources: ProjectionSource) -> None:
        self._project = project
        self._sources = sources
        self._locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()
        self._worker: asyncio.Task | None = None
        self._stop = asyncio.Event()
        self._retry = asyncio.Event()
        self._scan_lock = asyncio.Lock()

    async def _head(self, scene_id: str) -> tuple[ProjectionSource, ProjectionFact] | None:
        heads = await asyncio.gather(*(s.next_fact(scene_id) for s in self._sources))
        if not any(heads):
            return None
        # The reads do not share a snapshot. A prerequisite may have committed
        # after its source returned empty, but before we observed the dependent
        # write. Nonempty FIFO heads cannot advance while we hold the scene
        # lock. Only re-read the empty sources, now after the observed commit.
        empty = [i for i, head in enumerate(heads) if head is None]
        if empty:
            fresh = await asyncio.gather(*(self._sources[i].next_fact(scene_id) for i in empty))
            for i, head in zip(empty, fresh):
                heads[i] = head
        candidates = [(s, h) for s, h in zip(self._sources, heads) if h is not None]
        if any(h.scene_id != scene_id for _, h in candidates):
            raise ValueError('Projection source returned another scene')
        return min(candidates, key=lambda pair: (pair[1].ordinal, pair[1].created_at), default=None)

    async def drain(self, scene_id: str, limit: int = 64) -> bool:
        lock = self._locks.setdefault(scene_id, asyncio.Lock())
        async with lock:
            for _ in range(limit):
                head = await self._head(scene_id)
                if head is None:
                    return True
                source, fact = head
                await self._project(fact)
                await source.confirm_fact(fact)
        return False

    async def committed(self, scene_id: str) -> None:
        # A post-commit failure must not prompt the caller to re-run a command.
        try:
            if not await self.drain(scene_id):
                self._retry.set()
        except Exception:
            self._retry.set()
            logger.exception('projection.deferred')

    async def recover(self) -> None:
        # Read a bounded union. Advancing through only the first page of the
        # sorted union cannot skip a scene omitted by one source's LIMIT.
        async with self._scan_lock:
            after = ''
            while True:
                pages = await asyncio.gather(*(source.pending_scenes(after, 8) for source in self._sources))
                scenes = sorted({scene for page in pages for scene in page if scene > after})[:8]
                if not scenes:
                    return
                await asyncio.gather(*(self.committed(scene) for scene in scenes))
                after = scenes[-1]
                if len(scenes) < 8:
                    return

    async def start(self) -> None:
        if self._worker is not None:
            return
        try:
            await self.recover()
        except Exception:
            self._retry.set()
            logger.exception('projection.startup_deferred')
        self._stop.clear()
        self._worker = get_runtime_task_registry().create_task(
            self._pump(), task_name='projection-recovery', owner_type='chat_bubble_projection',
            owner_id='runtime', task_class='projection_recovery',
        )

    async def _pump(self) -> None:
        delay = 0.25
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._retry.wait(), timeout=10)
            except TimeoutError:
                pass
            self._retry.clear()
            if self._stop.is_set():
                break
            try:
                await self.recover()
            except Exception:
                logger.exception('projection.recovery_deferred')
                self._retry.set()
            if self._retry.is_set():
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=delay)
                except TimeoutError:
                    delay = min(10.0, 2 * delay)
            else:
                delay = 0.25

    async def aclose(self) -> None:
        self._stop.set()
        self._retry.set()
        if self._worker is not None:
            await self._worker
            self._worker = None
        try:
            async with asyncio.timeout(3):
                while True:
                    self._retry.clear()
                    await self.recover()
                    if not self._retry.is_set():
                        break
                    await asyncio.sleep(0.1)
        except Exception:
            logger.exception('projection.pending_on_shutdown')
