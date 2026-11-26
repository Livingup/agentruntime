"""Public read-only diagnostics contract. No write command is reachable via REST."""
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Protocol

from pydantic import BaseModel

from ..models import Event, NodeInspection, TurnDigest

ProcessLogReader = Callable[[str], Awaitable[AsyncIterator[memoryview]]]


class EventsResponse(BaseModel):
    events: tuple[Event, ...]


class TaskOrchestrationGateway(Protocol):
    async def digest(self, task_id: str) -> TurnDigest: ...
    async def inspect(self, task_id: str, node_id: str, children_depth: int) -> NodeInspection: ...
    async def events(self, task_id: str, after_seq: int, limit: int) -> EventsResponse: ...
    async def process_log(self, task_id: str) -> AsyncIterator[memoryview]: ...
