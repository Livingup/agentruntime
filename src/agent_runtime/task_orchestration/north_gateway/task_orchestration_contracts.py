"""Public read-only diagnostics contract. No write command is reachable via REST."""
from typing import Protocol

from pydantic import BaseModel

from ..models import Event, NodeInspection, TurnDigest


class EventsResponse(BaseModel):
    events: tuple[Event, ...]


class TaskOrchestrationGateway(Protocol):
    async def digest(self, task_id: str) -> TurnDigest: ...
    async def inspect(self, task_id: str, node_id: str, children_depth: int) -> NodeInspection: ...
    async def events(self, task_id: str, after_seq: int, limit: int) -> EventsResponse: ...
