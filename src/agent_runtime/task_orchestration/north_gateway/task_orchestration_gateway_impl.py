"""Read-only service adapter; domain rules stay in the orchestration service."""
from ..task_orchestration_service import TaskOrchestrationService
from .task_orchestration_contracts import EventsResponse, ProcessLogReader


class TaskOrchestrationGatewayImpl:
    def __init__(self, service: TaskOrchestrationService, process_log_reader: ProcessLogReader | None = None):
        self._service = service
        self._process_log_reader = process_log_reader

    async def process_log(self, task_id: str):
        if self._process_log_reader is None:
            raise FileNotFoundError
        return await self._process_log_reader(task_id)

    async def digest(self, task_id: str):
        return await self._service.digest(task_id)

    async def inspect(self, task_id: str, node_id: str, children_depth: int):
        return await self._service.inspect(task_id, node_id, children_depth)

    async def events(self, task_id: str, after_seq: int, limit: int) -> EventsResponse:
        return EventsResponse(events=await self._service.events(task_id, after_seq, limit))
