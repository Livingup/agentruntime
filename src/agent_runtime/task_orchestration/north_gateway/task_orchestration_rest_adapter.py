"""Read-only HTTP diagnostics, behind the host's existing auth and bootstrap middleware."""
from fastapi import APIRouter, HTTPException
from fastapi.responses import StreamingResponse

from .task_orchestration_contracts import EventsResponse, NodeInspection, TaskOrchestrationGateway, TurnDigest


async def _read(operation):
    try:
        return await operation
    except KeyError as exc:
        raise HTTPException(404, detail='Orchestration resource not found') from exc
    except ValueError as exc:
        raise HTTPException(400, detail=str(exc)) from exc


def create_task_orchestration_router(gateway: TaskOrchestrationGateway) -> APIRouter:
    router = APIRouter()

    @router.get('/tasks/{task_id}/digest')
    async def digest(task_id: str) -> TurnDigest:
        return await _read(gateway.digest(task_id))

    @router.get('/tasks/{task_id}/nodes/{node_id}')
    async def inspect(task_id: str, node_id: str, children_depth: int = 1) -> NodeInspection:
        return await _read(gateway.inspect(task_id, node_id, children_depth))

    @router.get('/tasks/{task_id}/events')
    async def events(task_id: str, after_seq: int = 0, limit: int = 100) -> EventsResponse:
        return await _read(gateway.events(task_id, after_seq, limit))

    @router.get('/tasks/{task_id}/process-log', response_class=StreamingResponse,
                responses={200: {'content': {'text/markdown': {}}}, 404: {'description': 'No process log'}})
    async def process_log(task_id: str) -> StreamingResponse:
        try:
            chunks = await gateway.process_log(task_id)
        except FileNotFoundError as exc:
            raise HTTPException(404, detail='Process log not found') from exc
        return StreamingResponse(chunks, media_type='text/markdown')

    return router
