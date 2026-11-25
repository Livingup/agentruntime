from __future__ import annotations
import logging
from fastapi import APIRouter, HTTPException, Query

from agent_runtime.agent.north_gateway.agent_runtime_contracts import (
    call_runtime_gateway_async,
)

logger = logging.getLogger(__name__)

def create_focus_context_router(runtime_gateway, service) -> APIRouter:
    router = APIRouter()

    @router.get('/tasks/{task_id}/agents/{agent_instance_id}/focus')
    async def get_focus(task_id: str, agent_instance_id: str, offset: int = Query(0, ge=0), limit: int = Query(200, ge=1, le=500)):
        try:
            instance = await call_runtime_gateway_async(
                runtime_gateway,
                "aget_agent_instance",
                "get_agent_instance",
                agent_instance_id,
            )
            if instance is None or instance.task_id != task_id:
                raise KeyError(agent_instance_id)
        except KeyError as exc:
            raise HTTPException(404, detail='AGENT_INSTANCE_NOT_FOUND') from exc
        try:
            current_service = service() if callable(service) else service
            return await current_service.get_view(task_id=task_id, agent_instance_id=agent_instance_id, conversation_id=instance.conversation_id, offset=offset, limit=limit)
        except Exception as exc:
            logger.exception('Focus context storage unavailable')
            raise HTTPException(503, detail='FOCUS_CONTEXT_STORAGE_UNAVAILABLE') from exc

    return router
