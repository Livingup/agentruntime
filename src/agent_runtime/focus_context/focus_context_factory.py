"""Explicit composition root; no module-global focus-context service."""
from .infrastructure.sqlite_focus_context_repository import SqliteFocusContextRepository
from .focus_service import FocusContextService
from .inner_brain_runner import InnerBrainRunner
from .job_scheduler import FocusJobScheduler
from .t2_compactor import T2CompactorRunner


def create_focus_context_service(
    *,
    data_dir,
    conversation_repository,
    llm_request_service,
    local_tool_gateway,
    llm_registry_gateway,
    runtime_gateway,
    settings_repository=None,
    event_publisher,
    sqlite_engine=None,
):
    repository = SqliteFocusContextRepository(data_dir, sqlite_engine=sqlite_engine)
    t2_runner = T2CompactorRunner(
        llm_request_service=llm_request_service,
        local_tool_gateway=local_tool_gateway,
        llm_registry_gateway=llm_registry_gateway,
        runtime_gateway=runtime_gateway,
        repository=repository,
        conversation_repository=conversation_repository,
        event_publisher=event_publisher,
    )
    service = FocusContextService(
        repository=repository,
        conversation_repository=conversation_repository,
        event_publisher=event_publisher,
        statistics_refresher=llm_request_service.refresh_conversation_statistics,
        t2_runner=t2_runner,
    )
    runner = InnerBrainRunner(
        llm_request_service=llm_request_service,
        local_tool_gateway=local_tool_gateway,
        llm_registry_gateway=llm_registry_gateway,
        runtime_gateway=runtime_gateway,
        settings_repository=settings_repository,
        repository=repository,
    )
    service.scheduler = FocusJobScheduler(
        repository=repository,
        conversation_repository=conversation_repository,
        runner=runner,
        service=service,
    )
    return service
