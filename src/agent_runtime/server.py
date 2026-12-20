from __future__ import annotations

import asyncio
import inspect
import logging
import os
import time
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from threading import RLock
from typing import Any

import uvicorn
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware

from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread, shutdown_blocking_executors
from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry, shutdown_runtime_tasks
from agent_runtime.infrastructure.sqlite_maintenance import (
    acquire_runtime_presence_leases,
    get_sqlite_maintenance_coordinator,
)
from agent_runtime.logs_management.service import (
    controlled_log_database_paths,
    run_pending_log_compactions_at_startup,
 )

from agent_runtime.auth.models import RuntimeAuthFailureReason
from agent_runtime.auth.runtime_access_policy import (
    LOCAL_BOOTSTRAP_REQUIRED_DETAIL,
    NO_ACCOUNT_API_RESTRICTED_DETAIL,
    RuntimeBootstrapAccessPolicy,
    is_first_run_local_only_path,
    is_no_account_api_allowed_path,
)
from agent_runtime.config import ConfigRegistry
from agent_runtime.frontend_static import mount_frontend_static

logger = logging.getLogger("agent_runtime.serve")
_RUNTIME_AUTH_FAILURE_DETAIL = "未登录或登录已过期，请重新登录。"


def _runtime_auth_failure_body(reason: RuntimeAuthFailureReason) -> dict[str, str]:
    code = reason.value if hasattr(reason, "value") else str(reason)
    return {
        "detail": _RUNTIME_AUTH_FAILURE_DETAIL,
        "code": code,
    }


async def _run_runtime_auth_operation(request, operation: str, func, *args, **kwargs):
    """Time the native auth operation; isolate synchronous compatibility callables."""
    started_at = time.perf_counter()
    try:
        if inspect.iscoroutinefunction(func):
            return await func(*args, **kwargs)
        return await monitored_to_thread(
            func, *args,
            operation=operation,
            caller="runtime_auth_middleware",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={
                "component": "runtime_auth",
                "trace_id": getattr(request.state, "network_trace_id", None),
            },
            **kwargs,
        )
    finally:
        phases = getattr(request.state, "runtime_request_phases_ms", None)
        if phases is None:
            phases = {}
            request.state.runtime_request_phases_ms = phases
        phases[operation] = round(phases.get(operation, 0.0) + (time.perf_counter() - started_at) * 1000, 3)


# 所有前端离开后，只有连续 30 分钟没有新的任务/执行活动，才允许自动卸载 scene 运行态内存。
SCENE_VACANT_IDLE_EXPIRATION_SECONDS: float = 30 * 60


def _timestamp_from_datetime(value: Any) -> float | None:
    if value is None:
        return None
    try:
        return value.timestamp()
    except Exception:
        return None


def _max_activity_timestamp(*values: Any) -> float | None:
    timestamps = [
        timestamp
        for timestamp in (_timestamp_from_datetime(value) for value in values)
        if timestamp is not None
    ]
    return max(timestamps) if timestamps else None


def can_scene_session_expire(
    session: Any,
    agent_runtime_gateway: Any,
    *,
    expiration_seconds: float = SCENE_VACANT_IDLE_EXPIRATION_SECONDS,
    now: float | None = None,
) -> bool:
    """判断空置 scene 是否已满足自动内存卸载门禁。

    自动卸载必须同时满足：scene 没有任何前端客户端、空置已持续 30 分钟，且 task/agent
    在这 30 分钟内没有新的运行态活动。检查异常时保守拒绝卸载，避免误判。
    """
    from agent_runtime.agent.agent_instance import AGENT_INSTANCE_STATUS_RUNNING

    current_now = time.time() if now is None else now
    vacant_since_at = getattr(session, "vacant_since_at", None)
    if vacant_since_at is None:
        return False
    if current_now - vacant_since_at < expiration_seconds:
        return False
    try:
        tasks = agent_runtime_gateway.list_scene_tasks(session.scene_id)
        latest_activity_at = vacant_since_at
        for task in tasks:
            task_activity_at = _max_activity_timestamp(
                task.created_at,
                task.updated_at,
                task.started_at,
                task.paused_at,
                task.finished_at,
                task.failed_at,
            )
            if task_activity_at is not None:
                latest_activity_at = max(latest_activity_at, task_activity_at)
            for instance_id in task.agent_instance_ids:
                try:
                    instance = agent_runtime_gateway.get_agent_instance(instance_id)
                except KeyError:
                    continue
                if instance.status == AGENT_INSTANCE_STATUS_RUNNING:
                    return False
                instance_activity_at = _max_activity_timestamp(
                    instance.created_at,
                    instance.updated_at,
                    instance.started_at,
                    instance.paused_at,
                    instance.finished_at,
                    instance.failed_at,
                )
                if instance_activity_at is not None:
                    latest_activity_at = max(latest_activity_at, instance_activity_at)
        return current_now - latest_activity_at >= expiration_seconds
    except Exception:
        logger.exception("Scene 自动卸载条件判断失败，保守跳过本轮: scene_id=%s", session.scene_id)
        return False


async def unload_expired_scene_runtime_memory(
    session: Any,
    *,
    scene_session_registry: Any,
    agent_runtime_gateway: Any,
    conversation_repository: Any = None,
    communication_gateway: Any = None,
    chat_bubble_projection_service: Any = None,
) -> dict[str, int | bool]:
    """空置 30 分钟后的纯内存卸载，绝不停止未结束任务或改写持久化业务状态。"""
    from agent_runtime.agent.agent_instance import AGENT_INSTANCE_STATUS_RUNNING
    from agent_runtime.agent.north_gateway.agent_runtime_contracts import call_runtime_gateway_async

    if scene_session_registry is not None and scene_session_registry.is_open(session.scene_id):
        return {
            "skipped": True,
            "evicted_conversation_caches": 0,
            "shrunk_stream_events": 0,
        }

    tasks = await call_runtime_gateway_async(
        agent_runtime_gateway,
        "alist_scene_tasks",
        "list_scene_tasks",
        session.scene_id,
    )
    for task in tasks:
        if task.is_terminal:
            continue
        for instance_id in task.agent_instance_ids:
            try:
                instance = await call_runtime_gateway_async(
                    agent_runtime_gateway,
                    "aget_agent_instance",
                    "get_agent_instance",
                    instance_id,
                )
            except KeyError:
                continue
            if instance.status == AGENT_INSTANCE_STATUS_RUNNING:
                return {
                    "skipped": True,
                    "evicted_conversation_caches": 0,
                    "shrunk_stream_events": 0,
                }

    if scene_session_registry is not None and scene_session_registry.is_open(session.scene_id):
        return {
            "skipped": True,
            "evicted_conversation_caches": 0,
            "shrunk_stream_events": 0,
        }

    task_ids = [task.task_id for task in tasks]
    evicted_conversation_caches = 0
    if conversation_repository is not None:
        evict_fn = getattr(conversation_repository, "evict_task_caches", None)
        if callable(evict_fn):
            evicted_conversation_caches = int(evict_fn(task_ids))

    shrunk_stream_events = 0
    if communication_gateway is not None:
        reclaim_fn = getattr(communication_gateway, "reclaim_idle_stream", None)
        if callable(reclaim_fn):
            shrunk_stream_events = int(reclaim_fn(f"stream-scene-{session.scene_id}"))

    if chat_bubble_projection_service is not None:
        evict_bubble_fn = getattr(chat_bubble_projection_service, "aevict_scene_state", None)
        if callable(evict_bubble_fn):
            await evict_bubble_fn(session.scene_id)

    logger.info(
        "Scene 空置内存卸载完成（保留任务与持久化会话状态）: scene_id=%s, task_count=%d, evicted_conversation_caches=%d, shrunk_stream_events=%d",
        session.scene_id,
        len(task_ids),
        evicted_conversation_caches,
        shrunk_stream_events,
    )
    return {
        "skipped": False,
        "evicted_conversation_caches": evicted_conversation_caches,
        "shrunk_stream_events": shrunk_stream_events,
    }


def _current_task_name() -> str | None:
    task = asyncio.current_task()
    return task.get_name() if task is not None else None


class _SwitchableRuntimeComponent:
    """线程安全的运行时组件代理。

    bootstrap 首启时普通 API 被限制，但路由和服务对象仍可能已经持有局部组件引用。
    该代理允许 durable readiness 完成后在同一进程把这些引用切换到完整模式组件，
    避免继续使用启动时的本地 bootstrap 仓储。
    """

    def __init__(self, target: object) -> None:
        self._target = target
        self._lock = RLock()

    @property
    def target(self) -> object:
        with self._lock:
            return self._target

    def set_target(self, target: object) -> None:
        with self._lock:
            self._target = target

    def __getattr__(self, name: str):
        return getattr(self.target, name)


class _ApplicationFileResources:
    """One application's resource routing; the storage engines outlive this scope's jobs."""

    def __init__(self, config_accessor, *, sqlite_engine, file_io_service) -> None:
        from agent_runtime.file_resource.factory import FileResourceServiceFactory
        from agent_runtime.file_resource.service import ResourceOperationGates
        from agent_runtime.file_resource.upload_task_service import FileResourceUploadTaskService

        gates = ResourceOperationGates()

        def build():
            return FileResourceServiceFactory.create_from_config(
                config_accessor(), sqlite_engine=sqlite_engine, file_io_service=file_io_service,
                operation_gates=gates,
            )

        self._gates = gates
        self._build = build
        self.service = _SwitchableRuntimeComponent(build())
        gates.bind_service_resolver(self.current)
        self.uploads = FileResourceUploadTaskService(service_getter=self.current)

    def current(self):
        return self.service.target

    def refresh(self) -> None:
        # Build first. A settings/factory error must not displace the previous target.
        self.service.set_target(self._build())

    async def aclose(self) -> None:
        await self._gates.aclose_deferred_uploads()


def load_runtime_config(
    config_file_path: str | Path,
    env_file_path: str | Path | None = None,
    *,
    watch: bool = True,
) -> None:
    ConfigRegistry.load(
        str(Path(config_file_path).resolve()),
        str(Path(env_file_path).resolve()) if env_file_path is not None else None,
        watch=watch,
    )


def create_app(
    frontend_dist_dir: str | Path | None = None,
    *,
    runtime_bind_host: str | None = None,
    file_io_service: Any | None = None,
    sqlite_engine: Any | None = None,
) -> FastAPI:
    from agent_runtime.prompt_template.prompt_template_factory import PromptTemplateFactory
    from agent_runtime.prompt_template.north_gateway.prompt_snippet_rest_adapter import (
        create_prompt_snippet_router,
    )
    from agent_runtime.tool.local_tool_factory import LocalToolFactory
    from agent_runtime.tool.north_gateway.local_tool_rest_adapter import (
        create_local_tool_router,
    )
    from agent_runtime.skill.skill_factory import SkillFactory
    from agent_runtime.skill.north_gateway.skill_rest_adapter import create_skill_router
    from agent_runtime.mcp.mcp_client.mcp_client_factory import McpClientFactory
    from agent_runtime.mcp.mcp_client.north_gateway.mcp_client_rest_adapter import (
        create_mcp_config_router,
        create_mcp_router,
    )
    from agent_runtime.agent_definition.agent_definition_factory import (
        AgentDefinitionFactory,
    )
    from agent_runtime.agent_definition.north_gateway.agent_definition_rest_adapter import (
        create_agent_definition_router,
    )
    from agent_runtime.agent.agent_runtime_factory import AgentRuntimeFactory
    from agent_runtime.agent.north_gateway.agent_runtime_contracts import (
        call_runtime_gateway_async,
    )
    from agent_runtime.agent.north_gateway.agent_runtime_rest_adapter import (
        create_agent_runtime_router,
    )
    from agent_runtime.agent.agent_execution_factory import AgentExecutionFactory
    from agent_runtime.task_orchestration.task_orchestration_factory import TaskOrchestrationFactory
    from agent_runtime.task_orchestration.north_gateway.task_orchestration_gateway_impl import TaskOrchestrationGatewayImpl
    from agent_runtime.task_orchestration.north_gateway.task_orchestration_rest_adapter import create_task_orchestration_router
    from agent_runtime.agent.execution_loop_logger import AgentExecutionLoopLogger
    from agent_runtime.agent.orchestrator_process_logger import OrchestratorProcessLogger
    from agent_runtime.file_io import FileIoFactory
    from agent_runtime.llm_model_registry.llm_model_registry_factory import (
        LlmModelRegistryFactory,
    )
    from agent_runtime.llm_model_registry.north_gateway.llm_model_registry_rest_adapter import (
        create_llm_model_registry_router,
    )
    from agent_runtime.llm_model_registry.llm_execution_policy import (
        UNSUPPORTED_INPUT_MODALITY_STRATEGY_SKIP_CANDIDATE,
    )
    from agent_runtime.llm_api_protocol import (
        API_FORMAT_OPENAI_IMAGES_GENERATIONS,
        API_FORMAT_OPENAI_RESPONSES,
    )
    from agent_runtime.llm_http_trace.llm_http_trace_factory import (
        LlmHttpTraceFactory,
    )
    from agent_runtime.llm_http_trace.north_gateway.llm_http_trace_rest_adapter import (
        create_llm_http_trace_router,
    )
    from agent_runtime.llm_client import LlmClientFactory
    from agent_runtime.llm_client.policy_probe import test_execution_policy
    from agent_runtime.llm_client.settings_repository import create_llm_client_settings_repository
    from agent_runtime.llm_client.north_gateway.llm_client_settings_rest_adapter import (
        create_llm_client_settings_router,
    )
    from agent_runtime.llm_client.llm_runtime_event_publish_queue import (
        llm_runtime_event_publish_admission_snapshot,
    )
    from agent_runtime.image_generation.north_gateway.image_generation_rest_adapter import (
        create_image_generation_router,
    )
    from agent_runtime.image_generation.service import ImageGenerationService
    from agent_runtime.image_generation.settings_repository import create_image_generation_settings_repository
    from agent_runtime.web_tools.north_gateway.web_tools_rest_adapter import (
        create_web_tools_router,
    )
    from agent_runtime.web_tools.service import WebToolsService
    from agent_runtime.web_tools.settings_repository import create_web_tools_settings_repository
    from agent_runtime.conversation_message.south_gateway.resource_resolver.media_ingestion import FileResourceMediaIngestion
    from agent_runtime.file_resource.shared_service import reset_file_resource_services_for_runtime_mode_change
    from agent_runtime.system_settings.system_settings_factory import (
        SystemSettingsFactory,
    )
    from agent_runtime.system_settings.north_gateway.system_settings_rest_adapter import (
        create_system_settings_router,
    )
    from agent_runtime.machine_network.machine_network_factory import MachineNetworkFactory
    from agent_runtime.machine_network.north_gateway.lan_access_rest_adapter import (
        create_lan_access_router,
    )
    from agent_runtime.file_tools.workspace_git_status_service import WorkspaceGitStatusService
    from agent_runtime.file_tools.workspace_rest_adapter import create_workspace_router
    from agent_runtime.communication.communication_factory import CommunicationFactory
    from agent_runtime.chat_bubble.chat_bubble_factory import ChatBubbleFactory
    from agent_runtime.chat_bubble.chat_bubble_projection_service import ChatBubbleProjectionService
    from agent_runtime.infrastructure.projection_fact import ProjectionRelay
    from agent_runtime.communication.north_gateway.communication_rest_adapter import (
        create_communication_router,
    )
    from agent_runtime.scene.scene_factory import SceneFactory
    from agent_runtime.scene.north_gateway.scene_rest_adapter import create_scene_router
    from agent_runtime.scene.scene_session_registry import SceneSessionRegistry
    from agent_runtime.terminal.terminal_factory import TerminalFactory
    from agent_runtime.terminal.north_gateway.terminal_rest_adapter import (
        create_terminal_router,
    )
    from agent_runtime.conversation_message.infrastructure import SqliteConversationRepository
    from agent_runtime.file_resource.north_gateway.file_resource_rest_adapter import (
        create_file_resource_router,
    )
    from agent_runtime.context_compression.north_gateway.context_compression_rest_adapter import (
        create_context_compression_router,
    )
    from agent_runtime.context_compression.prompt_repository import (
        create_context_compression_worker_prompt_repository,
    )
    from agent_runtime.context_compression.settings_repository import (
        create_context_compression_settings_repository,
    )
    from agent_runtime.lacp.lacp_factory import LacpFactory
    from agent_runtime.lacp.north_gateway.lacp_rest_adapter import create_lacp_router
    from agent_runtime.lasp_client.bridge import LaspAgentInstanceLifecycleObserver
    from agent_runtime.lasp_client.lasp_client_factory import LaspClientFactory
    from agent_runtime.lasp_client.runtime_event_publisher import LaspFilteringRuntimeEventPublisher
    from agent_runtime.lasp_client.north_gateway.lasp_client_rest_adapter import (
        create_lasp_client_router,
    )
    from agent_runtime.lasp_hub.lasp_hub_factory import LaspHubFactory
    from agent_runtime.lasp_hub.north_gateway.lasp_hub_discovery_adapter import (
        create_lasp_discovery_router,
    )
    from agent_runtime.lasp_hub.north_gateway.lasp_hub_rest_adapter import (
        create_lasp_hub_router,
    )
    from agent_runtime.auth.factory import RuntimeAuthFactory
    from agent_runtime.auth.north_gateway.auth_rest_adapter import create_runtime_auth_router
    from agent_runtime.cloud_user_config.north_gateway.bootstrap_rest_adapter import (
        create_runtime_bootstrap_router,
    )
    from agent_runtime.cloud_user_config.postgres_store import PostgresUserConfigStore
    from agent_runtime.logs_management.service import LogsManagementService, log_store_paths_from_config
    from agent_runtime.logs_management.north_gateway.logs_management_rest_adapter import (
        create_logs_management_router,
    )
    from agent_runtime.runtime_health import (
        EventLoopLagMonitor,
        runtime_concurrency_health_snapshot,
        runtime_concurrency_limit,
        runtime_file_io_health_summary,
        runtime_sqlite_engine_health_summary,
        runtime_task_health_summary,
    )
    from agent_runtime.runtime_network_monitor import (
        get_current_trace_id,
        new_network_trace_id,
        reset_current_trace_id,
        runtime_network_monitor,
        set_current_trace_id,
    )
    from agent_runtime.infrastructure.runtime_perf_monitor import RuntimePerfMonitor
    from agent_runtime.sqlite_engine import SqliteEngineFactory
    from agent_runtime.cloud_user_config.bootstrap_readiness import BootstrapReadinessReader
    from agent_runtime.cloud_user_config.local_state import BootstrapDatabaseBinding

    startup_log_paths = log_store_paths_from_config()
    controlled_paths = controlled_log_database_paths(startup_log_paths)
    try:
        startup_compaction_results = run_pending_log_compactions_at_startup(
            controlled_paths=controlled_paths,
        )
        if startup_compaction_results:
            logger.info(
                "Runtime startup pending SQLite compactions processed: count=%d",
                len(startup_compaction_results),
            )
    except Exception:  # noqa: BLE001 - a pending manifest must remain retryable without blocking API startup
        logger.exception("Runtime startup pending SQLite compaction runner failed; manifests remain pending.")
    runtime_presence_leases = acquire_runtime_presence_leases(controlled_paths)
    if runtime_presence_leases is None:
        raise RuntimeError(
            "无法取得受控日志数据库 Runtime presence leases；为避免未协调的离线替换，Runtime 未启动。"
        )

    registry = ConfigRegistry.instance()
    startup_cloud_user_config_database = registry.cloud_user_config_database
    cloud_user_config_database_active_at_start = startup_cloud_user_config_database.is_postgresql_enabled
    if cloud_user_config_database_active_at_start:
        registry.activate_cloud_database(startup_cloud_user_config_database)
    active_database_config_key_at_start = (
        (
            startup_cloud_user_config_database.host,
            startup_cloud_user_config_database.port,
            startup_cloud_user_config_database.database,
            startup_cloud_user_config_database.username,
            startup_cloud_user_config_database.sslmode,
        )
        if cloud_user_config_database_active_at_start
        else None
    )
    runtime_full_mode_active = cloud_user_config_database_active_at_start
    owns_file_io_service = file_io_service is None
    if file_io_service is None:
        file_io_service = FileIoFactory.create(
            push_task_registry=get_runtime_task_registry(),
            trace_id_provider=get_current_trace_id,
        )
    owns_sqlite_engine = sqlite_engine is None
    if sqlite_engine is None:
        sqlite_engine = SqliteEngineFactory.create(
            maintenance_lease=get_sqlite_maintenance_coordinator(),
            push_task_registry=get_runtime_task_registry(),
            trace_id_provider=get_current_trace_id,
        )
    bootstrap_readiness = BootstrapReadinessReader(sqlite_engine)
    orchestrator_process_logger = OrchestratorProcessLogger(
        registry.agent_runtime.orchestrator_log_dir, file_io_service=file_io_service,
    )
    execution_loop_logger = AgentExecutionLoopLogger(
        trace_dir_accessor=lambda: ConfigRegistry.instance().agent_runtime.trace_dir,
        file_io_service=file_io_service,
    )

    prompt_gateway = _SwitchableRuntimeComponent(
        PromptTemplateFactory.create(sqlite_engine=sqlite_engine, file_io_service=file_io_service)
    )
    skill_gateway = SkillFactory.create(sqlite_engine=sqlite_engine, file_io_service=file_io_service)
    mcp_gateway = _SwitchableRuntimeComponent(
        McpClientFactory.create(
            sqlite_engine=sqlite_engine,
            file_io_service=file_io_service,
            hydrate_metadata=False,
        )
    )
    from agent_runtime.mcp.mcp_meta_tools.mcp_meta_tools import (
        configure as configure_mcp_meta_tools,
    )
    configure_mcp_meta_tools(mcp_gateway)
    agent_definition_gateway = _SwitchableRuntimeComponent(
        AgentDefinitionFactory.create(sqlite_engine=sqlite_engine, file_io_service=file_io_service)
    )
    communication_gateway = CommunicationFactory.create(sqlite_engine=sqlite_engine)
    chat_bubble_service = ChatBubbleFactory.create(sqlite_engine=sqlite_engine)
    chat_bubble_projection_service = ChatBubbleProjectionService(
        chat_bubble_service=chat_bubble_service,
        communication_gateway=communication_gateway,
    )
    app_resources = _ApplicationFileResources(
        lambda: ConfigRegistry.instance().file_resource_service, sqlite_engine=sqlite_engine, file_io_service=file_io_service,
    )
    file_resource_service = app_resources.service
    current_resources = app_resources.current
    upload_task_service = app_resources.uploads
    media_ingestion = FileResourceMediaIngestion(current_service=current_resources)
    conversation_repository = SqliteConversationRepository(
        ConfigRegistry.instance().conversation_repository.data_dir,
        file_resource_service_getter=current_resources,
        sqlite_engine=sqlite_engine,
        file_io_service=file_io_service,
    )
    context_compression_prompt_repository = create_context_compression_worker_prompt_repository(
        lambda: ConfigRegistry.instance().legacy_context_archive_dir,
        sqlite_engine=sqlite_engine,
    )
    context_compression_settings_repository = create_context_compression_settings_repository(
        lambda: ConfigRegistry.instance().legacy_context_archive_dir,
        sqlite_engine=sqlite_engine,
    )
    scene_gateway = SceneFactory.create(sqlite_engine=sqlite_engine, file_io_service=file_io_service)
    agent_runtime_gateway = AgentRuntimeFactory.create(
        scene_gateway=scene_gateway,
        communication_gateway=communication_gateway,
        sqlite_engine=sqlite_engine,
        file_resource_service_getter=current_resources,
    )
    projection_relay = ProjectionRelay(
        chat_bubble_projection_service.project_fact, agent_runtime_gateway, conversation_repository,
    )
    agent_runtime_gateway.bind_projection(projection_relay)
    conversation_repository.bind_projection(projection_relay)

    def _new_orchestration_service():
        return TaskOrchestrationFactory.create(sqlite_engine=sqlite_engine, runtime_gateway=agent_runtime_gateway)

    orchestration = _SwitchableRuntimeComponent(_new_orchestration_service())
    scene_session_registry_holder: list[SceneSessionRegistry | None] = [None]
    workspace_git_status_service = WorkspaceGitStatusService(
        file_io_service=file_io_service,
        communication_gateway=communication_gateway,
        scene_session_registry_getter=lambda: scene_session_registry_holder[0],
    )
    tool_gateway = LocalToolFactory.create(
        execution_loop_logger=execution_loop_logger, file_io_service=file_io_service,
        file_resource_service_getter=current_resources, task_orchestration_service=orchestration,
        on_workspace_mutated=workspace_git_status_service.notify_workspace_mutated,
    )
    llm_model_registry_gateway = _SwitchableRuntimeComponent(LlmModelRegistryFactory.create(sqlite_engine=sqlite_engine))
    image_generation_registry_gateway = _SwitchableRuntimeComponent(
        LlmModelRegistryFactory.create_image_generation_registry(sqlite_engine=sqlite_engine)
    )
    llm_http_trace_service = LlmHttpTraceFactory.create(sqlite_engine=sqlite_engine)
    image_generation_settings_repository = create_image_generation_settings_repository(
        lambda: ConfigRegistry.instance().llm_model_registry.registry_dir,
        sqlite_engine=sqlite_engine,
    )
    image_generation_service = _SwitchableRuntimeComponent(
        ImageGenerationService(
            settings_repository=image_generation_settings_repository,
            llm_registry_gateway=image_generation_registry_gateway,
            file_resource_service=current_resources(),
            llm_request_service=LlmClientFactory.create(media_ingestion=media_ingestion),
            file_io_service=file_io_service,
        )
    )
    web_tools_service = _SwitchableRuntimeComponent(
        WebToolsService(
            settings_repository=create_web_tools_settings_repository(
                lambda: ConfigRegistry.instance().llm_model_registry.registry_dir,
                sqlite_engine=sqlite_engine,
            ),
            llm_registry_gateway=llm_model_registry_gateway,
            llm_request_service=LlmClientFactory.create(media_ingestion=media_ingestion),
        )
    )
    llm_client_settings_repository = _SwitchableRuntimeComponent(
        create_llm_client_settings_repository(
            lambda: ConfigRegistry.instance().llm_model_registry.registry_dir,
            sqlite_engine=sqlite_engine,
        )
    )
    runtime_auth_service = RuntimeAuthFactory.create_service(sqlite_engine=sqlite_engine)
    # Bootstrap can be promoted once. Routing changes target; already accepted work still
    # belongs to the original engine. Both use this application's storage lifetime.
    owned_execution_engines = []
    lasp_client_holder: list[Any] = [None]

    def _new_execution_engine(*, install_templates: bool = True):
        engine = AgentExecutionFactory.create(
            mcp_client_gateway=mcp_gateway,
            skill_gateway=skill_gateway,
            execution_loop_logger=execution_loop_logger,
            orchestrator_process_logger=orchestrator_process_logger,
            file_io_service=file_io_service,
            sqlite_engine=sqlite_engine,
            runtime_gateway=agent_runtime_gateway,
            task_orchestration_service=orchestration,
            conversation_repository=conversation_repository,
            communication_gateway=communication_gateway,
            file_resource_service_getter=current_resources,
            required_event_publisher=LaspFilteringRuntimeEventPublisher(lambda: lasp_client_holder[0]),
            after_communication_publish=chat_bubble_projection_service.on_runtime_progress,
            install_templates=install_templates,
        )
        owned_execution_engines.append(engine)
        return engine

    agent_execution_engine = _SwitchableRuntimeComponent(_new_execution_engine(install_templates=False))
    lacp_bridge = _SwitchableRuntimeComponent(
        LacpFactory.create_bridge(
            runtime_gateway=agent_runtime_gateway,
            agent_definition_gateway=agent_definition_gateway,
            execution_engine=agent_execution_engine,
            file_resource_service_getter=current_resources,
            sqlite_engine=sqlite_engine,
            file_io_service=file_io_service,
        )
    )
    lacp_client = LacpFactory.create_client(sqlite_engine=sqlite_engine, file_io_service=file_io_service)
    lacp_settings_repository = _SwitchableRuntimeComponent(
        LacpFactory.create_settings_repository(sqlite_engine=sqlite_engine)
    )
    lasp_hub_settings_repository = _SwitchableRuntimeComponent(
        LaspHubFactory.create_settings_repository(sqlite_engine=sqlite_engine)
    )

    def _new_lasp_hub_service():
        return LaspHubFactory.create_service(
            settings_repository=lasp_hub_settings_repository.target,
            communication_gateway=communication_gateway,
            llm_model_registry_gateway=llm_model_registry_gateway,
            sqlite_engine=sqlite_engine,
            file_io_service=file_io_service,
            effective_bind_host_accessor=lambda: (
                runtime_bind_host or ConfigRegistry.instance().agent_runtime_service.service_host
            ),
            effective_port_accessor=lambda: int(
                ConfigRegistry.instance().agent_runtime_service.service_port
            ),
            runtime_ready_checker=lambda: runtime_full_mode_active and not runtime_stopping,
        )

    def _new_lasp_client():
        return LaspClientFactory.create_client(
            runtime_gateway=agent_runtime_gateway,
            scene_gateway=scene_gateway,
            agent_definition_gateway=agent_definition_gateway,
            llm_model_registry_gateway=llm_model_registry_gateway,
            execution_engine=agent_execution_engine,
            file_resource_service_getter=current_resources,
            sqlite_engine=sqlite_engine,
            file_io_service=file_io_service,
            local_port_accessor=lambda: int(
                ConfigRegistry.instance().agent_runtime_service.service_port
            ),
            local_hub_settings_repository=lasp_hub_settings_repository,
        )

    lasp_hub_service = _SwitchableRuntimeComponent(_new_lasp_hub_service())
    lasp_hub_gateway = _SwitchableRuntimeComponent(
        LaspHubFactory.create_gateway(lasp_hub_service.target)
    )
    lasp_client_component = _new_lasp_client()
    lasp_client_holder[0] = lasp_client_component
    lasp_client_gateway = _SwitchableRuntimeComponent(
        LaspClientFactory.create_gateway(lasp_client_component)
    )
    agent_runtime_gateway.add_agent_instance_lifecycle_observer(
        LaspAgentInstanceLifecycleObserver(lambda: lasp_client_holder[0])
    )
    scene_gateway.add_archive_listener(
        lambda workspace_path, scene_id: (
            lasp_client_holder[0].notify_scene_archived(workspace_path, scene_id)
            if lasp_client_holder[0] is not None
            else None
        )
    )
    agent_definition_gateway.add_change_listener(
        lambda: lasp_client_holder[0].notify_agents_changed() if lasp_client_holder[0] is not None else None
    )
    unsubscribe_lasp_cloud_revision = PostgresUserConfigStore.subscribe_revision_published(
        lambda _rev=None: (
            lasp_client_holder[0].notify_agents_changed()
            if lasp_client_holder[0] is not None
            else None
        )
    )
    logs_management_service = LogsManagementService(
        paths_accessor=lambda: log_store_paths_from_config(terminal_db=startup_log_paths.terminal_db),
        file_io_service=file_io_service,
        sqlite_engine=sqlite_engine,
        retention_config_accessor=lambda: ConfigRegistry.instance().logs_retention,
        llm_trace_config_accessor=lambda: ConfigRegistry.instance().llm_http_trace,
    )
    agent_runtime_gateway.add_task_terminal_listener(
        logs_management_service.enqueue_task_terminal_nowait
    )
    from agent_runtime.file_resource.reclamation import FileResourceReclaimer

    async def _is_terminal_task(task_id: str) -> bool:
        return (await agent_runtime_gateway.aget_task(task_id)).is_terminal

    resource_reclaimer = FileResourceReclaimer(
        current_resources, _is_terminal_task, conversation_repository.task_for_conversation,
    )
    agent_runtime_gateway.add_task_terminal_listener(resource_reclaimer.notify)
    terminal_gateway = TerminalFactory.create(
        agent_runtime_gateway=agent_runtime_gateway,
        sqlite_engine=sqlite_engine,
        host_data_dir=str(startup_log_paths.terminal_db.parent),
        on_workspace_mutated=workspace_git_status_service.notify_workspace_mutated,
        on_terminal_deleted=logs_management_service.enqueue_terminal_deleted_nowait,
    )
    system_settings_gateway = SystemSettingsFactory.create()
    event_loop_monitor = EventLoopLagMonitor()
    perf_monitor = RuntimePerfMonitor.mount(
        file_io=file_io_service, sqlite_engine=sqlite_engine,
        event_hub_snapshot=lambda: communication_gateway.event_hub_snapshot(),
        terminal_capacity=lambda: terminal_gateway.capacity_snapshot(),
        mcp_capacity=lambda: mcp_gateway.capacity_snapshot(),
        runtime_config=ConfigRegistry.instance, task_registry=get_runtime_task_registry(),
        lasp_client_snapshot=lambda: (
            lasp_client_holder[0].perf_snapshot() if lasp_client_holder[0] is not None else {}
        ),
        lasp_head_source=lambda: lasp_client_holder[0],
        lasp_hub_snapshot=lambda: lasp_hub_service.target.perf_snapshot(),
        http_network_snapshot=lambda: {
            **runtime_network_monitor.snapshot(),
            "http": runtime_network_monitor.http_metrics_snapshot(include_routes=False),
        },
    )
    runtime_loop: asyncio.AbstractEventLoop | None = None
    activation_check: asyncio.Task[bool] | None = None
    bootstrap_commit_generation = 0
    runtime_stopping = False
    unload_tasks: set[asyncio.Task[None]] = set()
    auto_connect_task: asyncio.Task | None = None
    mcp_metadata_start_task: asyncio.Task | None = None
    mcp_metadata_cache_loaded = False
    mcp_metadata_management_started = False
    lacp_start_task: asyncio.Task | None = None
    lasp_start_task: asyncio.Task | None = None
    config_cache_poll_task: asyncio.Task | None = None
    focus_recovery_task: asyncio.Task | None = None
    focus_recovery_engine = None

    async def auto_connect_mcp_services() -> None:
        logger.info("正在调度已启用 MCP 服务的后台连接…")
        try:
            results = await mcp_gateway.connect_all_enabled()
            logger.info("MCP 服务后台连接已调度：%d", len(results))
            for service_id, error in results.items():
                if error is not None:
                    logger.warning("MCP 服务当前连接异常：%s — %s", service_id, error)
        except (Exception, asyncio.CancelledError) as e:
            logger.exception("MCP 服务后台连接调度发生未预期错误，REST API 服务将继续启动：%s", e)

    async def load_mcp_cached_metadata() -> None:
        """先加载本地元数据快照缓存到内存。"""
        nonlocal mcp_metadata_cache_loaded
        if mcp_metadata_cache_loaded:
            return
        try:
            await mcp_gateway.load_cached_metadata()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning("MCP 元数据本地缓存加载失败，将以空缓存启动后台刷新：%s", e, exc_info=True)
        mcp_metadata_cache_loaded = True

    async def start_mcp_metadata_management() -> None:
        """先确保本地元数据缓存已加载且后台建连已入队，再启动 MCP 元数据后台轮询。"""
        nonlocal mcp_metadata_management_started
        if mcp_metadata_management_started:
            return
        await load_mcp_cached_metadata()
        if auto_connect_task is not None and not auto_connect_task.done():
            with suppress(Exception):
                await auto_connect_task
        mcp_gateway.start_metadata_refresh()
        mcp_metadata_management_started = True

    def _rebuild_full_mode_components() -> None:
        nonlocal lacp_client, mcp_metadata_cache_loaded, mcp_metadata_management_started

        reset_file_resource_services_for_runtime_mode_change()
        LacpFactory.reset_for_runtime_mode_change()

        prompt_gateway.set_target(
            PromptTemplateFactory.create(sqlite_engine=sqlite_engine, file_io_service=file_io_service)
        )
        mcp_gateway.set_target(
            McpClientFactory.create(sqlite_engine=sqlite_engine, file_io_service=file_io_service)
        )
        configure_mcp_meta_tools(mcp_gateway)
        agent_definition_gateway.set_target(
            AgentDefinitionFactory.create(sqlite_engine=sqlite_engine, file_io_service=file_io_service)
        )
        llm_model_registry_gateway.set_target(LlmModelRegistryFactory.create(sqlite_engine=sqlite_engine))
        image_generation_registry_gateway.set_target(
            LlmModelRegistryFactory.create_image_generation_registry(sqlite_engine=sqlite_engine)
        )
        app_resources.refresh()
        image_generation_service.set_target(
            ImageGenerationService(
                settings_repository=create_image_generation_settings_repository(
                    lambda: ConfigRegistry.instance().llm_model_registry.registry_dir,
                    sqlite_engine=sqlite_engine,
                ),
                llm_registry_gateway=image_generation_registry_gateway,
                file_resource_service=current_resources(),
                llm_request_service=LlmClientFactory.create(media_ingestion=media_ingestion),
                file_io_service=file_io_service,
            )
        )
        web_tools_service.set_target(
            WebToolsService(
                settings_repository=create_web_tools_settings_repository(
                    lambda: ConfigRegistry.instance().llm_model_registry.registry_dir,
                    sqlite_engine=sqlite_engine,
                ),
                llm_registry_gateway=llm_model_registry_gateway,
                llm_request_service=LlmClientFactory.create(media_ingestion=media_ingestion),
            )
        )
        orchestration.set_target(_new_orchestration_service())
        agent_execution_engine.set_target(_new_execution_engine())
        lacp_client = LacpFactory.create_client(sqlite_engine=sqlite_engine, file_io_service=file_io_service)
        lacp_bridge.set_target(
            LacpFactory.create_bridge(
                runtime_gateway=agent_runtime_gateway,
                agent_definition_gateway=agent_definition_gateway,
                execution_engine=agent_execution_engine,
                file_resource_service_getter=current_resources,
                sqlite_engine=sqlite_engine,
                file_io_service=file_io_service,
            )
        )
        lacp_settings_repository.set_target(LacpFactory.create_settings_repository(sqlite_engine=sqlite_engine))
        lasp_hub_settings_repository.set_target(
            LaspHubFactory.create_settings_repository(sqlite_engine=sqlite_engine)
        )
        new_hub_service = _new_lasp_hub_service()
        lasp_hub_service.set_target(new_hub_service)
        lasp_hub_gateway.set_target(LaspHubFactory.create_gateway(new_hub_service))
        new_lasp_cli = _new_lasp_client()
        lasp_client_holder[0] = new_lasp_cli
        lasp_client_gateway.set_target(LaspClientFactory.create_gateway(new_lasp_cli))
        agent_definition_gateway.add_change_listener(
            lambda: lasp_client_holder[0].notify_agents_changed() if lasp_client_holder[0] is not None else None
        )
        llm_client_settings_repository.set_target(
            create_llm_client_settings_repository(
                lambda: ConfigRegistry.instance().llm_model_registry.registry_dir,
                sqlite_engine=sqlite_engine,
            )
        )
        mcp_metadata_cache_loaded = False
        mcp_metadata_management_started = False

    async def _activate_from_local_snapshot(generation: int) -> bool:
        nonlocal runtime_full_mode_active
        try:
            registry = ConfigRegistry.instance()
            base = registry.cloud_user_config_database_base
            verified = await bootstrap_readiness.read_config(base)
        except Exception as exc:
            logger.warning("本机 bootstrap 就绪探测失败: error_type=%s", type(exc).__name__)
            return False

        def still_current() -> bool:
            # A ready POST can supersede this snapshot; a YAML reload can move its file.
            return (
                not runtime_stopping and generation == bootstrap_commit_generation
                and ConfigRegistry.instance() is registry and registry.cloud_user_config_database_base == base
            )

        if verified is None or not still_current():
            return False

        def rebuild() -> None:
            try:
                with registry.bootstrap_component_build(verified):
                    _rebuild_full_mode_components()
            except Exception as exc:
                # Worker diagnostics may retain the exception text, not any configuration values.
                raise RuntimeError(f"bootstrap activation: {type(exc).__name__}") from None

        await monitored_to_thread(
            rebuild, pool=BlockingPool.DB_CORE, caller="runtime_bootstrap_guard", operation="bootstrap.activate",
        )
        if not still_current():
            return False
        registry.activate_cloud_database(verified)
        runtime_full_mode_active = True
        if runtime_loop is not None:
            runtime_loop.call_soon(_start_full_mode_background_services_on_loop)
        logger.info("Runtime bootstrap durable readiness 已完成，已在当前进程切换到完整共享配置模式。")
        return True

    async def _probe_full_mode() -> bool:
        # Retry only for a real completion notification received during this check, never poll.
        while not runtime_stopping:
            generation = bootstrap_commit_generation
            try:
                ready = await _activate_from_local_snapshot(generation)
            except Exception as exc:
                if generation == bootstrap_commit_generation:
                    raise RuntimeError(f"bootstrap activation: {type(exc).__name__}") from None
            else:
                if generation == bootstrap_commit_generation:
                    return ready
        return False

    def _forget_activation(done: asyncio.Task[bool]) -> None:
        nonlocal activation_check
        if not done.cancelled():
            done.exception()
        if activation_check is done:
            activation_check = None

    async def _await_full_mode_ready() -> bool:
        nonlocal activation_check
        if runtime_stopping:
            return False
        if runtime_full_mode_active:
            return True

        # Guard requests and the first-run completion callback both enter on the ASGI loop.
        if activation_check is None or activation_check.done():
            activation_check = get_runtime_task_registry().create_task(
                _probe_full_mode(),
                task_name="bootstrap-readiness", owner_type="server",
                owner_id="runtime_lifespan", task_class="bootstrap_readiness",
            )
            activation_check.add_done_callback(_forget_activation)
        return await asyncio.shield(activation_check)

    async def _activate_after_bootstrap_commit() -> None:
        nonlocal bootstrap_commit_generation
        bootstrap_commit_generation += 1
        if not await _await_full_mode_ready():
            raise RuntimeError("本机引导状态尚不可用于完整模式。")

    def _start_full_mode_background_services_on_loop() -> None:
        nonlocal auto_connect_task, mcp_metadata_start_task, lacp_start_task, lasp_start_task, config_cache_poll_task
        nonlocal focus_recovery_task, focus_recovery_engine

        if runtime_stopping:
            return
        resource_reclaimer.start()
        service = agent_execution_engine.focus_context_service
        if service is not focus_recovery_engine:
            focus_recovery_engine = service
            focus_recovery_task = get_runtime_task_registry().create_task(
                service.scheduler.recover_on_startup(),
                task_name="focus-context-recovery", owner_type="server",
                owner_id="runtime_lifespan", task_class="focus_context_recovery",
            )

        if config_cache_poll_task is None or config_cache_poll_task.done():
            config_cache_poll_task = PostgresUserConfigStore.start_background_revision_polling(
                lambda: ConfigRegistry.instance().cloud_user_config_database, sqlite_engine,
            )
        if auto_connect_task is None or auto_connect_task.done():
            auto_connect_task = get_runtime_task_registry().create_task(
                auto_connect_mcp_services(),
                task_name="mcp-auto-connect-enabled-services",
                owner_type="server",
                owner_id="runtime_lifespan",
                task_class="mcp_auto_connect",
            )
        if (
            not mcp_metadata_management_started
            and (mcp_metadata_start_task is None or mcp_metadata_start_task.done())
        ):
            mcp_metadata_start_task = get_runtime_task_registry().create_task(
                start_mcp_metadata_management(),
                task_name="mcp-metadata-management-start",
                owner_type="server",
                owner_id="runtime_lifespan",
                task_class="mcp_metadata_start",
            )
        if lacp_start_task is None or lacp_start_task.done():
            lacp_start_task = get_runtime_task_registry().create_task(
                lacp_client.start(),
                task_name="lacp-client-start",
                owner_type="server",
                owner_id="runtime_lifespan",
                task_class="lacp_client_start",
            )
        if lasp_start_task is None or lasp_start_task.done():
            async def _start_lasp_stack() -> None:
                await lasp_hub_service.start()
                if lasp_client_holder[0] is not None:
                    await lasp_client_holder[0].start()

            lasp_start_task = get_runtime_task_registry().create_task(
                _start_lasp_stack(),
                task_name="lasp-stack-start",
                owner_type="server",
                owner_id="runtime_lifespan",
                task_class="lasp_start",
            )
        terminal_gateway.start_idle_reaper()
        mcp_gateway.start_maintenance()

    def _can_scene_expire(session) -> bool:
        return can_scene_session_expire(session, agent_runtime_gateway)

    async def _unload_expired_scene(session) -> None:
        try:
            await unload_expired_scene_runtime_memory(
                session,
                scene_session_registry=scene_session_registry,
                agent_runtime_gateway=agent_runtime_gateway,
                conversation_repository=conversation_repository,
                communication_gateway=communication_gateway,
                chat_bubble_projection_service=chat_bubble_projection_service,
            )
        except Exception:
            logger.exception(
                "Scene 空置内存卸载失败: scene_id=%s",
                session.scene_id,
            )

    def _schedule_unload_expired_scene(session) -> None:
        task = get_runtime_task_registry().create_task(
            _unload_expired_scene(session),
            task_name=f"scene-session-expired-unload-{session.scene_id}",
            owner_type="server",
            owner_id=session.scene_id,
            task_class="scene_expired_unload",
            diagnostic_context={
                "scene_id": session.scene_id,
                "workspace_path": session.workspace_path,
            },
        )
        unload_tasks.add(task)

        def _on_done(done_task: asyncio.Task[None]) -> None:
            unload_tasks.discard(done_task)
            with suppress(asyncio.CancelledError):
                done_task.result()

        task.add_done_callback(_on_done)

    def _on_scene_session_expired(session) -> None:
        loop = runtime_loop
        if loop is None or loop.is_closed():
            logger.warning("Scene 空置内存卸载已跳过，runtime event loop 不可用: scene_id=%s", session.scene_id)
            return
        try:
            loop.call_soon_threadsafe(_schedule_unload_expired_scene, session)
        except RuntimeError:
            logger.exception("Scene 空置内存卸载调度失败: scene_id=%s", session.scene_id)

    scene_session_registry = SceneSessionRegistry(
        on_expired=_on_scene_session_expired,
        can_expire=_can_scene_expire,
    )
    scene_session_registry_holder[0] = scene_session_registry

    @asynccontextmanager
    async def lifespan(application: FastAPI):
        nonlocal runtime_loop, runtime_stopping

        from anyio.to_thread import current_default_thread_limiter

        runtime_loop = asyncio.get_running_loop()
        file_io_service.bind_loop(runtime_loop)
        sqlite_engine.bind_loop(runtime_loop)
        application.state.anyio_thread_limiter = current_default_thread_limiter()
        lifespan_started_at = time.perf_counter()
        logger.info(
            "Runtime lifespan diagnostic: trace_id=%s stream_id=%s event_type=%s service_id=%s "
            "operation=%s phase=%s task_name=%s duration_ms=%s timeout_seconds=%s",
            None,
            None,
            "runtime.lifespan",
            None,
            "runtime.lifespan",
            "startup.started",
            _current_task_name(),
            0,
            None,
        )
        try:
            await projection_relay.start()
            recovered = await agent_runtime_gateway.areset_runtime_state(chat_bubble_service.alegacy_interaction)
            if recovered:
                logger.info('Runtime instance state recovered: count=%s', recovered)
            recovered_bubbles = await chat_bubble_service.arecover_streaming_execution_bubbles()
            if recovered_bubbles:
                logger.info('ChatBubble streaming execution bubbles recovered: count=%s', recovered_bubbles)
            execution_loop_logger.start()
            event_loop_monitor.start()
            await perf_monitor.start()
            runtime_network_monitor.start()
            scene_session_registry.start()
            workspace_git_status_service.start()
            logs_management_service.bind_loop(runtime_loop)
            logs_management_service.start_scheduler()
            await skill_gateway.aopen()
            from agent_runtime.prompt_template.runtime_templates import install_initial_templates
            from agent_runtime.agent_definition.builtin_agent_definitions import install_initial_agent_definitions

            def _install_initial_builtin_assets() -> None:
                install_initial_templates(prompt_gateway)
                install_initial_agent_definitions(agent_definition_gateway)

            await monitored_to_thread(
                _install_initial_builtin_assets,
                pool=BlockingPool.DB_CORE,
                caller="runtime_lifespan",
                operation="runtime.install_initial_builtin_assets",
            )
            if runtime_full_mode_active:
                await load_mcp_cached_metadata()
                _start_full_mode_background_services_on_loop()
                if focus_recovery_task is not None:
                    await focus_recovery_task
            else:
                logger.info("Runtime 处于 bootstrap 限制模式，跳过 MCP 自动连接与 LACP 启动。")

            logger.info(
                "Runtime lifespan diagnostic: trace_id=%s stream_id=%s event_type=%s service_id=%s "
                "operation=%s phase=%s task_name=%s duration_ms=%s timeout_seconds=%s event_loop_status=%s",
                None,
                None,
                "runtime.lifespan",
                None,
                "runtime.lifespan",
                "startup.completed",
                _current_task_name(),
                int((time.perf_counter() - lifespan_started_at) * 1000),
                None,
                event_loop_monitor.snapshot().get("status"),
            )
            yield
        finally:
            runtime_stopping = True
            resource_reclaimer.stop()
            shutdown_started_at = time.perf_counter()
            if activation_check is not None:
                with suppress(Exception, asyncio.CancelledError):
                    await asyncio.shield(activation_check)
            logger.info(
                "Runtime lifespan diagnostic: trace_id=%s stream_id=%s event_type=%s service_id=%s "
                "operation=%s phase=%s task_name=%s duration_ms=%s timeout_seconds=%s event_loop_status=%s",
                None,
                None,
                "runtime.lifespan",
                None,
                "runtime.lifespan",
                "shutdown.started",
                _current_task_name(),
                0,
                None,
                event_loop_monitor.snapshot().get("status"),
            )
            scene_session_registry.stop()
            if focus_recovery_task is not None and not focus_recovery_task.done():
                focus_recovery_task.cancel()
                with suppress(Exception, asyncio.CancelledError):
                    await focus_recovery_task
            # ASGI drained its requests, not the detached turns they launched. Recover
            # instances while their focus, transports, logging and stores are still usable.
            for engine in owned_execution_engines:
                with suppress(asyncio.CancelledError):
                    await engine.aclose()
            for engine in owned_execution_engines:
                with suppress(Exception, asyncio.CancelledError):
                    await engine.focus_context_service.scheduler.close()
            for task in tuple(unload_tasks):
                get_runtime_task_registry().cancel(
                    task,
                    message="runtime lifespan shutdown",
                    diagnostic_context={"component": "scene_session_registry", "phase": "shutdown"},
                )
            for task in tuple(unload_tasks):
                with suppress(Exception, asyncio.CancelledError):
                    await task
            unload_tasks.clear()
            if mcp_metadata_start_task is not None and not mcp_metadata_start_task.done():
                get_runtime_task_registry().cancel(
                    mcp_metadata_start_task,
                    message="runtime lifespan shutdown",
                    diagnostic_context={"component": "mcp_metadata_management", "phase": "shutdown"},
                )
                with suppress(Exception, asyncio.CancelledError):
                    await mcp_metadata_start_task
            with suppress(Exception, asyncio.CancelledError):
                await mcp_gateway.stop_metadata_refresh()
            if auto_connect_task is not None and not auto_connect_task.done():
                get_runtime_task_registry().cancel(
                    auto_connect_task,
                    message="runtime lifespan shutdown",
                    diagnostic_context={"component": "mcp_auto_connect", "phase": "shutdown"},
                )
                with suppress(Exception, asyncio.CancelledError):
                    await auto_connect_task
            if lacp_start_task is not None and not lacp_start_task.done():
                get_runtime_task_registry().cancel(
                    lacp_start_task,
                    message="runtime lifespan shutdown",
                    diagnostic_context={"component": "lacp_client", "phase": "shutdown"},
                )
                with suppress(Exception, asyncio.CancelledError):
                    await lacp_start_task
            if lasp_start_task is not None and not lasp_start_task.done():
                get_runtime_task_registry().cancel(
                    lasp_start_task,
                    message="runtime lifespan shutdown",
                    diagnostic_context={"component": "lasp_stack", "phase": "shutdown"},
                )
                with suppress(Exception, asyncio.CancelledError):
                    await lasp_start_task
            try:
                unsubscribe_lasp_cloud_revision()
            except Exception:
                pass
            try:
                if lasp_client_holder[0] is not None:
                    await lasp_client_holder[0].aclose()
            except (Exception, asyncio.CancelledError):
                logger.exception("LASP client 关闭失败。")
            try:
                await lasp_hub_service.close()
            except (Exception, asyncio.CancelledError):
                logger.exception("LASP Hub 关闭失败。")
            if config_cache_poll_task is not None and not config_cache_poll_task.done():
                get_runtime_task_registry().cancel(
                    config_cache_poll_task,
                    message="runtime lifespan shutdown",
                    diagnostic_context={"component": "cloud_user_config", "phase": "shutdown"},
                )
                with suppress(Exception, asyncio.CancelledError):
                    await config_cache_poll_task
            try:
                await lacp_client.shutdown()
            except (Exception, asyncio.CancelledError):
                logger.exception("LACP client 关闭失败。")
            try:
                await mcp_gateway.shutdown()
            except (Exception, asyncio.CancelledError):
                logger.exception("MCP gateway 关闭失败。")
            await upload_task_service.aclose()
            await app_resources.aclose()
            await agent_runtime_gateway.adrain_scene_cleanup()
            with suppress(Exception, asyncio.CancelledError):
                await projection_relay.aclose()
            with suppress(Exception, asyncio.CancelledError):
                await chat_bubble_projection_service.aclose()
            await resource_reclaimer.aclose()
            await event_loop_monitor.stop()
            runtime_network_monitor.stop()
            with suppress(Exception, asyncio.CancelledError):
                await execution_loop_logger.stop()
            await perf_monitor.aclose()
            with suppress(Exception, asyncio.CancelledError):
                await terminal_gateway.shutdown()
            with suppress(Exception, asyncio.CancelledError):
                await skill_gateway.aclose()
            with suppress(Exception, asyncio.CancelledError):
                await llm_http_trace_service.aclose()
            with suppress(Exception, asyncio.CancelledError):
                await conversation_repository.aclose()
            with suppress(Exception, asyncio.CancelledError):
                await logs_management_service.aclose()
            if owns_sqlite_engine:
                with suppress(Exception, asyncio.CancelledError):
                    await sqlite_engine.aclose()
            with suppress(Exception, asyncio.CancelledError):
                await workspace_git_status_service.aclose()
            if owns_file_io_service:
                with suppress(Exception, asyncio.CancelledError):
                    await file_io_service.aclose()
            with suppress(Exception, asyncio.CancelledError):
                await shutdown_runtime_tasks(
                    owner_type="server",
                    timeout=5.0,
                    cancel=True,
                    diagnostic_context={"component": "runtime_lifespan", "phase": "shutdown.final_registry_sweep"},
                )
            try:
                shutdown_blocking_executors(wait=False, cancel_futures=False)
            finally:
                if runtime_presence_leases is not None:
                    with suppress(Exception, asyncio.CancelledError):
                        runtime_presence_leases.release()
            logger.info(
                "Runtime lifespan diagnostic: trace_id=%s stream_id=%s event_type=%s service_id=%s "
                "operation=%s phase=%s task_name=%s duration_ms=%s timeout_seconds=%s event_loop_status=%s",
                None,
                None,
                "runtime.lifespan",
                None,
                "runtime.lifespan",
                "shutdown.completed",
                _current_task_name(),
                int((time.perf_counter() - shutdown_started_at) * 1000),
                None,
                event_loop_monitor.snapshot().get("status"),
            )
            runtime_loop = None

    effective_runtime_bind_host = runtime_bind_host or ConfigRegistry.instance().agent_runtime_service.service_host
    runtime_bootstrap_access_policy = RuntimeBootstrapAccessPolicy(effective_runtime_bind_host)
    lan_access_service = MachineNetworkFactory.create_lan_access_service(
        active_bind_host=effective_runtime_bind_host,
        fallback_service_port=ConfigRegistry.instance().agent_runtime_service.service_port,
        file_io_service=file_io_service,
    )

    app = FastAPI(title="spread-ai", description="通用 Agent 运行时环境服务", lifespan=lifespan)
    app.state.perf_monitor_hub = perf_monitor.hub
    app.state.perf_monitor_failures = perf_monitor.failures
    app.state.file_io_service = file_io_service
    app.state.sqlite_engine = sqlite_engine
    app.state.file_resource_service = file_resource_service
    app.state.file_resource_upload_tasks = upload_task_service

    @app.middleware("http")
    async def runtime_auth_middleware(request, call_next):
        path = request.url.path
        if not path.startswith("/api/"):
            return await call_next(request)
        if path == "/api/health":
            return await call_next(request)
        has_accounts = await _run_runtime_auth_operation(
            request, "runtime_auth.has_accounts", runtime_auth_service.ahas_accounts,
        )
        if not has_accounts:
            method = request.method.upper()
            if not is_no_account_api_allowed_path(path, method):
                request.state.runtime_auth_failure_code = "auth_bootstrap_required"
                return JSONResponse(
                    {
                        "detail": NO_ACCOUNT_API_RESTRICTED_DETAIL,
                        "code": "auth_bootstrap_required",
                        "bootstrap_required": True,
                        "auth_required": False,
                    },
                    status_code=401,
                )
            if (
                is_first_run_local_only_path(path, method)
                and not runtime_bootstrap_access_policy.allows_first_run_request(request)
            ):
                return JSONResponse(
                    {
                        "detail": LOCAL_BOOTSTRAP_REQUIRED_DETAIL,
                        "bootstrap_required": True,
                        "local_bootstrap_required": True,
                    },
                    status_code=403,
                )
            return await call_next(request)
        if _is_runtime_auth_exempt_path(path):
            return await call_next(request)
        auth_check = await _run_runtime_auth_operation(
            request, "runtime_auth.check_token", runtime_auth_service.acheck_token,
            _runtime_auth_token_from_request(request), renew=True,
        )
        if auth_check.session is None:
            failure_reason = auth_check.failure_reason
            request.state.runtime_auth_failure_code = failure_reason.value if failure_reason is not None else "auth_token_invalid"
            return JSONResponse(
                _runtime_auth_failure_body(failure_reason),
                status_code=401,
            )
        request.state.runtime_auth_session = auth_check.session
        return await call_next(request)

    @app.middleware("http")
    async def runtime_bootstrap_guard_middleware(request, call_next):
        path = request.url.path
        if path.startswith("/api/") and not _is_runtime_bootstrap_exempt_path(path):
            # 中间件栈中 bootstrap guard 位于认证外层；账号尚未创建或请求未认证时，
            # 必须把请求继续交给 runtime_auth_middleware，让 no-account 最小 API 表面
            # 和普通 401 登录态错误优先生效，避免用 bootstrap readiness 503 掩盖认证边界。
            has_accounts = await _run_runtime_auth_operation(
                request, "runtime_auth.bootstrap.has_accounts", runtime_auth_service.ahas_accounts,
            )
            if not has_accounts:
                return await call_next(request)
            auth_check = await _run_runtime_auth_operation(
                request, "runtime_auth.bootstrap.check_token", runtime_auth_service.acheck_token,
                _runtime_auth_token_from_request(request), renew=False,
            )
            if auth_check.session is None:
                return await call_next(request)
            try:
                full_mode_ready = await _await_full_mode_ready()
            except Exception as exc:  # noqa: BLE001 - 请求守卫需要把同进程激活失败稳定暴露给前端
                logger.error(
                    "Runtime bootstrap 已完成但完整模式激活失败: error_type=%s",
                    exc.__class__.__name__,
                )
                return JSONResponse(
                    {
                        "detail": "Runtime bootstrap 已完成，但当前进程切换完整模式失败，请稍后重试。",
                        "bootstrap_required": False,
                        "restricted": True,
                    },
                    status_code=503,
                )
            if not full_mode_ready:
                return JSONResponse(
                    {
                        "detail": "Runtime 尚未完成本机 bootstrap durable readiness；请先完成 /api/runtime-bootstrap 引导。",
                        "bootstrap_required": True,
                        "restricted": True,
                    },
                    status_code=503,
                )
        return await call_next(request)

    @app.middleware("http")
    async def network_monitoring_middleware(request, call_next):
        if not request.url.path.startswith("/api/"):
            return await call_next(request)
        trace_id = request.headers.get("x-network-trace-id") or request.query_params.get("network_trace_id") or new_network_trace_id("http")
        request.state.network_trace_id = trace_id
        trace_token = set_current_trace_id(trace_id)
        started_at = time.perf_counter()
        active_http = runtime_network_monitor.begin_http_request()
        path = _safe_network_path(str(request.url.path), dict(request.query_params))
        should_record_start = _is_key_network_path(path)
        if should_record_start:
            runtime_network_monitor.record({
                "layer": "backend",
                "type": "http.request.start",
                "trace_id": trace_id,
                "method": request.method,
                "path": path,
                "active_http_requests": active_http,
                **runtime_network_monitor.snapshot(),
            })
        try:
            try:
                response = await call_next(request)
            except asyncio.CancelledError:
                runtime_network_monitor.end_http_request()
                runtime_network_monitor.record({"type": "http.request.cancelled"}, retain=False)
                raise
            except Exception as exc:
                active_after = runtime_network_monitor.end_http_request()
                duration_ms = round((time.perf_counter() - started_at) * 1000)
                event_loop_snapshot = event_loop_monitor.snapshot()
                runtime_network_monitor.record({
                    "layer": "backend",
                    "type": "http.request.error",
                    "trace_id": trace_id,
                    "method": request.method,
                    "path": path,
                    "duration_ms": duration_ms,
                    "active_http_requests": active_after,
                    "event_loop": event_loop_snapshot,
                    "error_type": exc.__class__.__name__,
                    "error_message": str(exc),
                    "route": getattr(request.scope.get("route"), "path", None),
                    "phase": "response.headers",
                    "request_phases_ms": getattr(request.state, "runtime_request_phases_ms", {}),
                })
                logger.error(
                    "Runtime HTTP request diagnostic: trace_id=%s stream_id=%s event_type=%s service_id=%s "
                    "operation=%s phase=%s task_name=%s duration_ms=%s timeout_seconds=%s "
                    "method=%s path=%s active_http_requests=%s event_loop_status=%s event_loop_last_lag_ms=%s "
                    "event_loop_max_lag_ms=%s event_loop_blocked_tick_count=%s error_type=%s error=%s request_phases_ms=%s",
                    trace_id,
                    None,
                    "http.request",
                    None,
                    "http.request",
                    "response.exception",
                    _current_task_name(),
                    duration_ms,
                    None,
                    request.method,
                    path,
                    active_after,
                    event_loop_snapshot.get("status"),
                    event_loop_snapshot.get("last_lag_ms"),
                    event_loop_snapshot.get("max_lag_ms"),
                    event_loop_snapshot.get("blocked_tick_count"),
                    exc.__class__.__name__,
                    exc,
                    getattr(request.state, "runtime_request_phases_ms", {}),
                    exc_info=True,
                )
                raise
        finally:
            reset_current_trace_id(trace_token)
        active_after = runtime_network_monitor.end_http_request()
        duration_ms = round((time.perf_counter() - started_at) * 1000)
        event_loop_snapshot = event_loop_monitor.snapshot()
        auth_code = getattr(request.state, "runtime_auth_failure_code", None) if response.status_code == 401 else None
        admitted = True
        suppressed_since_last_record = 0
        if auth_code is not None:
            endpoint_key = f"{request.method} {request.url.path}"
            admitted, suppressed_since_last_record = runtime_network_monitor.admit_auth_failure_record(endpoint_key)

        record_payload = {
            "layer": "backend",
            "type": "http.request.end",
            "trace_id": trace_id,
            "method": request.method,
            "path": path,
            "route": getattr(request.scope.get("route"), "path", None),
            "status": response.status_code,
            "duration_ms": duration_ms,
            "phase": "response.headers",
            "request_phases_ms": getattr(request.state, "runtime_request_phases_ms", {}),
            "active_http_requests": active_after,
            "event_loop": event_loop_snapshot,
        }
        if auth_code is not None:
            record_payload["auth_failure_code"] = auth_code
            record_payload["suppressed_since_last_record"] = suppressed_since_last_record
        runtime_network_monitor.record(record_payload, retain=admitted)

        if admitted and (should_record_start or duration_ms >= 1000 or response.status_code >= 400):
            log_level = logging.WARNING if duration_ms >= 1000 or response.status_code >= 400 else logging.DEBUG
            if auth_code is not None:
                logger.log(
                    log_level,
                    "Runtime HTTP request diagnostic: trace_id=%s stream_id=%s event_type=%s service_id=%s "
                    "operation=%s phase=%s task_name=%s duration_ms=%s timeout_seconds=%s "
                    "status=%s method=%s path=%s active_http_requests=%s event_loop_status=%s event_loop_last_lag_ms=%s "
                    "event_loop_max_lag_ms=%s event_loop_blocked_tick_count=%s auth_failure_code=%s suppressed_since_last_record=%s request_phases_ms=%s",
                    trace_id,
                    None,
                    "http.request",
                    None,
                    "http.request",
                    "response.headers",
                    _current_task_name(),
                    duration_ms,
                    None,
                    response.status_code,
                    request.method,
                    path,
                    active_after,
                    event_loop_snapshot.get("status"),
                    event_loop_snapshot.get("last_lag_ms"),
                    event_loop_snapshot.get("max_lag_ms"),
                    event_loop_snapshot.get("blocked_tick_count"),
                    auth_code,
                    suppressed_since_last_record,
                    record_payload["request_phases_ms"],
                )
            else:
                logger.log(
                    log_level,
                    "Runtime HTTP request diagnostic: trace_id=%s stream_id=%s event_type=%s service_id=%s "
                    "operation=%s phase=%s task_name=%s duration_ms=%s timeout_seconds=%s "
                    "status=%s method=%s path=%s active_http_requests=%s event_loop_status=%s event_loop_last_lag_ms=%s "
                    "event_loop_max_lag_ms=%s event_loop_blocked_tick_count=%s request_phases_ms=%s",
                    trace_id,
                    None,
                    "http.request",
                    None,
                    "http.request",
                    "response.headers",
                    _current_task_name(),
                    duration_ms,
                    None,
                    response.status_code,
                    request.method,
                    path,
                    active_after,
                    event_loop_snapshot.get("status"),
                    event_loop_snapshot.get("last_lag_ms"),
                    event_loop_snapshot.get("max_lag_ms"),
                    event_loop_snapshot.get("blocked_tick_count"),
                    record_payload["request_phases_ms"],
                )
        response.headers["x-network-trace-id"] = trace_id
        return response

    @app.middleware("http")
    async def runtime_security_headers_middleware(request, call_next):
        response = await call_next(request)
        if request.url.path.startswith("/api/agent-runtime/"):
            # Use the stream's generation even for handled errors such as a missing interaction card.
            boot_id = getattr(communication_gateway, "runtime_boot_id", None)
            if boot_id:
                response.headers["X-Runtime-Boot-Id"] = str(boot_id)
        for header_name, header_value in _runtime_security_response_headers().items():
            response.headers.setdefault(header_name, header_value)
        return response

    # Starlette 后添加的 middleware 会成为更外层包装；CORS 必须包在认证与 bootstrap guard 外侧，
    # 否则 Electron renderer 的 OPTIONS 预检不带登录 token 时会先被认证中间件拦截为 401。
    app.add_middleware(
        CORSMiddleware,
        allow_origins=_runtime_cors_allow_origins(),
        allow_origin_regex=_runtime_cors_allow_origin_regex(),
        allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
        allow_headers=["Authorization", "Content-Type", "X-Network-Trace-Id"],
        expose_headers=["x-network-trace-id", "X-Instance-Inventory-Version", "X-Runtime-Boot-Id"],
        allow_credentials=False,
    )

    def _storage_health_snapshot() -> dict[str, object]:
        return {
            "file_io": runtime_file_io_health_summary(file_io_service, perf_monitor.hub),
            "sqlite_engine": runtime_sqlite_engine_health_summary(sqlite_engine, perf_monitor.hub),
        }

    @app.get("/api/health")
    def health_check() -> dict[str, object]:
        event_loop_snapshot = event_loop_monitor.snapshot()
        network_snapshot = runtime_network_monitor.snapshot()
        network_snapshot["http"] = runtime_network_monitor.http_metrics_snapshot()
        runtime_tasks = runtime_task_health_summary()
        return {
            "status": "ok",
            "event_loop": event_loop_snapshot,
            "network": network_snapshot,
            "event_hub": communication_gateway.event_hub_snapshot(),
            "runtime_tasks": runtime_tasks,
            "llm_runtime_event_publish": llm_runtime_event_publish_admission_snapshot(),
            "concurrency": runtime_concurrency_health_snapshot(
                event_loop_snapshot=event_loop_snapshot,
                network_snapshot=network_snapshot,
                runtime_task_summary=runtime_tasks,
                provider_admission_snapshot=LlmClientFactory.provider_admission_snapshot(),
                terminal_output_persistence_snapshot=terminal_gateway.output_persistence_snapshot(),
                storage_snapshot=_storage_health_snapshot(),
                perf_monitor_snapshot=perf_monitor.health_snapshot(),
                anyio_thread_limiter=getattr(app.state, "anyio_thread_limiter", None),
            ),
        }

    @app.get("/api/runtime-diagnostics/concurrency")
    def runtime_concurrency_diagnostics(
        detail: bool = False,
        limit: int | None = None,
        operation_limit: int | None = None,
    ) -> dict[str, object]:
        top_limit = runtime_concurrency_limit(limit)
        bounded_operation_limit = runtime_concurrency_limit(operation_limit)
        event_loop_snapshot = event_loop_monitor.snapshot()
        network_snapshot = runtime_network_monitor.snapshot()
        runtime_tasks = runtime_task_health_summary(
            stale_limit=top_limit,
            cancelling_limit=top_limit,
            recent_terminal_limit=min(top_limit, 100),
        )
        concurrency_snapshot = runtime_concurrency_health_snapshot(
            event_loop_snapshot=event_loop_snapshot,
            network_snapshot=network_snapshot,
            runtime_task_summary=runtime_tasks,
            top_limit=top_limit,
            operation_limit=bounded_operation_limit,
            include_blocking_operations=detail,
            provider_admission_snapshot=LlmClientFactory.provider_admission_snapshot(),
            terminal_output_persistence_snapshot=terminal_gateway.output_persistence_snapshot(),
            storage_snapshot=_storage_health_snapshot(),
            perf_monitor_snapshot=perf_monitor.health_snapshot(),
            anyio_thread_limiter=getattr(app.state, "anyio_thread_limiter", None),
        )
        if detail:
            concurrency_snapshot['resource_stages'] = perf_monitor.resource_snapshot()
        concurrency_snapshot["event_hub"] = communication_gateway.event_hub_snapshot()
        concurrency_snapshot["network"]["http"] = runtime_network_monitor.http_metrics_snapshot(
            include_routes=detail, limit=top_limit,
        )
        return concurrency_snapshot

    app.include_router(
        create_runtime_auth_router(runtime_auth_service),
        prefix="/api/auth",
        tags=["运行时账号认证"],
    )
    app.include_router(
        create_runtime_bootstrap_router(
            cloud_user_config_database_active_at_start=cloud_user_config_database_active_at_start,
            active_database_config_key_at_start=active_database_config_key_at_start,
            on_bootstrap_ready=_activate_after_bootstrap_commit,
            bootstrap_reader=bootstrap_readiness,
            first_run_database=BootstrapDatabaseBinding(sqlite_engine),
        ),
        prefix="/api/runtime-bootstrap",
        tags=["Runtime 初始化引导"],
    )
    app.include_router(
        create_prompt_snippet_router(prompt_gateway),
        prefix="/api/prompt-snippets",
        tags=["提示词片段"],
    )
    app.include_router(
        create_local_tool_router(tool_gateway),
        prefix="/api/tools",
        tags=["本地工具"],
    )
    app.include_router(
        create_mcp_config_router(mcp_gateway),
        prefix="/api/mcp-config",
        tags=["MCP 服务配置管理"],
    )
    app.include_router(
        create_mcp_router(mcp_gateway),
        prefix="/api/mcp",
        tags=["MCP 服务使用"],
    )
    app.include_router(
        create_skill_router(skill_gateway),
        prefix="/api/skills",
        tags=["Skill"],
    )
    app.include_router(
        create_agent_definition_router(agent_definition_gateway),
        prefix="/api/agents",
        tags=["Agent 定义"],
    )
    async def _observe_rest_user_message(
        *,
        runtime_instance_id: str,
        user_text: str,
        client_message_id: str | None,
        attachments: tuple[Any, ...],
        message_metadata: dict[str, Any],
        submission_result: Any,
    ) -> None:
        """REST /messages 入站观察：仅 LASP 显式托管实例才进入 LASP 出站流。

        由组合根注入 agent 模块，确保 agent 层零 lasp_client 依赖；闭包实时读取 holder 以兼容热重建。
        """
        client = lasp_client_holder[0]
        if client is None or not client.tracks_runtime_instance(runtime_instance_id):
            return
        try:
            await client.on_rest_user_message_submitted(
                runtime_instance_id=runtime_instance_id,
                user_text=user_text,
                client_message_id=client_message_id,
                attachments=attachments,
                message_metadata=message_metadata,
                submission_result=submission_result,
            )
        except Exception:
            logger.warning(
                "LASP REST 入站观察者处理失败（不影响消息提交）: instance_id=%s",
                runtime_instance_id,
                exc_info=True,
            )

    app.include_router(
        create_agent_runtime_router(
            agent_runtime_gateway,
            llm_model_registry_gateway,
            agent_execution_engine,
            agent_definition_gateway,
            scene_gateway=scene_gateway,
            session_registry=scene_session_registry,
            chat_bubble_service=chat_bubble_service,
            conversation_repository=conversation_repository,
            file_resource_service=file_resource_service,
            user_message_observer=_observe_rest_user_message,
        ),
        prefix="/api/agent-runtime",
        tags=["Agent 运行态"],
    )
    app.include_router(
        create_lacp_router(lacp_bridge, lacp_settings_repository),
        prefix="/api/lacp",
        tags=["LACP"],
    )
    def _probe_llm_execution_policy_references(policy_group_id: str) -> list[str]:
        """删除主 LLM 注册表执行策略组前，探测跨模块持久化引用。"""
        references: list[str] = []
        for definition in agent_definition_gateway.list_agent_definitions():
            if definition.default_llm_policy_group_id == policy_group_id:
                references.append(f"Agent 定义默认策略组: {definition.agent_id}")
            if policy_group_id in (definition.allowed_llm_policy_group_ids or ()):
                references.append(f"Agent 定义允许策略组: {definition.agent_id}")
        compression_settings = context_compression_settings_repository.get_settings()
        if compression_settings.llm_policy_group_id == policy_group_id:
            references.append("上下文压缩设置: 内脑压缩策略组")
        if compression_settings.openai_responses_compaction_policy_group_id == policy_group_id:
            references.append("上下文压缩设置: 云端压缩策略组")
        if lasp_hub_settings_repository.get_settings().router_llm_policy_group_id == policy_group_id:
            references.append("LASP 消息路由管家: 路由策略组")
        return references

    def _probe_image_generation_policy_references(policy_group_id: str) -> list[str]:
        """删除生图注册表执行策略组前，探测生图设置的持久化引用。"""
        references: list[str] = []
        if image_generation_service.get_settings().llm_policy_group_id == policy_group_id:
            references.append("图片生成设置: 生图策略组")
        return references

    app.include_router(
        create_llm_model_registry_router(
            llm_model_registry_gateway,
            execution_policy_reference_checker=_probe_llm_execution_policy_references,
            execution_policy_tester=lambda policy_id: test_execution_policy(
                policy_id,
                registry_gateway=llm_model_registry_gateway,
            ),
        ),
        prefix="/api/llm-registry",
        tags=["LLM 服务商与模型注册"],
    )
    app.include_router(
        create_llm_model_registry_router(
            image_generation_registry_gateway,
            builtin_provider_ids=set(),
            api_formats=(
                API_FORMAT_OPENAI_IMAGES_GENERATIONS,
                API_FORMAT_OPENAI_RESPONSES,
            ),
            unsupported_input_modality_strategies=(
                UNSUPPORTED_INPUT_MODALITY_STRATEGY_SKIP_CANDIDATE,
            ),
            readonly_models=False,
            execution_policy_reference_checker=_probe_image_generation_policy_references,
        ),
        prefix="/api/image-generation/llm-registry",
        tags=["图片生成 LLM 服务商与模型注册"],
    )
    app.include_router(
        create_image_generation_router(image_generation_service),
        prefix="/api/image-generation",
        tags=["图片生成"],
    )
    app.include_router(
        create_web_tools_router(web_tools_service),
        prefix="/api/web-tools",
        tags=["网络工具"],
    )
    app.include_router(
        create_llm_http_trace_router(llm_http_trace_service),
        prefix="/api/llm-http-traces",
        tags=["LLM HTTP 请求日志"],
    )
    app.include_router(
        create_llm_client_settings_router(llm_client_settings_repository),
        prefix="/api/llm-client",
        tags=["LLM 客户端运行设置"],
    )
    app.include_router(
        create_logs_management_router(logs_management_service),
        prefix="/api/logs",
        tags=["日志工作区"],
    )
    app.include_router(
        create_system_settings_router(system_settings_gateway),
        prefix="/api/system-settings",
        tags=["系统设置"],
    )
    app.include_router(
        create_lan_access_router(lan_access_service),
        prefix="/api/machine-network",
        tags=["本机网络设置"],
    )
    app.include_router(
        create_workspace_router(
            file_io_service=file_io_service,
            workspace_git_status_service=workspace_git_status_service,
        ),
        prefix="/api/workspaces",
        tags=["工作目录"],
    )
    async def _communication_stream_access_check(request) -> tuple[str, str] | None:
        # An established stream has a credential. Revalidate it against the current
        # auth store; no account in that store is not a grant of access.
        token = _runtime_auth_token_from_request(request)
        result = await runtime_auth_service.acheck_token(token, renew=False)
        if result.session is None:
            failure_code = result.failure_reason.value if result.failure_reason is not None else "auth_token_invalid"
            return (failure_code, _RUNTIME_AUTH_FAILURE_DETAIL)
        return None

    app.include_router(
        create_communication_router(
            communication_gateway,
            stream_access_checker=_communication_stream_access_check,
        ),
        prefix="/api/communication",
        tags=["通用通信"],
    )
    app.include_router(
        create_file_resource_router(
            service_getter=current_resources,
            upload_task_service=upload_task_service,
            sqlite_engine=sqlite_engine,
            file_io_service=file_io_service,
        ),
        prefix="/api/file-resources",
        tags=["统一文件资源"],
    )
    app.include_router(
        create_task_orchestration_router(TaskOrchestrationGatewayImpl(orchestration, orchestrator_process_logger.read)),
        prefix="/api/task-orchestration", tags=["任务编排诊断"],
    )
    from agent_runtime.focus_context.north_gateway.focus_context_rest_adapter import create_focus_context_router
    app.include_router(
        create_focus_context_router(
            agent_runtime_gateway, lambda: agent_execution_engine.focus_context_service,
        ),
        prefix="/api/agent-runtime",
        tags=["焦点上下文"],
    )
    app.include_router(
        create_context_compression_router(
            conversation_repository,
            prompt_repository=context_compression_prompt_repository,
            settings_repository=context_compression_settings_repository,
            llm_registry_gateway=llm_model_registry_gateway,
        ),
        prefix="/api/context-compression",
        tags=["上下文压缩"],
    )
    app.include_router(
        create_scene_router(scene_gateway),
        tags=["Scene 项目与场景"],
    )
    app.include_router(
        create_terminal_router(terminal_gateway),
        prefix="/api/scene",
        tags=["Scene Terminal"],
    )
    app.include_router(
        create_lasp_hub_router(lasp_hub_gateway),
        prefix="/api/lasp-hub",
        tags=["LASP Hub"],
    )
    app.include_router(
        create_lasp_client_router(lasp_client_gateway),
        prefix="/api/lasp-client",
        tags=["LASP Client"],
    )
    app.include_router(
        create_lasp_discovery_router(lasp_hub_gateway),
        tags=["LASP Discovery & WS"],
    )
    mount_frontend_static(app, frontend_dist_dir)
    return app


def _safe_network_path(path: str, query_params: dict[str, object]) -> str:
    allowed_keys = ("after_seq", "limit", "latest", "network_trace_id")
    safe_params = []
    for key in allowed_keys:
        value = query_params.get(key)
        if value is not None:
            safe_params.append(f"{key}={value}")
    return f"{path}?{'&'.join(safe_params)}" if safe_params else path


def _is_key_network_path(path: str) -> bool:
    return (
        path == "/api/health"
        or "attach" in path
        or "/events" in path
    )


def _runtime_security_response_headers() -> dict[str, str]:
    return {
        "X-Content-Type-Options": "nosniff",
        "Referrer-Policy": "no-referrer",
        "X-Frame-Options": "DENY",
        "Permissions-Policy": "camera=(), microphone=(), geolocation=(), payment=(), usb=()",
        "Content-Security-Policy": (
            "default-src 'self'; "
            "script-src 'self'; "
            "style-src 'self' 'unsafe-inline'; "
            "img-src 'self' data: blob: https:; "
            "font-src 'self' data:; "
            "connect-src 'self' http://127.0.0.1:* http://localhost:* ws://127.0.0.1:* ws://localhost:*; "
            "media-src 'self' data: blob: https:; "
            "object-src 'none'; "
            "base-uri 'self'; "
            "frame-ancestors 'none'; "
            "form-action 'none'"
        ),
    }


def _runtime_cors_allow_origins() -> list[str]:
    return [
        "app://renderer",
        "http://localhost:5173",
        "http://127.0.0.1:5173",
        "http://[::1]:5173",
    ]


def _runtime_cors_allow_origin_regex() -> str:
    return r"^https?://(localhost|127(?:\.\d{1,3}){3}|\[::1\])(?::\d+)?$"


def _is_runtime_auth_exempt_path(path: str) -> bool:
    return path == "/api/health" or path.startswith("/api/auth/")


def _is_runtime_bootstrap_exempt_path(path: str) -> bool:
    return (
        path == "/api/health"
        or path.startswith("/api/auth/")
        or path.startswith("/api/runtime-bootstrap/")
    )


def _runtime_auth_token_from_request(request) -> str | None:
    authorization = request.headers.get("authorization")
    if authorization:
        prefix = "Bearer "
        if authorization.startswith(prefix):
            token = authorization[len(prefix):].strip()
            if token:
                return token
    if _runtime_auth_query_token_allowed(request):
        query_token = request.query_params.get("access_token")
        if isinstance(query_token, str) and query_token.strip():
            return query_token.strip()
    return None


def _runtime_auth_query_token_allowed(request) -> bool:
    path = getattr(getattr(request, "url", None), "path", "") or ""
    method = (getattr(request, "method", "") or "").upper()
    if method == "GET" and path.startswith("/api/communication/streams/") and path.endswith("/events"):
        return True
    if method == "GET" and path.startswith("/api/file-resources/upload-tasks/") and path.endswith("/events"):
        return True
    if method == "GET" and path.startswith("/api/file-resources/") and path.endswith("/content"):
        return True
    if method == "GET" and path.startswith("/api/lasp-hub/attachments/") and path.endswith("/content"):
        return True
    if method == "POST" and path.startswith("/api/agent-runtime/scenes/") and path.endswith("/detach"):
        return True
    return False


def run_server(
    *,
    config_file_path: str | Path,
    env_file_path: str | Path | None = None,
    host: str | None = None,
    port: int | None = None,
    watch: bool = True,
    frontend_dist_dir: str | Path | None = None,
) -> None:
    from agent_runtime.file_io import FileIoFactory
    from agent_runtime.logging_setup import setup_runtime_logging

    file_io_service = FileIoFactory.create(push_task_registry=get_runtime_task_registry())
    root_logger, error_handler = setup_runtime_logging(file_io_service=file_io_service)
    try:
        load_runtime_config(config_file_path, env_file_path, watch=watch)
        runtime_cfg = ConfigRegistry.instance().agent_runtime_service
        effective_host = host or runtime_cfg.service_host
        effective_port = port or runtime_cfg.service_port
        local_client_host = "127.0.0.1" if effective_host in ("0.0.0.0", "::", "") else effective_host
        os.environ["SPREAD_AI_RUNTIME_URL"] = f"http://{local_client_host}:{effective_port}"
        app = create_app(
            frontend_dist_dir=frontend_dist_dir,
            runtime_bind_host=effective_host,
            file_io_service=file_io_service,
        )
        uvicorn.run(
            app,
            host=effective_host,
            port=effective_port,
            # The process already installed the stderr writer and FileIo ERROR channel.
            # Uvicorn's default dictConfig closes them before serving the first request.
            log_config=None,
            access_log=False,
        )
    finally:
        with suppress(Exception):
            root_logger.removeHandler(error_handler)
            error_handler.close()
        for channel_id in file_io_service.list_append_channels():
            with suppress(Exception):
                file_io_service.close_append_channel_sync(channel_id)
        with suppress(Exception):
            asyncio.run(file_io_service.aclose())
