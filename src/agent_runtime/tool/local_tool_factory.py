"""本地工具模块工厂。

负责复杂对象创建和依赖装配，是唯一知道所有具体实现类的地方。
"""
from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from agent_runtime.task_orchestration.task_orchestration_service import TaskOrchestrationService
    from agent_runtime.file_io import FileIoService
    from agent_runtime.file_resource import FileResourceService

from agent_runtime.tool._global_registry import get_global_repository
from agent_runtime.tool.infrastructure.claude_schema_generator import (
    ClaudeSchemaGenerator,
)
from agent_runtime.tool.infrastructure.gemini_schema_generator import (
    GeminiSchemaGenerator,
)
from agent_runtime.tool.infrastructure.openai_responses_schema_generator import (
    CodexResponsesSchemaGenerator,
    OpenAIResponsesSchemaGenerator,
)
from agent_runtime.tool.infrastructure.openai_schema_generator import (
    OpenAIChatCompletionsSchemaGenerator,
)
from agent_runtime.tool.infrastructure.zhipu_schema_generator import (
    ZhipuChatCompletionsSchemaGenerator,
)
from agent_runtime.tool.local_tool_service import LocalToolService
from agent_runtime.tool.north_gateway.local_tool_gateway_impl import (
    LocalToolGatewayImpl,
)
from agent_runtime.tool.tool_schema_cache import ToolSchemaCache


class LocalToolFactory:
    """本地工具模块工厂。

    组装全局仓储、Schema 缓存（含各协议格式生成器）、领域服务和北向网关。
    """

    @staticmethod
    def create_schema_cache() -> ToolSchemaCache:
        """创建仅包含多协议 Schema 生成器的独立空缓存实例（供内嵌工具集如 lasp_hub 路由器复用）。"""
        schema_cache = ToolSchemaCache()
        schema_cache.register_generator(OpenAIResponsesSchemaGenerator())
        schema_cache.register_generator(CodexResponsesSchemaGenerator())
        schema_cache.register_generator(OpenAIChatCompletionsSchemaGenerator())
        schema_cache.register_generator(ClaudeSchemaGenerator())
        schema_cache.register_generator(GeminiSchemaGenerator())
        schema_cache.register_generator(ZhipuChatCompletionsSchemaGenerator())
        return schema_cache

    @staticmethod
    def create(
        schema_cache: ToolSchemaCache | None = None,
        execution_loop_logger: Any | None = None,
        *,
        file_io_service: FileIoService | None = None,
        task_orchestration_service: TaskOrchestrationService | None = None,
        file_resource_service_getter: Callable[[], FileResourceService] | None = None,
        on_workspace_mutated: Callable[[str | Path], None] | None = None,
    ) -> LocalToolGatewayImpl:
        """创建本地工具北向网关实例。

        自动注册各协议格式的 Schema 生成器。

        Args:
            schema_cache: Schema 缓存管理器。为 None 时创建默认缓存并注册所有平台生成器。

        Returns:
            LocalToolGatewayImpl 实例，实现 LocalToolGateway 协议。
        """
        import agent_runtime.agent_lifecycle.agent_lifecycle_tool  # noqa: F401
        from agent_runtime.file_tools.file_tools import HostFileReadTools
        from agent_runtime.file_tools.file_edit_tools import (
            HostFileCreateTool, HostFileDeleteTool, HostFileModifyTool, HostFileMoveTool,
        )
        from agent_runtime.file_tools.image_file_tools import HostImageReadTool, HostImageSaveTool
        import agent_runtime.frontend_debug.frontend_debug_tool  # noqa: F401
        import agent_runtime.image_generation.image_generation_tool  # noqa: F401
        import agent_runtime.mcp.mcp_meta_tools.mcp_meta_tools  # noqa: F401
        import agent_runtime.subagent.subagent_tool  # noqa: F401
        import agent_runtime.terminal.terminal_tool  # noqa: F401
        import agent_runtime.focus_context.focus_tools  # noqa: F401
        import agent_runtime.focus_context.inner_brain_tools  # noqa: F401
        import agent_runtime.web_tools.web_tools  # noqa: F401

        repository = get_global_repository()
        if schema_cache is None:
            schema_cache = LocalToolFactory.create_schema_cache()
        async_handlers = {}
        if file_io_service is not None:
            reads = HostFileReadTools(file_io_service)
            async_handlers = {
                'file_read': reads.read,
                'file_read_line_slice': reads.read_line_slice,
                'text_search': reads.search,
                'file_name_search': reads.name_search,
                'context_document_discover': reads.discover,
                'directory_explore': reads.explore,
                'file_modify': HostFileModifyTool(file_io_service, on_workspace_mutated=on_workspace_mutated).modify,
                'file_create': HostFileCreateTool(file_io_service, on_workspace_mutated=on_workspace_mutated).create,
                'file_delete': HostFileDeleteTool(file_io_service, on_workspace_mutated=on_workspace_mutated).delete,
                'file_move': HostFileMoveTool(file_io_service, on_workspace_mutated=on_workspace_mutated).move,
                'image_read': HostImageReadTool(file_io_service).read,
            }
            if file_resource_service_getter is not None:
                async_handlers['image_save'] = HostImageSaveTool(
                    file_io_service,
                    file_resource_service_getter,
                    on_workspace_mutated=on_workspace_mutated,
                ).save
        from agent_runtime.task_orchestration.task_orchestration_tool import TaskOrchestrationTools
        async_handlers.update(TaskOrchestrationTools(task_orchestration_service).handlers())
        service = LocalToolService(
            repository=repository,
            schema_cache=schema_cache,
            execution_loop_logger=execution_loop_logger,
            async_handlers=async_handlers,
        )
        return LocalToolGatewayImpl(
            service=service,
            execution_loop_logger=execution_loop_logger,
        )
