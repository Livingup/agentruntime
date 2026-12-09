# -*- coding: utf-8 -*-
"""内置用户级 Agent 定义首装清单（仅不存在时创建，绝不覆盖用户定制）。"""
from __future__ import annotations

import logging

from agent_runtime.agent_definition.agent_definition import AgentDefinition, SystemPromptSegment
from agent_runtime.agent_definition.north_gateway.agent_definition_contracts import (
    AgentDefinitionCreateRequest,
)
from agent_runtime.prompt_template.runtime_templates import (
    GENERAL_TEMPLATE_ID,
    USAGE_GUIDE_TEMPLATE_ID,
)

logger = logging.getLogger(__name__)

BUILTIN_USAGE_GUIDE_AGENT_ID = "usage-guide"
BUILTIN_CONFIG_MANAGEMENT_SKILL_ID = "spread-ai-config-management"
BUILTIN_ONBOARDING_GUIDE_SKILL_ID = "spread-ai-onboarding-guide"

_USAGE_GUIDE_TOOL_IDS: tuple[str, ...] = (
    "focus",
    "resolve",
    "message_user",
    "pause_task",
    "end_task",
    "fail_task",
    "directory_explore",
    "file_name_search",
    "file_read",
    "file_read_line_slice",
    "text_search",
    "file_create",
    "file_modify",
    "file_delete",
    "terminal_create",
    "terminal_execute_command",
    "terminal_list",
    "terminal_read_output",
    "terminal_write_input",
)


def build_builtin_usage_guide_definition() -> AgentDefinition:
    """构造内置使用向导 Agent 的初始静态定义。"""
    return AgentDefinition(
        agent_id=BUILTIN_USAGE_GUIDE_AGENT_ID,
        name="Spread AI 使用向导",
        description=(
            "Spread AI 内置系统初始化与使用向导 Agent：指导用户从最小环境（PG + 首个 LLM 策略组）"
            "出发，按需完成 LLM 模型/策略、图片生成、网络搜索、阿里云 OSS、Skills 根目录、"
            "codebase-rag 与 LACP 服务部署接入、以及 task-orchestrator / problem-worker / Scout "
            "的动态装配与实测，并随时解答 Spread AI 产品使用与排障问题。"
        ),
        group="assistant",
        general_system_prompt=SystemPromptSegment(template_id=GENERAL_TEMPLATE_ID),
        system_prompt=(SystemPromptSegment(template_id=USAGE_GUIDE_TEMPLATE_ID),),
        tool_ids=_USAGE_GUIDE_TOOL_IDS,
        mcp_tools=(),
        skill_ids=(BUILTIN_ONBOARDING_GUIDE_SKILL_ID, BUILTIN_CONFIG_MANAGEMENT_SKILL_ID),
        available_sub_agent_ids=(),
        default_llm_policy_group_id=None,
        allowed_llm_policy_group_ids=(),
        builtin_background_agent=False,
        disabled=False,
        lasp_exposed=False,
    )


def builtin_agent_definitions() -> dict[str, AgentDefinition]:
    """返回所有由 Runtime 首装的内置用户级 Agent 定义映射。"""
    guide = build_builtin_usage_guide_definition()
    return {guide.agent_id: guide}


def install_initial_agent_definitions(gateway) -> None:
    """幂等首装内置 Agent 定义：目标 agent_id 已存在（含禁用或用户改写）时绝不覆盖。"""
    existing = {
        definition.agent_id
        for definition in gateway.list_agent_definitions(include_disabled=True)
    }
    for agent_id, definition in builtin_agent_definitions().items():
        if agent_id in existing:
            continue
        gateway.create_agent_definition(AgentDefinitionCreateRequest.from_definition(definition))
        logger.info("已首装内置 Agent 定义: %s", agent_id)
