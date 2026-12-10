# -*- coding: utf-8 -*-
"""Tests for built-in usage-guide prompt template and agent definition first-install."""
from __future__ import annotations

from types import SimpleNamespace

from agent_runtime.agent_definition.agent_definition import AgentDefinition, SystemPromptSegment
from agent_runtime.agent_definition.agent_definition_service import AgentDefinitionService
from agent_runtime.agent_definition.builtin_agent_definitions import (
    BUILTIN_CONFIG_MANAGEMENT_SKILL_ID,
    BUILTIN_ONBOARDING_GUIDE_SKILL_ID,
    BUILTIN_USAGE_GUIDE_AGENT_ID,
    build_builtin_usage_guide_definition,
    builtin_agent_definitions,
    install_initial_agent_definitions,
)
from agent_runtime.agent_definition.north_gateway.agent_definition_gateway_impl import (
    AgentDefinitionGatewayImpl,
)
from agent_runtime.prompt_template.runtime_templates import (
    MANAGED_RUNTIME_TEMPLATE_IDS,
    USAGE_GUIDE_TEMPLATE_ID,
    builtin_templates,
    install_initial_templates,
)
from agent_runtime.tool.local_tool_factory import LocalToolFactory


class _InMemoryAgentRepo:
    def __init__(self, initial: list[AgentDefinition] | None = None) -> None:
        self._items = {d.agent_id: d for d in (initial or ())}

    def find_all(self) -> list[AgentDefinition]:
        return list(self._items.values())

    def find_by_id(self, agent_id: str) -> AgentDefinition | None:
        return self._items.get(agent_id)

    def contains(self, agent_id: str) -> bool:
        return agent_id in self._items

    def save(self, definition: AgentDefinition) -> None:
        self._items[definition.agent_id] = definition

    def delete(self, agent_id: str) -> None:
        self._items.pop(agent_id, None)


class _FakePromptGateway:
    def __init__(self, initial: dict[str, str] | None = None) -> None:
        self._snippets = dict(initial or {})

    def list_snippets(self):
        return [SimpleNamespace(name=k, text=v) for k, v in self._snippets.items()]

    def create_snippet(self, req) -> None:
        self._snippets[req.name] = req.text

    def update_snippet(self, req) -> None:
        self._snippets[req.current_name] = req.new_text

    def get_snippet(self, name: str):
        return SimpleNamespace(name=name, text=self._snippets[name])


def test_usage_guide_definition_references_real_tools_skills_and_template() -> None:
    definition = build_builtin_usage_guide_definition()
    assert definition.agent_id == BUILTIN_USAGE_GUIDE_AGENT_ID
    assert definition.general_system_prompt == SystemPromptSegment(template_id="runtime.general")
    assert definition.system_prompt == (SystemPromptSegment(template_id=USAGE_GUIDE_TEMPLATE_ID),)
    assert BUILTIN_ONBOARDING_GUIDE_SKILL_ID in definition.skill_ids
    assert BUILTIN_CONFIG_MANAGEMENT_SKILL_ID in definition.skill_ids
    assert definition.default_llm_policy_group_id is None
    assert definition.disabled is False
    assert definition.builtin_background_agent is False

    registered_tools = {t.tool_name for t in LocalToolFactory.create().list_tools()}
    missing = set(definition.tool_ids) - registered_tools
    assert not missing, f"Unknown tool IDs in usage-guide definition: {missing}"


def test_install_initial_agent_definitions_is_first_install_only_and_never_overwrites() -> None:
    gateway = AgentDefinitionGatewayImpl(AgentDefinitionService(_InMemoryAgentRepo()))
    install_initial_agent_definitions(gateway)

    installed = gateway.get_agent_definition(BUILTIN_USAGE_GUIDE_AGENT_ID)
    assert installed.name == "Spread AI 使用向导"
    assert set(builtin_agent_definitions()) == {BUILTIN_USAGE_GUIDE_AGENT_ID}

    # User customizes or disables usage-guide: subsequent startup must NOT overwrite it.
    custom = AgentDefinition(
        agent_id=BUILTIN_USAGE_GUIDE_AGENT_ID,
        name="My Custom Guide",
        description="Customized by user",
        disabled=True,
        system_prompt=(SystemPromptSegment(text="User custom prompt"),),
    )
    gateway_with_custom = AgentDefinitionGatewayImpl(AgentDefinitionService(_InMemoryAgentRepo([custom])))
    install_initial_agent_definitions(gateway_with_custom)
    after = gateway_with_custom.get_agent_definition(BUILTIN_USAGE_GUIDE_AGENT_ID)
    assert after.name == "My Custom Guide"
    assert after.disabled is True
    assert after.system_prompt == (SystemPromptSegment(text="User custom prompt"),)


def test_runtime_usage_guide_template_is_managed_and_upgraded_on_startup() -> None:
    assert USAGE_GUIDE_TEMPLATE_ID in MANAGED_RUNTIME_TEMPLATE_IDS
    templates = builtin_templates()
    assert USAGE_GUIDE_TEMPLATE_ID in templates

    gateway = _FakePromptGateway({USAGE_GUIDE_TEMPLATE_ID: "outdated guide prompt"})
    install_initial_templates(gateway)
    assert gateway.get_snippet(USAGE_GUIDE_TEMPLATE_ID).text == templates[USAGE_GUIDE_TEMPLATE_ID]


def test_usage_guide_template_enforces_bottom_up_order_no_jargon_and_session_reuse() -> None:
    text = builtin_templates()[USAGE_GUIDE_TEMPLATE_ID]
    for step_marker in ("Step 1 —", "Step 2 —", "Step 3 —", "Step 4 —", "Step 5 —", "Step 6 —", "Step 7 —", "Step 8 —"):
        assert step_marker in text
    assert text.index("Step 1 —") < text.index("Step 6 —") < text.index("Step 8 —")
    assert "5 种官方" in text
    assert "deepseek_web_tools" in text
    assert "secret init" in text
    assert "--secrets-file" in text
    assert "file_read" in text
    assert text.index("codebase-rag") < text.index("Step 8 —")
    assert "auth login" in text and "env inspect" in text and "--session-file" in text
    assert "严禁" in text and "绝不允许" in text
    assert "服务地址/端口" in text and "登录账号密码" in text
    assert "2～4 句白话" in text
    assert "云端/VPS" in text and "部署到用户提供的 VPS 上" in text
    assert "先问「要不要配」及「怎么配」" in text
    assert "codebase-rag` 服务本身必须安装在用户当前本机" in text and "Qdrant" in text
    assert "Gemini API Key" in text and "gemini-embedding-2" in text
    assert "初始化配置清单" in text and "依赖关系" in text and "可跳过" in text and "强烈建议必做" in text
    assert "全部跳过" in text and "不会**为你创建这三个编排 Agent" in text
    assert "绝不强行创建这三个编排 Agent" in text
    assert "gitee.com/mindloop/skills" not in text and "skills.git" not in text
    assert "install-bundled-skills.mjs" in text and "resources/skills/" in text
