"""Resolve current template, tool and Agent definitions at the request boundary."""
from __future__ import annotations

import hashlib
import inspect
import json
from copy import deepcopy
from dataclasses import dataclass, replace
from typing import Any

from agent_runtime.conversation_message.message.models import AgentDefinitionMessage
from agent_runtime.conversation_message.message.projection import supports_developer
from agent_runtime.prompt_template.prompt_variables import render_prompt_variables
from agent_runtime.prompt_template.runtime_templates import ROLE_SECTION_A1, ROLE_SECTION_A2
from agent_runtime.tool.local_tool_definition import is_tool_default_enabled_category


@dataclass(frozen=True, slots=True)
class ResolvedRequestDefinitions:
    instructions: str
    tools: tuple[dict[str, Any], ...]
    agent_definitions: dict[str, str]
    fingerprint: str


class RequestDefinitionResolver:
    def __init__(self, *, prompt_gateway, tool_gateway, agent_gateway, agent_renderer=None):
        self.prompt_gateway = prompt_gateway
        self.tool_gateway = tool_gateway
        self.agent_gateway = agent_gateway
        self.agent_renderer = agent_renderer

    async def resolve(self, request, resolved_model) -> ResolvedRequestDefinitions:
        conversation = request.conversation
        target = resolved_model.api_format
        options = request.render_options
        templates = {}
        def template_text(template_id):
            if template_id not in templates:
                templates[template_id] = self.prompt_gateway.get_snippet(template_id).text
            return templates[template_id]
        general_template_id = conversation.general_system_prompt_template_id
        template = template_text(general_template_id)
        variables = {
            "frontend_channel": options.get("channel", options.get("frontend_channel", "unknown")),
            "preferred_text_format": options.get("preferred_text_format", "html"),
            "supported_text_formats": options.get("supported_text_formats", "html"),
            "role_section": ROLE_SECTION_A1 if supports_developer(target, options) else ROLE_SECTION_A2,
        }
        instructions = render_prompt_variables(template, variables)
        tools_list = []
        for name in conversation.tool_ids:
            if name == "runtime.web.native":
                from agent_runtime.web_tools.adapters import WebNativeToolAdapterRegistry
                native = WebNativeToolAdapterRegistry().get(target).build_request_overrides(
                    operation=options["web_operation"], request=options["web_request"])
                tools_list.extend(deepcopy(native["tools"]))
            else:
                tools_list.append(deepcopy(self.tool_gateway.get_tool(name).schemas[target]))
        tools = tuple(tools_list)
        from agent_runtime.focus_context.inner_brain_tools import INNER_BRAIN_TOOL_NAMES
        defaults = [item.tool_name for item in self.tool_gateway.list_tools(public_only=False, group_by=False)
                    if is_tool_default_enabled_category(item.category) and item.tool_name not in INNER_BRAIN_TOOL_NAMES]
        from agent_runtime.focus_context.inner_brain_prompt import (
            CONTEXT_EXTRACTOR_PROMPT,
            CONTEXT_READ_EXTRACTOR_PROMPT,
            select_context_compactor_prompt,
        )
        builtin_helpers: dict[str, dict[str, Any]] = {
            "context_extractor": {
                "system_prompt": CONTEXT_EXTRACTOR_PROMPT,
                "allowed_tools": ("submit_extracted_context",),
            },
            "context_read_extractor": {
                "system_prompt": CONTEXT_READ_EXTRACTOR_PROMPT,
                "allowed_tools": ("submit_read_extraction",),
            },
            "context_compactor": {
                "system_prompt": select_context_compactor_prompt(
                    developer_supported=supports_developer(target, options),
                ),
                "allowed_tools": ("edit_work", "edit_communication", "finish_compaction"),
            },
        }
        helper_defs = {**builtin_helpers, **(options.get("helper_agent_definitions") or {})}
        definitions = {}
        for message in conversation.messages:
            if not isinstance(message, AgentDefinitionMessage) or message.agent_definition_id in definitions:
                continue
            if message.agent_definition_id in helper_defs:
                h_info = helper_defs[message.agent_definition_id]
                h_allowed = tuple(
                    name for name in h_info.get("allowed_tools", ())
                    if not conversation.tool_ids or name in conversation.tool_ids
                )
                h_body = str(h_info.get("system_prompt") or "")
                definitions[message.agent_definition_id] = (
                    h_body + "\n当前可用工具权限列表：" + json.dumps(h_allowed, ensure_ascii=False)
                )
                continue
            definition = self.agent_gateway.get_agent_definition(message.agent_definition_id)
            allowed = tuple(name for name in dict.fromkeys((*definition.tool_ids, *defaults))
                            if name in conversation.tool_ids) if not definition.disabled else ()
            from agent_runtime.agent_definition.agent_definition import SystemPromptSegment
            # 通用模板已由顶层 instructions 提供；同一模板引用不在 Agent 定义中重复渲染。
            rendered_definition = replace(definition, system_prompt=tuple(
                SystemPromptSegment(text=segment.text if segment.text is not None else template_text(segment.template_id))
                for segment in definition.system_prompt
                if segment.template_id != general_template_id
            ))
            if self.agent_renderer is None:
                body = "\n\n".join(segment.text for segment in rendered_definition.system_prompt)
                body = render_prompt_variables(body, {"available_tools": json.dumps(allowed, ensure_ascii=False)})
            else:
                body = self.agent_renderer(rendered_definition, allowed, request, resolved_model)
                if inspect.isawaitable(body):
                    body = await body
            definitions[message.agent_definition_id] = (body or "") + "\n当前可用工具权限列表：" + json.dumps(allowed, ensure_ascii=False)
        payload = {"instructions": instructions, "tools": tools, "agent_definitions": definitions}
        fingerprint = hashlib.sha256(json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        return ResolvedRequestDefinitions(instructions, tools, definitions, fingerprint)

class LazyRequestDefinitionResolver:
    async def resolve(self, request, resolved_model):
        from agent_runtime.prompt_template import PromptTemplateFactory
        from agent_runtime.tool.local_tool_factory import LocalToolFactory
        from agent_runtime.agent_definition.agent_definition_factory import AgentDefinitionFactory
        return await RequestDefinitionResolver(
            prompt_gateway=PromptTemplateFactory.create(), tool_gateway=LocalToolFactory.create(),
            agent_gateway=AgentDefinitionFactory.create(),
        ).resolve(request, resolved_model)
