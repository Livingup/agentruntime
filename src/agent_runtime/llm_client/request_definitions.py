"""Resolve current template, tool and Agent definitions at the request boundary."""
from __future__ import annotations

import hashlib
import inspect
import json
from copy import deepcopy
from dataclasses import dataclass, replace
from typing import Any

from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.conversation_message.message.models import AgentDefinitionMessage
from agent_runtime.conversation_message.message.projection import supports_developer
from agent_runtime.prompt_template.prompt_variables import render_prompt_variables
from agent_runtime.prompt_template.runtime_templates import (
    AGENT_DEFINITION_GENERAL_PROMPT_PREFIX,
    GENERAL_TEMPLATE_ID,
    ROLE_SECTION_A1,
    ROLE_SECTION_A2,
)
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
        # Freeze membership, not message bodies; never send the mutable Conversation to the catalog worker.
        conversation = request.conversation
        renderer = self.agent_renderer
        instructions, tools, definitions, pending = await monitored_to_thread(
            self._prepare, conversation.general_system_prompt_template_id, tuple(conversation.tool_ids),
            tuple(conversation.messages), resolved_model.api_format, dict(request.render_options), renderer is not None,
            operation='llm.prepare_request_definitions', caller='request_definition_resolver', pool=BlockingPool.DB_CORE,
        )
        rendered = []
        for agent_id, definition, allowed in pending:
            if inspect.iscoroutinefunction(renderer) or inspect.iscoroutinefunction(getattr(renderer, '__call__', None)):
                body = await renderer(definition, allowed, request, resolved_model)
            else:
                body = await monitored_to_thread(
                    renderer, definition, allowed, request, resolved_model,
                    operation='llm.render_agent_definition', caller='request_definition_resolver', pool=BlockingPool.CPU_RENDER,
                )
                if inspect.isawaitable(body):
                    body = await body
            rendered.append((agent_id, body, allowed))
        return await monitored_to_thread(
            _finish, instructions, tools, definitions, rendered, operation='llm.definition_fingerprint',
            caller='request_definition_resolver', pool=BlockingPool.CPU_RENDER,
        )

    def _prepare(self, general_template_id, tool_ids, messages, target, options, has_renderer):
        agent_ids = dict.fromkeys(m.agent_definition_id for m in messages if isinstance(m, AgentDefinitionMessage))
        templates = {}
        def template_text(template_id):
            if template_id not in templates:
                templates[template_id] = self.prompt_gateway.get_snippet(template_id).text
            return templates[template_id]
        loaded_definitions = {}
        def get_definition(agent_id):
            if agent_id not in loaded_definitions:
                loaded_definitions[agent_id] = (
                    self.agent_gateway.get_agent_definition(agent_id)
                    if self.agent_gateway is not None else None
                )
            return loaded_definitions[agent_id]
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
        business_agent_ids = [aid for aid in agent_ids if aid not in helper_defs]
        active_business_agent_id = business_agent_ids[-1] if business_agent_ids else None

        general_spec = None
        if active_business_agent_id is not None:
            owner_def = get_definition(active_business_agent_id)
            general_spec = getattr(owner_def, "general_system_prompt", None) if owner_def is not None else None
        elif isinstance(general_template_id, str) and general_template_id.startswith(AGENT_DEFINITION_GENERAL_PROMPT_PREFIX):
            owner_id = general_template_id[len(AGENT_DEFINITION_GENERAL_PROMPT_PREFIX):].strip()
            if owner_id:
                try:
                    owner_def = get_definition(owner_id)
                except KeyError:
                    owner_def = None
                general_spec = getattr(owner_def, "general_system_prompt", None) if owner_def is not None else None

        effective_general_template_id: str | None = None
        effective_general_text: str | None = None
        if general_spec is not None and getattr(general_spec, "template_id", None):
            effective_general_template_id = general_spec.template_id
            template = template_text(effective_general_template_id)
        elif general_spec is not None and getattr(general_spec, "text", None) is not None:
            effective_general_text = general_spec.text
            template = effective_general_text
        else:
            fallback_id = (
                GENERAL_TEMPLATE_ID
                if isinstance(general_template_id, str)
                and general_template_id.startswith(AGENT_DEFINITION_GENERAL_PROMPT_PREFIX)
                else general_template_id
            )
            effective_general_template_id = fallback_id
            template = template_text(fallback_id)

        variables = {
            "frontend_channel": options.get("channel", options.get("frontend_channel", "unknown")),
            "preferred_text_format": options.get("preferred_text_format", "html"),
            "supported_text_formats": options.get("supported_text_formats", "html"),
            "role_section": ROLE_SECTION_A1 if supports_developer(target, options) else ROLE_SECTION_A2,
        }
        instructions = render_prompt_variables(template, variables)
        tools_list = []
        for name in tool_ids:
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
        definitions = {}
        pending = []
        for agent_id in agent_ids:
            if agent_id in helper_defs:
                h_info = helper_defs[agent_id]
                h_allowed = tuple(
                    name for name in h_info.get("allowed_tools", ())
                    if not tool_ids or name in tool_ids
                )
                h_body = str(h_info.get("system_prompt") or "")
                definitions[agent_id] = _with_permissions(h_body, h_allowed)
                continue
            definition = get_definition(agent_id)
            allowed = tuple(name for name in dict.fromkeys((*definition.tool_ids, *defaults))
                            if name in tool_ids) if not definition.disabled else ()
            from agent_runtime.agent_definition.agent_definition import SystemPromptSegment
            # 通用系统提示词已由顶层 instructions 提供；第二层中与之完全一致的片段不再重复渲染。
            rendered_definition = replace(definition, system_prompt=tuple(
                SystemPromptSegment(text=segment.text if segment.text is not None else template_text(segment.template_id))
                for segment in definition.system_prompt
                if not (
                    (effective_general_template_id is not None and segment.template_id == effective_general_template_id)
                    or (effective_general_text is not None and segment.text == effective_general_text)
                )
            ))
            if not has_renderer:
                body = "\n\n".join(segment.text for segment in rendered_definition.system_prompt)
                body = render_prompt_variables(body, {"available_tools": json.dumps(allowed, ensure_ascii=False)})
                definitions[agent_id] = _with_permissions(body, allowed)
            else:
                definitions[agent_id] = ''  # Reserve insertion order across helper and business definitions.
                pending.append((agent_id, rendered_definition, allowed))
        return instructions, tools, definitions, pending


def _with_permissions(body, allowed):
    return (body or '') + "\n当前可用工具权限列表：" + json.dumps(allowed, ensure_ascii=False)


def _finish(instructions, tools, definitions, rendered):
    for agent_id, body, allowed in rendered:
        definitions[agent_id] = _with_permissions(body, allowed)
    payload = {"instructions": instructions, "tools": tools, "agent_definitions": definitions}
    fingerprint = hashlib.sha256(json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return ResolvedRequestDefinitions(instructions, tools, definitions, fingerprint)


class LazyRequestDefinitionResolver:
    async def resolve(self, request, resolved_model):
        resolver = await monitored_to_thread(self._create, operation='llm.create_definition_gateways',
                                             caller='request_definition_resolver', pool=BlockingPool.DB_CORE)
        return await resolver.resolve(request, resolved_model)

    @staticmethod
    def _create():
        from agent_runtime.prompt_template import PromptTemplateFactory
        from agent_runtime.tool.local_tool_factory import LocalToolFactory
        from agent_runtime.agent_definition.agent_definition_factory import AgentDefinitionFactory
        return RequestDefinitionResolver(
            prompt_gateway=PromptTemplateFactory.create(), tool_gateway=LocalToolFactory.create(),
            agent_gateway=AgentDefinitionFactory.create(),
        )
