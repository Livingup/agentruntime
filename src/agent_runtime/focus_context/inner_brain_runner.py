"""T1 (context_read_extractor) and detached snapshot runner."""
from __future__ import annotations
from copy import deepcopy
from dataclasses import dataclass
import uuid

from .draft_editor import DraftEditor
from .inner_brain_binding import (
    current_editor,
    current_read_extraction_collector,
)
from .inner_brain_prompt import CONTEXT_READ_EXTRACTOR_PROMPT
from .inner_brain_tools import (
    COMPACTION_HELPER_TOOL_NAMES,
    INNER_BRAIN_TOOL_NAMES,
    T1_HELPER_TOOL_NAMES,
)
from .models import FocusJob, Patch, Snapshot
from .snapshot_builder import (
    build_t1_patch_from_extraction,
    render_snapshot,
    render_t1_extractor_prompt,
)
from .unit_slicer import arguments
from agent_runtime.conversation_message.message.json_value import thaw_json
from agent_runtime.conversation_message.message.models import (
    AgentDefinitionMessage,
    Conversation,
    TextPart,
    ToolMessage,
    ToolResultPart,
    ToolUsePart,
    UserMessage,
)
from agent_runtime.conversation_message.message.tool_result_output import (
    normalize_tool_result_output,
)
from agent_runtime.llm_client.llm_request_models import LlmPromptRequest
from agent_runtime.llm_client.llm_request_service import accept_prompt_response
from agent_runtime.prompt_template.runtime_templates import (
    GENERAL_TEMPLATE_ID as DEFAULT_GENERAL_SYSTEM_PROMPT_TEMPLATE_ID,
)
from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest


class InnerBrainAborted(RuntimeError):
    pass


@dataclass
class _ReadExtractionSubmission:
    action: str
    extracted_content: str
    retained_resource_ids: tuple[str, ...]


class _ReadExtractionCollector:
    def __init__(self) -> None:
        self.submission: _ReadExtractionSubmission | None = None

    def submit_read_extraction(
        self,
        *,
        action: str,
        read_summary: str = '',
        extracted_content: str = '',
        retained_resource_ids: list[str] | None = None,
        reason: str = '',
    ) -> dict[str, object]:
        del reason
        if self.submission is not None:
            raise ValueError('submit_read_extraction has already been called')
        normalized_action = 'skip' if action == 'skip' else 'replace'
        body = (read_summary or extracted_content or '').strip()
        if normalized_action == 'replace' and not body:
            raise ValueError('read_summary is required when action="replace"')
        res_ids = tuple(str(r).strip() for r in (retained_resource_ids or ()) if str(r).strip())
        self.submission = _ReadExtractionSubmission(
            action=normalized_action,
            extracted_content=body if normalized_action == 'replace' else '',
            retained_resource_ids=res_ids,
        )
        return {
            'status': 'submitted',
            'action': normalized_action,
            'retained_resource_ids': list(res_ids),
        }


class InnerBrainRunner:
    def __init__(
        self,
        *,
        llm_request_service,
        local_tool_gateway,
        llm_registry_gateway,
        runtime_gateway,
        settings_repository=None,
        repository,
    ):
        self.llm = llm_request_service
        self.tools = local_tool_gateway
        self.registry = llm_registry_gateway
        self.runtime = runtime_gateway
        self.settings = settings_repository
        self.repository = repository

    def resolve_model(self, job: FocusJob):
        """Follow the current Agent's model policy (never use a separate custom compression policy)."""
        if self.runtime is None or self.registry is None:
            raise ValueError('T1 compaction requires runtime_gateway and llm_registry_gateway')
        instance = self.runtime.get_agent_instance(job.agent_instance_id)
        if instance is None:
            raise ValueError(f'Agent instance not found: {job.agent_instance_id}')
        policy_id = getattr(instance, 'llm_policy_group_id', None)
        if policy_id:
            policy = self.registry.resolve_execution_policy(policy_id)
            if not policy.candidates:
                raise ValueError('Current Agent execution policy has no candidates')
            return policy.candidates[0].resolved_model
        provider_id = getattr(instance, 'llm_provider_id', None)
        binding_id = getattr(instance, 'llm_model_binding_id', None)
        if provider_id and binding_id and hasattr(self.registry, 'resolve_provider_model'):
            return self.registry.resolve_provider_model(provider_id, binding_id)
        if provider_id:
            return self.registry.resolve_default_model(provider_id)
        raise ValueError('Current Agent has no LLM execution policy or provider configured')

    def _all_tool_ids(self) -> tuple[str, ...]:
        if self.tools is not None and hasattr(self.tools, 'list_tools'):
            return tuple(sorted(item.tool_name for item in self.tools.list_tools()))
        return tuple(sorted(COMPACTION_HELPER_TOOL_NAMES | INNER_BRAIN_TOOL_NAMES))

    async def run(self, job: FocusJob, snapshot: Snapshot, resolved_model=None) -> Patch:
        # Deterministic fast path: if segment has no candidate read calls or HostedToolParts,
        # skip LLM invocation and build write-only / cleanup T1 patch immediately.
        if snapshot.units and not snapshot.replaced_read_tool_use_ids and not snapshot.replaced_hosted_call_ids:
            return build_t1_patch_from_extraction(snapshot, job.job_id, action='skip')

        model = resolved_model or self.resolve_model(job)
        conversation = Conversation(
            id='conv_t1_' + uuid.uuid4().hex,
            general_system_prompt_template_id=DEFAULT_GENERAL_SYSTEM_PROMPT_TEMPLATE_ID,
            tool_ids=self._all_tool_ids(),
        )
        for message in deepcopy(snapshot.prefix):
            conversation.append_message(message)

        conversation.append_message(
            AgentDefinitionMessage(agent_definition_id='context_read_extractor')
        )
        conversation.append_message(
            UserMessage(
                content=[
                    TextPart(
                        text=(
                            render_t1_extractor_prompt(snapshot)
                            + '\n\n'
                            + render_snapshot(snapshot)
                        )
                    )
                ]
            )
        )

        editor = DraftEditor(snapshot, job.job_id)
        collector = _ReadExtractionCollector()
        editor_token = current_editor.set(editor)
        collector_token = current_read_extraction_collector.set(collector)
        allowed_tools = T1_HELPER_TOOL_NAMES | INNER_BRAIN_TOOL_NAMES
        try:
            for request_round in range(1, 31):
                editor.rounds = request_round
                render_opts: dict[str, object] = {
                    'helper_agent_definitions': {
                        'context_read_extractor': {
                            'id': 'context_read_extractor',
                            'name': 'context_read_extractor',
                            'description': 'T1 问题段读结果提炼助手',
                            'system_prompt': CONTEXT_READ_EXTRACTOR_PROMPT,
                            'allowed_tools': ('submit_read_extraction',),
                        }
                    }
                }
                if getattr(job, 'task_id', None):
                    render_opts['prompt_cache_key'] = job.task_id
                response = await self.llm.send_prompt(
                    LlmPromptRequest(
                        conversation=conversation,
                        resolved_model=model,
                        render_options=render_opts,
                    )
                )
                assistant = response.assistant_message
                accept_prompt_response(conversation, response)
                calls = [p for p in assistant.content if isinstance(p, ToolUsePart)]
                if not calls:
                    conversation.append_message(
                        UserMessage(
                            content=[
                                TextPart(
                                    text=f'请调用 submit_read_extraction 提交本段读提炼结果。剩余 {30 - request_round} 次请求。'
                                )
                            ]
                        )
                    )
                    continue
                results = []
                for call in calls:
                    try:
                        invalid = (
                            conversation.provider_state.get('normalization_diagnostics', {})
                            .get(assistant.message_id, {})
                        )
                        if call.tool_use_id in invalid:
                            raise ValueError(invalid[call.tool_use_id])
                        if call.name not in allowed_tools:
                            raise PermissionError('Only context_read_extractor tools are allowed')
                        if collector.submission is not None or editor.committed is not None:
                            raise ValueError('Extraction already submitted')
                        result = await self.tools.execute_tool(
                            ToolExecuteRequest(
                                tool_name=call.name,
                                params=arguments(call.input),
                                request_id=call.tool_use_id,
                                task_id=job.task_id,
                                agent_instance_id=job.agent_instance_id,
                                conversation_id=conversation.id,
                            )
                        )
                        output = result.output if result.success else result.error_message
                        success = result.success
                    except Exception as exc:
                        output, success = str(exc), False
                    if self.repository is not None:
                        self.repository.append_edit_log(
                            job,
                            request_round,
                            call.name,
                            thaw_json(call.input),
                            {'success': success, 'output': output},
                        )
                    results.append(
                        ToolResultPart(
                            tool_use_id=call.tool_use_id,
                            is_error=not success,
                            output=normalize_tool_result_output(output),
                        )
                    )
                conversation.append_message(ToolMessage(results=results))
                if collector.submission is not None:
                    sub = collector.submission
                    return build_t1_patch_from_extraction(
                        snapshot,
                        job.job_id,
                        action=sub.action,
                        extracted_content=sub.extracted_content,
                        retained_resource_ids=sub.retained_resource_ids,
                    )
                if editor.committed is not None:
                    return editor.committed
            try:
                return editor.commit()
            except ValueError as exc:
                raise InnerBrainAborted(f'30-request limit: {exc}') from exc
        finally:
            current_read_extraction_collector.reset(collector_token)
            current_editor.reset(editor_token)
