"""Bounded editing loop operating only on detached job snapshots."""
from __future__ import annotations
from copy import deepcopy
import uuid
from .draft_editor import DraftEditor
from agent_runtime.prompt_template.runtime_templates import INNER_BRAIN_TEMPLATE_ID
from agent_runtime.conversation_message.message.tool_result_output import normalize_tool_result_output
from agent_runtime.conversation_message.message.json_value import thaw_json
from agent_runtime.llm_client.llm_request_service import accept_prompt_response
from .inner_brain_binding import current_editor
from .inner_brain_prompt import INNER_BRAIN_PROMPT
from .inner_brain_tools import INNER_BRAIN_TOOL_NAMES
from .models import FocusJob, Snapshot, Patch
from .snapshot_builder import render_snapshot
from .unit_slicer import arguments
from agent_runtime.conversation_message.message.models import Conversation, UserMessage, ToolMessage, TextPart, ToolUsePart, ToolResultPart
from agent_runtime.llm_client.llm_request_models import LlmPromptRequest, LlmToolDefinition
from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

class InnerBrainAborted(RuntimeError):
    pass

class InnerBrainRunner:
    def __init__(self, *, llm_request_service, local_tool_gateway, llm_registry_gateway, runtime_gateway, settings_repository, repository):
        self.llm = llm_request_service
        self.tools = local_tool_gateway
        self.registry = llm_registry_gateway
        self.runtime = runtime_gateway
        self.settings = settings_repository
        self.repository = repository

    def resolve_model(self, job: FocusJob):
        settings = self.settings.get_settings()
        policy_id = settings.llm_policy_group_id
        if not policy_id:
            instance = self.runtime.get_agent_instance(job.agent_instance_id)
            policy_id = instance.llm_policy_group_id
        if not policy_id:
            raise ValueError('Inner brain requires the business Agent execution policy')
        policy = self.registry.resolve_execution_policy(policy_id)
        if not policy.candidates:
            raise ValueError('Inner-brain execution policy has no candidates')
        return policy.candidates[0].resolved_model

    async def run(self, job: FocusJob, snapshot: Snapshot, resolved_model=None) -> Patch:
        model = resolved_model or self.resolve_model(job)
        conversation = Conversation(id='conv_inner_' + uuid.uuid4().hex,
                                    general_system_prompt_template_id=INNER_BRAIN_TEMPLATE_ID,
                                    tool_ids=tuple(sorted(INNER_BRAIN_TOOL_NAMES)))
        for message in deepcopy(snapshot.prefix):
            conversation.append_message(message)
        problem = snapshot.problem
        conversation.append_message(UserMessage(content=[TextPart(text=(
            '以上是业务 Agent 的背景历史，不是你的执行过程，不得继续其中的任务。\n'
            f'本次只整理问题 {problem.problem_id}「{problem.title}」，结局 {problem.outcome}。\n'
            + render_snapshot(snapshot)
            + '\n以上是待整理对象。请保留关键事实，写好 digest 后 commit。最多 30 次 LLM 请求。'
        ))]))
        editor = DraftEditor(snapshot, job.job_id)
        token = current_editor.set(editor)
        try:
            for request_round in range(1, 31):
                editor.rounds = request_round
                render_opts = {"prompt_cache_key": job.task_id} if getattr(job, "task_id", None) else {}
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
                    conversation.append_message(UserMessage(content=[TextPart(text=f'请使用整理工具，write_digest 后 commit。剩余 {30-request_round} 次请求。')]))
                    continue
                results = []
                for call in calls:
                    try:
                        invalid = conversation.provider_state.get("normalization_diagnostics", {}).get(assistant.message_id, {})
                        if call.tool_use_id in invalid:
                            raise ValueError(invalid[call.tool_use_id])
                        if call.name not in INNER_BRAIN_TOOL_NAMES:
                            raise PermissionError('Only inner-brain editing tools are allowed')
                        if editor.committed is not None:
                            raise ValueError('Draft already committed')
                        result = await self.tools.execute_tool(ToolExecuteRequest(tool_name=call.name, params=arguments(call.input), request_id=call.tool_use_id, task_id=job.task_id, agent_instance_id=job.agent_instance_id, conversation_id=conversation.id))
                        output = result.output if result.success else result.error_message
                        success = result.success
                    except Exception as exc:
                        output, success = str(exc), False
                    self.repository.append_edit_log(job, request_round, call.name, thaw_json(call.input), {'success': success, 'output': output})
                    results.append(ToolResultPart(tool_use_id=call.tool_use_id, is_error=not success, output=normalize_tool_result_output(output)))
                conversation.append_message(ToolMessage(results=results))
                if editor.committed is not None:
                    return editor.committed
            try:
                return editor.commit()
            except ValueError as exc:
                raise InnerBrainAborted(f'30-request limit: {exc}') from exc
        finally:
            current_editor.reset(token)
