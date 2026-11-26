"""T1 (context_read_extractor) and detached snapshot runner."""
from __future__ import annotations
from copy import deepcopy
from dataclasses import dataclass
import uuid

from .inner_brain_binding import current_read_extraction_collector
from .inner_brain_prompt import CONTEXT_READ_EXTRACTOR_PROMPT, render_prompt_template
from .inner_brain_tools import (
    COMPACTION_HELPER_TOOL_NAMES,
    INNER_BRAIN_TOOL_NAMES,
    T1_HELPER_TOOL_NAMES,
)
from .models import FocusJob, Patch, Snapshot
from .snapshot_builder import (
    build_t1_available_resources_table,
    build_t1_patch_from_extraction,
    build_t1_read_records_index,
    collect_t1_available_resource_ids,
    render_t1_extractor_instruction,
)
from .unit_slicer import arguments
from agent_runtime.agent.north_gateway.agent_runtime_contracts import (
    call_runtime_gateway_async,
)
from agent_runtime.conversation_message.message.json_value import thaw_json
from agent_runtime.conversation_message.message.models import (
    AgentDefinitionMessage,
    Conversation,
    SystemMessage,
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
    """校验 submit_read_extraction 提交；幻觉 resource_id 与 skip 非空参数按错误反馈要求修正。"""

    def __init__(self, available_resource_ids: set[str] | frozenset[str] = frozenset()) -> None:
        self.available_resource_ids = frozenset(available_resource_ids)
        self.submission: _ReadExtractionSubmission | None = None

    def submit_read_extraction(
        self,
        *,
        action: str,
        read_summary: str = '',
        retained_resource_ids: list[str] | None = None,
        reason: str = '',
    ) -> dict[str, object]:
        del reason
        if self.submission is not None:
            raise ValueError('submit_read_extraction has already been called')
        normalized_action = 'skip' if action == 'skip' else 'replace'
        body = (read_summary or '').strip()
        res_ids = tuple(str(r).strip() for r in (retained_resource_ids or ()) if str(r).strip())
        if normalized_action == 'replace':
            if not body:
                raise ValueError('read_summary is required when action="replace"')
        else:
            # 设计约束：skip 时 read_summary 必须为空字符串、retained_resource_ids 必须为空数组
            if body:
                raise ValueError('read_summary must be empty when action="skip"')
            if res_ids:
                raise ValueError('retained_resource_ids must be empty when action="skip"')
        unknown = [rid for rid in res_ids if rid not in self.available_resource_ids]
        if unknown:
            raise ValueError(
                'retained_resource_ids 中存在系统可用清单之外的 resource_id（不得编造 ID）：'
                + ', '.join(unknown)
                + '。请仅从可用资源清单中选取。'
            )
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

    def _resolve_model_from_instance(self, instance):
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

    def resolve_model(self, job: FocusJob):
        """Follow the current Agent's model policy (never use a separate custom compression policy)."""
        if self.runtime is None or self.registry is None:
            raise ValueError('T1 compaction requires runtime_gateway and llm_registry_gateway')
        instance = self.runtime.get_agent_instance(job.agent_instance_id)
        if instance is None:
            raise ValueError(f'Agent instance not found: {job.agent_instance_id}')
        return self._resolve_model_from_instance(instance)

    async def aresolve_model(self, job: FocusJob):
        """Async variant following the current Agent's model policy off synchronous SQLite."""
        instance_override = self.__dict__.get('resolve_model')
        if callable(instance_override):
            return instance_override(job)
        if type(self).resolve_model is not InnerBrainRunner.resolve_model:
            return self.resolve_model(job)
        if self.runtime is None or self.registry is None:
            raise ValueError('T1 compaction requires runtime_gateway and llm_registry_gateway')
        instance = await call_runtime_gateway_async(
            self.runtime,
            'aget_agent_instance',
            'get_agent_instance',
            job.agent_instance_id,
        )
        if instance is None:
            raise ValueError(f'Agent instance not found: {job.agent_instance_id}')
        return self._resolve_model_from_instance(instance)

    def _all_tool_ids(self) -> tuple[str, ...]:
        if self.tools is not None and hasattr(self.tools, 'list_tools'):
            # 旁路顶层 tools 与主会话全集保持一致（含 public=False 的压缩辅助工具）；
            # 否则 submit_read_extraction 的 schema 不会发给模型，权限列表也会被过滤为空。
            return tuple(
                sorted(
                    item.tool_name
                    for item in self.tools.list_tools(public_only=False, group_by=False)
                )
            )
        return tuple(sorted(COMPACTION_HELPER_TOOL_NAMES | INNER_BRAIN_TOOL_NAMES))

    def _target_agent_name(self, job: FocusJob) -> str:
        if self.runtime is None:
            return job.agent_instance_id
        try:
            instance = self.runtime.get_agent_instance(job.agent_instance_id)
        except Exception:
            instance = None
        if instance is None:
            return job.agent_instance_id
        return getattr(instance, 'agent_definition_id', None) or job.agent_instance_id

    async def _atarget_agent_name(self, job: FocusJob) -> str:
        if self.runtime is None:
            return job.agent_instance_id
        try:
            instance = await call_runtime_gateway_async(
                self.runtime,
                'aget_agent_instance',
                'get_agent_instance',
                job.agent_instance_id,
            )
        except Exception:
            instance = None
        if instance is None:
            return job.agent_instance_id
        return getattr(instance, 'agent_definition_id', None) or job.agent_instance_id

    def _render_system_prompt(self, job: FocusJob, snapshot: Snapshot) -> str:
        p = snapshot.problem
        return render_prompt_template(
            CONTEXT_READ_EXTRACTOR_PROMPT,
            {
                'target_agent_name': self._target_agent_name(job),
                'target_instance_id': job.agent_instance_id,
                'problem_id': p.problem_id,
                'problem_title': p.title or '(无)',
                'segment_id': snapshot.segment_id or p.problem_id,
                'focus_tool_use_id': snapshot.focus_call_id or '(未知)',
                'resolve_tool_use_id': snapshot.resolve_call_id or '(未知)',
                'outcome': p.outcome or '(无)',
                'conclusion': snapshot.conclusion or p.conclusion or '(无)',
                'read_records_index': build_t1_read_records_index(snapshot),
                'available_resources_table': build_t1_available_resources_table(snapshot),
            },
        )

    async def _arender_system_prompt(self, job: FocusJob, snapshot: Snapshot) -> str:
        p = snapshot.problem
        return render_prompt_template(
            CONTEXT_READ_EXTRACTOR_PROMPT,
            {
                'target_agent_name': await self._atarget_agent_name(job),
                'target_instance_id': job.agent_instance_id,
                'problem_id': p.problem_id,
                'problem_title': p.title or '(无)',
                'segment_id': snapshot.segment_id or p.problem_id,
                'focus_tool_use_id': snapshot.focus_call_id or '(未知)',
                'resolve_tool_use_id': snapshot.resolve_call_id or '(未知)',
                'outcome': p.outcome or '(无)',
                'conclusion': snapshot.conclusion or p.conclusion or '(无)',
                'read_records_index': build_t1_read_records_index(snapshot),
                'available_resources_table': build_t1_available_resources_table(snapshot),
            },
        )

    async def run(
        self,
        job: FocusJob,
        snapshot: Snapshot,
        resolved_model=None,
        *,
        general_system_prompt_template_id: str | None = None,
    ) -> Patch:
        # Deterministic fast path: if segment has no candidate read calls or HostedToolParts,
        # skip LLM invocation and build write-only / cleanup T1 patch immediately.
        if snapshot.units and not snapshot.replaced_read_tool_use_ids and not snapshot.replaced_hosted_call_ids:
            return build_t1_patch_from_extraction(snapshot, job.job_id, action='skip')

        model = resolved_model or await self.aresolve_model(job)
        conversation = Conversation(
            id='conv_t1_' + uuid.uuid4().hex,
            general_system_prompt_template_id=(
                general_system_prompt_template_id or DEFAULT_GENERAL_SYSTEM_PROMPT_TEMPLATE_ID
            ),
            tool_ids=self._all_tool_ids(),
        )
        for message in deepcopy(snapshot.prefix):
            conversation.append_message(message)

        # 设计 6.3.1：旁路原样前缀之后，尾部追加边界 SystemMessage 与 context_read_extractor 定义
        conversation.append_message(
            SystemMessage(
                content=[
                    TextPart(
                        text=(
                            '上方是目标业务 Agent 的历史，仅供理解当前问题；'
                            '你只负责绑定段的读噪声过滤，不执行业务任务。'
                        )
                    )
                ]
            )
        )
        conversation.append_message(
            AgentDefinitionMessage(agent_definition_id='context_read_extractor')
        )
        conversation.append_message(
            UserMessage(
                content=[TextPart(text=render_t1_extractor_instruction(snapshot))]
            )
        )

        collector = _ReadExtractionCollector(collect_t1_available_resource_ids(snapshot))
        collector_token = current_read_extraction_collector.set(collector)
        allowed_tools = T1_HELPER_TOOL_NAMES | INNER_BRAIN_TOOL_NAMES
        try:
            for request_round in range(1, 31):
                render_opts: dict[str, object] = {
                    'helper_agent_definitions': {
                        'context_read_extractor': {
                            'id': 'context_read_extractor',
                            'name': 'context_read_extractor',
                            'description': 'T1 问题段读结果提炼助手',
                            'system_prompt': await self._arender_system_prompt(job, snapshot),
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
                        if collector.submission is not None:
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
                        await self.repository.aappend_edit_log(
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
            # 30 轮未提交：按设计“读分支异常且源段有效”处理——保留读记录，仅应用冻结写压缩。
            return build_t1_patch_from_extraction(snapshot, job.job_id, action='skip')
        finally:
            current_read_extraction_collector.reset(collector_token)
