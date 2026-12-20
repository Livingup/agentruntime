"""T0 (context_extractor) parent-context extraction for subagent creation."""
from __future__ import annotations

from collections.abc import Sequence
from copy import deepcopy
from dataclasses import dataclass
import uuid

from .inner_brain_binding import current_t0_extraction_collector
from .inner_brain_prompt import CONTEXT_EXTRACTOR_PROMPT, render_prompt_template
from .inner_brain_tools import COMPACTION_HELPER_TOOL_NAMES, T0_HELPER_TOOL_NAMES
from .unit_slicer import arguments
from agent_runtime.infrastructure.runtime_resource_stages import ResourceStage, observe_stage
from agent_runtime.conversation_message.message.context_token_estimator import (
    estimate_message_tokens,
)
from agent_runtime.conversation_message.message.models import (
    AgentDefinitionMessage,
    AudioPart,
    CompactionMessage,
    Conversation,
    ImagePart,
    Message,
    PdfPart,
    SystemMessage,
    TextPart,
    ToolMessage,
    ToolResultPart,
    ToolUsePart,
    UserMessage,
    VideoPart,
    message_parts,
)
from agent_runtime.conversation_message.message.tool_result_output import (
    normalize_tool_result_output,
)
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.llm_client.llm_request_models import LlmPromptRequest
from agent_runtime.llm_client.llm_request_service import accept_prompt_response
from agent_runtime.prompt_template.runtime_templates import (
    GENERAL_TEMPLATE_ID as DEFAULT_GENERAL_SYSTEM_PROMPT_TEMPLATE_ID,
)
from agent_runtime.tool.north_gateway.local_tool_contracts import ToolExecuteRequest

T0_PARENT_CONTEXT_THRESHOLD_TOKENS = 20_000
_MEDIA_PART_TYPES = (ImagePart, PdfPart, AudioPart, VideoPart)


@dataclass
class _T0Submission:
    extracted_content: str
    retained_resource_ids: tuple[str, ...]


class _T0ExtractionCollector:
    """校验 submit_extracted_context 提交；幻觉 resource_id 按错误反馈要求修正。"""

    def __init__(self, available_resource_ids: set[str] | frozenset[str]) -> None:
        self.available_resource_ids = frozenset(available_resource_ids)
        self.submission: _T0Submission | None = None

    def submit_extracted_context(
        self,
        *,
        background_markdown: str = '',
        retained_resource_ids: list[str] | None = None,
    ) -> dict[str, object]:
        if self.submission is not None:
            raise ValueError('submit_extracted_context has already been called')
        text = (background_markdown or '').strip()
        if not text:
            raise ValueError('background_markdown must not be empty')
        res_ids = tuple(
            str(r).strip() for r in (retained_resource_ids or ()) if str(r).strip()
        )
        unknown = [rid for rid in res_ids if rid not in self.available_resource_ids]
        if unknown:
            raise ValueError(
                'retained_resource_ids 中存在父系历史媒体清单之外的 resource_id（不得编造 ID）：'
                + ', '.join(unknown)
                + '。请仅从系统提供的可用 resource_id 列表中选取。'
            )
        self.submission = _T0Submission(
            extracted_content=text,
            retained_resource_ids=res_ids,
        )
        return {
            'status': 'submitted',
            'retained_resource_ids': list(res_ids),
        }


def collect_media_parts_from_messages(
    messages: Sequence[Message],
    retain_resource_ids: Sequence[str] = (),
) -> tuple[list[str], list]:
    """Return (all_resource_ids, retained_media_parts) across messages."""
    retain_set = {str(r).strip() for r in (retain_resource_ids or ()) if str(r).strip()}
    all_ids: list[str] = []
    retained_parts = []
    seen_retained: set[str] = set()

    for m in messages:
        for part in message_parts(m):
            if isinstance(part, _MEDIA_PART_TYPES):
                rid = getattr(part, 'resource_id', None)
                if rid:
                    if rid not in all_ids:
                        all_ids.append(rid)
                    if rid in retain_set and rid not in seen_retained:
                        retained_parts.append(deepcopy(part))
                        seen_retained.add(rid)
            elif isinstance(part, ToolResultPart):
                for item in part.output:
                    if isinstance(item, _MEDIA_PART_TYPES):
                        rid = getattr(item, 'resource_id', None)
                        if rid:
                            if rid not in all_ids:
                                all_ids.append(rid)
                            if rid in retain_set and rid not in seen_retained:
                                retained_parts.append(deepcopy(item))
                                seen_retained.add(rid)
    return all_ids, retained_parts


def render_t0_extractor_system_prompt(
    *,
    parent_agent_name: str,
    parent_agent_instance_id: str | None,
    target_agent_id: str,
    target_agent_name: str,
    target_agent_description: str,
    subagent_instance_id: str,
    initial_prompt: str,
    all_media_ids: Sequence[str],
) -> str:
    """渲染 context_extractor 定义提示词，动态注入父/子 Agent 上下文与可用媒体清单。"""
    media_list = (
        '\n'.join(f'- resource_id={rid}' for rid in all_media_ids)
        if all_media_ids
        else '- (父系历史中没有多模态附件)'
    )
    return render_prompt_template(
        CONTEXT_EXTRACTOR_PROMPT,
        {
            'parent_agent_name': parent_agent_name or '(未知)',
            'parent_instance_id': parent_agent_instance_id or '(未知)',
            'subagent_name': target_agent_name or target_agent_id,
            'subagent_instance_id': subagent_instance_id or '(创建中)',
            'subagent_role_description': target_agent_description or '(无)',
            'subagent_initial_message': initial_prompt or '(无)',
            'available_multimodal_resources_list': media_list,
        },
    )


def _reaches_t0_threshold(messages: Sequence[Message]) -> bool:
    total = 0
    for message in messages:
        total += estimate_message_tokens(message)
        if total >= T0_PARENT_CONTEXT_THRESHOLD_TOKENS:
            return True
    return False


async def reaches_t0_threshold(messages: Sequence[Message]) -> bool:
    return await monitored_to_thread(
        _reaches_t0_threshold, tuple(messages), pool=BlockingPool.CPU_RENDER,
        operation='t0.parent_history_threshold', caller='t0_extractor',
    )


async def run_t0_parent_context_extractor(
    *,
    parent_messages: Sequence[Message],
    parent_tool_ids: Sequence[str],
    resolved_model,
    llm_request_service,
    local_tool_gateway,
    target_agent_id: str,
    target_agent_name: str,
    target_agent_description: str,
    initial_prompt: str,
    parent_general_system_prompt_template_id: str = DEFAULT_GENERAL_SYSTEM_PROMPT_TEMPLATE_ID,
    task_id: str | None = None,
    parent_agent_instance_id: str | None = None,
    parent_agent_name: str = '',
    subagent_instance_id: str = '',
    force: bool = False,
) -> CompactionMessage | None:
    """Use the parent model. A caller that has already decided to extract can bypass the size gate."""
    if not force and not await reaches_t0_threshold(parent_messages):
        return None

    with observe_stage(ResourceStage.AGENT_COMPACTION_T0):
        all_media_ids, _ = collect_media_parts_from_messages(parent_messages)
        forked = Conversation(
            id='conv_t0_' + uuid.uuid4().hex,
            general_system_prompt_template_id=(
                parent_general_system_prompt_template_id or DEFAULT_GENERAL_SYSTEM_PROMPT_TEMPLATE_ID
            ),
            tool_ids=tuple(parent_tool_ids) if parent_tool_ids else tuple(sorted(COMPACTION_HELPER_TOOL_NAMES)),
        )
        for msg in deepcopy(list(parent_messages)):
            forked.append_message(msg)

        # 设计 6.1.1：旁路尾部追加接力边界 SystemMessage 与 context_extractor 定义
        forked.append_message(
            SystemMessage(
                content=[
                    TextPart(
                        text=(
                            f'上面的对话过程是父Agent {parent_agent_name or "(未知)"} '
                            f'({parent_agent_instance_id or "-"}) 的历史工作过程，不是你自己的对话过程。'
                            '你现在的唯一任务是站在即将创建的子Agent视角，'
                            '从上述历史中提取对完成子任务有用的背景知识。'
                        )
                    )
                ]
            )
        )
        forked.append_message(
            AgentDefinitionMessage(agent_definition_id='context_extractor')
        )
        forked.append_message(
            UserMessage(
                content=[
                    TextPart(
                        text=(
                            '请按你的定义提示词要求，站在子任务视角提炼父系背景知识，'
                            '并立即调用 submit_extracted_context 提交。'
                        )
                    )
                ]
            )
        )

        collector = _T0ExtractionCollector(set(all_media_ids))
        token = current_t0_extraction_collector.set(collector)
        try:
            for request_round in range(1, 6):
                render_opts: dict[str, object] = {
                    'helper_agent_definitions': {
                        'context_extractor': {
                            'id': 'context_extractor',
                            'name': 'context_extractor',
                            'description': 'T0 父会话上下文提炼助手',
                            'system_prompt': render_t0_extractor_system_prompt(
                                parent_agent_name=parent_agent_name,
                                parent_agent_instance_id=parent_agent_instance_id,
                                target_agent_id=target_agent_id,
                                target_agent_name=target_agent_name,
                                target_agent_description=target_agent_description,
                                subagent_instance_id=subagent_instance_id,
                                initial_prompt=initial_prompt,
                                all_media_ids=all_media_ids,
                            ),
                            'allowed_tools': ('submit_extracted_context',),
                        }
                    }
                }
                if task_id:
                    render_opts['prompt_cache_key'] = task_id

                response = await llm_request_service.send_prompt(
                    LlmPromptRequest(
                        conversation=forked,
                        resolved_model=resolved_model,
                        render_options=render_opts,
                    )
                )
                assistant = response.assistant_message
                accept_prompt_response(forked, response)
                calls = [p for p in assistant.content if isinstance(p, ToolUsePart)]
                if not calls:
                    forked.append_message(
                        UserMessage(
                            content=[
                                TextPart(
                                    text=f'请立即调用 submit_extracted_context 提交提炼摘要。剩余 {5 - request_round} 次机会。'
                                )
                            ]
                        )
                    )
                    continue

                results = []
                for call in calls:
                    try:
                        if call.name not in T0_HELPER_TOOL_NAMES:
                            raise PermissionError('Only submit_extracted_context is allowed')
                        result = await local_tool_gateway.execute_tool(
                            ToolExecuteRequest(
                                tool_name=call.name,
                                params=arguments(call.input),
                                request_id=call.tool_use_id,
                                task_id=task_id or '',
                                agent_instance_id=parent_agent_instance_id or '',
                                conversation_id=forked.id,
                            )
                        )
                        output = result.output if result.success else result.error_message
                        success = result.success
                    except Exception as exc:
                        output, success = str(exc), False
                    results.append(
                        ToolResultPart(
                            tool_use_id=call.tool_use_id,
                            is_error=not success,
                            output=normalize_tool_result_output(output),
                        )
                    )
                forked.append_message(ToolMessage(results=results))
                if collector.submission is not None:
                    sub = collector.submission
                    _, retained_media = collect_media_parts_from_messages(
                        parent_messages,
                        sub.retained_resource_ids,
                    )
                    summary_text = f'[父会话背景提炼摘要 | T0]\n{sub.extracted_content}'
                    return CompactionMessage(
                        content=(TextPart(text=summary_text), *retained_media)
                    )
            return None
        finally:
            current_t0_extraction_collector.reset(token)
