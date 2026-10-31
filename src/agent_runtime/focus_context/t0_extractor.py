"""T0 (context_extractor) parent-context extraction for subagent creation."""
from __future__ import annotations

from collections.abc import Sequence
from copy import deepcopy
from dataclasses import dataclass
import uuid

from .inner_brain_binding import current_t0_extraction_collector
from .inner_brain_prompt import CONTEXT_EXTRACTOR_PROMPT
from .inner_brain_tools import COMPACTION_HELPER_TOOL_NAMES, T0_HELPER_TOOL_NAMES
from .unit_slicer import arguments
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
    def __init__(self) -> None:
        self.submission: _T0Submission | None = None

    def submit_extracted_context(
        self,
        *,
        background_markdown: str = '',
        extracted_content: str = '',
        retained_resource_ids: list[str] | None = None,
    ) -> dict[str, object]:
        if self.submission is not None:
            raise ValueError('submit_extracted_context has already been called')
        text = (background_markdown or extracted_content or '').strip()
        if not text:
            raise ValueError('background_markdown must not be empty')
        res_ids = tuple(str(r).strip() for r in (retained_resource_ids or ()) if str(r).strip())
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
    task_id: str | None = None,
    parent_agent_instance_id: str | None = None,
) -> CompactionMessage | None:
    """Run T0 context_extractor on forked parent_messages using parent Agent's model policy."""
    total_tokens = sum(estimate_message_tokens(m) for m in parent_messages)
    if total_tokens < T0_PARENT_CONTEXT_THRESHOLD_TOKENS:
        return None

    all_media_ids, _ = collect_media_parts_from_messages(parent_messages)
    forked = Conversation(
        id='conv_t0_' + uuid.uuid4().hex,
        general_system_prompt_template_id=DEFAULT_GENERAL_SYSTEM_PROMPT_TEMPLATE_ID,
        tool_ids=tuple(parent_tool_ids) if parent_tool_ids else tuple(sorted(COMPACTION_HELPER_TOOL_NAMES)),
    )
    for msg in deepcopy(list(parent_messages)):
        forked.append_message(msg)

    forked.append_message(
        AgentDefinitionMessage(agent_definition_id='context_extractor')
    )
    prompt_lines = [
        '请从以上父会话历史中，为即将创建的子 Agent 提炼高信噪比的背景摘要（T0 上下文继承提炼）：',
        f'- 目标子 Agent 定义 ID: {target_agent_id}',
        f'- 目标子 Agent 名称: {target_agent_name}',
        f'- 目标子 Agent 职责描述: {target_agent_description or "(无)"}',
        f'- 父 Agent 委派给子 Agent 的初始任务指令:\n{initial_prompt}',
    ]
    if all_media_ids:
        prompt_lines.append(f'\n父会话历史中包含的多媒体 resource_id 列表: {all_media_ids}')
    prompt_lines.append(
        '\n请提炼与该子 Agent 任务直接相关的事实、约束、文件路径与结论，并调用 submit_extracted_context 提交。'
    )
    forked.append_message(
        UserMessage(content=[TextPart(text='\n'.join(prompt_lines))])
    )

    collector = _T0ExtractionCollector()
    token = current_t0_extraction_collector.set(collector)
    try:
        for request_round in range(1, 6):
            render_opts: dict[str, object] = {
                'helper_agent_definitions': {
                    'context_extractor': {
                        'id': 'context_extractor',
                        'name': 'context_extractor',
                        'description': 'T0 父会话上下文提炼助手',
                        'system_prompt': CONTEXT_EXTRACTOR_PROMPT,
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
