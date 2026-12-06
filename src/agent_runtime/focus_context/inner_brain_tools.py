"""Five private compaction helper tools (T0, T1, T2), never exposed to business agents."""

from __future__ import annotations

from typing import Annotated, Any, Literal
from pydantic import ConfigDict, Field

from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool
from agent_runtime.tool import tool
from agent_runtime.tool.tool_execution_models import BaseToolRequest

from .inner_brain_binding import get_t0_handler, get_t1_handler, get_t2_editor

COMPACTION_HELPER_TOOL_NAMES = frozenset({
    "submit_extracted_context",
    "submit_read_extraction",
    "edit_work",
    "edit_communication",
    "finish_compaction",
})
T0_HELPER_TOOL_NAMES = frozenset({"submit_extracted_context"})
T1_HELPER_TOOL_NAMES = frozenset({"submit_read_extraction"})
T2_HELPER_TOOL_NAMES = frozenset({"edit_work", "edit_communication", "finish_compaction"})
INNER_BRAIN_TOOL_NAMES = COMPACTION_HELPER_TOOL_NAMES


def _ensure_all_props_required(schema: dict[str, Any]) -> None:
    props = schema.get("properties")
    if not isinstance(props, dict):
        return
    req = list(schema.get("required") or [])
    for field_name in props:
        if field_name not in req:
            req.append(field_name)
        if isinstance(props[field_name], dict):
            props[field_name].pop("default", None)
    schema["required"] = req


class SubmitExtractedContextRequest(BaseToolRequest):
    model_config = ConfigDict(extra="forbid", json_schema_extra=_ensure_all_props_required)

    background_markdown: str = Field(
        min_length=1,
        description=(
            "结构化的子任务背景知识 Markdown 正文。必须包含："
            "1.用户原始需求与硬性约束（直接引用原话）；"
            "2.与本子任务直接相关的已确认事实、架构/业务决定及理由；"
            "3.精确文件路径、函数/类名、表名/字段名、精确行号、配置项与验证命令；"
            "4.已证伪的错误路线与注意事项。"
        ),
    )
    retained_resource_ids: list[str] = Field(
        default_factory=list,
        description=(
            "父系历史中与本子任务直接相关、需原样挂载到 CompactionMessage.content 中的"
            "多模态附件 resource_id 列表（图片 ImagePart / 文档 PdfPart）。"
            "必须从系统提供的可用 resource_id 列表中选取。"
        ),
    )


class SubmitReadExtractionRequest(BaseToolRequest):
    model_config = ConfigDict(extra="forbid", json_schema_extra=_ensure_all_props_required)

    action: Literal["skip", "replace"] = Field(
        description="skip 表示保留读记录；replace 表示提交提取结果并替换读过程。两者均可由 Runtime 合入文件净变化统一回写。",
    )
    read_summary: str = Field(
        default="",
        description="当前问题段的核心读信息。skip 必须为空字符串；replace 必须为非空正文。按当前问题相关性过滤噪声，不预测未来用途。",
    )
    retained_resource_ids: list[Annotated[str, Field(min_length=1)]] = Field(
        default_factory=list,
        description="仅从 Runtime 提供的本次可用资源清单中选择需要保留的多模态 resource_id；skip 必须为空数组。",
    )
    reason: str = Field(
        default="T1 read extraction decision",
        min_length=1,
        description="简短说明 skip 或 replace 的依据，仅记 Trace，不写入主会话。",
    )


class DeleteProblemWorkEdit(BaseToolRequest):
    op: Literal["delete_problem_work"]
    problem_ids: list[Annotated[str, Field(min_length=1)]] = Field(min_length=1)


class CompactProblemWorkEdit(BaseToolRequest):
    op: Literal["compact_problem_work"]
    problem_id: str = Field(min_length=1)
    replacement_content: str = Field(
        min_length=1,
        description="将目标问题的全部非保护内部工作过程压缩替换为一条高密度工作压缩消息的完整正文，不含消息头；穿插其中的沟通与拓扑记录由 Runtime 原地保留。",
    )


class DeleteSegmentWorkEdit(BaseToolRequest):
    op: Literal["delete_segment_work"]
    segment_ids: list[Annotated[str, Field(min_length=1)]] = Field(min_length=1)


class CompactSegmentWorkEdit(BaseToolRequest):
    op: Literal["compact_segment_work"]
    segment_id: str = Field(min_length=1)
    replacement_content: str = Field(
        min_length=1,
        description="将指定已闭合分段（segment_id）内的全部非保护工作过程（含该段 focus/resolve）压缩替换为一条高密度工作压缩消息的完整正文，不含消息头；穿插沟通原地保留。",
    )


class DeleteCallsWorkEdit(BaseToolRequest):
    op: Literal["delete_calls"]
    call_ids: list[Annotated[str, Field(min_length=1)]] = Field(min_length=1)


class CompactCallsWorkEdit(BaseToolRequest):
    op: Literal["compact_calls"]
    call_ids: list[Annotated[str, Field(min_length=1)]] = Field(min_length=1)
    replacement_content: str = Field(
        min_length=1,
        description="所选执行共同替换成的一条压缩消息的完整正文，多对一，不逐条复制。",
    )


class DeleteMessageWorkEdit(BaseToolRequest):
    op: Literal["delete_message"]
    message_id: str = Field(min_length=1)


class ReplaceMessageWorkEdit(BaseToolRequest):
    op: Literal["replace_message"]
    message_id: str = Field(min_length=1)
    new_content: str = Field(
        min_length=1,
        description="仅该条工作消息的完整新正文，一对一，不包含消息头。",
    )


class ReplaceInheritedBackgroundWorkEdit(BaseToolRequest):
    op: Literal["replace_inherited_background"]
    replacement_content: str = Field(
        min_length=1,
        description="站在当前 Agent 任务与当前进度视角，替换整个继承背景区间的一条压缩消息完整正文，不包含消息头。",
    )


class DeleteInheritedBackgroundWorkEdit(BaseToolRequest):
    op: Literal["delete_inherited_background"]


WorkEditItem = (
    DeleteProblemWorkEdit
    | CompactProblemWorkEdit
    | DeleteSegmentWorkEdit
    | CompactSegmentWorkEdit
    | DeleteCallsWorkEdit
    | CompactCallsWorkEdit
    | DeleteMessageWorkEdit
    | ReplaceMessageWorkEdit
    | ReplaceInheritedBackgroundWorkEdit
    | DeleteInheritedBackgroundWorkEdit
)


class EditWorkRequest(BaseToolRequest):
    edits: list[WorkEditItem] = Field(min_length=1)


class DeleteMessageCommEdit(BaseToolRequest):
    op: Literal["delete"]
    message_id: str = Field(min_length=1)


class DeleteCallCommEdit(BaseToolRequest):
    op: Literal["delete"]
    call_id: str = Field(min_length=1)


class ReplaceMessageCommEdit(BaseToolRequest):
    op: Literal["replace"]
    message_id: str = Field(min_length=1)
    new_content: str = Field(min_length=1)


class ReplaceCallCommEdit(BaseToolRequest):
    op: Literal["replace"]
    call_id: str = Field(min_length=1)
    new_content: str = Field(min_length=1)


CommunicationEditItem = (
    DeleteMessageCommEdit
    | DeleteCallCommEdit
    | ReplaceMessageCommEdit
    | ReplaceCallCommEdit
)


class EditCommunicationRequest(BaseToolRequest):
    edits: list[CommunicationEditItem] = Field(min_length=1)


class FinishCompactionRequest(BaseToolRequest):
    model_config = ConfigDict(extra="forbid", json_schema_extra=_ensure_all_props_required)

    completion_reason: Literal["review_complete", "no_safe_candidates"] = Field(
        description="review_complete=审阅和必要编辑完成；no_safe_candidates=经审阅无安全候选。50轮兜底由Runtime标记，不可自行声称。",
    )
    reviewed_scopes: list[Literal["work", "communication", "inherited_background"]] = Field(
        min_length=3, max_length=3,
        description="必须覆盖work、communication、inherited_background三个范围，各出现一次；不存在的范围也确认已检查。",
    )
    retention_reasons: str = Field(
        min_length=1,
        description="说明必留细节、未完成依赖、风险与超预算原因；无则明确说明。模型自评仅作审计，不替代程序校验。",
    )


@tool(
    name="submit_extracted_context",
    description=(
        "站在子任务视角，提交从父 Agent 历史对话中提取出的任务背景知识并立即结束 T0 提取分支循环。"
        "仅限系统后台辅助 Agent (context_extractor) 直接调用，无需调用 focus / resolve。"
    ),
    group="context_compaction_internal",
    category="system",
    public=True,
    allowed_loop_decisions=("continue", "complete"),
)
def submit_extracted_context(request: SubmitExtractedContextRequest) -> Any:
    return get_t0_handler().submit_extracted_context(
        background_markdown=request.background_markdown,
        retained_resource_ids=list(request.retained_resource_ids),
    )


@tool(
    name="submit_read_extraction",
    description=(
        "提交当前绑定问题段的读信息提取决策。skip 保留读记录；replace 提交核心读信息并替换读过程。"
        "Runtime 同时合入冻结的 file_modify 净 diff，统一回写后结束。仅限 context_read_extractor。"
    ),
    group="context_compaction_internal",
    category="system",
    public=True,
    allowed_loop_decisions=("continue", "complete"),
)
def submit_read_extraction(request: SubmitReadExtractionRequest) -> Any:
    return get_t1_handler().submit_read_extraction(
        action=request.action,
        read_summary=request.read_summary,
        retained_resource_ids=list(request.retained_resource_ids),
        reason=request.reason,
    )


@tool(
    name="edit_work",
    description=(
        "对保护区之外的当前／挂起／已终结问题、已闭合工作分段及段外孤立工作按信息价值精确删执行、多对一工作归并（允许跨穿插沟通）、"
        "整段工作删除/压缩（delete_segment_work / compact_segment_work，适用于包括 open 问题在内的所有已闭合分段）、"
        "整题工作压缩（compact_problem_work，原地保留穿插沟通，后端保留问题/挂起状态机）；仅已终结问题可整题删除。"
        "delete_calls / delete_segment_work / delete_problem_work 支持逐项部分成功并返回 rejected_items 明细。"
        "支持单条工作消息删除／替换（替换必须比原文更精简）及继承背景整体改写／删除；强制跳过沟通、拓扑及所有 Agent 定义。"
        "同一批中的每个 op 独立校验与回滚。仅限 context_compactor 串行调用。"
    ),
    group="context_compaction_internal",
    category="system",
    public=True,
    execution_mode="blocking",
    blocking_pool=BlockingPool.CPU_RENDER,
    blocking_operation="tool.focus.t2.edit_work",
    allowed_loop_decisions=("continue",),
)
def edit_work(request: EditWorkRequest) -> Any:
    edits_payload = [
        item.model_dump(mode="json") if hasattr(item, "model_dump") else dict(item)
        for item in request.edits
    ]
    return get_t2_editor().edit_work(edits_payload)


@tool(
    name="edit_communication",
    description=(
        "独立处理一条用户／本地 Agent／外部 Agent 来信或一次 message_user／send_agent_message／LACP 发信。"
        "每项 op=delete/replace，恰选 message_id 或 call_id；replace 另给该条完整 new_content。"
        "create_subagent／end_subagent 不可直接编辑，仅在全部相关沟通删除后由 Runtime 自动清理。仅限 context_compactor 串行调用。"
    ),
    group="context_compaction_internal",
    category="system",
    public=True,
    execution_mode="blocking",
    blocking_pool=BlockingPool.CPU_RENDER,
    blocking_operation="tool.focus.t2.edit_communication",
    allowed_loop_decisions=("continue",),
)
def edit_communication(request: EditCommunicationRequest) -> Any:
    edits_payload = [
        item.model_dump(mode="json") if hasattr(item, "model_dump") else dict(item)
        for item in request.edits
    ]
    return get_t2_editor().edit_communication(edits_payload)


@tool(
    name="finish_compaction",
    description=(
        "提交结束原因、全范围审阅与保留理由，校验暂存副本并由 Runtime 调用线上精确 Token 计数验收目标线（默认 180k）。"
        "若超出目标线且未达打回上限，工具直接返回执行失败与真实 Token 账单，要求继续提纯压缩。"
        "runner 返回暂存 messages/state，由外层 Runtime 校验、保存并原子替换原始会话，保存失败恢复原始状态。仅限 context_compactor 串行调用。"
    ),
    group="context_compaction_internal",
    category="system",
    public=True,
    execution_mode="blocking",
    blocking_pool=BlockingPool.CPU_RENDER,
    blocking_operation="tool.focus.t2.finish_compaction",
    allowed_loop_decisions=("continue", "complete"),
)
def finish_compaction(request: FinishCompactionRequest) -> Any:
    return get_t2_editor().finish_compaction(review=request.model_dump(mode="json"))
