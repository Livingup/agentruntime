"""Six private editing tools, never exposed to business agents."""
from __future__ import annotations
from typing import Annotated
from pydantic import Field
from agent_runtime.tool import tool
from agent_runtime.tool.tool_execution_models import BaseToolRequest
from .inner_brain_binding import get_editor

INNER_BRAIN_TOOL_NAMES = frozenset({'remove', 'excerpt', 'replace_result', 'write_digest', 'undo', 'commit'})
class IdsRequest(BaseToolRequest):
    ids: list[Annotated[str, Field(min_length=1)]] = Field(min_length=1, description='单元 mN 或块 mN.k / mN.tK 编号。')
class ExcerptRequest(BaseToolRequest):
    id: str = Field(min_length=1, description='调用编号；单调用单元可用 mN。')
    lines: list[Annotated[list[Annotated[int, Field(ge=1)]], Field(min_length=2, max_length=2)]] = Field(min_length=1, description='原文行号闭区间，每项为 [起,止]，例如 [[40,45]]。')
class ReplaceResultRequest(BaseToolRequest):
    id: str = Field(min_length=1, description='调用编号。')
    text: str = Field(min_length=1, description='比原文短，路径、数字和标识符必须来自原文。')
class DigestRequest(BaseToolRequest):
    digest: str = Field(min_length=1, description='结论、关键事实、改动、失败原因、遗留事项；只写原文事实。')
class CommitRequest(BaseToolRequest):
    pass

@tool(name='remove', description='删除单元、自由调用对或文本。锁定、调用锁定、resolve 调用不可删除。调用全部删除时整单元舍去。', group='focus_inner_brain', category='business')
def remove(request: IdsRequest) -> dict:
    return get_editor().remove(request.ids)

@tool(name='excerpt', description='只保留调用结果的指定原文行，闭区间可多段；只用于文本型 free/call_locked 结果。', group='focus_inner_brain', category='business')
def excerpt(request: ExcerptRequest) -> dict:
    return get_editor().excerpt(request.id, [list(pair) for pair in request.lines])

@tool(name='replace_result', description='用较短文本复述调用结果；不得新增原文没有的路径、数字或标识符。只用于 free/call_locked 结果。', group='focus_inner_brain', category='business')
def replace_result(request: ReplaceResultRequest) -> dict:
    return get_editor().replace_result(request.id, request.text)

@tool(name='write_digest', description='把总结追加到本问题 resolve 原结果；可重复调用，以最后一次为准。删除过程中的有用事实须写在这里。', group='focus_inner_brain', category='business')
def write_digest(request: DigestRequest) -> dict:
    return get_editor().write_digest(request.digest)

@tool(name='undo', description='撤销指定单元或块的全部编辑，恢复原样保留。', group='focus_inner_brain', category='business')
def undo(request: IdsRequest) -> dict:
    return get_editor().undo(request.ids)

@tool(name='commit', description='提交草稿；必须先写非空 digest；校验失败可修正后重试。', group='focus_inner_brain', category='business')
def commit(request: CommitRequest) -> dict:
    patch = get_editor().commit()
    return {'patch_id': patch.patch_id, 'tokens_before': patch.tokens_before, 'tokens_after': patch.tokens_after}
