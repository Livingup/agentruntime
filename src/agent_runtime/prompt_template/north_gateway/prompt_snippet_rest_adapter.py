"""提示词片段 REST API 接入适配。

提供 FastAPI 路由，支持提示词片段的增删改查。
路由挂载到主应用时使用 prefix="/api/prompt-snippets"。
"""
from __future__ import annotations

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.prompt_template.north_gateway.prompt_snippet_contracts import (
    PromptSnippetCreateRequest,
    PromptSnippetEditRequest,
    PromptSnippetTextEdit,
    PromptSnippetUpdateRequest,
)
from agent_runtime.prompt_template.north_gateway.prompt_snippet_gateway import (
    PromptSnippetGateway,
)
from agent_runtime.prompt_template.prompt_snippet import (
    PromptSnippetConflictError,
    PromptSnippetValidationError,
)

# ── 请求 / 响应 Pydantic 模型 ───────────────────────────────────


class SnippetSummaryResponse(BaseModel):
    """片段列表项响应体，不包含提示词正文。"""
    name: str
    category: str = "default"


class SnippetResponse(BaseModel):
    """片段详情响应体。"""
    name: str
    text: str
    category: str = "default"


class SnippetCreateBody(BaseModel):
    """创建片段请求体。"""
    name: str
    text: str
    category: str = "default"


class SnippetUpdateBody(BaseModel):
    """更新片段请求体。"""
    new_name: str | None = None
    new_text: str | None = None
    new_category: str | None = None


class SnippetContentBody(BaseModel):
    """提示词片段正文更新请求体。"""
    text: str


class PromptSnippetEditItem(BaseModel):
    """单项连续行编辑。"""
    search_lines: list[str]
    replace_lines: list[str] = []


class PromptSnippetEditContentBody(BaseModel):
    """提示词正文局部编辑请求体。"""
    edits: list[PromptSnippetEditItem]
    expected_text_sha256: str | None = None


# ── 路由工厂 ─────────────────────────────────────────────────────


def create_prompt_snippet_router(gateway: PromptSnippetGateway) -> APIRouter:
    """根据网关实例创建提示词片段 REST API 路由。

    Args:
        gateway: 提示词片段北向网关实例。

    Returns:
        FastAPI APIRouter，挂载时建议使用 prefix="/api/prompt-snippets"。
    """
    router = APIRouter()

    @router.get("/", response_model=list[dict])
    async def list_snippets(summary: bool = False) -> list[dict]:
        """列出所有提示词片段；summary=true 时不返回正文。"""
        alist = getattr(gateway, "alist_snippets", None)
        if callable(alist):
            snippets = await alist()
        else:
            snippets = await monitored_to_thread(
                gateway.list_snippets,
                operation="prompt_snippet_rest.list",
                caller="prompt_snippet_rest_adapter.list_snippets",
                pool=BlockingPool.DB_CORE,
            )
        if summary:
            return [
                SnippetSummaryResponse(name=s.name, category=s.category).model_dump()
                for s in snippets
            ]
        return [
            SnippetResponse(name=s.name, text=s.text, category=s.category).model_dump()
            for s in snippets
        ]

    @router.get("/builtin-variables", response_model=list[dict[str, str]])
    def get_builtin_variables() -> list[dict[str, str]]:
        """获取系统内置提示词变量定义列表（包含占位符、含义说明与取值逻辑说明）。"""
        from agent_runtime.prompt_template.prompt_variables import list_builtin_prompt_variables

        return list_builtin_prompt_variables()

    async def _aget_snippet_or_404(name: str):
        try:
            aget = getattr(gateway, "aget_snippet", None)
            if callable(aget):
                return await aget(name)
            return await monitored_to_thread(
                gateway.get_snippet,
                name,
                operation="prompt_snippet_rest.get",
                caller="prompt_snippet_rest_adapter.get_snippet",
                pool=BlockingPool.DB_CORE,
            )
        except KeyError:
            raise HTTPException(status_code=404, detail=f"提示词片段不存在: {name}")

    @router.get("/{name}", response_model=SnippetResponse)
    async def get_snippet(name: str) -> SnippetResponse:
        """根据唯一描述名获取提示词片段。"""
        snippet = await _aget_snippet_or_404(name)
        return SnippetResponse(name=snippet.name, text=snippet.text, category=snippet.category)

    @router.get("/{name}/content", response_model=dict[str, str])
    async def get_snippet_content(name: str) -> dict[str, str]:
        """获取提示词片段正文，供管理脚本按 ID 拉取长文本。"""
        snippet = await _aget_snippet_or_404(name)
        return {"name": snippet.name, "text": snippet.text}

    @router.put("/{name}/content", response_model=SnippetResponse)
    async def set_snippet_content(name: str, body: SnippetContentBody) -> SnippetResponse:
        """仅替换提示词片段正文，不修改名称和分类。"""
        req = PromptSnippetUpdateRequest(current_name=name, new_text=body.text)
        try:
            aupdate = getattr(gateway, "aupdate_snippet", None)
            if callable(aupdate):
                snippet = await aupdate(req)
            else:
                snippet = await monitored_to_thread(
                    gateway.update_snippet,
                    req,
                    operation="prompt_snippet_rest.set_content",
                    caller="prompt_snippet_rest_adapter.set_snippet_content",
                    pool=BlockingPool.DB_CORE,
                )
        except KeyError:
            raise HTTPException(status_code=404, detail=f"提示词片段不存在: {name}")
        except ValueError as e:
            raise HTTPException(status_code=409, detail=str(e))
        return SnippetResponse(name=snippet.name, text=snippet.text, category=snippet.category)

    @router.patch("/{name}/content", response_model=SnippetResponse)
    async def patch_snippet_content(name: str, body: SnippetContentBody) -> SnippetResponse:
        """仅替换提示词片段正文；PATCH 作为内容子资源的部分写入口。"""
        return await set_snippet_content(name, body)

    @router.post("/{name}/content/edits", response_model=SnippetResponse)
    async def edit_snippet_content(name: str, body: PromptSnippetEditContentBody) -> SnippetResponse:
        """按连续行唯一匹配局部编辑提示词正文。"""
        if not body.edits:
            raise HTTPException(status_code=400, detail="edits 列表不能为空。")
        for edit in body.edits:
            if not edit.search_lines:
                raise HTTPException(status_code=400, detail="search_lines 必须至少包含一行。")

        try:
            request = PromptSnippetEditRequest(
                name=name,
                edits=[
                    PromptSnippetTextEdit(
                        search_lines=item.search_lines,
                        replace_lines=item.replace_lines,
                    )
                    for item in body.edits
                ],
                expected_text_sha256=body.expected_text_sha256,
            )
            aedit = getattr(gateway, "aedit_snippet_content", None)
            if callable(aedit):
                snippet = await aedit(request)
            else:
                snippet = await monitored_to_thread(
                    gateway.edit_snippet_content,
                    request,
                    operation="prompt_snippet_rest.edit_content",
                    caller="prompt_snippet_rest_adapter.edit_snippet_content",
                    pool=BlockingPool.DB_CORE,
                )
        except KeyError:
            raise HTTPException(status_code=404, detail=f"提示词片段不存在: {name}")
        except PromptSnippetValidationError as e:
            raise HTTPException(status_code=400, detail=str(e))
        except (PromptSnippetConflictError, ValueError) as e:
            raise HTTPException(status_code=409, detail=str(e))
        return SnippetResponse(name=snippet.name, text=snippet.text, category=snippet.category)

    @router.post("/", response_model=SnippetResponse, status_code=201)
    async def create_snippet(body: SnippetCreateBody) -> SnippetResponse:
        """创建提示词片段。"""
        req = PromptSnippetCreateRequest(
            name=body.name, text=body.text, category=body.category,
        )
        try:
            acreate = getattr(gateway, "acreate_snippet", None)
            if callable(acreate):
                snippet = await acreate(req)
            else:
                snippet = await monitored_to_thread(
                    gateway.create_snippet,
                    req,
                    operation="prompt_snippet_rest.create",
                    caller="prompt_snippet_rest_adapter.create_snippet",
                    pool=BlockingPool.DB_CORE,
                )
        except ValueError as e:
            raise HTTPException(status_code=409, detail=str(e))
        return SnippetResponse(name=snippet.name, text=snippet.text, category=snippet.category)

    @router.put("/{current_name}", response_model=SnippetResponse)
    async def update_snippet(current_name: str, body: SnippetUpdateBody) -> SnippetResponse:
        """更新提示词片段。"""
        if body.new_name is None and body.new_text is None and body.new_category is None:
            raise HTTPException(
                status_code=400, detail="至少指定 new_name、new_text 或 new_category 之一。",
            )
        req = PromptSnippetUpdateRequest(
            current_name=current_name,
            new_name=body.new_name,
            new_text=body.new_text,
            new_category=body.new_category,
        )
        try:
            aupdate = getattr(gateway, "aupdate_snippet", None)
            if callable(aupdate):
                snippet = await aupdate(req)
            else:
                snippet = await monitored_to_thread(
                    gateway.update_snippet,
                    req,
                    operation="prompt_snippet_rest.update",
                    caller="prompt_snippet_rest_adapter.update_snippet",
                    pool=BlockingPool.DB_CORE,
                )
        except KeyError:
            raise HTTPException(
                status_code=404, detail=f"提示词片段不存在: {current_name}",
            )
        except ValueError as e:
            raise HTTPException(status_code=409, detail=str(e))
        return SnippetResponse(name=snippet.name, text=snippet.text, category=snippet.category)

    @router.patch("/{current_name}", response_model=SnippetResponse)
    async def patch_snippet(current_name: str, body: SnippetUpdateBody) -> SnippetResponse:
        """部分更新提示词片段元数据或正文，语义与 PUT 保持一致。"""
        return await update_snippet(current_name, body)

    @router.delete("/{name}", status_code=204)
    async def delete_snippet(name: str) -> None:
        """删除提示词片段。"""
        adelete = getattr(gateway, "adelete_snippet", None)
        if callable(adelete):
            await adelete(name)
            return
        await monitored_to_thread(
            gateway.delete_snippet,
            name,
            operation="prompt_snippet_rest.delete",
            caller="prompt_snippet_rest_adapter.delete_snippet",
            pool=BlockingPool.DB_CORE,
        )

    return router
