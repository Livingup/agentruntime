"""提示词片段领域服务。

纯业务逻辑层，依赖仓储接口，不直接操作文件系统。
"""
from __future__ import annotations

import asyncio
import hashlib
import logging
import threading
import weakref

from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.prompt_template.prompt_snippet import (
    PromptSnippet,
    PromptSnippetConflictError,
)
from agent_runtime.prompt_template.north_gateway.prompt_snippet_contracts import (
    PromptSnippetCreateRequest,
    PromptSnippetEditRequest,
    PromptSnippetUpdateRequest,
)
from agent_runtime.prompt_template.prompt_snippet_repository import (
    PromptSnippetRepository,
)

logger = logging.getLogger(__name__)


class PromptSnippetService:
    """提示词片段领域服务。

    负责提示词片段的增删改查业务规则校验，持久化委托给仓储。
    外部调用方不直接使用本类，而是通过北向网关访问。
    """

    def __init__(self, repo: PromptSnippetRepository) -> None:
        self._repo = repo
        self._locks_guard = threading.Lock()
        self._snippet_locks: weakref.WeakValueDictionary[str, threading.Lock] = weakref.WeakValueDictionary()
        self._async_locks_guard = threading.Lock()
        self._async_snippet_locks: weakref.WeakKeyDictionary[
            asyncio.AbstractEventLoop,
            weakref.WeakValueDictionary[str, asyncio.Lock],
        ] = weakref.WeakKeyDictionary()

    def _lock_for(self, name: str) -> threading.Lock:
        with self._locks_guard:
            lock = self._snippet_locks.get(name)
            if lock is None:
                lock = threading.Lock()
                self._snippet_locks[name] = lock
            return lock

    def _async_lock_for(self, name: str) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        with self._async_locks_guard:
            per_loop = self._async_snippet_locks.get(loop)
            if per_loop is None:
                per_loop = weakref.WeakValueDictionary()
                self._async_snippet_locks[loop] = per_loop
            lock = per_loop.get(name)
            if lock is None:
                lock = asyncio.Lock()
                per_loop[name] = lock
            return lock

    def _supports_async_repo(self) -> bool:
        return all(
            callable(getattr(self._repo, method, None))
            for method in ("afind_by_name", "afind_all", "aexists", "asave", "adelete", "arename")
        )

    # ── 片段增删改查 ───────────────────────────────────────────────

    def get_snippet(self, name: str) -> PromptSnippet:
        """根据唯一描述名获取片段。未找到时抛出 KeyError。"""
        snippet = self._repo.find_by_name(name)
        if snippet is None:
            raise KeyError(f"提示词片段不存在: {name}")
        return snippet

    async def aget_snippet(self, name: str) -> PromptSnippet:
        """异步根据唯一描述名获取片段。"""
        afind = getattr(self._repo, "afind_by_name", None)
        if callable(afind):
            snippet = await afind(name)
            if snippet is None:
                raise KeyError(f"提示词片段不存在: {name}")
            return snippet
        return await monitored_to_thread(
            self.get_snippet,
            name,
            operation="prompt_snippet.get",
            caller="PromptSnippetService.aget_snippet",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"snippet_name": name},
        )

    def list_snippets(self) -> list[PromptSnippet]:
        """列出所有已注册的提示词片段。"""
        return self._repo.find_all()

    async def alist_snippets(self) -> list[PromptSnippet]:
        """异步列出所有已注册的提示词片段。"""
        afind_all = getattr(self._repo, "afind_all", None)
        if callable(afind_all):
            return await afind_all()
        return await monitored_to_thread(
            self.list_snippets,
            operation="prompt_snippet.list",
            caller="PromptSnippetService.alist_snippets",
            pool=BlockingPool.DB_CORE,
        )

    def create_snippet(self, request: PromptSnippetCreateRequest) -> PromptSnippet:
        """创建提示词片段。name 已存在时抛出 ValueError。"""
        if self._repo.exists(request.name):
            raise ValueError(f"提示词片段已存在: {request.name}")
        snippet = PromptSnippet(
            name=request.name, text=request.text, category=request.category,
        )
        self._repo.save(snippet)
        logger.info("创建提示词片段: %s", request.name)
        return snippet

    async def acreate_snippet(self, request: PromptSnippetCreateRequest) -> PromptSnippet:
        """异步创建提示词片段。"""
        if self._supports_async_repo():
            if await self._repo.aexists(request.name):  # type: ignore[attr-defined]
                raise ValueError(f"提示词片段已存在: {request.name}")
            snippet = PromptSnippet(
                name=request.name, text=request.text, category=request.category,
            )
            await self._repo.asave(snippet)  # type: ignore[attr-defined]
            logger.info("创建提示词片段: %s", request.name)
            return snippet
        return await monitored_to_thread(
            self.create_snippet,
            request,
            operation="prompt_snippet.create",
            caller="PromptSnippetService.acreate_snippet",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"snippet_name": request.name},
        )

    def update_snippet(self, request: PromptSnippetUpdateRequest) -> PromptSnippet:
        """更新提示词片段。

        编排流程（模式 C）：
        1. 从仓储获取当前聚合根
        2. 调用聚合根的 with_updates() 业务行为方法，由聚合根自身完成字段合并和校验
        3. 如果 name 变更，校验唯一性约束并更新仓储索引
        4. 调用仓储 save() 落地更新后的聚合根

        目标片段不存在时抛出 KeyError。
        """
        # 1. 从仓储获取聚合根。
        current = self._repo.find_by_name(request.current_name)
        if current is None:
            raise KeyError(f"提示词片段不存在: {request.current_name}")

        # 2. 通过聚合根行为方法应用更新（聚合根内部完成字段合并和不变量校验）。
        updated = current.with_updates(
            new_name=request.new_name,
            new_text=request.new_text,
            new_category=request.new_category,
        )

        # 3. name 变更时的跨聚合根约束（唯一性检查属于领域服务职责）。
        if updated.name != current.name:
            if self._repo.exists(updated.name):
                raise ValueError(f"提示词片段已存在: {updated.name}")
            self._repo.rename(current.name, updated.name)

        # 4. 仓储落地聚合根。
        self._repo.save(updated)
        logger.info("更新提示词片段: %s -> %s", request.current_name, updated.name)
        return updated

    async def aupdate_snippet(self, request: PromptSnippetUpdateRequest) -> PromptSnippet:
        """异步更新提示词片段。"""
        if self._supports_async_repo():
            current = await self._repo.afind_by_name(request.current_name)  # type: ignore[attr-defined]
            if current is None:
                raise KeyError(f"提示词片段不存在: {request.current_name}")
            updated = current.with_updates(
                new_name=request.new_name,
                new_text=request.new_text,
                new_category=request.new_category,
            )
            if updated.name != current.name:
                if await self._repo.aexists(updated.name):  # type: ignore[attr-defined]
                    raise ValueError(f"提示词片段已存在: {updated.name}")
                await self._repo.arename(current.name, updated.name)  # type: ignore[attr-defined]
            await self._repo.asave(updated)  # type: ignore[attr-defined]
            logger.info("更新提示词片段: %s -> %s", request.current_name, updated.name)
            return updated
        return await monitored_to_thread(
            self.update_snippet,
            request,
            operation="prompt_snippet.update",
            caller="PromptSnippetService.aupdate_snippet",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"snippet_name": request.current_name},
        )

    def edit_snippet_content(self, request: PromptSnippetEditRequest) -> PromptSnippet:
        """按连续行唯一匹配局部编辑提示词正文。

        业务规则：
        1. 根据 request.name 从仓储获取当前聚合根，不存在时抛出 KeyError。
        2. 若提供了 expected_text_sha256，与当前正文 SHA256 对比，不一致时抛出 PromptSnippetConflictError。
        3. 调用聚合根的 apply_text_edits 方法，顺序执行并内存校验所有连续行替换规则。
        4. 任意校验或匹配失败均不写入仓储（原子性保证）。
        5. 全部校验通过后单次保存到仓储，仅正文发生变更，name 和 category 保持不变。
        """
        snippet_lock = self._lock_for(request.name)
        with snippet_lock:
            current = self._repo.find_by_name(request.name)
            if current is None:
                raise KeyError(f"提示词片段不存在: {request.name}")

            if request.expected_text_sha256 is not None:
                current_sha256 = hashlib.sha256(current.text.encode("utf-8")).hexdigest()
                if current_sha256.lower() != request.expected_text_sha256.strip().lower():
                    raise PromptSnippetConflictError(
                        f"提示词正文版本冲突: 预期 SHA256 为 {request.expected_text_sha256}，"
                        f"实际为 {current_sha256}。"
                    )

            updated = current.apply_text_edits(request.edits)
            self._repo.save(updated)
            logger.info("局部更新提示词片段正文: %s", request.name)
            return updated

    async def aedit_snippet_content(self, request: PromptSnippetEditRequest) -> PromptSnippet:
        """异步按连续行唯一匹配局部编辑提示词正文（严禁跨 await 持有 threading.Lock）。"""
        if self._supports_async_repo():
            snippet_lock = self._async_lock_for(request.name)
            async with snippet_lock:
                current = await self._repo.afind_by_name(request.name)  # type: ignore[attr-defined]
                if current is None:
                    raise KeyError(f"提示词片段不存在: {request.name}")

                if request.expected_text_sha256 is not None:
                    current_sha256 = hashlib.sha256(current.text.encode("utf-8")).hexdigest()
                    if current_sha256.lower() != request.expected_text_sha256.strip().lower():
                        raise PromptSnippetConflictError(
                            f"提示词正文版本冲突: 预期 SHA256 为 {request.expected_text_sha256}，"
                            f"实际为 {current_sha256}。"
                        )

                updated = current.apply_text_edits(request.edits)
                await self._repo.asave(updated)  # type: ignore[attr-defined]
                logger.info("局部更新提示词片段正文: %s", request.name)
                return updated
        return await monitored_to_thread(
            self.edit_snippet_content,
            request,
            operation="prompt_snippet.edit_content",
            caller="PromptSnippetService.aedit_snippet_content",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"snippet_name": request.name},
        )

    def delete_snippet(self, name: str) -> None:
        """删除提示词片段。不存在时静默跳过。"""
        if self._repo.delete(name):
            logger.info("删除提示词片段: %s", name)

    async def adelete_snippet(self, name: str) -> None:
        """异步删除提示词片段。"""
        adelete = getattr(self._repo, "adelete", None)
        if callable(adelete):
            if await adelete(name):
                logger.info("删除提示词片段: %s", name)
            return
        await monitored_to_thread(
            self.delete_snippet,
            name,
            operation="prompt_snippet.delete",
            caller="PromptSnippetService.adelete_snippet",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"snippet_name": name},
        )
