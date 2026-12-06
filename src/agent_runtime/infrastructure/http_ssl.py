# -*- coding: utf-8 -*-
"""进程级共享异步 httpx SSLContext 构建与缓存。

Windows 上每次调用 `httpx.AsyncClient()` 默认重建 `ssl.SSLContext` 会同步加载系统证书库，
在 `asyncio` 事件循环线程内实测耗时 1.3s~1.9s。本模块将 `httpx.create_ssl_context`
下沉至 `BlockingPool.NETWORK`，结合进程级无锁读缓存与每事件循环 singleflight，
消除主事件循环硬阻塞与冷启动重复构建开销。
"""

from __future__ import annotations

import asyncio
import os
import ssl
import threading
import weakref

import httpx

from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread

_SslEnvKey = tuple[str | None, str | None]

_CACHED_ENTRY: tuple[_SslEnvKey, ssl.SSLContext] | None = None
# 仅在 BlockingPool.NETWORK 工作线程与测试清理函数内持有，绝不在事件循环线程加锁。
_BUILD_LOCK = threading.Lock()
_LOOP_LOCKS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = weakref.WeakKeyDictionary()


def _current_ssl_env_key() -> _SslEnvKey:
    return (os.environ.get("SSL_CERT_FILE"), os.environ.get("SSL_CERT_DIR"))


def _get_loop_lock() -> asyncio.Lock:
    loop = asyncio.get_running_loop()
    lock = _LOOP_LOCKS.get(loop)
    if lock is None:
        lock = asyncio.Lock()
        _LOOP_LOCKS[loop] = lock
    return lock


def _build_ssl_context_sync(env_key: _SslEnvKey) -> ssl.SSLContext:
    global _CACHED_ENTRY
    with _BUILD_LOCK:
        cached = _CACHED_ENTRY
        if cached is not None and cached[0] == env_key:
            return cached[1]
        context = httpx.create_ssl_context(verify=True, trust_env=True)
        _CACHED_ENTRY = (env_key, context)
        return context


async def get_shared_httpx_ssl_context(*, caller: str = "http_ssl") -> ssl.SSLContext:
    """获取复用的 `httpx` 默认 `SSLContext`，冷未命中时在 `BlockingPool.NETWORK` 异步构建一次。"""
    env_key = _current_ssl_env_key()
    cached = _CACHED_ENTRY
    if cached is not None and cached[0] == env_key:
        return cached[1]

    async with _get_loop_lock():
        env_key = _current_ssl_env_key()
        cached = _CACHED_ENTRY
        if cached is not None and cached[0] == env_key:
            return cached[1]
        return await monitored_to_thread(
            _build_ssl_context_sync,
            env_key,
            operation="http.ssl_context.create",
            caller=caller,
            pool=BlockingPool.NETWORK,
        )


def clear_shared_httpx_ssl_context_cache() -> None:
    """清空进程级 `SSLContext` 缓存（仅供测试隔离使用）。"""
    global _CACHED_ENTRY
    with _BUILD_LOCK:
        _CACHED_ENTRY = None
