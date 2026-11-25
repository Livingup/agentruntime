# -*- coding: utf-8 -*-
from __future__ import annotations

from threading import RLock
from typing import Any

from agent_runtime.llm_http_trace.config import LlmHttpTraceConfig
from agent_runtime.llm_http_trace.infrastructure import SqliteLlmHttpTraceRepository
from agent_runtime.llm_http_trace.service import LlmHttpTraceService


class LlmHttpTraceFactory:
    _lock = RLock()
    _service: LlmHttpTraceService | None = None
    _config_signature: LlmHttpTraceConfig | None = None
    _sqlite_engine: Any | None = None

    @classmethod
    def create(cls, *, sqlite_engine: Any | None = None) -> LlmHttpTraceService:
        with cls._lock:
            config = cls._read_config()
            signature = config
            engine_closed = bool(
                cls._sqlite_engine is not None and getattr(cls._sqlite_engine, "is_closed", False)
            )
            if sqlite_engine is None and not engine_closed:
                sqlite_engine = cls._sqlite_engine
            if (
                cls._service is None
                or cls._config_signature != signature
                or (sqlite_engine is not None and sqlite_engine is not cls._sqlite_engine)
                or engine_closed
            ):
                if cls._service is not None:
                    close_fn = getattr(cls._service, "close", None)
                    if callable(close_fn):
                        close_fn()
                repository = SqliteLlmHttpTraceRepository(
                    data_dir_accessor=lambda: config.data_dir,
                    config=config,
                    sqlite_engine=sqlite_engine,
                )
                cls._service = LlmHttpTraceService(repository, config)
                cls._config_signature = signature
                cls._sqlite_engine = sqlite_engine
            return cls._service

    @classmethod
    def reset(cls) -> None:
        with cls._lock:
            service = cls._service
            cls._service = None
            cls._config_signature = None
            cls._sqlite_engine = None
            if service is not None:
                close_fn = getattr(service, "close", None)
                if callable(close_fn):
                    close_fn()

    @staticmethod
    def _read_config() -> LlmHttpTraceConfig:
        try:
            from agent_runtime.config import ConfigRegistry

            return ConfigRegistry.instance().llm_http_trace
        except RuntimeError:
            return LlmHttpTraceConfig()
