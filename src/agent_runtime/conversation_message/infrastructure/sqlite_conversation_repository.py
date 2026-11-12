"""SQLite metadata and reference configuration, live JSONL and append-only audit."""
from __future__ import annotations

import json
import os
import sqlite3
import uuid
from dataclasses import asdict
from pathlib import Path
from threading import RLock
from typing import Any

from ..message.models import Conversation, ConversationState, Message, ToolResultPart
from ..message.message_codec import (
    message_to_json_line, json_line_to_message, part_to_dict, part_from_dict,
 )
from ...infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from ...infrastructure.sqlite_maintenance import configure_sqlite_connection

_SCHEMA = """
CREATE TABLE IF NOT EXISTS conversations (
 id TEXT PRIMARY KEY, task_id TEXT NOT NULL, thread_id TEXT NOT NULL,
 agent_id TEXT NOT NULL, agent_instance_id TEXT NOT NULL
 );
CREATE INDEX IF NOT EXISTS idx_conv_task ON conversations(task_id);
CREATE INDEX IF NOT EXISTS idx_conv_thread ON conversations(thread_id);
CREATE INDEX IF NOT EXISTS idx_conv_agent ON conversations(agent_id);
CREATE INDEX IF NOT EXISTS idx_conv_agent_instance ON conversations(agent_instance_id);
CREATE TABLE IF NOT EXISTS conversation_state (
 conversation_id TEXT PRIMARY KEY REFERENCES conversations(id) ON DELETE CASCADE,
 providers TEXT NOT NULL, vendors TEXT NOT NULL, modalities TEXT NOT NULL,
 image_count INTEGER NOT NULL, pdf_page_count INTEGER NOT NULL,
 audio_duration_seconds REAL NOT NULL DEFAULT 0, video_duration_seconds REAL NOT NULL DEFAULT 0,
 last_context_usage TEXT, focus_state TEXT
 );
CREATE TABLE IF NOT EXISTS provider_state (
 conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
 provider TEXT NOT NULL, state TEXT NOT NULL, PRIMARY KEY(conversation_id, provider)
 );
CREATE TABLE IF NOT EXISTS pending_tool_results (
 conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
 assistant_message_index INTEGER NOT NULL, tool_use_id TEXT NOT NULL, result_part TEXT NOT NULL,
 PRIMARY KEY(conversation_id, assistant_message_index, tool_use_id)
 );
CREATE TABLE IF NOT EXISTS conversation_configuration (
 conversation_id TEXT PRIMARY KEY REFERENCES conversations(id) ON DELETE CASCADE,
 general_system_prompt_template_id TEXT NOT NULL, tool_ids TEXT NOT NULL
 );
"""


class SqliteConversationRepository:
    def __init__(self, data_dir: str | Path, file_resource_service_getter: Any | None = None) -> None:
        self._data_dir = Path(data_dir)
        self._data_dir.mkdir(parents=True, exist_ok=True)
        self._lock = RLock()
        self._conn = sqlite3.connect(str(self._data_dir / "conversations.db"), timeout=30, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        configure_sqlite_connection(self._conn)
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.executescript(_SCHEMA)
        self._conn.commit()
        self._message_log_seen: dict[tuple[str, str], dict[str, tuple[str, dict[str, Any] | None]]] = {}
        self._messages_file_lines: dict[tuple[str, str], tuple[str, ...]] = {}
        self._file_resource_service_getter = file_resource_service_getter

    def _resolve_file_resource_service(self) -> Any | None:
        getter = self._file_resource_service_getter
        if getter is None:
            try:
                from agent_runtime.file_resource.shared_service import get_shared_file_resource_service
                getter = get_shared_file_resource_service
            except Exception:
                return None
        try:
            return getter()
        except Exception:
            return None

    def _bind_conversation_file_resources(self, conv: Conversation) -> None:
        from agent_runtime.conversation_message.message.models import conversation_resource_ids
        resource_ids = conversation_resource_ids(conv)
        if not resource_ids:
            return
        service = self._resolve_file_resource_service()
        if service is not None and hasattr(service, "bind_conversation_resources"):
            try:
                service.bind_conversation_resources(conv.id, resource_ids)
            except Exception:
                pass

    def _release_conversation_file_resources(self, conversation_id: str) -> None:
        service = self._resolve_file_resource_service()
        if service is not None and hasattr(service, "release_conversation_resources"):
            try:
                service.release_conversation_resources(conversation_id)
            except Exception:
                pass

    def close(self) -> None:
        with self._lock:
            self._message_log_seen.clear()
            self._messages_file_lines.clear()
            self._conn.close()

    def _create_sync(self, conv: Conversation, *, task_id: str, thread_id: str,
                     agent_id: str, agent_instance_id: str) -> None:
        with self._lock:
            try:
                self._conn.execute(
                    "INSERT INTO conversations(id,task_id,thread_id,agent_id,agent_instance_id) VALUES (?,?,?,?,?)",
                    (conv.id, task_id, thread_id, agent_id, agent_instance_id),
                )
                self._save_metadata(conv)
                self._append_message_log(task_id, conv.id, conv.messages)
                self._write_messages_file(task_id, conv.id, conv.messages)
                self._conn.commit()
            except BaseException:
                self._conn.rollback()
                raise
        self._bind_conversation_file_resources(conv)

    async def create(self, conv: Conversation, *, task_id: str, thread_id: str,
                     agent_id: str, agent_instance_id: str) -> None:
        await monitored_to_thread(
            self._create_sync,
            conv,
            task_id=task_id,
            thread_id=thread_id,
            agent_id=agent_id,
            agent_instance_id=agent_instance_id,
            operation="conversation_repo.create",
            caller="SqliteConversationRepository.create",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"conversation_id": conv.id, "task_id": task_id},
        )

    def _get_sync(self, conversation_id: str) -> Conversation:
        with self._lock:
            task_id = self._get_task_id(conversation_id)
            if task_id is None:
                raise KeyError(conversation_id)
            config = self._conn.execute(
                "SELECT general_system_prompt_template_id,tool_ids FROM conversation_configuration WHERE conversation_id=?",
                (conversation_id,),
            ).fetchone()
            if config is None:
                raise KeyError(f"Configuration missing for conversation: {conversation_id}")
            row = self._conn.execute(
                "SELECT providers,vendors,modalities,image_count,pdf_page_count,audio_duration_seconds,"
                "video_duration_seconds,last_context_usage,focus_state FROM conversation_state WHERE conversation_id=?",
                (conversation_id,),
            ).fetchone()
            if row is None:
                raise KeyError(f"State missing for conversation: {conversation_id}")
            values = dict(row)
            for key in ("providers", "vendors", "modalities", "last_context_usage", "focus_state"):
                values[key] = json.loads(values[key]) if values[key] is not None else None
            providers = self._conn.execute(
                "SELECT provider,state FROM provider_state WHERE conversation_id=?", (conversation_id,),
            ).fetchall()
            return Conversation(
                id=conversation_id,
                general_system_prompt_template_id=config["general_system_prompt_template_id"],
                tool_ids=tuple(json.loads(config["tool_ids"])),
                messages=self._read_messages_file(task_id, conversation_id),
                state=ConversationState(**values),
                provider_state={r["provider"]: json.loads(r["state"]) for r in providers},
            )

    async def get(self, conversation_id: str) -> Conversation:
        return await monitored_to_thread(
            self._get_sync,
            conversation_id,
            operation="conversation_repo.get",
            caller="SqliteConversationRepository.get",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"conversation_id": conversation_id},
        )

    def _save_sync(self, conv: Conversation) -> None:
        with self._lock:
            task_id = self._get_task_id(conv.id)
            if task_id is None:
                raise KeyError(conv.id)
            try:
                self._save_metadata(conv)
                self._append_message_log(task_id, conv.id, conv.messages)
                self._write_messages_file(task_id, conv.id, conv.messages)
                self._conn.commit()
            except BaseException:
                self._conn.rollback()
                raise
        self._bind_conversation_file_resources(conv)

    async def save(self, conv: Conversation) -> None:
        await monitored_to_thread(
            self._save_sync,
            conv,
            operation="conversation_repo.save",
            caller="SqliteConversationRepository.save",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"conversation_id": conv.id},
        )

    def _delete_sync(self, conversation_id: str) -> None:
        with self._lock:
            task_id = self._get_task_id(conversation_id)
            if task_id:
                cache_key = (task_id, conversation_id)
                self._message_log_seen.pop(cache_key, None)
                self._messages_file_lines.pop(cache_key, None)
                self._msg_path(task_id, conversation_id).unlink(missing_ok=True)
            self._conn.execute("DELETE FROM conversations WHERE id=?", (conversation_id,))
            self._conn.commit()
        self._release_conversation_file_resources(conversation_id)

    async def delete(self, conversation_id: str) -> None:
        await monitored_to_thread(
            self._delete_sync,
            conversation_id,
            operation="conversation_repo.delete",
            caller="SqliteConversationRepository.delete",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"conversation_id": conversation_id},
        )

    def _append_message_sync(self, conversation_id: str, msg: Message) -> None:
        with self._lock:
            task_id = self._get_task_id(conversation_id)
            if task_id is None:
                raise KeyError(conversation_id)
            conversation = self._get_sync(conversation_id)
            conversation.append_message(msg)
            self._save_sync(conversation)

    async def append_message(self, conversation_id: str, msg: Message) -> None:
        await monitored_to_thread(
            self._append_message_sync,
            conversation_id,
            msg,
            operation="conversation_repo.append_message",
            caller="SqliteConversationRepository.append_message",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"conversation_id": conversation_id, "message_id": msg.message_id},
        )

    def _save_state_sync(self, conversation_id: str, state: ConversationState) -> None:
        with self._lock:
            self._upsert_state(conversation_id, state)
            self._conn.commit()

    async def save_state(self, conversation_id: str, state: ConversationState) -> None:
        await monitored_to_thread(
            self._save_state_sync,
            conversation_id,
            state,
            operation="conversation_repo.save_state",
            caller="SqliteConversationRepository.save_state",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"conversation_id": conversation_id},
        )

    def _save_provider_state_sync(self, conversation_id: str, provider: str, state: Any) -> None:
        with self._lock:
            self._conn.execute("INSERT OR REPLACE INTO provider_state VALUES (?,?,?)",
                               (conversation_id, provider, json.dumps(state, ensure_ascii=False)))
            self._conn.commit()

    async def save_provider_state(self, conversation_id: str, provider: str, state: Any) -> None:
        await monitored_to_thread(
            self._save_provider_state_sync,
            conversation_id,
            provider,
            state,
            operation="conversation_repo.save_provider_state",
            caller="SqliteConversationRepository.save_provider_state",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"conversation_id": conversation_id, "provider": provider},
        )

    def _save_pending_tool_result_sync(self, conversation_id: str, assistant_message_index: int,
                                       result_part: ToolResultPart) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO pending_tool_results(conversation_id,assistant_message_index,tool_use_id,result_part) VALUES (?,?,?,?)",
                (conversation_id, assistant_message_index, result_part.tool_use_id,
                 json.dumps(part_to_dict(result_part), ensure_ascii=False)),
            )
            self._conn.commit()

    async def save_pending_tool_result(self, conversation_id: str, assistant_message_index: int,
                                       result_part: ToolResultPart) -> None:
        await monitored_to_thread(
            self._save_pending_tool_result_sync,
            conversation_id,
            assistant_message_index,
            result_part,
            operation="conversation_repo.save_pending_tool_result",
            caller="SqliteConversationRepository.save_pending_tool_result",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"conversation_id": conversation_id, "tool_use_id": result_part.tool_use_id},
        )

    def _list_pending_tool_results_sync(self, conversation_id: str, assistant_message_index: int) -> list[ToolResultPart]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT result_part FROM pending_tool_results WHERE conversation_id=? AND assistant_message_index=?",
                (conversation_id, assistant_message_index),
            ).fetchall()
            return [part_from_dict(json.loads(row[0])) for row in rows]

    async def list_pending_tool_results(self, conversation_id: str, assistant_message_index: int) -> list[ToolResultPart]:
        return await monitored_to_thread(
            self._list_pending_tool_results_sync,
            conversation_id,
            assistant_message_index,
            operation="conversation_repo.list_pending_tool_results",
            caller="SqliteConversationRepository.list_pending_tool_results",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"conversation_id": conversation_id},
        )

    def _clear_pending_tool_results_sync(self, conversation_id: str, assistant_message_index: int) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM pending_tool_results WHERE conversation_id=? AND assistant_message_index=?",
                               (conversation_id, assistant_message_index))
            self._conn.commit()

    async def clear_pending_tool_results(self, conversation_id: str, assistant_message_index: int) -> None:
        await monitored_to_thread(
            self._clear_pending_tool_results_sync,
            conversation_id,
            assistant_message_index,
            operation="conversation_repo.clear_pending_tool_results",
            caller="SqliteConversationRepository.clear_pending_tool_results",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"conversation_id": conversation_id},
        )

    def _has_pending_tool_results_sync(self, conversation_id: str) -> bool:
        with self._lock:
            return self._conn.execute("SELECT 1 FROM pending_tool_results WHERE conversation_id=? LIMIT 1",
                                      (conversation_id,)).fetchone() is not None

    async def has_pending_tool_results(self, conversation_id: str) -> bool:
        return await monitored_to_thread(
            self._has_pending_tool_results_sync,
            conversation_id,
            operation="conversation_repo.has_pending_tool_results",
            caller="SqliteConversationRepository.has_pending_tool_results",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"conversation_id": conversation_id},
        )

    def _list_metadata_sync(self) -> list[dict[str, str]]:
        with self._lock:
            return [dict(r) for r in self._conn.execute("SELECT id,task_id,agent_instance_id FROM conversations")]

    async def list_metadata(self) -> list[dict[str, str]]:
        return await monitored_to_thread(
            self._list_metadata_sync,
            operation="conversation_repo.list_metadata",
            caller="SqliteConversationRepository.list_metadata",
            pool=BlockingPool.DB_CORE,
        )

    def _list_by(self, field: str, value: str) -> list[str]:
        with self._lock:
            return [r[0] for r in self._conn.execute(f"SELECT id FROM conversations WHERE {field}=?", (value,))]

    async def list_by_task(self, task_id: str) -> list[str]:
        return await monitored_to_thread(
            self._list_by,
            "task_id",
            task_id,
            operation="conversation_repo.list_by_task",
            caller="SqliteConversationRepository.list_by_task",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"task_id": task_id},
        )

    async def list_by_thread(self, thread_id: str) -> list[str]:
        return await monitored_to_thread(
            self._list_by,
            "thread_id",
            thread_id,
            operation="conversation_repo.list_by_thread",
            caller="SqliteConversationRepository.list_by_thread",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"thread_id": thread_id},
        )

    async def list_by_agent(self, agent_id: str) -> list[str]:
        return await monitored_to_thread(
            self._list_by,
            "agent_id",
            agent_id,
            operation="conversation_repo.list_by_agent",
            caller="SqliteConversationRepository.list_by_agent",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"agent_id": agent_id},
        )

    async def list_by_agent_instance(self, agent_instance_id: str) -> list[str]:
        return await monitored_to_thread(
            self._list_by,
            "agent_instance_id",
            agent_instance_id,
            operation="conversation_repo.list_by_agent_instance",
            caller="SqliteConversationRepository.list_by_agent_instance",
            pool=BlockingPool.DB_CORE,
            diagnostic_context={"agent_instance_id": agent_instance_id},
        )

    def _get_task_id(self, conversation_id: str) -> str | None:
        row = self._conn.execute("SELECT task_id FROM conversations WHERE id=?", (conversation_id,)).fetchone()
        return row[0] if row else None

    def _msg_path(self, task_id: str, conversation_id: str) -> Path:
        return self._data_dir / "messages" / task_id / f"{conversation_id}.jsonl"

    def _read_messages_file(self, task_id: str, conversation_id: str) -> list[Message]:
        with self._msg_path(task_id, conversation_id).open(encoding="utf-8") as handle:
            raw_lines = [line.strip() for line in handle if line.strip()]
        self._messages_file_lines[(task_id, conversation_id)] = tuple(line + "\n" for line in raw_lines)
        return [json_line_to_message(line) for line in raw_lines]

    def _append_message_log(self, task_id: str, conversation_id: str, messages: list[Message]) -> None:
        path = self._data_dir / "messages_log" / task_id / f"{conversation_id}.jsonl"
        path.parent.mkdir(parents=True, exist_ok=True)
        cache_key = (task_id, conversation_id)
        cached_seen = self._message_log_seen.get(cache_key) if path.exists() else None
        if cached_seen is None:
            seen: dict[str, tuple[str, dict[str, Any] | None]] = {}
            if path.exists():
                with path.open(encoding="utf-8") as handle:
                    for raw_line in handle:
                        stripped = raw_line.strip()
                        if stripped:
                            record = json.loads(stripped)
                            seen[record["message_id"]] = (stripped, record)
        else:
            seen = dict(cached_seen)
        additions: list[str] = []
        for message in messages:
            line = message_to_json_line(message)
            existing = seen.get(message.message_id)
            if existing is not None:
                existing_line, existing_record = existing
                if existing_line != line:
                    parsed_existing = existing_record if existing_record is not None else json.loads(existing_line)
                    parsed_current = json.loads(line)
                    if parsed_existing != parsed_current:
                        raise ValueError(f"Message identity reused for changed facts: {message.message_id}")
            else:
                additions.append(line + "\n")
                seen[message.message_id] = (line, None)
        if additions or not path.exists():
            with path.open("a", encoding="utf-8") as handle:
                if additions:
                    handle.writelines(additions)
                handle.flush()
        self._message_log_seen[cache_key] = seen

    def _write_messages_file(self, task_id: str, conversation_id: str, messages: list[Message]) -> None:
        path = self._msg_path(task_id, conversation_id)
        cache_key = (task_id, conversation_id)
        serialized_lines = tuple(message_to_json_line(message) + "\n" for message in messages)
        if self._messages_file_lines.get(cache_key) == serialized_lines and path.exists():
            return
        path.parent.mkdir(parents=True, exist_ok=True)
        prev_lines = self._messages_file_lines.get(cache_key)
        # Fast path: the active message list only grew at the tail (no T1/T2 compression
        # or history rewrite). Append new lines in-place instead of rewriting the whole
        # multi-MB file and forcing two physical fsyncs on every agent step.
        if prev_lines is not None and len(serialized_lines) > len(prev_lines) and serialized_lines[: len(prev_lines)] == prev_lines and path.exists():
            with path.open("a", encoding="utf-8") as handle:
                handle.writelines(serialized_lines[len(prev_lines) :])
                handle.flush()
            self._messages_file_lines[cache_key] = serialized_lines
            return
        tmp = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
        try:
            with tmp.open("w", encoding="utf-8") as handle:
                handle.writelines(serialized_lines)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, path)
            self._messages_file_lines[cache_key] = serialized_lines
        finally:
            tmp.unlink(missing_ok=True)

    def _upsert_state(self, cid: str, state: ConversationState) -> None:
        values = asdict(state)
        for key in ("providers", "vendors", "modalities", "last_context_usage", "focus_state"):
            values[key] = json.dumps(values[key], ensure_ascii=False) if values[key] is not None else None
        keys = tuple(values)
        columns = ','.join(('conversation_id', *keys))
        placeholders = ','.join('?' for _ in range(len(keys) + 1))
        self._conn.execute(f"INSERT OR REPLACE INTO conversation_state({columns}) VALUES ({placeholders})",
                           (cid, *(values[key] for key in keys)))

    def _save_metadata(self, conv: Conversation) -> None:
        self._upsert_state(conv.id, conv.state)
        self._conn.execute(
            "INSERT OR REPLACE INTO conversation_configuration(conversation_id,general_system_prompt_template_id,tool_ids) VALUES (?,?,?)",
            (conv.id, conv.general_system_prompt_template_id, json.dumps(conv.tool_ids, ensure_ascii=False)),
        )
        self._conn.execute("DELETE FROM provider_state WHERE conversation_id=?", (conv.id,))
        self._conn.executemany("INSERT INTO provider_state VALUES (?,?,?)",
                               [(conv.id, key, json.dumps(value, ensure_ascii=False))
                                for key, value in conv.provider_state.items()])
