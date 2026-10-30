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
    def __init__(self, data_dir: str | Path) -> None:
        self._data_dir = Path(data_dir)
        self._data_dir.mkdir(parents=True, exist_ok=True)
        self._lock = RLock()
        self._conn = sqlite3.connect(str(self._data_dir / "conversations.db"), timeout=30, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.executescript(_SCHEMA)
        self._migrate_schema()
        self._conn.commit()

    def _migrate_schema(self) -> None:
        state_cols = {
            row["name"]
            for row in self._conn.execute("PRAGMA table_info(conversation_state)").fetchall()
        }
        if state_cols:
            if "audio_duration_seconds" not in state_cols:
                self._conn.execute(
                    "ALTER TABLE conversation_state ADD COLUMN audio_duration_seconds REAL NOT NULL DEFAULT 0"
                )
            if "video_duration_seconds" not in state_cols:
                self._conn.execute(
                    "ALTER TABLE conversation_state ADD COLUMN video_duration_seconds REAL NOT NULL DEFAULT 0"
                )
            if "last_context_usage" not in state_cols:
                self._conn.execute("ALTER TABLE conversation_state ADD COLUMN last_context_usage TEXT")
            if "focus_state" not in state_cols:
                self._conn.execute("ALTER TABLE conversation_state ADD COLUMN focus_state TEXT")

        config_cols = {
            row["name"]
            for row in self._conn.execute("PRAGMA table_info(conversation_configuration)").fetchall()
        }
        if config_cols:
            if "general_system_prompt_template_id" not in config_cols:
                self._conn.execute(
                    "ALTER TABLE conversation_configuration ADD COLUMN general_system_prompt_template_id TEXT NOT NULL DEFAULT 'default'"
                )
            if "tool_ids" not in config_cols:
                self._conn.execute(
                    "ALTER TABLE conversation_configuration ADD COLUMN tool_ids TEXT NOT NULL DEFAULT '[]'"
                )

        pending_cols = {
            row["name"]
            for row in self._conn.execute("PRAGMA table_info(pending_tool_results)").fetchall()
        }
        if pending_cols:
            if "tool_use_id" not in pending_cols:
                if "tool_use_ref" in pending_cols:
                    try:
                        self._conn.execute(
                            "ALTER TABLE pending_tool_results RENAME COLUMN tool_use_ref TO tool_use_id"
                        )
                    except Exception:
                        self._conn.execute(
                            "ALTER TABLE pending_tool_results ADD COLUMN tool_use_id TEXT"
                        )
                else:
                    self._conn.execute(
                        "ALTER TABLE pending_tool_results ADD COLUMN tool_use_id TEXT"
                    )

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    async def create(self, conv: Conversation, *, task_id: str, thread_id: str,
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

    async def get(self, conversation_id: str) -> Conversation:
        with self._lock:
            task_id = self._get_task_id(conversation_id)
            if task_id is None:
                raise KeyError(conversation_id)
            config = self._conn.execute(
                "SELECT general_system_prompt_template_id,tool_ids FROM conversation_configuration WHERE conversation_id=?",
                (conversation_id,),
            ).fetchone()
            row = self._conn.execute(
                "SELECT providers,vendors,modalities,image_count,pdf_page_count,audio_duration_seconds,"
                "video_duration_seconds,last_context_usage,focus_state FROM conversation_state WHERE conversation_id=?",
                (conversation_id,),
            ).fetchone()
            if row is None:
                state = ConversationState()
            else:
                values = dict(row)
                for key in ("providers", "vendors", "modalities", "last_context_usage", "focus_state"):
                    values[key] = json.loads(values[key]) if values.get(key) is not None else None
                state = ConversationState(**values)
            providers = self._conn.execute(
                "SELECT provider,state FROM provider_state WHERE conversation_id=?", (conversation_id,),
            ).fetchall()
            template_id = (config["general_system_prompt_template_id"] if config else None) or "default"
            tool_ids_raw = (config["tool_ids"] if config else None) or "[]"
            return Conversation(
                id=conversation_id,
                general_system_prompt_template_id=template_id,
                tool_ids=tuple(json.loads(tool_ids_raw)),
                messages=self._read_messages_file(task_id, conversation_id),
                state=state,
                provider_state={r["provider"]: json.loads(r["state"]) for r in providers},
            )

    async def save(self, conv: Conversation) -> None:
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

    async def delete(self, conversation_id: str) -> None:
        with self._lock:
            task_id = self._get_task_id(conversation_id)
            if task_id:
                self._msg_path(task_id, conversation_id).unlink(missing_ok=True)
            self._conn.execute("DELETE FROM conversations WHERE id=?", (conversation_id,))
            self._conn.commit()

    async def append_message(self, conversation_id: str, msg: Message) -> None:
        with self._lock:
            task_id = self._get_task_id(conversation_id)
            if task_id is None:
                raise KeyError(conversation_id)
            conversation = await self.get(conversation_id)
            conversation.append_message(msg)
            await self.save(conversation)

    async def save_state(self, conversation_id: str, state: ConversationState) -> None:
        with self._lock:
            self._upsert_state(conversation_id, state)
            self._conn.commit()

    async def save_provider_state(self, conversation_id: str, provider: str, state: Any) -> None:
        with self._lock:
            self._conn.execute("INSERT OR REPLACE INTO provider_state VALUES (?,?,?)",
                               (conversation_id, provider, json.dumps(state, ensure_ascii=False)))
            self._conn.commit()

    async def save_pending_tool_result(self, conversation_id: str, assistant_message_index: int,
                                       result_part: ToolResultPart) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO pending_tool_results(conversation_id,assistant_message_index,tool_use_id,result_part) VALUES (?,?,?,?)",
                (conversation_id, assistant_message_index, result_part.tool_use_id,
                 json.dumps(part_to_dict(result_part), ensure_ascii=False)),
            )
            self._conn.commit()

    async def list_pending_tool_results(self, conversation_id: str, assistant_message_index: int) -> list[ToolResultPart]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT result_part FROM pending_tool_results WHERE conversation_id=? AND assistant_message_index=?",
                (conversation_id, assistant_message_index),
            ).fetchall()
            return [part_from_dict(json.loads(row[0])) for row in rows]

    async def clear_pending_tool_results(self, conversation_id: str, assistant_message_index: int) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM pending_tool_results WHERE conversation_id=? AND assistant_message_index=?",
                               (conversation_id, assistant_message_index))
            self._conn.commit()

    async def has_pending_tool_results(self, conversation_id: str) -> bool:
        with self._lock:
            return self._conn.execute("SELECT 1 FROM pending_tool_results WHERE conversation_id=? LIMIT 1",
                                      (conversation_id,)).fetchone() is not None

    async def list_metadata(self) -> list[dict[str, str]]:
        with self._lock:
            return [dict(r) for r in self._conn.execute("SELECT id,task_id,agent_instance_id FROM conversations")]

    def _list_by(self, field: str, value: str) -> list[str]:
        with self._lock:
            return [r[0] for r in self._conn.execute(f"SELECT id FROM conversations WHERE {field}=?", (value,))]

    async def list_by_task(self, task_id: str) -> list[str]:
        return self._list_by("task_id", task_id)

    async def list_by_thread(self, thread_id: str) -> list[str]:
        return self._list_by("thread_id", thread_id)

    async def list_by_agent(self, agent_id: str) -> list[str]:
        return self._list_by("agent_id", agent_id)

    async def list_by_agent_instance(self, agent_instance_id: str) -> list[str]:
        return self._list_by("agent_instance_id", agent_instance_id)

    def _get_task_id(self, conversation_id: str) -> str | None:
        row = self._conn.execute("SELECT task_id FROM conversations WHERE id=?", (conversation_id,)).fetchone()
        return row[0] if row else None

    def _msg_path(self, task_id: str, conversation_id: str) -> Path:
        return self._data_dir / "messages" / task_id / f"{conversation_id}.jsonl"

    def _read_messages_file(self, task_id: str, conversation_id: str) -> list[Message]:
        with self._msg_path(task_id, conversation_id).open(encoding="utf-8") as handle:
            return [json_line_to_message(line) for line in handle if line.strip()]

    def _append_message_log(self, task_id: str, conversation_id: str, messages: list[Message]) -> None:
        path = self._data_dir / "messages_log" / task_id / f"{conversation_id}.jsonl"
        path.parent.mkdir(parents=True, exist_ok=True)
        seen = {}
        if path.exists():
            with path.open(encoding="utf-8") as handle:
                for line in handle:
                    if line.strip():
                        record = json.loads(line)
                        seen[record["message_id"]] = record
        additions = []
        for message in messages:
            line = message_to_json_line(message)
            record = json.loads(line)
            if message.message_id in seen:
                if seen[message.message_id] != record:
                    raise ValueError(f"Message identity reused for changed facts: {message.message_id}")
            else:
                additions.append(line + "\n")
                seen[message.message_id] = record
        with path.open("a", encoding="utf-8") as handle:
            handle.writelines(additions)
            handle.flush()
            os.fsync(handle.fileno())

    def _write_messages_file(self, task_id: str, conversation_id: str, messages: list[Message]) -> None:
        path = self._msg_path(task_id, conversation_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
        try:
            with tmp.open("w", encoding="utf-8") as handle:
                for message in messages:
                    handle.write(message_to_json_line(message) + "\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, path)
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
