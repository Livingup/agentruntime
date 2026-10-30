import json
import sqlite3
import pytest
from pathlib import Path
from agent_runtime.conversation_message.infrastructure.sqlite_conversation_repository import SqliteConversationRepository
from agent_runtime.conversation_message.message.models import (
    Conversation, ConversationState, UserMessage, TextPart
)

@pytest.mark.asyncio
async def test_sqlite_conversation_repository_migrates_legacy_schema(tmp_path: Path):
    db_path = tmp_path / "conversations.db"
    conn = sqlite3.connect(str(db_path))
    # Create legacy table schema without audio_duration_seconds, video_duration_seconds,
    # with legacy conversation_configuration and legacy pending_tool_results
    conn.executescript("""
    CREATE TABLE conversations (
        id TEXT PRIMARY KEY, task_id TEXT NOT NULL, thread_id TEXT NOT NULL,
        agent_id TEXT NOT NULL, agent_instance_id TEXT NOT NULL
    );
    CREATE TABLE conversation_state (
        conversation_id TEXT PRIMARY KEY REFERENCES conversations(id) ON DELETE CASCADE,
        providers TEXT NOT NULL, vendors TEXT NOT NULL, modalities TEXT NOT NULL,
        image_count INTEGER NOT NULL, pdf_page_count INTEGER NOT NULL,
        last_context_usage TEXT, focus_state TEXT
    );
    CREATE TABLE provider_state (
        conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
        provider TEXT NOT NULL, state TEXT NOT NULL, PRIMARY KEY(conversation_id, provider)
    );
    CREATE TABLE pending_tool_results (
        conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
        assistant_message_index INTEGER NOT NULL, tool_use_ref TEXT NOT NULL, result_part TEXT NOT NULL,
        PRIMARY KEY(conversation_id, assistant_message_index, tool_use_ref)
    );
    CREATE TABLE conversation_configuration (
        conversation_id TEXT PRIMARY KEY REFERENCES conversations(id) ON DELETE CASCADE,
        timeline TEXT, system_prompt TEXT, tools TEXT, instructions_snapshot TEXT
    );
    """)
    conn.commit()
    conn.close()

    # Now open with SqliteConversationRepository, which should trigger _migrate_schema
    repo = SqliteConversationRepository(tmp_path)
    try:
        # Create a new conversation and save state
        conv = Conversation(
            id="conv-migrated-1",
            general_system_prompt_template_id="default",
            tool_ids=("tool_1",),
            messages=[UserMessage(content=(TextPart("hello"),))],
            state=ConversationState(
                audio_duration_seconds=12.5,
                video_duration_seconds=30.0,
            )
        )
        await repo.create(
            conv,
            task_id="task-1",
            thread_id="thread-1",
            agent_id="agent-1",
            agent_instance_id="inst-1",
        )

        loaded = await repo.get("conv-migrated-1")
        assert loaded.id == "conv-migrated-1"
        assert loaded.general_system_prompt_template_id == "default"
        assert loaded.tool_ids == ("tool_1",)
        assert loaded.state.audio_duration_seconds == 12.5
        assert loaded.state.video_duration_seconds == 30.0

        # Also test updating state
        loaded.state.audio_duration_seconds = 15.0
        await repo.save_state("conv-migrated-1", loaded.state)
        reloaded = await repo.get("conv-migrated-1")
        assert reloaded.state.audio_duration_seconds == 15.0
    finally:
        repo.close()
