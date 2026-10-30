from agent_runtime.conversation_message.message.models import AssistantMessage, UserMessage, ToolMessage, TextPart, replace_message
from agent_runtime.conversation_message.message.tool_result_output import normalize_tool_result_output
import asyncio
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from agent_runtime.conversation_message.infrastructure.sqlite_conversation_repository import SqliteConversationRepository
from agent_runtime.conversation_message.message.models import Conversation, ToolResultPart, Message


class SqliteThreadedRepositoryTests(unittest.TestCase):
    def test_conversation_repository_can_be_used_from_execution_thread(self) -> None:
        async def exercise_repository(repository: SqliteConversationRepository) -> None:
            conversation = Conversation(id='conversation-threaded', general_system_prompt_template_id='runtime.general')
            conversation.append_message(UserMessage(content=(TextPart('test input'),)))
            await repository.create(
                conversation,
                task_id="task-threaded",
                thread_id="thread-1",
                agent_id="agent-1",
                agent_instance_id="instance-1",
            )
            conversation.append_message(AssistantMessage(content=[], source_provider='openai_responses'))
            await repository.save(conversation)
            await repository.append_message(
                "conversation-threaded",
                ToolMessage(results=(ToolResultPart('call-threaded', False, (TextPart('done'),)),)),
            )
            await repository.save_pending_tool_result(
                "conversation-threaded",
                1,
                ToolResultPart(tool_use_id='call-threaded', is_error=False, output=normalize_tool_result_output({'ok': True})),
            )
            pending = await repository.list_pending_tool_results("conversation-threaded", 1)
            loaded = await repository.get("conversation-threaded")
            self.assertEqual(len(pending), 1)
            self.assertEqual(pending[0].tool_use_id, "call-threaded")
            self.assertEqual(len(loaded.messages), 3)

        with tempfile.TemporaryDirectory() as tmp:
            repository = SqliteConversationRepository(Path(tmp))
            try:
                with ThreadPoolExecutor(max_workers=1) as executor:
                    future = executor.submit(lambda: asyncio.run(exercise_repository(repository)))
                    future.result(timeout=5)
            finally:
                repository.close()




if __name__ == "__main__":
    unittest.main()
