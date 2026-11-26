"""Single-process scheduling with durable outcomes and explicit task ownership."""
from __future__ import annotations
import asyncio
from copy import deepcopy
import logging
from .models import FocusState, TERMINAL_JOB_STATUSES
from .focus_service import reconcile_state
from .snapshot_builder import build_snapshot
from .inner_brain_runner import InnerBrainAborted
from agent_runtime.infrastructure.runtime_task_registry import get_runtime_task_registry
from agent_runtime.communication.runtime_event_publisher import RuntimeCommunicationContext

logger = logging.getLogger(__name__)


class FocusJobScheduler:
    def __init__(self, *, repository, conversation_repository, runner, service):
        self.repository = repository
        self.conversations = conversation_repository
        self.runner = runner
        self.service = service
        self.tasks = {}
        self.job_conversations = {}
        self.lock = asyncio.Lock()
        self.stopping = False

    async def kick(self):
        if self.stopping:
            return
        async with self.lock:
            for job in await self.repository.aget_runnable_jobs():
                if job.job_id in self.tasks:
                    continue
                try:
                    conv = deepcopy(await self.conversations.get(job.conversation_id))
                    state = reconcile_state(conv)
                    conv.state.focus_state = state.to_dict()
                    p = next(p for p in state.problems if p.problem_id == job.problem_id)
                    positions = {m.message_id: i for i, m in enumerate(conv.messages)}
                    parent_end = positions.get(p.resolve_message_id, -1)
                    dependencies = [
                        child
                        for child in state.problems
                        if child.parent_id == p.problem_id
                        and child.state == 'closed'
                        and positions.get(child.resolve_message_id, len(conv.messages)) < parent_end
                    ]
                    jobs = {item.problem_id: item for item in await self.repository.alist_jobs(conv.id)}
                    if any(
                        child.problem_id not in jobs or jobs[child.problem_id].status not in TERMINAL_JOB_STATUSES
                        for child in dependencies
                    ):
                        continue
                    task = get_runtime_task_registry().create_task(
                        self._run(job, conv),
                        task_name=f'focus-context:{job.job_id}',
                        owner_type='focus_context',
                        owner_id=job.job_id,
                        task_class='inner_brain',
                        diagnostic_context={'conversation_id': job.conversation_id},
                    )
                    self.tasks[job.job_id] = task
                    self.job_conversations[job.job_id] = job.conversation_id
                except Exception as exc:
                    await self.repository.aupdate_job(job.job_id, 'failed', str(exc))
                    await self._publish(job, 'compaction_failed')

    async def _run(self, job, conversation):
        try:
            snapshot = await self.repository.aload_snapshot(job.job_id) or build_snapshot(
                conversation,
                job.problem_id,
                segment_id=job.segment_id or None,
            )
            # If the segment has no candidate read calls, runner.run uses the deterministic fast path
            has_candidate_reads = bool(
                snapshot.replaced_read_tool_use_ids or snapshot.replaced_hosted_call_ids
            )
            if has_candidate_reads:
                model = await self.runner.aresolve_model(job)
                model_ver = f'{model.provider_id}/{model.binding_id}/{model.model_id}'
            else:
                model = None
                model_ver = 'deterministic/write_only'
            await self.repository.asave_snapshot(job.job_id, snapshot, model_ver)
            await self._publish(job, 'compaction_started')
            patch = await self.runner.run(
                job,
                snapshot,
                model,
                general_system_prompt_template_id=getattr(
                    conversation, 'general_system_prompt_template_id', None
                ),
            )
            await self.repository.asave_patch(patch)
        except asyncio.CancelledError:
            await self.repository.aupdate_job(job.job_id, 'aborted', 'Inner-brain job cancelled')
            await self._publish(job, 'compaction_failed')
            raise
        except InnerBrainAborted as exc:
            await self.repository.aupdate_job(job.job_id, 'aborted', str(exc))
            await self._publish(job, 'compaction_failed')
        except Exception as exc:
            logger.exception('Inner-brain job failed: %s', job.job_id)
            await self.repository.aupdate_job(job.job_id, 'failed', str(exc))
            await self._publish(job, 'compaction_failed')
        finally:
            # No live business conversation is written in this worker.
            self.tasks.pop(job.job_id, None)
            self.job_conversations.pop(job.job_id, None)
            await self.kick()

    async def wait_for_conversation_jobs(self, conversation_id: str) -> None:
        """Block and wait until all queued/running T1 jobs for conversation_id have finished."""
        for _ in range(32):
            await self.kick()
            conv_tasks = [
                task
                for jid, task in list(self.tasks.items())
                if self.job_conversations.get(jid) == conversation_id
            ]
            if not conv_tasks:
                pending = [
                    j
                    for j in await self.repository.alist_jobs(conversation_id)
                    if j.status in {'queued', 'running'}
                ]
                if not pending:
                    break
            else:
                await asyncio.gather(*conv_tasks, return_exceptions=True)

    async def cancel_conversation_jobs(self, conversation_id: str) -> None:
        """Cancel any active T1 jobs for conversation_id (e.g., on end_task)."""
        conv_tasks = [
            task
            for jid, task in list(self.tasks.items())
            if self.job_conversations.get(jid) == conversation_id
        ]
        for task in conv_tasks:
            task.cancel()
        if conv_tasks:
            await asyncio.gather(*conv_tasks, return_exceptions=True)

    async def _publish(self, job, change):
        version = 0
        try:
            conv = await self.conversations.get(job.conversation_id)
            version = FocusState.from_dict(conv.state.focus_state).session_version
        except Exception:
            pass
        await self.service.publish(
            RuntimeCommunicationContext(
                stream_id=f'stream-agent-task-{job.task_id}',
                metadata={
                    'task_id': job.task_id,
                    'agent_instance_id': job.agent_instance_id,
                    'scene_id': job.scene_id,
                },
            ),
            job.conversation_id,
            job.problem_id,
            version,
            change,
        )

    async def recover_on_startup(self):
        await self.repository.arequeue_running_on_startup()
        for metadata in await self.conversations.list_metadata():
            try:
                conv = deepcopy(await self.conversations.get(metadata['id']))
                conv.state.focus_state = reconcile_state(conv).to_dict()
                await self.service.aensure_jobs(
                    conv,
                    RuntimeCommunicationContext(
                        stream_id=f'stream-agent-task-{metadata["task_id"]}',
                        metadata=metadata,
                    ),
                )
            except Exception:
                logger.exception('Focus reconciliation failed for %s', metadata['id'])
        await self.kick()

    async def close(self):
        self.stopping = True
        tasks = list(self.tasks.values())
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await self.repository.aclose()
