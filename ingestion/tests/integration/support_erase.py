"""Real workers for the erase tests: the erase role's real wrappers on the real engine.

Nothing is scripted. The work worker registers ``EraseActivities``, the control worker
``ControlActivities`` and the real ``await_closed`` on the worker's own client, each as the erase
role's lists name them (``queues.ROLE_QUEUES``).
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta

from temporalio.client import Client, WorkflowHandle
from temporalio.worker import Worker

from llm_ingestion_workers.activities.cancel import CancelActivities
from llm_ingestion_workers.activities.control import ControlActivities
from llm_ingestion_workers.activities.engine_api import EngineApi
from llm_ingestion_workers.activities.erase import EraseActivities
from llm_ingestion_workers.queues import ERASE_CONTROL_QUEUE, ERASE_QUEUE, ROLE_QUEUES
from llm_ingestion_workers.types import EraseInput
from llm_ingestion_workers.workflows.erase import EraseScopeWorkflow
from tests.integration.stack import Doc, Stack


@asynccontextmanager
async def erase_workers(client: Client, stack: Stack) -> AsyncIterator[None]:
    port = EngineApi(stack.engine.context)
    holders = (ControlActivities(port), EraseActivities(port), CancelActivities(client, poll_s=0.2))
    by_name = {
        getattr(h, n).__temporal_activity_definition.name: getattr(h, n)
        for h in holders
        for n in dir(h)
        if hasattr(getattr(h, n, None), "__temporal_activity_definition")
    }
    r = ROLE_QUEUES["erase"]
    async with (
        Worker(
            client,
            task_queue=ERASE_QUEUE,
            workflows=[EraseScopeWorkflow],
            activities=[by_name[n] for n in r.work_activities if n in by_name],
        ),
        Worker(
            client,
            task_queue=ERASE_CONTROL_QUEUE,
            activities=[by_name[n] for n in r.control_activities if n in by_name],
        ),
    ):
        yield


def erase_input(d: Doc, scope: str, target: uuid.UUID, not_before: int = 0) -> EraseInput:
    return EraseInput(  # type: ignore[arg-type]
        scope, str(target), str(d.tenant), str(uuid.uuid4()), "trace-wh", not_before
    )


async def start_erase(client: Client, inp: EraseInput) -> WorkflowHandle:
    return await client.start_workflow(
        EraseScopeWorkflow.run,
        inp,
        id=f"erase:{inp.scope}:{inp.target_id}",
        task_queue=ERASE_QUEUE,
        execution_timeout=timedelta(days=365),
    )


async def activity_names(handle: WorkflowHandle) -> list[str]:
    """The activities the run scheduled, in order, from its history."""
    return [
        e.activity_task_scheduled_event_attributes.activity_type.name
        for e in (await handle.fetch_history()).events
        if e.HasField("activity_task_scheduled_event_attributes")
    ]
