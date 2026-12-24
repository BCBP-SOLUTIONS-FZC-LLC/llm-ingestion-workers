"""Real workers for the cancel tests: the real wrappers on the real engine plus ``await_closed``.

Its own module so ``support_ingest.py`` (another agent's) stays as it is. Nothing is scripted: the
control worker registers every real wrapper the ingest role lists and the real ``await_closed`` on
the worker's own client.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager

from temporalio.client import Client
from temporalio.worker import Worker

from llm_ingestion_workers.activities.cancel import CancelActivities
from llm_ingestion_workers.activities.control import ControlActivities
from llm_ingestion_workers.activities.engine_api import EngineApi
from llm_ingestion_workers.activities.ingest import IngestActivities
from llm_ingestion_workers.queues import INGEST_CONTROL_QUEUE, INGEST_QUEUE, ROLE_QUEUES
from tests.integration.stack import Stack
from tests.workflow.cancel_probe import CancelAndSupersede


@asynccontextmanager
async def cancel_workers(
    client: Client, stack: Stack, extra: Sequence[type] = ()
) -> AsyncIterator[None]:
    """``extra`` are more workflows for the work queue (the re-index workflow, for one)."""
    from llm_ingestion_workers.workflows.ingest import IngestVersionWorkflow

    port = EngineApi(stack.engine.context)
    acts, ingest = ControlActivities(port), IngestActivities(port)
    cancel = CancelActivities(client, poll_s=0.2)
    by_name = {
        getattr(a, n).__temporal_activity_definition.name: getattr(a, n)
        for a in (acts, ingest, cancel)
        for n in dir(a)
        if hasattr(getattr(a, n, None), "__temporal_activity_definition")
    }
    r = ROLE_QUEUES["ingest"]
    async with (
        Worker(
            client,
            task_queue=INGEST_QUEUE,
            workflows=[IngestVersionWorkflow, CancelAndSupersede, *extra],
            activities=[by_name[n] for n in r.work_activities if n in by_name],
        ),
        Worker(
            client,
            task_queue=INGEST_CONTROL_QUEUE,
            activities=[by_name[n] for n in r.control_activities if n in by_name],
        ),
    ):
        yield
