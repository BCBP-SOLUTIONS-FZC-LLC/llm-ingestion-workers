"""Run the real wrappers on the real engine under a real Temporal server, and record histories.

No script: every outcome is the engine's own answer (LLD 17.1a item 1). R&G is a closed port in
``stack.py``, so nothing here can reach the owner's service.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from temporalio.client import Client, WorkflowHandle
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from llm_ingestion_workers.activities.control import ControlActivities
from llm_ingestion_workers.activities.engine_api import EngineApi
from llm_ingestion_workers.activities.ingest import IngestActivities
from llm_ingestion_workers.queues import INGEST_CONTROL_QUEUE, INGEST_QUEUE, ROLE_QUEUES
from llm_ingestion_workers.types import IngestInput
from llm_ingestion_workers.workflows.ingest import IngestVersionWorkflow
from tests.integration.stack import Doc, Stack
from tests.replay.recorder import record_history

DOWNLOAD_DIR = os.environ.get("TEMPORAL_DOWNLOAD_DIR") or None


@asynccontextmanager
async def local_server() -> AsyncIterator[WorkflowEnvironment]:
    async with await WorkflowEnvironment.start_local(download_dest_dir=DOWNLOAD_DIR) as env:
        yield env


@asynccontextmanager
async def skipping_server() -> AsyncIterator[WorkflowEnvironment]:
    async with await WorkflowEnvironment.start_time_skipping(download_dest_dir=DOWNLOAD_DIR) as env:
        yield env


@asynccontextmanager
async def real_workers(client: Client, stack: Stack) -> AsyncIterator[None]:
    """The real control and ingest wrappers on their real queues, as the role lists name them."""
    port = EngineApi(stack.engine.context)
    r = ROLE_QUEUES["ingest"]
    by_name = {
        getattr(a, n).__temporal_activity_definition.name: getattr(a, n)
        for a in (ControlActivities(port), IngestActivities(port))
        for n in dir(a)
        if hasattr(getattr(a, n, None), "__temporal_activity_definition")
    }
    async with (
        Worker(
            client,
            task_queue=INGEST_QUEUE,
            workflows=[IngestVersionWorkflow],
            activities=[by_name[n] for n in r.work_activities if n in by_name],
        ),
        Worker(
            client,
            task_queue=INGEST_CONTROL_QUEUE,
            activities=[by_name[n] for n in r.control_activities if n in by_name],
        ),
    ):
        yield


def ingest_input(d: Doc, version: uuid.UUID) -> IngestInput:
    return IngestInput(str(d.tenant), str(version), 0, "trace-wd2", "corr-wd2")


async def start_ingest(
    client: Client, inp: IngestInput, run_timeout_days: int = 365
) -> WorkflowHandle:
    from datetime import timedelta

    return await client.start_workflow(
        IngestVersionWorkflow.run,
        inp,
        id=f"ingest:{inp.document_version_id}:0",
        task_queue=INGEST_QUEUE,
        execution_timeout=timedelta(days=run_timeout_days),
    )


async def record(handle: WorkflowHandle, name: str) -> None:
    """Write the finished run's history for the replay suite (see ``tests/replay/recorder.py``)."""
    if os.environ.get("RECORD_HISTORIES") == "1":
        record_history(await handle.fetch_history(), name)
