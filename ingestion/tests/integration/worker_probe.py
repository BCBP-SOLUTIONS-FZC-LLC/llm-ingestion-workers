"""A workflow and two activities to drive the worker bootstrap tests (W0.8, W0.9, W0.10).

Its own module: the sandbox re-imports it. The activities stand for the real wrappers, which are
built elsewhere; they return the engine's outcome shape, so the activity metrics see a real mix of
``ok``, ``hold`` and ``error``. The workflow records workflow-side metrics on Temporal's meter.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

from temporalio import activity, workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError

from llm_ingestion_workers.queues import INGEST_CONTROL_QUEUE, INGEST_QUEUE
from llm_ingestion_workers.types import Outcome

with workflow.unsafe.imports_passed_through():
    from llm_ingestion_workers.observability.metrics import Metrics

ONCE = RetryPolicy(maximum_attempts=1)
TIMEOUT = timedelta(seconds=30)
IN_FLIGHT = asyncio.Event()  # set by the slow activity, once it is running
ENGINE: list[Any] = []  # the real engine the worker built; the test puts it here


@activity.defn(name="chunk")
async def chunk(seconds: float) -> Outcome:
    IN_FLIGHT.set()
    from llm_ingestion_workers.observability.app_metrics import app_metrics  # not in the sandbox

    app_metrics().parse_pages("native", "success", 3)  # what the parse wrapper will report
    if ENGINE:  # the engine's own collector, through its real observer, under the live identity
        ENGINE[0].context.observer.quarantined("embed_failure", "retry_exhausted")
    await asyncio.sleep(seconds)
    return Outcome(kind="ok")


@activity.defn(name="version_state")
async def version_state() -> Outcome:
    return Outcome(kind="hold", code="embed_busy", stage="embed_store")


@activity.defn(name="record_hold")
async def record_hold() -> Outcome:
    raise ApplicationError("fixed text", type="Transient", non_retryable=True)


@workflow.defn(name="WorkerProbeWorkflow")
class Probe:
    @workflow.run
    async def run(self, seconds: float) -> str:
        await workflow.execute_activity(
            "chunk", seconds, task_queue=INGEST_QUEUE, start_to_close_timeout=TIMEOUT,
            retry_policy=ONCE,
        )  # fmt: skip
        await workflow.execute_activity(
            "version_state", task_queue=INGEST_CONTROL_QUEUE, start_to_close_timeout=TIMEOUT,
            retry_policy=ONCE,
        )  # fmt: skip
        try:
            await workflow.execute_activity(
                "record_hold", task_queue=INGEST_CONTROL_QUEUE, start_to_close_timeout=TIMEOUT,
                retry_policy=ONCE,
            )  # fmt: skip
        except ActivityError:
            pass
        m = Metrics(workflow.metric_meter())
        m.hold_wait("embed_busy", "embed_store", 30.0)
        m.admission_wait()
        m.workflow_end("IngestVersionWorkflow", "indexed")
        m.cancel_ack("IngestVersionWorkflow", 0.5)
        m.cancel_ack_timeout("IngestVersionWorkflow")
        m.gone("IngestVersionWorkflow")
        m.continue_as_new("IngestVersionWorkflow")
        m.erase_pass("tenant", clean=True)
        return "done"
