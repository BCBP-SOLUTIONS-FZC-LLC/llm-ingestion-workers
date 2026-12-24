"""Cancelling another workflow and waiting for its acknowledgement (LLD 8.5, IWC-5 to IWC-8).

``cancel_and_await`` sends the cancel and asks ``await_closed`` until the workflow is closed. It
never gives up: nothing is erased, fenced or superseded before every id is closed (IWC-6, IW-4).
The cancel is a request and ``await_closed`` is the check, so a cancel that cannot be sent (the
workflow is already gone, an odd answer) changes nothing: the next check decides. A failed check is
*not closed*, so the loop backs off and sends the cancel again.
"""

from __future__ import annotations

from temporalio import workflow
from temporalio.exceptions import ActivityError, ApplicationError, CancelledError

with workflow.unsafe.imports_passed_through():
    from llm_ingestion_workers.errors import CANCEL_ID
    from llm_ingestion_workers.observability.metrics import Metrics
    from llm_ingestion_workers.queues import INGEST_CONTROL_QUEUE
    from llm_ingestion_workers.types import Outcome
    from llm_ingestion_workers.workflows.steps import call, sleep_with_jitter

# The code of ``await_closed``'s answer when every id is closed (``activities.cancel.CLOSED``).
CLOSED = "closed"


def version_of(workflow_id: str) -> str:
    """The version id inside an ingest or re-index workflow id, ``ingest:{version}:{attempt}``."""
    if not workflow_id.startswith("ingest:") or not CANCEL_ID.fullmatch(workflow_id):
        raise ValueError("not an ingest workflow id")
    return workflow_id.split(":")[1]


async def _send_cancel(workflow_id: str) -> None:
    """A cancel command to the workflow. The server answers ``not found`` for one that is gone."""
    try:
        await workflow.get_external_workflow_handle(workflow_id).cancel()
    except ApplicationError:
        pass  # a request that fails is not a closed workflow; ``await_closed`` is the truth


async def cancel_and_await(workflow_id: str, *, queue: str = INGEST_CONTROL_QUEUE) -> None:
    """Return only when ``await_closed`` says the workflow is closed (IWC-6).

    ``queue`` is the caller's own control queue: an ingest workflow uses the ingest one, an erase
    the erase one (each role registers ``await_closed``, LLD 5.3).
    """
    metrics = Metrics(workflow.metric_meter())
    kind = workflow.info().workflow_type
    started = workflow.now()
    n = 0
    while True:
        await _send_cancel(workflow_id)
        try:
            r = await call("await_closed", [workflow_id], queue=queue)
        except ActivityError as e:
            if isinstance(e.cause, CancelledError):
                raise  # this workflow was cancelled itself: it ends without fencing (IWC-9)
            r = Outcome(kind="wait")  # a failed lookup is never "closed" (IWC-8)
        if (r.kind, r.code) == ("ok", CLOSED):
            metrics.cancel_ack(kind, (workflow.now() - started).total_seconds())
            return
        n += 1
        metrics.cancel_ack_timeout(kind)  # AL-6 pages on the cumulative wait (IWC-6)
        await sleep_with_jitter(n)


async def cancel_and_supersede(tenant_id: str, workflow_id: str, trace_id: str) -> Outcome:
    """One id of ``cancel_ids``: cancel it, wait until it is closed, then supersede its version."""
    await cancel_and_await(workflow_id)
    return await call("supersede_after_cancel", tenant_id, version_of(workflow_id), trace_id)
